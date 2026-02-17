package com.otel.gateway.infra.wal;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.domain.model.Position;
import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import io.lettuce.core.KeyValue;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.support.ConnectionPoolSupport;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Redis Lists-based WAL implementation.
 *
 * <p>COLA: Infrastructure layer.</p>
 *
 * <p>Supports auto-partition and manual partition modes,
 * uses Jackson for JSON parsing.</p>
 */
public class RedisWAL implements IWAL {

    /** SLF4J Logger. */
    private static final Logger LOGGER =
        LoggerFactory.getLogger(RedisWAL.class);

    /** JSON ObjectMapper. */
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    /** BRPOP timeout in seconds. */
    private static final int BRPOP_TIMEOUT_SECONDS = 5;

    /** Connection pool max total connections. */
    private static final int POOL_MAX_TOTAL = 16;

    /** Connection pool max idle connections. */
    private static final int POOL_MAX_IDLE = 8;

    /** Connection pool min idle connections. */
    private static final int POOL_MIN_IDLE = 2;

    /** Executor shutdown timeout in seconds. */
    private static final int TERMINATION_TIMEOUT_SECONDS = 5;

    /** Lettuce Redis client. */
    private final RedisClient redisClient;

    /** WAL configuration. */
    private final WALConfig config;

    /** Redis connection. */
    private final StatefulRedisConnection<String, byte[]> connection;

    /** Connection pool. */
    private final GenericObjectPool<StatefulRedisConnection<String, byte[]>>
        connectionPool;

    /** Pool configuration. */
    private final GenericObjectPoolConfig<StatefulRedisConnection<String,
        byte[]>> poolConfig;

    /** Executor for partition consumers. */
    private final ExecutorService partitionConsumerExecutor;

    /** Closed flag. */
    private volatile boolean closed = false;

    /** Redis instance registry. */
    private final RedisInstanceRegistry instanceRegistry;

    /** Partition manager. */
    private final PartitionManager partitionManager;

    /**
     * Creates a RedisWAL instance.
     *
     * @param client Lettuce Redis client
     * @param configuration WAL configuration
     */
    public RedisWAL(final RedisClient client, final WALConfig configuration) {
        this.redisClient = client;
        this.config = configuration;
        RedisCodec<String, byte[]> codec = new RedisCodec<String, byte[]>() {
            private final StringCodec stringCodec = StringCodec.UTF8;
            private final ByteArrayCodec byteArrayCodec =
                ByteArrayCodec.INSTANCE;

            @Override
            public String decodeKey(final ByteBuffer bytes) {
                return stringCodec.decodeKey(bytes);
            }

            @Override
            public byte[] decodeValue(final ByteBuffer bytes) {
                byte[] result = new byte[bytes.remaining()];
                bytes.get(result);
                return result;
            }

            @Override
            public ByteBuffer encodeKey(final String key) {
                return stringCodec.encodeKey(key);
            }

            @Override
            public ByteBuffer encodeValue(final byte[] value) {
                return ByteBuffer.wrap(value);
            }
        };
        this.connection = redisClient.connect(codec);

        this.poolConfig = new GenericObjectPoolConfig<>();
        this.poolConfig.setMaxTotal(POOL_MAX_TOTAL);
        this.poolConfig.setMaxIdle(POOL_MAX_IDLE);
        this.poolConfig.setMinIdle(POOL_MIN_IDLE);
        this.poolConfig.setTestOnBorrow(true);
        this.poolConfig.setTestWhileIdle(true);

        this.connectionPool =
            ConnectionPoolSupport.createGenericObjectPool(
                () -> redisClient.connect(codec), poolConfig);

        final int maxConsumers = Math.min(config.getPartitionCount(), 32);
        this.partitionConsumerExecutor = Executors.newFixedThreadPool(
            maxConsumers, r -> {
                Thread thread = new Thread(r);
                thread.setDaemon(true);
                thread.setName("partition-consumer-" + thread.getId());
                return thread;
            });

        LOGGER.info("RedisWAL connection pool created: maxTotal={}, maxIdle={}",
            poolConfig.getMaxTotal(), poolConfig.getMaxIdle());

        LOGGER.info(
            "RedisWAL partition consumer executor created: maxThreads={}",
            maxConsumers);

        try {
            if (config.isAutoPartitioning()) {
                this.instanceRegistry = new RedisInstanceRegistry(
                        redisClient,
                        config.getInstanceSetKey(),
                        config.getHeartbeatIntervalSeconds()
                );
                this.instanceRegistry.register(config.getInstanceId());

                this.partitionManager = new PartitionManager(
                        instanceRegistry,
                        config.getInstanceId(),
                        config.getPartitionCount()
                );

                LOGGER.info(
                    "RedisWAL initialized in AUTO mode for instance: {}",
                    config.getInstanceId());
            } else {
                this.instanceRegistry = null;
                this.partitionManager = null;
                LOGGER.info("RedisWAL initialized in MANUAL mode");
            }
        } catch (Exception e) {
            this.connection.close();
            throw e;
        }
    }

    /**
     * Appends data to the WAL.
     *
     * <p>Data is parsed as JSON, extracts trace_id for partition routing,
     * then appends to the corresponding Redis List.</p>
     *
     * @param data Data to append, must be valid JSON
     * @return Position with partition ID, sequence, and timestamp
     * @throws IllegalStateException If WAL is closed
     * @throws RuntimeException If parsing or append fails
     */
    @Override
    public CompletableFuture<Position> append(final byte[] data) {
        if (closed) {
            return CompletableFuture.failedFuture(
                new IllegalStateException("WAL is closed")
            );
        }

        return CompletableFuture.supplyAsync(() -> {
            try (StatefulRedisConnection<String, byte[]> conn =
                     connectionPool.borrowObject()) {
                JsonNode jsonNode = OBJECT_MAPPER.readTree(data);
                String traceId = jsonNode.path("trace_id").asText("unknown");
                long timestamp = jsonNode.path("timestamp")
                    .asLong(System.currentTimeMillis());

                final int partitionId =
                    Math.abs(traceId.hashCode()) % config.getPartitionCount();
                final String key = config.getKeyPrefix() + ":" + partitionId;

                conn.sync().lpush(key, data);
                final long sequence = conn.sync().llen(key);

                final Position pos =
                    new Position(partitionId, sequence, timestamp);

                LOGGER.debug(
                    "Appended to WAL: partition={}, sequence={}, traceId={}",
                    partitionId, sequence, traceId);

                return pos;
            } catch (Exception e) {
                LOGGER.error("Failed to append to WAL", e);
                throw new RuntimeException("WAL append failed", e);
            }
        }, config.getExecutor());
    }

    /**
     * Reads all records from the WAL.
     *
     * <p>In auto-partition mode, reads only partitions assigned to this
     * instance. In manual mode, reads all partitions.</p>
     *
     * @return Flux of all records
     * @throws IllegalStateException If WAL is closed
     */
    @Override
    public Flux<Record> readAll() {
        if (closed) {
            return Flux.error(new IllegalStateException("WAL is closed"));
        }

        List<Integer> partitions;
        if (config.isAutoPartitioning()) {
            partitions = partitionManager.getMyPartitions();
        } else {
            partitions = new ArrayList<>();
            for (int i = 0; i < config.getPartitionCount(); i++) {
                partitions.add(i);
            }
        }

        final List<Flux<Record>> partitionFluxes = new ArrayList<>();
        for (final Integer partitionId : partitions) {
            final Flux<Record> flux = Flux.create(sink -> {
                partitionConsumerExecutor.execute(
                    () -> consumePartition(partitionId, sink));
            }, FluxSink.OverflowStrategy.BUFFER);
            partitionFluxes.add(flux);
        }

        return Flux.merge(partitionFluxes);
    }

    private void consumePartition(
            final int partitionId, final FluxSink<Record> sink) {
        final String key = config.getKeyPrefix() + ":" + partitionId;
        LOGGER.debug("Consuming partition: {}", partitionId);

        try {
            while (!closed && !sink.isCancelled()) {
                final KeyValue<String, byte[]> result =
                    connection.sync().brpop(BRPOP_TIMEOUT_SECONDS, key);

                if (result != null && result.hasValue()) {
                    final byte[] data = result.getValue();
                    try {
                        final JsonNode jsonNode = OBJECT_MAPPER.readTree(data);
                        final long timestamp = jsonNode.path("timestamp")
                            .asLong(System.currentTimeMillis());
                        final Position position =
                            new Position(partitionId, 0, timestamp);
                        final Record record = new Record(position, data);
                        sink.next(record);
                    } catch (Exception e) {
                        LOGGER.error(
                            "Failed to parse record from partition: {}",
                            partitionId, e);
                        sink.error(e);
                        return;
                    }
                }
            }
            sink.complete();
        } catch (Exception e) {
            if (e.getCause() instanceof InterruptedException
                    || e.getClass().getName()
                        .contains("InterruptedException")) {
                Thread.currentThread().interrupt();
                LOGGER.debug("Partition {} consumer interrupted", partitionId);
                sink.complete();
            } else {
                LOGGER.error("Error consuming partition: {}", partitionId, e);
                sink.error(e);
            }
        }
    }

    /**
     * Reads records from WAL starting at a specific position.
     *
     * <p><b>NOT SUPPORTED in Redis List-based WAL.</b></p>
     *
     * <p>Redis Lists use RPOP (consume-on-read) model, which doesn't
     * support position-based replay.</p>
     *
     * @param position The position to start reading from (ignored)
     * @param limit Maximum number of records to return (ignored)
     * @return Always returns an empty list
     */
    @Override
    public CompletableFuture<List<Record>> read(
            final Position position, final int limit) {
        return CompletableFuture.supplyAsync(() -> {
            if (closed) {
                throw new IllegalStateException("WAL is closed");
            }
            try (StatefulRedisConnection<String, byte[]> conn =
                     connectionPool.borrowObject()) {
                LOGGER.warn(
                    "Position-based reading not supported in Redis List WAL. "
                    + "Use RedisReliableWAL for reliable consumption. "
                    + "position={}, limit={}", position, limit);
                return List.<Record>of();
            } catch (Exception e) {
                LOGGER.error("Failed to read from WAL", e);
                throw new RuntimeException("Failed to read from WAL", e);
            }
        }, getExecutor());
    }

    /**
     * Acknowledges processing of a record at the given position.
     *
     * <p>Note: Redis List-based WAL uses consume-on-read (RPOP).
     * Acknowledgment is implicit.</p>
     *
     * @param position The position to acknowledge
     * @return The same position for idempotency
     */
    @Override
    public CompletableFuture<Position> ack(final Position position) {
        return CompletableFuture.completedFuture(position);
    }

    /**
     * Saves state to Redis.
     *
     * @param key State key
     * @param state State data
     * @return Completion signal
     * @throws RuntimeException If save fails
     */
    @Override
    public CompletableFuture<Void> saveState(
            final String key, final byte[] state) {
        return CompletableFuture.runAsync(() -> {
            try (StatefulRedisConnection<String, byte[]> conn =
                     connectionPool.borrowObject()) {
                final String stateKey = "wal:state:" + key;
                conn.sync().set(stateKey, state);
            } catch (Exception e) {
                LOGGER.error("Failed to save state: {}", key, e);
                throw new RuntimeException("Failed to save state", e);
            }
        }, getExecutor());
    }

    /**
     * Loads state from Redis.
     *
     * @param key State key
     * @return State data, or null if not found
     * @throws RuntimeException If load fails
     */
    @Override
    public CompletableFuture<byte[]> loadState(final String key) {
        return CompletableFuture.supplyAsync(() -> {
            try (StatefulRedisConnection<String, byte[]> conn =
                     connectionPool.borrowObject()) {
                final String stateKey = "wal:state:" + key;
                return conn.sync().get(stateKey);
            } catch (Exception e) {
                LOGGER.error("Failed to load state: {}", key, e);
                throw new RuntimeException("Failed to load state", e);
            }
        }, getExecutor());
    }

    /**
     * Gets the used storage size.
     *
     * <p>Calculates by summing record counts across all partitions.</p>
     *
     * @return Total record count
     * @throws RuntimeException If query fails
     */
    @Override
    public CompletableFuture<Long> getUsedSize() {
        return CompletableFuture.supplyAsync(() -> {
            try (StatefulRedisConnection<String, byte[]> conn =
                     connectionPool.borrowObject()) {
                long total = 0;
                for (int i = 0; i < config.getPartitionCount(); i++) {
                    final String partitionKey = config.getKeyPrefix() + ":" + i;
                    total += conn.sync().llen(partitionKey);
                }
                return total;
            } catch (Exception e) {
                LOGGER.error("Failed to get used size", e);
                throw new RuntimeException("Failed to get used size", e);
            }
        }, getExecutor());
    }

    /**
     * Gets the maximum storage size.
     *
     * @return Configured max memory bytes
     */
    @Override
    public CompletableFuture<Long> getMaxSize() {
        return CompletableFuture.completedFuture(config.getMaxMemoryBytes());
    }

    /**
     * Checks WAL health status.
     *
     * <p>Sends PING command to verify Redis connection.</p>
     *
     * @return Health status with healthy flag, message, and sizes
     */
    @Override
    public CompletableFuture<HealthStatus> health() {
        return CompletableFuture.supplyAsync(() -> {
            if (closed) {
                return new HealthStatus(
                    false, "WAL is closed", 0, config.getMaxMemoryBytes());
            }

            try {
                final String pong = connection.sync().ping();
                if ("PONG".equals(pong)) {
                    return new HealthStatus(
                        true, "Healthy", 0, config.getMaxMemoryBytes());
                } else {
                    return new HealthStatus(
                        false, "Unexpected ping response: " + pong,
                        0, config.getMaxMemoryBytes());
                }
            } catch (Exception e) {
                LOGGER.error("Health check failed", e);
                return new HealthStatus(
                    false, "Health check failed: " + e.getMessage(),
                    0, config.getMaxMemoryBytes());
            }
        }, getExecutor());
    }

    /**
     * Closes the WAL and releases resources.
     *
     * <p>Close order: partition manager, instance registry,
     * Redis connection.</p>
     *
     * @return Completion signal
     */
    @Override
    public CompletableFuture<Void> close() {
        return CompletableFuture.runAsync(() -> {
            if (closed) {
                return;
            }
            closed = true;
            LOGGER.info("Closing RedisWAL");

            if (partitionConsumerExecutor != null) {
                partitionConsumerExecutor.shutdown();
                try {
                    if (!partitionConsumerExecutor.awaitTermination(
                            TERMINATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                        partitionConsumerExecutor.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    partitionConsumerExecutor.shutdownNow();
                    Thread.currentThread().interrupt();
                }
                LOGGER.info("RedisWAL partition consumer executor shut down");
            }

            if (partitionManager != null) {
                partitionManager.close();
            }

            if (instanceRegistry != null) {
                instanceRegistry.close();
            }

            if (connectionPool != null) {
                try {
                    connectionPool.close();
                    LOGGER.info("RedisWAL connection pool closed");
                } catch (Exception e) {
                    LOGGER.error("Failed to close connection pool", e);
                }
            }

            connection.close();
            LOGGER.info("RedisWAL closed");
        }, getExecutor());
    }

    private Executor getExecutor() {
        final Executor executor = config.getExecutor();
        if (executor == null) {
            return Runnable::run;
        }
        return executor;
    }
}
