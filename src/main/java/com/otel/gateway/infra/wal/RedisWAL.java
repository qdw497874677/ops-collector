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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * 基于Redis Lists的WAL实现
 * COLA: Infrastructure层
 *
 * <p>支持自动分区分配和手动分区模式，使用Jackson解析JSON。</p>
 */
public class RedisWAL implements IWAL {

    private static final Logger logger = LoggerFactory.getLogger(RedisWAL.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private static final int BRPOP_TIMEOUT_SECONDS = 5;

    private final RedisClient redisClient;
    private final WALConfig config;
    private final StatefulRedisConnection<String, byte[]> connection;
    private final GenericObjectPool<StatefulRedisConnection<String, byte[]>> connectionPool;
    private final GenericObjectPoolConfig<StatefulRedisConnection<String, byte[]>> poolConfig;
    private final ExecutorService partitionConsumerExecutor;
    private volatile boolean closed = false;

    private final RedisInstanceRegistry instanceRegistry;
    private final PartitionManager partitionManager;

    /**
     * 创建RedisWAL实例
     *
     * @param redisClient Lettuce Redis客户端
     * @param config WAL配置
     */
    public RedisWAL(RedisClient redisClient, WALConfig config) {
        this.redisClient = redisClient;
        this.config = config;
        RedisCodec<String, byte[]> codec = new RedisCodec<String, byte[]>() {
            private final StringCodec stringCodec = StringCodec.UTF8;
            private final ByteArrayCodec byteArrayCodec = ByteArrayCodec.INSTANCE;

            @Override
            public String decodeKey(ByteBuffer bytes) {
                return stringCodec.decodeKey(bytes);
            }

            @Override
            public byte[] decodeValue(ByteBuffer bytes) {
                byte[] result = new byte[bytes.remaining()];
                bytes.get(result);
                return result;
            }

            @Override
            public ByteBuffer encodeKey(String key) {
                return stringCodec.encodeKey(key);
            }

            @Override
            public ByteBuffer encodeValue(byte[] value) {
                return ByteBuffer.wrap(value);
            }
        };
        this.connection = redisClient.connect(codec);

        this.poolConfig = new GenericObjectPoolConfig<>();
        this.poolConfig.setMaxTotal(16);
        this.poolConfig.setMaxIdle(8);
        this.poolConfig.setMinIdle(2);
        this.poolConfig.setTestOnBorrow(true);
        this.poolConfig.setTestWhileIdle(true);

        this.connectionPool = ConnectionPoolSupport.createGenericObjectPool(
                () -> redisClient.connect(codec),
                poolConfig
        );

        int maxConsumers = Math.min(config.getPartitionCount(), 32);
        this.partitionConsumerExecutor = Executors.newFixedThreadPool(maxConsumers, r -> {
            Thread thread = new Thread(r);
            thread.setDaemon(true);
            thread.setName("partition-consumer-" + thread.getId());
            return thread;
        });

        logger.info("RedisWAL connection pool created: maxTotal={}, maxIdle={}",
                poolConfig.getMaxTotal(), poolConfig.getMaxIdle());

        logger.info("RedisWAL partition consumer executor created: maxThreads={}", maxConsumers);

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

                logger.info("RedisWAL initialized in AUTO mode for instance: {}",
                        config.getInstanceId());
            } else {
                this.instanceRegistry = null;
                this.partitionManager = null;
                logger.info("RedisWAL initialized in MANUAL mode");
            }
        } catch (Exception e) {
            this.connection.close();
            throw e;
        }
    }

    /**
     * 将数据追加到WAL中
     *
     * <p>数据会被解析为JSON格式，提取trace_id字段来确定分区，
     * 然后将数据追加到对应分区的Redis List中。</p>
     *
     * @param data 要追加的数据，必须是有效的JSON格式
     * @return 包含分区ID、序列号和时间戳的Position对象
     * @throws IllegalStateException 如果WAL已关闭
     * @throws RuntimeException 如果数据解析或追加失败
     */
    @Override
    public CompletableFuture<Position> append(byte[] data) {
        if (closed) {
            return CompletableFuture.failedFuture(
                new IllegalStateException("WAL is closed")
            );
        }

        return CompletableFuture.supplyAsync(() -> {
            try (StatefulRedisConnection<String, byte[]> conn = connectionPool.borrowObject()) {
                JsonNode jsonNode = objectMapper.readTree(data);
                String traceId = jsonNode.path("trace_id").asText("unknown");
                long timestamp = jsonNode.path("timestamp").asLong(System.currentTimeMillis());

                int partitionId = Math.abs(traceId.hashCode()) % config.getPartitionCount();
                String key = config.getKeyPrefix() + ":" + partitionId;

                conn.sync().lpush(key, data);
                long sequence = conn.sync().llen(key);

                Position pos = new Position(partitionId, sequence, timestamp);

                logger.debug("Appended to WAL: partition={}, sequence={}, traceId={}",
                           partitionId, sequence, traceId);

                return pos;
            } catch (Exception e) {
                logger.error("Failed to append to WAL", e);
                throw new RuntimeException("WAL append failed", e);
            }
        }, config.getExecutor());
    }

    /**
     * 读取WAL中的所有数据
     *
     * <p>在自动分区模式下，只读取分配给当前实例的分区；
     * 在手动模式下，读取所有分区。每个分区使用独立线程消费。</p>
     *
     * @return 包含所有记录的响应式流
     * @throws IllegalStateException 如果WAL已关闭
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

        List<Flux<Record>> partitionFluxes = new ArrayList<>();
        for (Integer partitionId : partitions) {
            Flux<Record> flux = Flux.create(sink -> {
                partitionConsumerExecutor.execute(() -> consumePartition(partitionId, sink));
            }, FluxSink.OverflowStrategy.BUFFER);
            partitionFluxes.add(flux);
        }

        return Flux.merge(partitionFluxes);
    }

    private void consumePartition(int partitionId, FluxSink<Record> sink) {
        String key = config.getKeyPrefix() + ":" + partitionId;
        logger.debug("Consuming partition: {}", partitionId);

        try {
            while (!closed && !sink.isCancelled()) {
                KeyValue<String, byte[]> result = connection.sync().brpop(BRPOP_TIMEOUT_SECONDS, key);

                if (result != null && result.hasValue()) {
                    byte[] data = result.getValue();
                    try {
                        JsonNode jsonNode = objectMapper.readTree(data);
                        long timestamp = jsonNode.path("timestamp").asLong(System.currentTimeMillis());
                        Position position = new Position(partitionId, 0, timestamp);
                        Record record = new Record(position, data);
                        sink.next(record);
                    } catch (Exception e) {
                        logger.error("Failed to parse record from partition: {}", partitionId, e);
                        sink.error(e);
                        return;
                    }
                }
                // If brpop times out (null result), loop continues without explicit sleep
                // BRPOP efficiently blocks on the server side, avoiding busy-wait polling
            }
            sink.complete();
        } catch (Exception e) {
            // Handle thread interruptions gracefully - preserve interrupt status and complete normally.
            // Thread interruption during BRPOP is wrapped by Lettuce in a RedisException.
            // This handles JVM shutdown or explicit thread interruption scenarios.
            if (e.getCause() instanceof InterruptedException
                    || e.getClass().getName().contains("InterruptedException")) {
                Thread.currentThread().interrupt();
                logger.debug("Partition {} consumer interrupted", partitionId);
                sink.complete();
            } else {
                logger.error("Error consuming partition: {}", partitionId, e);
                sink.error(e);
            }
        }
    }

    /**
     * Reads records from WAL starting at a specific position.
     *
     * <p><b>NOT SUPPORTED in Redis List-based WAL.</b></p>
     *
     * <p>Redis Lists use RPOP (consume-on-read) model, which doesn't support
     * position-based replay. This method always returns an empty list.</p>
     *
     * <p><b>Alternatives for position-based reading:</b></p>
     * <ul>
     *   <li>Use {@link RedisReliableWAL} for reliable consumption with pending queue</li>
     *   <li>Use Redis Streams (XREAD) for position-based consumption</li>
     *   <li>Use a different WAL backend (Kafka, RabbitMQ)</li>
     * </ul>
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
                logger.warn("Position-based reading not supported in Redis List WAL. "
                           + "Use RedisReliableWAL for reliable consumption. "
                           + "position={}, limit={}", position, limit);
                return List.<Record>of();
            } catch (Exception e) {
                logger.error("Failed to read from WAL", e);
                throw new RuntimeException("Failed to read from WAL", e);
            }
        }, getExecutor());
    }

    /**
     * Acknowledges processing of a record at the given position.
     *
     * <p><b>Note:</b> The Redis List-based WAL implementation uses RPOP (consume-on-read).
     * Records are immediately removed from the WAL when consumed, so acknowledgment
     * is implicit and this method simply returns the input position for idempotency.
     *
     * <p>For explicit acknowledgment with retry capabilities, consider using:
     * <ul>
     *   <li>Redis Streams with XACK</li>
     *   <li>A two-phase commit mechanism</li>
     *   <li>A different WAL backend (e.g., RabbitMQ, Kafka)</li>
     * </ul>
     *
     * @param position The position to acknowledge
     * @return The same position (for idempotency and chaining)
     */
    @Override
    public CompletableFuture<Position> ack(Position position) {
        return CompletableFuture.completedFuture(position);
    }

    /**
     * 保存状态到Redis
     *
     * @param key 状态键
     * @param state 状态数据
     * @return 完成信号
     * @throws RuntimeException 如果保存失败
     */
    @Override
    public CompletableFuture<Void> saveState(final String key, final byte[] state) {
        return CompletableFuture.runAsync(() -> {
            try (StatefulRedisConnection<String, byte[]> conn =
                         connectionPool.borrowObject()) {
                String stateKey = "wal:state:" + key;
                conn.sync().set(stateKey, state);
            } catch (Exception e) {
                logger.error("Failed to save state: {}", key, e);
                throw new RuntimeException("Failed to save state", e);
            }
        }, getExecutor());
    }

    /**
     * 从Redis加载状态
     *
     * @param key 状态键
     * @return 状态数据，如果不存在则返回null
     * @throws RuntimeException 如果加载失败
     */
    @Override
    public CompletableFuture<byte[]> loadState(final String key) {
        return CompletableFuture.supplyAsync(() -> {
            try (StatefulRedisConnection<String, byte[]> conn =
                         connectionPool.borrowObject()) {
                String stateKey = "wal:state:" + key;
                return conn.sync().get(stateKey);
            } catch (Exception e) {
                logger.error("Failed to load state: {}", key, e);
                throw new RuntimeException("Failed to load state", e);
            }
        }, getExecutor());
    }

    /**
     * 获取WAL已使用的存储大小
     *
     * <p>通过累加所有分区中记录的数量来计算。</p>
     *
     * @return 记录总数
     * @throws RuntimeException 如果查询失败
     */
    @Override
    public CompletableFuture<Long> getUsedSize() {
        return CompletableFuture.supplyAsync(() -> {
            try (StatefulRedisConnection<String, byte[]> conn =
                         connectionPool.borrowObject()) {
                long total = 0;
                for (int i = 0; i < config.getPartitionCount(); i++) {
                    String partitionKey = config.getKeyPrefix() + ":" + i;
                    total += conn.sync().llen(partitionKey);
                }
                return total;
            } catch (Exception e) {
                logger.error("Failed to get used size", e);
                throw new RuntimeException("Failed to get used size", e);
            }
        }, getExecutor());
    }

    /**
     * 获取WAL最大存储大小
     *
     * @return 配置的最大内存字节数
     */
    @Override
    public CompletableFuture<Long> getMaxSize() {
        return CompletableFuture.completedFuture(config.getMaxMemoryBytes());
    }

    /**
     * 检查WAL健康状态
     *
     * <p>通过发送PING命令检查Redis连接是否正常。</p>
     *
     * @return 健康状态对象，包含是否健康、状态消息、已用大小和最大大小
     */
    @Override
    public CompletableFuture<HealthStatus> health() {
        return CompletableFuture.supplyAsync(() -> {
            if (closed) {
                return new HealthStatus(false, "WAL is closed", 0, config.getMaxMemoryBytes());
            }

            try {
                String pong = connection.sync().ping();
                if ("PONG".equals(pong)) {
                    return new HealthStatus(true, "Healthy", 0, config.getMaxMemoryBytes());
                } else {
                    return new HealthStatus(false, "Unexpected ping response: " + pong,
                            0, config.getMaxMemoryBytes());
                }
            } catch (Exception e) {
                logger.error("Health check failed", e);
                return new HealthStatus(false, "Health check failed: " + e.getMessage(),
                        0, config.getMaxMemoryBytes());
            }
        }, getExecutor());
    }

    /**
     * 关闭WAL并释放资源
     *
     * <p>关闭顺序：分区管理器 -> 实例注册器 -> Redis连接。</p>
     *
     * @return 完成信号
     */
    @Override
    public CompletableFuture<Void> close() {
        return CompletableFuture.runAsync(() -> {
            if (closed) {
                return;
            }
            closed = true;
            logger.info("Closing RedisWAL");

            if (partitionConsumerExecutor != null) {
                partitionConsumerExecutor.shutdown();
                try {
                    if (!partitionConsumerExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                        partitionConsumerExecutor.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    partitionConsumerExecutor.shutdownNow();
                    Thread.currentThread().interrupt();
                }
                logger.info("RedisWAL partition consumer executor shut down");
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
                    logger.info("RedisWAL connection pool closed");
                } catch (Exception e) {
                    logger.error("Failed to close connection pool", e);
                }
            }

            connection.close();
            logger.info("RedisWAL closed");
        }, getExecutor());
    }

    private Executor getExecutor() {
        Executor executor = config.getExecutor();
        if (executor == null) {
            return Runnable::run;
        }
        return executor;
    }
}
