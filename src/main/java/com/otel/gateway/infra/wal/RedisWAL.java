package com.otel.gateway.infra.wal;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.output.IntegerOutput;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.TimeUnit;

public class RedisWAL implements IWAL {
    
    private final String host;
    private final int port;
    private final String keyPrefix;
    private final long maxMemoryBytes;
    private final Executor executor;
    
    private final RedisClient client;
    private StatefulRedisConnection<String, byte[]> connection;
    private RedisAsyncCommands<String, byte[]> commands;
    private volatile boolean closed = false;
    private final AtomicLong trackedSize = new AtomicLong(0);
    
    private static final String WAL_KEY = "wal:data";
    private static final String STATE_PREFIX = "state:";
    private static final String SIZE_KEY = "wal:size";
    private static final double HEALTH_THRESHOLD = 0.9;
    
    /**
     * Creates RedisWAL with blocking connection.
     * @deprecated Use {@link #createAsync(String, int, String, long)} for non-blocking creation
     */
    @Deprecated
    public RedisWAL(String host, int port, String keyPrefix, long maxMemoryBytes) {
        this(host, port, keyPrefix, maxMemoryBytes, ForkJoinPool.commonPool());
    }
    
    /**
     * Creates RedisWAL with blocking connection.
     * @deprecated Use {@link #createAsync(String, int, String, long, Executor)} for non-blocking creation
     * @param host Redis server host
     * @param port Redis server port
     * @param keyPrefix prefix for Redis keys (null defaults to "otel:wal")
     * @param maxMemoryBytes maximum WAL size in bytes
     * @param executor executor for async operations
     * @throws IllegalArgumentException if maxMemoryBytes <= 0
     */
    @Deprecated
    public RedisWAL(String host, int port, String keyPrefix, long maxMemoryBytes, Executor executor) {
        this(createClient(host, port), host, port, keyPrefix, maxMemoryBytes, executor);
    }
    
    /**
     * Package-private constructor for testing with mock RedisClient.
     * 
     * @param client RedisClient (may be mocked for testing)
     * @param host Redis server host
     * @param port Redis server port
     * @param keyPrefix prefix for Redis keys (null defaults to "otel:wal")
     * @param maxMemoryBytes maximum WAL size in bytes
     * @param executor executor for async operations
     */
    RedisWAL(RedisClient client, String host, int port, String keyPrefix, long maxMemoryBytes, Executor executor) {
        if (maxMemoryBytes <= 0) {
            throw new IllegalArgumentException("maxMemoryBytes must be positive");
        }
        this.client = client;
        this.host = host;
        this.port = port;
        this.keyPrefix = keyPrefix != null ? keyPrefix : "otel:wal";
        this.maxMemoryBytes = maxMemoryBytes;
        this.executor = executor != null ? executor : ForkJoinPool.commonPool();
        
        connect();
    }
    
    /**
     * Create RedisWAL asynchronously.
     * @param host Redis server host
     * @param port Redis server port
     * @param keyPrefix prefix for Redis keys (null defaults to "otel:wal")
     * @param maxMemoryBytes maximum WAL size in bytes
     * @return CompletableFuture that completes when connection is established
     */
    public static CompletableFuture<RedisWAL> createAsync(String host, int port, String keyPrefix, long maxMemoryBytes) {
        return createAsync(host, port, keyPrefix, maxMemoryBytes, ForkJoinPool.commonPool());
    }
    
    /**
     * Package-private async factory for testing with mocked RedisClient.
     * @param client RedisClient (may be mocked for testing)
     * @param host Redis server host
     * @param port Redis server port
     * @param keyPrefix prefix for Redis keys (null defaults to "otel:wal")
     * @param maxMemoryBytes maximum WAL size in bytes
     * @param executor executor for async operations
     * @return CompletableFuture that completes when connection is established
     */
    static CompletableFuture<RedisWAL> createAsync(RedisClient client, String host, int port, String keyPrefix, long maxMemoryBytes, Executor executor) {
        return CompletableFuture.supplyAsync(() -> {
            RedisWAL wal = new RedisWAL(client, host, port, keyPrefix, maxMemoryBytes, executor);
            return wal;
        });
    }
    
    /**
     * Create RedisWAL asynchronously.
     * @param host Redis server host
     * @param port Redis server port
     * @param keyPrefix prefix for Redis keys (null defaults to "otel:wal")
     * @param maxMemoryBytes maximum WAL size in bytes
     * @param executor executor for async operations
     * @return CompletableFuture that completes when connection is established
     */
    public static CompletableFuture<RedisWAL> createAsync(String host, int port, String keyPrefix, long maxMemoryBytes, Executor executor) {
        RedisClient client = createClient(host, port);
        return createAsync(client, host, port, keyPrefix, maxMemoryBytes, executor);
    }
    
    private static RedisClient createClient(String host, int port) {
        RedisURI uri = RedisURI.create("redis://" + host + ":" + port);
        return RedisClient.create(uri);
    }
    
    private void connect() {
        connection = client.connect(new StringByteArrayCodec());
        commands = connection.async();
    }
    
    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("RedisWAL is closed");
        }
    }
    
    private String getWalKey() {
        return keyPrefix + ":" + WAL_KEY;
    }
    
    private String getStateKey(String key) {
        return keyPrefix + ":" + STATE_PREFIX + key;
    }
    
    @Override
    public CompletableFuture<Position> append(byte[] data) {
        ensureOpen();
        
        if (data == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("data cannot be null"));
        }

        return getUsedSize().thenComposeAsync(usedSize -> {
            if (usedSize + data.length > maxMemoryBytes) {
                return CompletableFuture.failedFuture(
                    new WALFullException("WAL is full: " + usedSize + "/" + maxMemoryBytes));
            }

            return commands.rpush(getWalKey(), data)
                .thenApply(seq -> {
                    trackedSize.addAndGet(data.length);
                    long timestamp = System.currentTimeMillis();
                    return new Position(seq, timestamp);
                })
            .toCompletableFuture();
        }, executor);
    }
    
    @Override
    public CompletableFuture<List<Record>> read(Position position, int limit) {
        ensureOpen();
        
        if (position == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("position cannot be null"));
        }
        
        long startSeq = position.getSequence();
        
        return commands.lrange(getWalKey(), startSeq, startSeq + limit - 1)
            .thenApply(dataList -> {
                List<Record> records = new java.util.ArrayList<>();
                for (int i = 0; i < dataList.size(); i++) {
                    long seq = startSeq + i;
                    records.add(new Record(new Position(seq, position.getTimestamp()), dataList.get(i)));
                }
                return records;
            })
        .toCompletableFuture();
    }
    
    @Override
    public CompletableFuture<Position> ack(Position position) {
        ensureOpen();
        
        if (position == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("position cannot be null"));
        }
        
        final long ackSeq = position.getSequence();
        
        return commands.lrange(getWalKey(), 0, ackSeq)
            .thenCompose(recordsToRemove -> {
                final long totalSize;
                long sizeSum = 0;
                for (byte[] record : recordsToRemove) {
                    sizeSum += record.length;
                }
                totalSize = sizeSum;
                
                return commands.ltrim(getWalKey(), ackSeq + 1, -1)
                    .thenApply(result -> {
                        trackedSize.addAndGet(-totalSize);
                        return position;
                    });
            })
        .toCompletableFuture();
    }
    
    @Override
    public CompletableFuture<Void> saveState(String key, byte[] state) {
        ensureOpen();
        
        if (key == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("key cannot be null"));
        }
        
        String stateKey = getStateKey(key);
        if (state == null) {
            return commands.del(stateKey).thenApply(nil -> (Void) null).toCompletableFuture();
        }
        
        return commands.set(stateKey, state).thenApply(nil -> (Void) null).toCompletableFuture();
    }
    
    @Override
    public CompletableFuture<byte[]> loadState(String key) {
        ensureOpen();
        
        if (key == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("key cannot be null"));
        }
        
        return commands.get(getStateKey(key))
            .thenApply(data -> data != null ? data : null)
        .toCompletableFuture();
    }
    
    /**
     * Gets the current WAL size in bytes.
     * 
     * <p>Note: Uses local tracking instead of Redis STRLEN because:
     * <ul>
     *   <li>STRLEN returns element count, not byte count</li>
     *   <li>Calculating total bytes requires fetching all elements (expensive)</li>
     *   <li>Local AtomicLong tracking is more accurate and efficient</li>
     * </ul>
     * 
     * @return used size in bytes
     */
    @Override
    public CompletableFuture<Long> getUsedSize() {
        ensureOpen();
        
        return CompletableFuture.completedFuture(trackedSize.get());
    }
    
    @Override
    public CompletableFuture<Long> getMaxSize() {
        ensureOpen();
        return CompletableFuture.completedFuture(maxMemoryBytes);
    }
    
    @Override
    public CompletableFuture<Void> close() {
        return CompletableFuture.runAsync(() -> {
            closed = true;
            if (connection != null) {
                connection.close();
            }
            if (client != null) {
                client.shutdown();
            }
        }, executor);
    }
    
    @Override
    public CompletableFuture<HealthStatus> health() {
        ensureOpen();
        
        return commands.ping()
            .thenCompose(pingResult -> {
                if (!"PONG".equals(pingResult)) {
                    return CompletableFuture.completedFuture(
                        new HealthStatus(false, "Redis ping failed", 0, maxMemoryBytes));
                }
                
                return getUsedSize().thenApply(used -> {
                    boolean healthy = used < (maxMemoryBytes * HEALTH_THRESHOLD);
                    String message = healthy ? "OK" : "WAL is 90% full";
                    return new HealthStatus(healthy, message, used, maxMemoryBytes);
                });
            })
            .exceptionally(ex -> new HealthStatus(false, "Redis error: " + ex.getMessage(), 0, maxMemoryBytes))
        .toCompletableFuture();
    }
    
    private static class StringByteArrayCodec implements RedisCodec<String, byte[]> {
        private final StringCodec stringCodec = StringCodec.UTF8;
        private final ByteArrayCodec byteArrayCodec = new ByteArrayCodec();
        
        @Override
        public String decodeKey(ByteBuffer bytes) {
            return stringCodec.decodeKey(bytes);
        }
        
        @Override
        public byte[] decodeValue(ByteBuffer bytes) {
            return byteArrayCodec.decodeValue(bytes);
        }
        
        @Override
        public ByteBuffer encodeKey(String key) {
            return stringCodec.encodeKey(key);
        }
        
        @Override
        public ByteBuffer encodeValue(byte[] value) {
            return byteArrayCodec.encodeValue(value);
        }
    }
}
