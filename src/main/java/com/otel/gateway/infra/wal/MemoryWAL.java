package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.model.Position;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * 内存实现的WAL（Write-Ahead Log）.
 *
 * <p>COLA: Infrastructure层实现。基于内存的WAL实现，使用ConcurrentHashMap存储数据。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class MemoryWAL implements IWAL {
    /** Health threshold. */
    private static final double HEALTH_THRESHOLD = 0.9;

    /** Max memory in bytes. */
    private final long maxMemoryBytes;
    /** Executor. */
    private final Executor executor;
    /** Sequence generator. */
    private final AtomicLong sequenceGenerator = new AtomicLong(0);
    /** Buffer. */
    private final ConcurrentHashMap<Long, byte[]> buffer = new ConcurrentHashMap<>();
    /** Timestamps. */
    private final ConcurrentHashMap<Long, Long> timestamps = new ConcurrentHashMap<>();
    /** Used memory. */
    private final AtomicLong usedMemory = new AtomicLong(0);
    /** State store. */
    private final ConcurrentHashMap<String, byte[]> stateStore = new ConcurrentHashMap<>();
    /** Closed flag. */
    private volatile boolean closed = false;

    /**
     * Constructor.
     *
     * @param maxBytes max memory in bytes
     */
    public MemoryWAL(final long maxBytes) {
        this(maxBytes, ForkJoinPool.commonPool());
    }

    /**
     * Constructor.
     *
     * @param maxBytes max memory in bytes
     * @param exec executor
     */
    public MemoryWAL(final long maxBytes, final Executor exec) {
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxMemoryBytes must be positive");
        }
        this.maxMemoryBytes = maxBytes;
        this.executor = exec != null ? exec : ForkJoinPool.commonPool();
    }

    @Override
    public CompletableFuture<Position> append(final byte[] data) {
        return CompletableFuture.supplyAsync(() -> {
            ensureOpen();

            if (data == null) {
                throw new IllegalArgumentException("data cannot be null");
            }

            long current;
            long newValue;
            do {
                current = usedMemory.get();
                newValue = current + data.length;
                if (newValue > maxMemoryBytes) {
                    throw new WALFullException(
                        "WAL is full: " + current + "/" + maxMemoryBytes);
                }
            } while (!usedMemory.compareAndSet(current, newValue));

            long seq = sequenceGenerator.incrementAndGet();
            buffer.put(seq, data);
            long timestamp = System.currentTimeMillis();
            timestamps.put(seq, timestamp);

            return new Position(seq, timestamp);
        }, executor);
    }

    @Override
    public CompletableFuture<List<Record>> read(
            final Position position,
            final int limit) {
        return CompletableFuture.supplyAsync(() -> {
            ensureOpen();

            List<Record> records = new ArrayList<>();
            long startSeq = position.getSequence();

            for (long i = startSeq; i < startSeq + limit
                    && i <= sequenceGenerator.get(); i++) {
                byte[] data = buffer.get(i);
                if (data != null) {
                    Long storedTimestamp = timestamps.get(i);
                    records.add(new Record(
                        new Position(i, storedTimestamp != null
                            ? storedTimestamp : 0), data));
                }
            }

            return records;
        }, executor);
    }

    @Override
    public CompletableFuture<Position> ack(final Position position) {
        return CompletableFuture.supplyAsync(() -> {
            ensureOpen();

            long ackSeq = position.getSequence();

            List<Long> sequencesToRemove = buffer.entrySet().stream()
                .filter(entry -> entry.getKey() <= ackSeq)
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());

            sequencesToRemove.forEach(seq -> {
                byte[] data = buffer.remove(seq);
                if (data != null) {
                    usedMemory.addAndGet(-data.length);
                }
            });

            return position;
        }, executor);
    }

    @Override
    public CompletableFuture<Void> saveState(
            final String key,
            final byte[] state) {
        return CompletableFuture.runAsync(() -> {
            ensureOpen();
            stateStore.put(key, state);
        }, executor);
    }

    @Override
    public CompletableFuture<byte[]> loadState(final String key) {
        return CompletableFuture.supplyAsync(() -> {
            ensureOpen();
            return stateStore.get(key);
        }, executor);
    }

    @Override
    public CompletableFuture<Long> getUsedSize() {
        return CompletableFuture.completedFuture(usedMemory.get());
    }

    @Override
    public CompletableFuture<Long> getMaxSize() {
        return CompletableFuture.completedFuture(maxMemoryBytes);
    }

    @Override
    public CompletableFuture<Void> close() {
        return CompletableFuture.runAsync(() -> {
            ensureOpen();
            closed = true;
            buffer.clear();
            timestamps.clear();
            stateStore.clear();
            usedMemory.set(0);
        }, executor);
    }

    @Override
    public CompletableFuture<HealthStatus> health() {
        return CompletableFuture.supplyAsync(() -> {
            long used = usedMemory.get();
            boolean healthy = used < (maxMemoryBytes * HEALTH_THRESHOLD);
            String message = healthy ? "OK" : "WAL is 90% full";

            return new HealthStatus(healthy, message, used, maxMemoryBytes);
        }, executor);
    }

    @Override
    public Flux<Record> readAll() {
        ensureOpen();
        return Flux.create(sink -> {
            long maxSeq = sequenceGenerator.get();
            for (long seq = 1; seq <= maxSeq; seq++) {
                byte[] data = buffer.get(seq);
                if (data != null) {
                    Long storedTimestamp = timestamps.get(seq);
                    Position pos = new Position(seq, storedTimestamp != null
                        ? storedTimestamp : 0);
                    sink.next(new Record(pos, data));
                }
            }
            sink.complete();
        });
    }

    /**
     * Ensure WAL is open.
     */
    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("WAL is closed");
        }
    }
}
