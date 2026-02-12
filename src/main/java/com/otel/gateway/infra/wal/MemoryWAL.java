package com.otel.gateway.infra.wal;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 内存实现的WAL（Write-Ahead Log）
 * COLA: Infrastructure层实现
 *
 * <p>基于内存的WAL实现，使用ConcurrentHashMap存储数据。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class MemoryWAL implements IWAL {
    private final long maxMemoryBytes;
    private final AtomicLong sequenceGenerator = new AtomicLong(0);
    private final ConcurrentHashMap<Long, byte[]> buffer = new ConcurrentHashMap<>();
    private final AtomicLong usedMemory = new AtomicLong(0);
    private final ConcurrentHashMap<String, byte[]> stateStore = new ConcurrentHashMap<>();
    private volatile boolean closed = false;

    public MemoryWAL(long maxMemoryBytes) {
        this.maxMemoryBytes = maxMemoryBytes;
    }

    @Override
    public CompletableFuture<Position> append(byte[] data) {
        return CompletableFuture.supplyAsync(() -> {
            if (closed) {
                throw new IllegalStateException("WAL is closed");
            }
            if (usedMemory.get() + data.length > maxMemoryBytes) {
                throw new WALFullException("WAL is full: " + usedMemory.get() + "/" + maxMemoryBytes);
            }

            long seq = sequenceGenerator.incrementAndGet();
            buffer.put(seq, data);
            usedMemory.addAndGet(data.length);

            return new Position(seq, System.currentTimeMillis());
        });
    }

    @Override
    public CompletableFuture<List<Record>> read(Position position, int limit) {
        return CompletableFuture.supplyAsync(() -> {
            if (closed) {
                throw new IllegalStateException("WAL is closed");
            }
            List<Record> records = new ArrayList<>();
            long startSeq = position.getSequence();

            for (long i = startSeq; i < startSeq + limit && i <= sequenceGenerator.get(); i++) {
                byte[] data = buffer.get(i);
                if (data != null) {
                    records.add(new Record(new Position(i, 0), data));
                }
            }

            return records;
        });
    }

    @Override
    public CompletableFuture<Position> ack(Position position) {
        return CompletableFuture.supplyAsync(() -> {
            if (closed) {
                throw new IllegalStateException("WAL is closed");
            }
            long ackSeq = position.getSequence();
            long freed = 0;

            for (Long seq : buffer.keySet()) {
                if (seq <= ackSeq) {
                    byte[] data = buffer.remove(seq);
                    if (data != null) {
                        freed += data.length;
                    }
                }
            }

            usedMemory.addAndGet(-freed);
            return position;
        });
    }

    @Override
    public CompletableFuture<Void> saveState(String key, byte[] state) {
        return CompletableFuture.runAsync(() -> {
            if (closed) {
                throw new IllegalStateException("WAL is closed");
            }
            stateStore.put(key, state);
        });
    }

    @Override
    public CompletableFuture<byte[]> loadState(String key) {
        return CompletableFuture.supplyAsync(() -> {
            if (closed) {
                throw new IllegalStateException("WAL is closed");
            }
            return stateStore.get(key);
        });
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
            closed = true;
            buffer.clear();
            stateStore.clear();
            usedMemory.set(0);
        });
    }

    @Override
    public CompletableFuture<HealthStatus> health() {
        return CompletableFuture.supplyAsync(() -> {
            long used = usedMemory.get();
            boolean healthy = used < (maxMemoryBytes * 0.9);
            String message = healthy ? "OK" : "WAL is 90% full";

            return new HealthStatus(healthy, message, used, maxMemoryBytes);
        });
    }
}
