package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.model.Position;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class MemoryWALTest {
    @Test
    void testConstructor() {
        MemoryWAL wal = new MemoryWAL(1024 * 1024);
        assertNotNull(wal);
    }

    @Test
    void testAppend() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024);
        byte[] data = "test".getBytes();
        Position pos = wal.append(data).get();
        assertNotNull(pos);
        assertTrue(pos.getSequence() >= 0);
    }

    @Test
    void testRead() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024);
        byte[] data1 = "test1".getBytes();
        byte[] data2 = "test2".getBytes();

        Position pos1 = wal.append(data1).get();
        Position pos2 = wal.append(data2).get();

        List<Record> records = wal.read(pos1, 10).get();
        assertEquals(2, records.size());
        assertArrayEquals(data1, records.get(0).getData());
        assertArrayEquals(data2, records.get(1).getData());
    }

    @Test
    void testHealth() throws Exception {
        MemoryWAL wal = new MemoryWAL(100);
        HealthStatus status = wal.health().get();
        assertTrue(status.isHealthy());
        assertEquals(0, status.getUsedSize());

        byte[] data = new byte[89];
        wal.append(data).get();
        status = wal.health().get();
        assertTrue(status.isHealthy());

        byte[] largeData = new byte[11];
        wal.append(largeData).get();
        status = wal.health().get();
        assertFalse(status.isHealthy());
    }

    @Test
    void testAppendWhenFullThrowsException() throws Exception {
        MemoryWAL wal = new MemoryWAL(100);

        byte[] data = new byte[89];
        wal.append(data).get();

        wal.append(new byte[10]).get();

        try {
            wal.append(new byte[2]).get();
            fail("Expected WALFullException");
        } catch (Exception e) {
            assertInstanceOf(WALFullException.class, e.getCause());
        }
    }

    @Test
    void testAckRemovesRecordsAndFreesMemory() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024);

        byte[] data1 = new byte[100];
        byte[] data2 = new byte[200];
        byte[] data3 = new byte[300];

        Position pos1 = wal.append(data1).get();
        Position pos2 = wal.append(data2).get();
        Position pos3 = wal.append(data3).get();

        assertEquals(600, wal.getUsedSize().get());

        wal.ack(pos2).get();

        assertEquals(300, wal.getUsedSize().get());

        List<Record> records = wal.read(pos1, 10).get();
        assertEquals(1, records.size());
    }

    @Test
    void testClosePreventsOperations() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024);
        wal.close().get();

        try {
            wal.append(new byte[10]).get();
            fail("Expected IllegalStateException");
        } catch (Exception e) {
            assertInstanceOf(IllegalStateException.class, e.getCause());
        }
    }

    @Test
    void testSaveAndLoadState() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024);
        byte[] state = "checkpoint".getBytes();

        wal.saveState("key1", state).get();
        byte[] loaded = wal.loadState("key1").get();

        assertArrayEquals(state, loaded);
    }

    @Test
    void testConcurrentAppendAndAck() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024 * 1024);
        int threadCount = 10;
        int appendsPerThread = 100;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        List<CompletableFuture<?>> futures = new ArrayList<>();

        for (int i = 0; i < threadCount; i++) {
            final int threadId = i;
            for (int j = 0; j < appendsPerThread; j++) {
                final int appendId = j;
                futures.add(CompletableFuture.runAsync(() -> {
                    try {
                        byte[] data = ("thread-" + threadId + "-data-" + appendId).getBytes();
                        wal.append(data).get();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }, executor));
            }
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

        long usedSize = wal.getUsedSize().get();
        assertTrue(usedSize > 0 && usedSize <= 1024 * 1024);

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void testConcurrentAck() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024);

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            byte[] data = ("test-" + i).getBytes();
            positions.add(wal.append(data).get());
        }

        CountDownLatch latch = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(10);

        for (Position pos : positions) {
            executor.submit(() -> {
                try {
                    latch.await();
                    wal.ack(pos).get();
                } catch (Exception e) {
                    fail("Concurrent ack should not throw: " + e.getMessage());
                }
            });
        }

        latch.countDown();
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        HealthStatus status = wal.health().get();
        assertTrue(status.isHealthy());
    }
}
