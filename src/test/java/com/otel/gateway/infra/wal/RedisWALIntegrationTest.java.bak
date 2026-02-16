package com.otel.gateway.infra.wal;

import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class RedisWALIntegrationTest {
    
    @Container
    private static final GenericContainer<?> redis = new GenericContainer<>(
            DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    private static String host;
    private static int port;
    private RedisWAL wal;

    @BeforeAll
    static void setupConnection() {
        host = redis.getHost();
        port = redis.getFirstMappedPort();
    }

    @BeforeEach
    void createWAL() {
        wal = new RedisWAL(host, port, "test:wal", 1024 * 1024);
    }

    @AfterEach
    void closeWAL() throws Exception {
        wal.close().get();
    }

    @Test
    void testConstructorAndClose() throws Exception {
        RedisWAL testWal = new RedisWAL(host, port, "test:wal:close", 1024);
        assertNotNull(testWal);
        testWal.close().get();
    }

    @Test
    void testConstructorWithInvalidMaxMemory() {
        assertThrows(IllegalArgumentException.class, () -> {
            new RedisWAL(host, port, "test", 0);
        });
        assertThrows(IllegalArgumentException.class, () -> {
            new RedisWAL(host, port, "test", -100);
        });
    }

    @Test
    void testAppend() throws Exception {
        byte[] data = "test data".getBytes();
        Position pos = wal.append(data).get();
        
        assertNotNull(pos);
        assertTrue(pos.getSequence() >= 0);
        assertTrue(pos.getTimestamp() > 0);
    }

    @Test
    void testAppendNullData() throws Exception {
        try {
            wal.append(null).get();
            fail("Expected IllegalArgumentException");
        } catch (ExecutionException e) {
            assertInstanceOf(IllegalArgumentException.class, e.getCause());
        }
    }

    @Test
    void testRead() throws Exception {
        byte[] data1 = "test1".getBytes();
        byte[] data2 = "test2".getBytes();

        CompletableFuture<Position> future1 = wal.append(data1);
        CompletableFuture<Position> future2 = wal.append(data2);
        
        CompletableFuture.allOf(future1, future2).get();
        
        Position pos1 = future1.get();
        Position pos2 = future2.get();

        List<Record> records = wal.read(pos1, 10).get();
        assertEquals(2, records.size());
        assertArrayEquals(data1, records.get(0).getData());
        assertArrayEquals(data2, records.get(1).getData());
    }

    @Test
    void testReadWithLimit() throws Exception {
        for (int i = 0; i < 10; i++) {
            wal.append(("data" + i).getBytes()).get();
        }

        Position start = new Position(1, 0);
        List<Record> records = wal.read(start, 5).get();
        assertEquals(5, records.size());
    }

    @Test
    void testAck() throws Exception {
        byte[] data1 = new byte[100];
        byte[] data2 = new byte[200];
        byte[] data3 = new byte[300];

        CompletableFuture<Position> future1 = wal.append(data1);
        CompletableFuture<Position> future2 = wal.append(data2);
        CompletableFuture<Position> future3 = wal.append(data3);
        
        CompletableFuture.allOf(future1, future2, future3).get();
        
        Position pos1 = future1.get();
        Position pos2 = future2.get();
        Position pos3 = future3.get();

        long usedBefore = wal.getUsedSize().get();
        assertTrue(usedBefore >= 600);

        wal.ack(pos2).get();
        
        List<Record> records = wal.read(new Position(3, 0), 10).get();
        assertEquals(1, records.size());
    }

    @Test
    void testHealth() throws Exception {
        HealthStatus status = wal.health().get();
        assertTrue(status.isHealthy());
        assertEquals("OK", status.getMessage());
        assertEquals(0, status.getUsedSize());
        assertEquals(1024 * 1024, status.getMaxSize());

        byte[] data = new byte[900 * 1024];
        wal.append(data).get();

        status = wal.health().get();
        assertTrue(status.isHealthy());

        byte[] moreData = new byte[50 * 1024];
        wal.append(moreData).get();

        status = wal.health().get();
        assertFalse(status.isHealthy());
        assertTrue(status.getMessage().contains("90%"));
    }

    @Test
    void testAppendWhenFullThrowsException() throws Exception {
        RedisWAL smallWal = new RedisWAL(host, port, "test:wal:full", 100);
        
        try {
            byte[] data = new byte[90];
            smallWal.append(data).get();

            smallWal.append(new byte[9]).get();

            try {
                smallWal.append(new byte[2]).get();
                fail("Expected WALFullException");
            } catch (ExecutionException e) {
                assertInstanceOf(WALFullException.class, e.getCause());
            }
        } finally {
            smallWal.close().get();
        }
    }

    @Test
    void testSaveAndLoadState() throws Exception {
        byte[] state = "checkpoint".getBytes();

        wal.saveState("key1", state).get();
        byte[] loaded = wal.loadState("key1").get();

        assertArrayEquals(state, loaded);
    }

    @Test
    void testLoadNonExistentState() throws Exception {
        byte[] loaded = wal.loadState("nonexistent").get();
        assertNull(loaded);
    }

    @Test
    void testSaveNullState() throws Exception {
        wal.saveState("key1", "test".getBytes()).get();
        
        wal.saveState("key1", null).get();
        
        byte[] loaded = wal.loadState("key1").get();
        assertNull(loaded);
    }

    @Test
    void testGetUsedSize() throws Exception {
        assertEquals(0, wal.getUsedSize().get());

        byte[] data = new byte[100];
        wal.append(data).get();
        
        long usedSize = wal.getUsedSize().get();
        assertTrue(usedSize > 0);
    }

    @Test
    void testGetMaxSize() throws Exception {
        assertEquals(1024 * 1024, wal.getMaxSize().get());
    }

    @Test
    void testClosePreventsOperations() throws Exception {
        wal.close().get();

        try {
            wal.append(new byte[10]).get();
            fail("Expected IllegalStateException");
        } catch (ExecutionException e) {
            assertInstanceOf(IllegalStateException.class, e.getCause());
        }

        try {
            wal.read(new Position(1, 0), 10).get();
            fail("Expected IllegalStateException");
        } catch (ExecutionException e) {
            assertInstanceOf(IllegalStateException.class, e.getCause());
        }
    }

    @Test
    void testMultipleOperations() throws Exception {
        java.util.List<CompletableFuture<Position>> futures = new java.util.ArrayList<>();
        
        for (int i = 0; i < 100; i++) {
            byte[] data = ("data" + i).getBytes();
            futures.add(wal.append(data));
        }
        
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

        Position start = new Position(1, 0);
        List<Record> records = wal.read(start, 50).get();
        assertEquals(50, records.size());

        wal.ack(new Position(50, 0)).get();
        
        records = wal.read(new Position(51, 0), 50).get();
        assertEquals(50, records.size());
    }

    @Test
    void testConcurrentAppend() throws Exception {
        int threadCount = 10;
        int appendsPerThread = 10;
        
        java.util.List<CompletableFuture<Position>> futures = new java.util.ArrayList<>();
        
        for (int i = 0; i < threadCount * appendsPerThread; i++) {
            final byte[] data = ("concurrent-data-" + i).getBytes();
            futures.add(wal.append(data));
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

        long usedSize = wal.getUsedSize().get();
        assertTrue(usedSize > 0);
    }
}
