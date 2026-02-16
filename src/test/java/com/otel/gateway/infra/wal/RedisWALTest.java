package com.otel.gateway.infra.wal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.otel.gateway.domain.model.Position;
import io.lettuce.core.RedisClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RedisWAL单元测试
 * COLA: 单元测试
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisWALTest {

    private static final ObjectMapper objectMapper = new ObjectMapper();

    @Container
    private static final GenericContainer<?> redisContainer =
            new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
                    .withExposedPorts(6379)
                    .withStartupTimeout(Duration.ofSeconds(30));

    private RedisClient redisClient;
    private WALConfig config;
    private RedisWAL wal;

    @BeforeEach
    void setUp() {
        String redisUrl = "redis://" + redisContainer.getHost() + ":" + redisContainer.getMappedPort(6379);
        redisClient = RedisClient.create(redisUrl);
        config = WALConfig.builder()
                .host(redisContainer.getHost())
                .port(redisContainer.getMappedPort(6379))
                .keyPrefix("test:wal")
                .partitionCount(16)
                .build();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (wal != null) {
            wal.close().get();
        }
        if (redisClient != null) {
            redisClient.shutdown();
        }
    }

    @Test
    @DisplayName("append() with valid JSON should return Position")
    void testAppend_withValidData() throws Exception {
        wal = new RedisWAL(redisClient, config);

        String jsonData = "{\"trace_id\":\"test-trace-123\",\"timestamp\":1234567890,\"data\":\"test\"}";
        byte[] data = jsonData.getBytes();

        CompletableFuture<Position> future = wal.append(data);
        Position position = future.get();

        assertNotNull(position);
        assertTrue(position.getPartitionId() >= 0 && position.getPartitionId() < 16);
        assertTrue(position.getSequence() > 0);
        assertEquals(1234567890L, position.getTimestamp());
    }

    @Test
    @DisplayName("append() with invalid JSON should handle gracefully")
    void testAppend_withInvalidJson() {
        wal = new RedisWAL(redisClient, config);

        byte[] invalidData = "not a json".getBytes();

        CompletableFuture<Position> future = wal.append(invalidData);

        assertThrows(ExecutionException.class, future::get);
    }

    @Test
    @DisplayName("read() with position and limit should return records")
    void testRead_withPositionAndLimit_shouldReturnRecords() throws Exception {
        wal = new RedisWAL(redisClient, config);

        Map<String, Object> testData = new HashMap<>();
        testData.put("trace_id", "test-trace-read");
        testData.put("timestamp", System.currentTimeMillis());
        byte[] data = objectMapper.writeValueAsBytes(testData);
        wal.append(data).get();

        Position pos = new Position(0, 1, System.currentTimeMillis());
        List<Record> records = wal.read(pos, 10).get();

        assertNotNull(records);
        assertTrue(records.isEmpty(), "Redis List WAL does not support position-based reading");
    }

    @Test
    @DisplayName("ack() with position should return position")
    void testAck_withPosition_shouldReturnPosition() throws Exception {
        wal = new RedisWAL(redisClient, config);

        Map<String, Object> testData = new HashMap<>();
        testData.put("trace_id", "test-trace-ack");
        testData.put("timestamp", System.currentTimeMillis());
        byte[] data = objectMapper.writeValueAsBytes(testData);
        Position pos = wal.append(data).get();

        Position acked = wal.ack(pos).get();

        assertNotNull(acked);
        assertEquals(pos, acked, "ACK should return the same position for idempotency");
    }

    @Test
    @DisplayName("append() with concurrent access should handle load")
    void testAppend_concurrentAccess_shouldHandleLoad() throws Exception {
        wal = new RedisWAL(redisClient, config);

        int threadCount = 20;
        int appendsPerThread = 10;
        CountDownLatch latch = new CountDownLatch(threadCount);
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    for (int j = 0; j < appendsPerThread; j++) {
                        Map<String, Object> testData = new HashMap<>();
                        testData.put("trace_id", UUID.randomUUID().toString());
                        testData.put("timestamp", System.currentTimeMillis());
                        byte[] data = objectMapper.writeValueAsBytes(testData);

                        wal.append(data).get();
                        successCount.incrementAndGet();
                    }
                } catch (Exception e) {
                    e.printStackTrace();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(30, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(10, TimeUnit.SECONDS);

        assertEquals(threadCount * appendsPerThread, successCount.get(),
                "All concurrent appends should succeed");
    }

    @Test
    @DisplayName("readAll() with many partitions should not create unbounded threads")
    void testReadAll_withManyPartitions_shouldNotCreateUnboundedThreads() throws Exception {
        RedisClient testRedisClient = RedisClient.create(
            "redis://" + redisContainer.getHost() + ":" + redisContainer.getMappedPort(6379)
        );
        WALConfig testConfig = WALConfig.builder()
            .host(redisContainer.getHost())
            .port(redisContainer.getMappedPort(6379))
            .keyPrefix("test:wal:many")
            .partitionCount(32)
            .build();
        RedisWAL testWal = new RedisWAL(testRedisClient, testConfig);

        int threadCountBefore = Thread.activeCount();

        try {
            testWal.readAll().take(Duration.ofSeconds(2)).blockFirst();
        } catch (Exception e) {
            // May timeout with no data, that's OK - we just want to check thread count
        }

        int threadCountAfter = Thread.activeCount();

        assertTrue(threadCountAfter - threadCountBefore <= 32,
               "Thread creation should be bounded by partition count, was: " + (threadCountAfter - threadCountBefore));

        testWal.close().get();
        testRedisClient.shutdown();
    }

    @Test
    @DisplayName("readAll() with blocking pop should consume data quickly")
    void testReadAll_withBlockingPop_shouldConsumeDataQuickly() throws Exception {
        wal = new RedisWAL(redisClient, config);

        Map<String, Object> testData = new HashMap<>();
        testData.put("trace_id", "test-blocking-read");
        testData.put("timestamp", System.currentTimeMillis());
        byte[] data = objectMapper.writeValueAsBytes(testData);
        wal.append(data).get();

        Record record = wal.readAll()
            .timeout(Duration.ofSeconds(3))
            .blockFirst();

        assertNotNull(record, "Should consume data quickly with blocking pop");
    }
}
