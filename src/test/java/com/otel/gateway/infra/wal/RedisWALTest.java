package com.otel.gateway.infra.wal;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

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
}
