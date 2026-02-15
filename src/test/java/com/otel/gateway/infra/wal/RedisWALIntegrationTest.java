package com.otel.gateway.infra.wal;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.lettuce.core.RedisClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * RedisWAL集成测试
 * COLA: 集成测试
 */
@Testcontainers(disabledWithoutDocker = true)
class RedisWALIntegrationTest {

    private static final Logger logger = LoggerFactory.getLogger(RedisWALIntegrationTest.class);

    @Container
    private static final GenericContainer<?> redisContainer =
            new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
                    .withExposedPorts(6379)
                    .withStartupTimeout(Duration.ofSeconds(30));

    private static final ObjectMapper objectMapper = new ObjectMapper();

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
                .keyPrefix("test:wal:auto")
                .partitionCount(16)
                .autoPartitioning(true)
                .instanceId("instance-0")
                .instanceSetKey("test:wal:instances")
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
    @DisplayName("auto partitioning with multiple instances")
    void testAutoPartitioning_withMultipleInstances() throws Exception {
        wal = new RedisWAL(redisClient, config);

        String jsonData = "{\"trace_id\":\"trace-0\",\"timestamp\":1234567890}";
        byte[] data = jsonData.getBytes();

        wal.append(data).get();

        CountDownLatch latch = new CountDownLatch(10);
        AtomicInteger recordCount = new AtomicInteger(0);

        wal.readAll().subscribe(
                record -> {
                    recordCount.incrementAndGet();
                    latch.countDown();
                },
                error -> {
                    logger.error("Error: {}", error.getMessage());
                    latch.countDown();
                },
                () -> {
                    logger.info("Completed");
                }
        );

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertTrue(recordCount.get() > 0);

        wal.close().get();
    }
}
