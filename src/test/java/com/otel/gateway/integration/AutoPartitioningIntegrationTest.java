package com.otel.gateway.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.domain.model.Position;
import com.otel.gateway.infra.wal.Record;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class, properties = {
    "gateway.wal.type=redis",
    "gateway.wal.auto-partitioning=true",
    "gateway.wal.redis-host=localhost",
    "gateway.wal.redis-port=6379",
    "gateway.wal.partition-count=16",
    "gateway.wal.instance-id=instance-0"
})
@Testcontainers(disabledWithoutDocker = true)
class AutoPartitioningIntegrationTest {

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(
        DockerImageName.parse("redis:7-alpine"))
        .withExposedPorts(6379)
        .withStartupTimeout(Duration.ofSeconds(30));

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("gateway.wal.redis-host", redis::getHost);
        registry.add("gateway.wal.redis-port", redis::getFirstMappedPort);
    }

    @Autowired
    private ApplicationContext context;

    @Test
    @DisplayName("auto partitioning with multiple instances")
    void testAutoPartitioning_withMultipleInstances() throws Exception {
        IWAL wal = context.getBean(IWAL.class);
        RedisInstanceRegistry registry = context.getBean(RedisInstanceRegistry.class);
        PartitionManager manager = context.getBean(PartitionManager.class);

        registry.register("instance-1");

        List<Integer> myPartitions = manager.getMyPartitions();
        assertEquals(8, myPartitions.size(), "Should get 8 partitions (16/2)");

        ObjectMapper objectMapper = new ObjectMapper();
        Map<String, Object> testData = new HashMap<>();
        testData.put("trace_id", "test-trace-123");
        testData.put("timestamp", System.currentTimeMillis());

        byte[] data = objectMapper.writeValueAsBytes(testData);
        Position pos = wal.append(data).get();
        assertNotNull(pos, "Position should not be null");
        assertTrue(pos.getPartitionId() >= 0 && pos.getPartitionId() < 16,
            "Partition ID should be valid");

        Flux<Record> flux = wal.readAll().take(1);

        StepVerifier.create(flux)
            .expectNextCount(1)
            .verifyComplete();

        registry.register("instance-2");
        registry.register("instance-3");

        await().atMost(10, TimeUnit.SECONDS)
            .untilAsserted(() -> {
                List<Integer> myPartitionsAfter = manager.getMyPartitions();
                assertEquals(4, myPartitionsAfter.size(),
                    "Should get 4 partitions (16/4) after scaling");
            });

        Set<String> allInstances = registry.getAllInstances();
        assertTrue(allInstances.contains("instance-0"),
            "instance-0 should be registered");
        assertTrue(allInstances.contains("instance-1"),
            "instance-1 should be registered");
        assertTrue(allInstances.contains("instance-2"),
            "instance-2 should be registered");
        assertTrue(allInstances.contains("instance-3"),
            "instance-3 should be registered");
        assertEquals(4, allInstances.size(), "Should have 4 total instances");
    }
}
