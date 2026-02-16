package com.otel.gateway.app.partition;

import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.StringCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class PartitionManagerTest {

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(
        DockerImageName.parse("redis:7-alpine"))
        .withExposedPorts(6379);

    private RedisClient redisClient;
    private RedisInstanceRegistry registry;
    private PartitionManager manager;

    @BeforeEach
    void setUp() {
        RedisURI uri = RedisURI.create(
            redis.getHost(),
            redis.getFirstMappedPort()
        );
        redisClient = RedisClient.create(uri);
        registry = new RedisInstanceRegistry(redisClient, "wal:instances");
    }

    @AfterEach
    void tearDown() {
        try (StatefulRedisConnection<String, String> conn =
             redisClient.connect(StringCodec.UTF8)) {
            conn.sync().del("wal:instances");
            for (int i = 0; i <= 15; i++) {
                conn.sync().del("wal:instance:instance-" + i + ":heartbeat");
            }
        }
        if (manager != null) {
            manager.close();
        }
        registry.close();
        redisClient.shutdown();
    }

    @Test
    void testGetMyPartitions_singleInstance() {
        registry.register("instance-1");
        manager = new PartitionManager(registry, "instance-1", 16);
        
        List<Integer> partitions = manager.getMyPartitions();
        
        assertEquals(16, partitions.size(), "Should get all 16 partitions when single instance");
        assertTrue(partitions.contains(0), "Should contain partition 0");
        assertTrue(partitions.contains(15), "Should contain partition 15");
    }

    @Test
    void testGetMyPartitions_multipleInstances() {
        registry.register("instance-0");
        registry.register("instance-1");
        registry.register("instance-2");
        registry.register("instance-3");
        manager = new PartitionManager(registry, "instance-1", 16);
        
        List<Integer> partitions = manager.getMyPartitions();
        
        assertEquals(4, partitions.size(), "Should get 4 partitions with 4 instances");
        assertTrue(partitions.contains(1), "Should contain partition 1");
        assertTrue(partitions.contains(5), "Should contain partition 5");
        assertTrue(partitions.contains(9), "Should contain partition 9");
        assertTrue(partitions.contains(13), "Should contain partition 13");
    }

    @Test
    void testGetMyPartitions_dynamicScaling() {
        registry.register("instance-0");
        registry.register("instance-1");
        manager = new PartitionManager(registry, "instance-1", 16);
        
        List<Integer> initialPartitions = manager.getMyPartitions();
        assertEquals(8, initialPartitions.size(), "Should get 8 partitions with 2 instances initially");
        
        registry.register("instance-2");
        registry.register("instance-3");
        
        List<Integer> scaledPartitions = manager.getMyPartitions();
        assertEquals(4, scaledPartitions.size(), "Should get 4 partitions after scaling to 4 instances");
    }

    @Test
    void testGetMyPartitions_concurrentAccess_shouldBeThreadSafe() throws Exception {
        // Arrange
        RedisClient redisClient = RedisClient.create(
            "redis://" + redis.getHost() + ":" + redis.getFirstMappedPort()
        );
        RedisInstanceRegistry registry = new RedisInstanceRegistry(redisClient, "wal:instances");
        PartitionManager manager = new PartitionManager(registry, "instance-1", 16);

        // Register multiple instances
        registry.register("instance-0");
        registry.register("instance-1");
        registry.register("instance-2");

        // Act: Concurrent access from multiple threads
        int threadCount = 10;
        CountDownLatch latch = new CountDownLatch(threadCount);
        Set<List<Integer>> results = ConcurrentHashMap.newKeySet();
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    results.add(manager.getMyPartitions());
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        // Assert: All threads should see consistent partition assignment
        assertEquals(1, results.size(), "All threads should see the same partition assignment");

        manager.close();
        registry.close();
        redisClient.shutdown();
    }
}
