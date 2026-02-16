package com.otel.gateway.infra.redis;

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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class RedisInstanceRegistryTest {

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(
        DockerImageName.parse("redis:7-alpine"))
        .withExposedPorts(6379);

    private RedisClient redisClient;
    private RedisInstanceRegistry registry;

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
            for (int i = 1; i <= 3; i++) {
                conn.sync().del("wal:instance:instance-" + i + ":heartbeat");
            }
        }
        registry.close();
        redisClient.shutdown();
    }

    @Test
    void testRegisterInstance() {
        registry.register("instance-1");
        Set<String> instances = registry.getAllInstances();
        assertTrue(instances.contains("instance-1"));
        assertEquals(1, instances.size());
    }

    @Test
    void testRenewHeartbeat() {
        registry.register("instance-1");
        registry.renew("instance-1");
        Set<String> instances = registry.getAllInstances();
        assertTrue(instances.contains("instance-1"));
    }

    @Test
    void testCleanupExpiredInstances() {
        registry.register("instance-1");
        try (StatefulRedisConnection<String, String> conn =
             redisClient.connect(StringCodec.UTF8)) {
            conn.sync().del("wal:instance:instance-1:heartbeat");
        }
        registry.cleanupExpired();
        Set<String> instances = registry.getAllInstances();
        assertFalse(instances.contains("instance-1"));
    }

    @Test
    void testGetTotalInstances() {
        registry.register("instance-1");
        registry.register("instance-2");
        registry.register("instance-3");
        int total = registry.getTotalInstances();
        assertEquals(3, total);
    }

    @Test
    void testConcurrentOperations() throws Exception {
        int threadCount = 10;
        int operationsPerThread = 5;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<Future<Void>> futures = new ArrayList<>();

        for (int i = 0; i < threadCount; i++) {
            final int threadId = i;
            Callable<Void> task = () -> {
                startLatch.await();
                for (int j = 0; j < operationsPerThread; j++) {
                    String instanceId = "concurrent-" + threadId + "-" + j;
                    registry.register(instanceId);
                    registry.renew(instanceId);
                }
                return null;
            };
            futures.add(executor.submit(task));
        }

        startLatch.countDown();

        for (Future<Void> future : futures) {
            future.get();
        }

        executor.shutdown();

        Set<String> instances = registry.getAllInstances();
        assertEquals(threadCount * operationsPerThread, instances.size());
    }
}
