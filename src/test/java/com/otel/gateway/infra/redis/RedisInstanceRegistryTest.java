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

import java.util.Set;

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
}
