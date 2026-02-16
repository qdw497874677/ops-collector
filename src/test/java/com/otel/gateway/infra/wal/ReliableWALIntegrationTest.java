package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.repository.IReliableWAL;
import com.otel.gateway.infra.event.EventBus;
import com.otel.gateway.infra.event.PersistSuccessEvent;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
@DisabledIfEnvironmentVariable(named = "CI", matches = "true")
class ReliableWALIntegrationTest {

    @Container
    private static final GenericContainer<?> redis = new GenericContainer<>(
            DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379)
            .withStartupTimeout(Duration.ofSeconds(30));

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("gateway.wal.reliable.key-prefix", () -> "test:reliable:wal");
        registry.add("spring.data.redis.host", () -> redis.getHost());
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired
    private IReliableWAL wal;

    @Autowired
    private EventBus eventBus;

    private RedisClient testRedisClient;
    private StatefulRedisConnection<String, String> testConnection;

    @BeforeEach
    void setUp() {
        String redisUrl = "redis://" + redis.getHost() + ":" + redis.getMappedPort(6379);
        testRedisClient = RedisClient.create(redisUrl);
        testConnection = testRedisClient.connect();
    }

    @AfterEach
    void tearDown() {
        if (testConnection != null) {
            testConnection.close();
        }
        if (testRedisClient != null) {
            testRedisClient.shutdown();
        }
    }

    @Test
    @DisplayName("should ack after persist success event")
    void shouldAckAfterPersistSuccessEvent() {
        int partitionId = 0;
        String mainKey = "test:reliable:wal:" + partitionId;
        byte[] data = "test-data-for-ack".getBytes(StandardCharsets.UTF_8);

        RedisCommands<String, String> commands = testConnection.sync();
        commands.lpush(mainKey, new String(data, StandardCharsets.UTF_8));

        IReliableWAL.FetchResult result = wal.fetch(partitionId);
        assertNotNull(result, "Fetch should return a result");
        assertArrayEquals(data, result.data(), "Fetched data should match");

        assertEquals(1, wal.getPendingSize(partitionId), "Pending size should be 1 after fetch");

        eventBus.publish(new PersistSuccessEvent(partitionId, result.data(), result.fetchTime()));

        await().atMost(2, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> {
                    long pendingSize = wal.getPendingSize(partitionId);
                    assertEquals(0, pendingSize, "Pending size should be 0 after ack");
                });
    }

    @Test
    @DisplayName("should keep message in pending when no ack")
    void shouldKeepMessageInPendingWhenNoAck() {
        int partitionId = 1;
        String mainKey = "test:reliable:wal:" + partitionId;
        byte[] data = "test-data-no-ack".getBytes(StandardCharsets.UTF_8);

        RedisCommands<String, String> commands = testConnection.sync();
        commands.lpush(mainKey, new String(data, StandardCharsets.UTF_8));

        IReliableWAL.FetchResult result = wal.fetch(partitionId);
        assertNotNull(result, "Fetch should return a result");

        assertEquals(1, wal.getPendingSize(partitionId), "Pending size should be 1");

        eventBus.publish(new PersistSuccessEvent(partitionId, "wrong-data".getBytes(), result.fetchTime()));

        await().during(1, TimeUnit.SECONDS)
                .atMost(2, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertEquals(1, wal.getPendingSize(partitionId), "Pending should still have 1 item");
                });
    }

    @Test
    @DisplayName("should recover pending message after timeout")
    void shouldRecoverPendingMessageAfterTimeout() {
        int partitionId = 2;
        String mainKey = "test:reliable:wal:" + partitionId;
        byte[] data = "test-data-recovery".getBytes(StandardCharsets.UTF_8);

        RedisCommands<String, String> commands = testConnection.sync();
        commands.lpush(mainKey, new String(data, StandardCharsets.UTF_8));

        IReliableWAL.FetchResult result = wal.fetch(partitionId);
        assertNotNull(result, "Fetch should return a result");
        long fetchTime = result.fetchTime();

        assertEquals(1, wal.getPendingSize(partitionId), "Pending size should be 1 after fetch");

        long threshold = fetchTime + 1;
        int recovered = wal.recoverPending(partitionId, threshold);
        assertEquals(1, recovered, "Should recover 1 message");

        assertEquals(0, wal.getPendingSize(partitionId), "Pending should be empty after recovery");

        IReliableWAL.FetchResult refetched = wal.fetch(partitionId);
        assertNotNull(refetched, "Should be able to fetch recovered message");
        assertArrayEquals(data, refetched.data(), "Recovered data should match original");
    }

    @Test
    @DisplayName("should handle multiple messages in sequence")
    void shouldHandleMultipleMessagesInSequence() {
        int partitionId = 3;
        String mainKey = "test:reliable:wal:" + partitionId;

        RedisCommands<String, String> commands = testConnection.sync();

        for (int i = 0; i < 3; i++) {
            byte[] data = ("message-" + i).getBytes(StandardCharsets.UTF_8);
            commands.lpush(mainKey, new String(data, StandardCharsets.UTF_8));
        }

        for (int i = 2; i >= 0; i--) {
            IReliableWAL.FetchResult result = wal.fetch(partitionId);
            assertNotNull(result, "Fetch should return a result");

            eventBus.publish(new PersistSuccessEvent(partitionId, result.data(), result.fetchTime()));

            final int expectedPending = 2 - i;
            await().atMost(1, TimeUnit.SECONDS)
                    .untilAsserted(() -> {
                        assertEquals(expectedPending, wal.getPendingSize(partitionId),
                                "Pending size should be " + expectedPending);
                    });
        }
    }
}
