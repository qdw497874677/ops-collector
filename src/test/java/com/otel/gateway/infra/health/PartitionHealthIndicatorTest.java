package com.otel.gateway.infra.health;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PartitionHealthIndicatorTest {

    @Test
    void testHealth_withAllComponentsHealthy_shouldReturnUp() {
        var partitionManager = mock(com.otel.gateway.app.partition.PartitionManager.class);
        var heartbeatScheduler = mock(com.otel.gateway.app.partition.HeartbeatScheduler.class);
        var registry = mock(com.otel.gateway.infra.redis.RedisInstanceRegistry.class);
        var circuitBreaker = mock(com.otel.gateway.infra.redis.RedisCircuitBreaker.class);

        when(partitionManager.getMyPartitions()).thenReturn(java.util.List.of(0, 1, 2));
        when(registry.getAllInstances()).thenReturn(java.util.Set.of("instance-1"));
        when(circuitBreaker.getState()).thenReturn(CircuitBreaker.State.CLOSED);

        var indicator = new PartitionHealthIndicator(
            partitionManager, heartbeatScheduler, registry, circuitBreaker
        );

        var health = indicator.health();

        assertEquals(Status.UP, health.getStatus());
        Map<String, Object> details = health.getDetails();
        assertEquals(3, details.get("partitions"));
        assertEquals("CLOSED", details.get("circuitBreaker"));
    }
}
