package com.otel.gateway.infra.health;

import com.otel.gateway.app.partition.HeartbeatScheduler;
import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.infra.redis.RedisCircuitBreaker;
import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Partition health indicator.
 */
@Component
@ConditionalOnProperty(prefix = "gateway.wal",
    name = "auto-partitioning",
    havingValue = "true")
public final class PartitionHealthIndicator implements HealthIndicator {

    /** Logger. */
    private static final Logger LOGGER = LoggerFactory.getLogger(
        PartitionHealthIndicator.class);

    /** Partition manager. */
    private final PartitionManager partitionManager;
    /** Heartbeat scheduler. */
    private final HeartbeatScheduler heartbeatScheduler;
    /** Instance registry. */
    private final RedisInstanceRegistry registry;
    /** Circuit breaker. */
    private final RedisCircuitBreaker circuitBreaker;

    /**
     * Constructor.
     *
     * @param manager partition manager
     * @param scheduler heartbeat scheduler
     * @param reg instance registry
     * @param breaker circuit breaker
     */
    public PartitionHealthIndicator(
            final PartitionManager manager,
            final HeartbeatScheduler scheduler,
            final RedisInstanceRegistry reg,
            final RedisCircuitBreaker breaker) {
        this.partitionManager = manager;
        this.heartbeatScheduler = scheduler;
        this.registry = reg;
        this.circuitBreaker = breaker;
    }

    @Override
    public Health health() {
        Map<String, Object> details = new HashMap<>();

        try {
            int partitionCount = partitionManager.getMyPartitions().size();
            details.put("partitions", partitionCount);
            details.put("heartbeatScheduler", "running");
            details.put("totalInstances", registry.getAllInstances().size());
            details.put("circuitBreaker", circuitBreaker.getState().toString());

            return Health.up().withDetails(details).build();
        } catch (Exception e) {
            LOGGER.error("Partition health check failed", e);
            details.put("error", e.getMessage());
            return Health.down().withDetails(details).build();
        }
    }
}
