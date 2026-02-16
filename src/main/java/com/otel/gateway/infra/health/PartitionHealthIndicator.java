package com.otel.gateway.infra.health;

import com.otel.gateway.app.partition.HeartbeatScheduler;
import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.infra.redis.RedisCircuitBreaker;
import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

@Component
@ConditionalOnProperty(prefix = "gateway.wal", name = "auto-partitioning", havingValue = "true")
public class PartitionHealthIndicator implements HealthIndicator {

    private static final Logger logger = LoggerFactory.getLogger(PartitionHealthIndicator.class);

    private final PartitionManager partitionManager;
    private final HeartbeatScheduler heartbeatScheduler;
    private final RedisInstanceRegistry registry;
    private final RedisCircuitBreaker circuitBreaker;

    public PartitionHealthIndicator(PartitionManager partitionManager,
                                    HeartbeatScheduler heartbeatScheduler,
                                    RedisInstanceRegistry registry,
                                    RedisCircuitBreaker circuitBreaker) {
        this.partitionManager = partitionManager;
        this.heartbeatScheduler = heartbeatScheduler;
        this.registry = registry;
        this.circuitBreaker = circuitBreaker;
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
            logger.error("Partition health check failed", e);
            details.put("error", e.getMessage());
            return Health.down().withDetails(details).build();
        }
    }
}
