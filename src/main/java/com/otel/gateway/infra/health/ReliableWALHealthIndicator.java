package com.otel.gateway.infra.health;

import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.domain.repository.IReliableWAL;
import com.otel.gateway.infra.wal.ReliableWALConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Reliable WAL health indicator.
 */
@Component
@ConditionalOnBean(IReliableWAL.class)
@ConditionalOnProperty(prefix = "gateway.wal.reliable",
    name = "enabled",
    havingValue = "true",
    matchIfMissing = true)
public final class ReliableWALHealthIndicator implements HealthIndicator {

    /** Logger. */
    private static final Logger LOGGER = LoggerFactory.getLogger(
        ReliableWALHealthIndicator.class);
    /** Pending warn threshold. */
    private static final long PENDING_WARN_THRESHOLD = 1000;

    /** Reliable WAL. */
    private final IReliableWAL wal;
    /** Config. */
    private final ReliableWALConfig config;
    /** Partitions. */
    private final List<Integer> partitions;

    /**
     * Constructor.
     *
     * @param wal reliable WAL
     * @param config WAL config
     * @param partitionManager partition manager
     */
    public ReliableWALHealthIndicator(
            final IReliableWAL wal,
            final ReliableWALConfig config,
            final PartitionManager partitionManager) {
        this.wal = wal;
        this.config = config;
        this.partitions = partitionManager.getMyPartitions();
    }

    @Override
    public Health health() {
        Health.Builder builder = Health.up();
        long totalPending = 0;

        for (int partitionId : partitions) {
            long pendingSize = wal.getPendingSize(partitionId);
            totalPending += pendingSize;

            String key = "partition." + partitionId + ".pending";
            builder.withDetail(key, pendingSize);

            if (pendingSize > PENDING_WARN_THRESHOLD) {
                builder = builder.down();
                String warnKey = "partition." + partitionId + ".warning";
                builder.withDetail(warnKey, "High pending size");
            }
        }

        return builder
            .withDetail("totalPending", totalPending)
            .withDetail("partitions", partitions.size())
            .withDetail("pendingTimeoutMs", config.getPendingTimeoutMs())
            .build();
    }
}
