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
 * 可靠 WAL 健康检查.
 */
@Component
@ConditionalOnBean(IReliableWAL.class)
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled",
        havingValue = "true", matchIfMissing = true)
public class ReliableWALHealthIndicator implements HealthIndicator {

    private static final Logger log = LoggerFactory.getLogger(ReliableWALHealthIndicator.class);
    private static final long PENDING_WARN_THRESHOLD = 1000;

    private final IReliableWAL wal;
    private final ReliableWALConfig config;
    private final List<Integer> partitions;

    public ReliableWALHealthIndicator(IReliableWAL wal,
                                      ReliableWALConfig config,
                                      PartitionManager partitionManager) {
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

            builder.withDetail("partition." + partitionId + ".pending", pendingSize);

            if (pendingSize > PENDING_WARN_THRESHOLD) {
                builder = builder.down()
                        .withDetail("partition." + partitionId + ".warning", "High pending size");
            }
        }

        return builder
                .withDetail("totalPending", totalPending)
                .withDetail("partitions", partitions.size())
                .withDetail("pendingTimeoutMs", config.getPendingTimeoutMs())
                .build();
    }
}
