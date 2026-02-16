package com.otel.gateway.infra.wal;

import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.domain.repository.IReliableWAL;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 定时恢复任务 - 恢复超时的 pending 消息.
 */
@Component
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled", havingValue = "true", matchIfMissing = true)
public class PendingRecoveryScheduler {

    private static final Logger log = LoggerFactory.getLogger(PendingRecoveryScheduler.class);

    private final IReliableWAL wal;
    private final ReliableWALConfig config;
    private final PartitionManager partitionManager;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public PendingRecoveryScheduler(IReliableWAL wal, ReliableWALConfig config, PartitionManager partitionManager) {
        this.wal = wal;
        this.config = config;
        this.partitionManager = partitionManager;
    }

    @Scheduled(fixedRateString = "${gateway.wal.reliable.recovery-interval-ms:60000}")
    public void recoverAll() {
        if (!running.compareAndSet(false, true)) {
            log.debug("Recovery already in progress, skipping");
            return;
        }

        try {
            long threshold = System.currentTimeMillis() - config.getPendingTimeoutMs();
            List<Integer> partitions = partitionManager.getMyPartitions();

            int total = 0;
            for (int partitionId : partitions) {
                total += wal.recoverPending(partitionId, threshold);
            }

            if (total > 0) {
                log.info("Recovery completed: {} messages recovered from {} partitions", total, partitions.size());
            }
        } finally {
            running.set(false);
        }
    }
}
