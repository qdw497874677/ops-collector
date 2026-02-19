package com.otel.gateway.infra.wal;

import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.domain.repository.IReliableWAL;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 定时恢复任务 - 恢复超时的 pending 消息.
 */
public final class PendingRecoveryScheduler {

    /** Logger. */
    private static final Logger LOGGER =
        LoggerFactory.getLogger(PendingRecoveryScheduler.class);

    /** WAL. */
    private final IReliableWAL wal;
    /** Config. */
    private final ReliableWALConfig config;
    /** Partition manager. */
    private final PartitionManager partitionManager;
    /** Running flag. */
    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * Constructor.
     *
     * @param wal reliable WAL
     * @param config WAL config
     * @param partitionManager partition manager
     */
    public PendingRecoveryScheduler(
            final IReliableWAL wal,
            final ReliableWALConfig config,
            final PartitionManager partitionManager) {
        this.wal = wal;
        this.config = config;
        this.partitionManager = partitionManager;
    }

    /**
     * Recover all partitions.
     */
    @Scheduled(fixedRateString = "${gateway.wal.reliable.recovery-interval-ms:60000}")
    public void recoverAll() {
        if (!running.compareAndSet(false, true)) {
            LOGGER.debug("Recovery already in progress, skipping");
            return;
        }

        try {
            long threshold = System.currentTimeMillis()
                - config.getPendingTimeoutMs();
            List<Integer> partitions = partitionManager.getMyPartitions();

            int total = 0;
            for (int partitionId : partitions) {
                total += wal.recoverPending(partitionId, threshold);
            }

            if (total > 0) {
                LOGGER.info(
                    "Recovery completed: {} messages recovered from {} "
                        + "partitions",
                    total,
                    partitions.size());
            }
        } finally {
            running.set(false);
        }
    }
}
