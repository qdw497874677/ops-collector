package com.otel.gateway.infra.wal;

import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.domain.repository.IReliableWAL;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextRefreshedEvent;

import java.util.List;

/**
 * 启动时恢复 - 恢复上次未处理完的 pending 消息.
 */
public final class StartupRecoveryListener implements ApplicationListener<ContextRefreshedEvent> {

    private static final Logger LOGGER = LoggerFactory.getLogger(StartupRecoveryListener.class);

    private final IReliableWAL wal;
    private final ReliableWALConfig config;
    private final PartitionManager partitionManager;

    public StartupRecoveryListener(final IReliableWAL wal, final ReliableWALConfig config, final PartitionManager partitionManager) {
        this.wal = wal;
        this.config = config;
        this.partitionManager = partitionManager;
    }

    @Override
    public void onApplicationEvent(ContextRefreshedEvent event) {
        LOGGER.info("Starting pending message recovery on startup...");

        long threshold = Long.MAX_VALUE;
        List<Integer> partitions = partitionManager.getMyPartitions();

        int total = 0;
        for (int partitionId : partitions) {
            total += wal.recoverPending(partitionId, threshold);
        }

        LOGGER.info("Startup recovery completed: {} pending messages recovered", total);
    }
}
