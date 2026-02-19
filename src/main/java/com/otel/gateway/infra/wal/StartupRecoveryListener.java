package com.otel.gateway.infra.wal;

import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.domain.repository.IReliableWAL;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextRefreshedEvent;

import java.util.List;

/**
 * 启动时恢复.
 *
 * <p>恢复上次未处理完的 pending 消息。</p>
 */
public final class StartupRecoveryListener
    implements ApplicationListener<ContextRefreshedEvent> {

    /** Logger. */
    private static final Logger LOGGER =
        LoggerFactory.getLogger(StartupRecoveryListener.class);

    /** Reliable WAL. */
    private final IReliableWAL wal;
    /** Config. */
    private final ReliableWALConfig config;
    /** Partition manager. */
    private final PartitionManager partitionManager;

    /**
     * Constructor.
     *
     * @param wal reliable WAL
     * @param config WAL config
     * @param partitionManager partition manager
     */
    public StartupRecoveryListener(
            final IReliableWAL wal,
            final ReliableWALConfig config,
            final PartitionManager partitionManager) {
        this.wal = wal;
        this.config = config;
        this.partitionManager = partitionManager;
    }

    /**
     * On application event.
     *
     * @param event context refreshed event
     */
    @Override
    public void onApplicationEvent(final ContextRefreshedEvent event) {
        LOGGER.info("Starting pending message recovery on startup...");

        long threshold = Long.MAX_VALUE;
        List<Integer> partitions = partitionManager.getMyPartitions();

        int total = 0;
        for (int partitionId : partitions) {
            total += wal.recoverPending(partitionId, threshold);
        }

        LOGGER.info(
            "Startup recovery completed: {} pending messages recovered",
            total);
    }
}
