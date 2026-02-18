package com.otel.gateway.app.partition;

import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

/**
 * 分区管理器
 * COLA: Application层
 *
 * <p>根据Redis中的实例总数自动计算分区分配（模运算）。</p>
 *
 * <p>分区分配算法：</p>
 * <pre>
 * Given: 16 partitions (0-15), 4 instances (instance-0 to instance-3)
 * Formula: partitionId % totalInstances == myInstanceId
 *
 * Result:
 * - instance-0 gets: 0, 4, 8, 12
 * - instance-1 gets: 1, 5, 9, 13
 * - instance-2 gets: 2, 6, 10, 14
 * - instance-3 gets: 3, 7, 11, 15
 * </pre>
 */
public final class PartitionManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(PartitionManager.class);

    private final RedisInstanceRegistry registry;
    private final String instanceId;
    private final int partitionCount;

    /**
     * 创建分区管理器
     *
     * @param registry Redis实例注册表
     * @param instanceId 实例ID（格式：instance-{number}，如instance-1）
     * @param partitionCount 分区总数
     */
    public PartitionManager(final RedisInstanceRegistry registry, final String instanceId, final int partitionCount) {
        this.registry = registry;
        this.instanceId = instanceId;
        this.partitionCount = partitionCount;
        LOGGER.info("PartitionManager created for instance: {} with {} partitions", instanceId, partitionCount);
    }

    /**
     * Gets the list of partitions assigned to this instance.
     *
     * <p>This method is synchronized to ensure thread-safe access during
     * instance scaling operations. Multiple threads calling this method
     * simultaneously will see consistent partition assignments.
     *
     * @return List of partition IDs assigned to this instance
     */
    public synchronized List<Integer> getMyPartitions() {
        Set<String> allInstances = registry.getAllInstances();
        int totalInstances = allInstances.size();

        if (totalInstances == 0) {
            LOGGER.warn("No active instances found");
            return List.of();
        }

        // Extract instance ID number
        int myId = extractInstanceId(instanceId);

        List<Integer> partitions = new ArrayList<>();
        for (int i = 0; i < partitionCount; i++) {
            if (i % totalInstances == myId) {
                partitions.add(i);
            }
        }

        LOGGER.info("Instance {} assigned partitions: {} (total instances: {})",
                    instanceId, partitions, totalInstances);

        return Collections.unmodifiableList(partitions);
    }

    /**
     * 从实例ID中提取数字ID
     *
     * <p>例如：instance-1 → 1, instance-0 → 0</p>
     *
     * @param instanceId 实例ID
     * @return 数字ID，解析失败时返回0
     */
    private int extractInstanceId(final String instanceId) {
        try {
            String[] parts = instanceId.split("-");
            if (parts.length == 2) {
                return Integer.parseInt(parts[1]);
            }
            LOGGER.warn("Invalid instanceId format: {}, defaulting to 0", instanceId);
            return 0;
        } catch (NumberFormatException e) {
            LOGGER.error("Failed to parse instanceId: {}, defaulting to 0", instanceId, e);
            return 0;
        }
    }

    /**
     * 关闭分区管理器
     */
    public void close() {
        LOGGER.info("PartitionManager closed for instance: {}", instanceId);
    }
}
