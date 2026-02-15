package com.otel.gateway.app.partition;

import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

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
public class PartitionManager {

    private static final Logger logger = LoggerFactory.getLogger(PartitionManager.class);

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
    public PartitionManager(RedisInstanceRegistry registry, String instanceId, int partitionCount) {
        this.registry = registry;
        this.instanceId = instanceId;
        this.partitionCount = partitionCount;
        logger.info("PartitionManager created for instance: {} with {} partitions", instanceId, partitionCount);
    }

    /**
     * 获取当前实例应负责的分区列表
     *
     * <p>算法：partitionId % totalInstances == myInstanceId</p>
     *
     * @return 分区ID列表
     */
    public List<Integer> getMyPartitions() {
        try {
            int totalInstances = registry.getTotalInstances();
            int myInstanceId = extractInstanceId(instanceId);
            
            List<Integer> myPartitions = new ArrayList<>();
            for (int partitionId = 0; partitionId < partitionCount; partitionId++) {
                if (partitionId % totalInstances == myInstanceId) {
                    myPartitions.add(partitionId);
                }
            }
            
            logger.debug("Instance {} gets {} partitions: {}", instanceId, myPartitions.size(), myPartitions);
            return myPartitions;
        } catch (Exception e) {
            logger.error("Failed to get partitions for instance: {}", instanceId, e);
            throw new RuntimeException("Failed to get partitions", e);
        }
    }

    /**
     * 从实例ID中提取数字ID
     *
     * <p>例如：instance-1 → 1, instance-0 → 0</p>
     *
     * @param instanceId 实例ID
     * @return 数字ID，解析失败时返回0
     */
    private int extractInstanceId(String instanceId) {
        try {
            String[] parts = instanceId.split("-");
            if (parts.length == 2) {
                return Integer.parseInt(parts[1]);
            }
            logger.warn("Invalid instanceId format: {}, defaulting to 0", instanceId);
            return 0;
        } catch (NumberFormatException e) {
            logger.error("Failed to parse instanceId: {}, defaulting to 0", instanceId, e);
            return 0;
        }
    }

    /**
     * 关闭分区管理器
     */
    public void close() {
        logger.info("PartitionManager closed for instance: {}", instanceId);
    }
}
