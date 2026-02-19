package com.otel.gateway.domain.repository;

/**
 * 可靠 WAL 接口 - 定义在 Domain 层.
 * 位置: domain/repository/IReliableWAL.java
 *
 * <p>遵循 COLA 架构：接口属于 Domain 层，实现属于 Infrastructure 层</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IReliableWAL {

    /**
     * 可靠获取消息（移入 pending）.
     *
     * @param partitionId 分区 ID
     * @return 消息数据 + fetchTime，队列为空返回 null
     */
    FetchResult fetch(int partitionId);

    /**
     * 确认消费成功（从 pending 移除）.
     *
     * @param partitionId 分区 ID
     * @param rawData 原始消息数据
     * @return true=成功删除, false=未找到匹配消息（可能已恢复）
     */
    boolean ack(int partitionId, byte[] rawData);

    /**
     * 恢复超时的 pending 消息到主队列.
     *
     * @param partitionId 分区 ID
     * @param fetchTimeThreshold 只有 fetchTime 小于 threshold 的才恢复
     * @return 恢复的消息数量
     */
    int recoverPending(int partitionId, long fetchTimeThreshold);

    /**
     * 获取 pending 队列长度（用于监控）.
     *
     * @param partitionId 分区 ID
     * @return pending 队列长度
     */
    long getPendingSize(int partitionId);

    /**
     * fetch 返回结果.
     *
     * @param data 消息数据
     * @param fetchTime 获取时间戳
     */
    record FetchResult(byte[] data, long fetchTime) {
        /**
         * 返回空的FetchResult.
         *
         * @return null
         */
        public static FetchResult empty() {
            return null;
        }
    }
}
