package com.otel.gateway.infra.wal;

/**
 * 可靠 WAL 指标记录接口.
 *
 * <p>用于记录 fetch、ack、recover 操作的监控指标。</p>
 */
public interface ReliableWALMetrics {

    void recordFetch(int partitionId, boolean hasData);

    void recordFetchError(int partitionId);

    void recordAck(int partitionId, boolean success);

    void recordAckError(int partitionId);

    void recordRecovery(int partitionId, int count);

    void recordRecoveryError(int partitionId);
}
