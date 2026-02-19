package com.otel.gateway.infra.wal;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * 可靠 WAL Metrics.
 *
 * <p>用于记录 fetch、ack、recover 操作的监控指标。</p>
 */
public final class ReliableWALMetrics {

    private final Counter fetchCounter;
    private final Counter fetchErrorCounter;
    private final Counter ackCounter;
    private final Counter ackMissCounter;
    private final Counter ackErrorCounter;
    private final Counter recoveryCounter;
    private final Counter recoveryErrorCounter;

    public ReliableWALMetrics(final MeterRegistry registry) {
        this.fetchCounter =
                Counter.builder("wal.fetch.count")
                        .description("Number of WAL fetch operations")
                        .tag("type", "reliable")
                        .register(registry);

        this.fetchErrorCounter =
                Counter.builder("wal.fetch.errors")
                        .description("Number of WAL fetch errors")
                        .register(registry);

        this.ackCounter =
                Counter.builder("wal.ack.count")
                        .description("Number of successful ACK operations")
                        .register(registry);

        this.ackMissCounter =
                Counter.builder("wal.ack.miss")
                        .description("Number of ACK operations that found no matching message")
                        .register(registry);

        this.ackErrorCounter =
                Counter.builder("wal.ack.errors")
                        .description("Number of ACK errors")
                        .register(registry);

        this.recoveryCounter =
                Counter.builder("wal.recovery.count")
                        .description("Number of recovered messages")
                        .register(registry);

        this.recoveryErrorCounter =
                Counter.builder("wal.recovery.errors")
                        .description("Number of recovery errors")
                        .register(registry);
    }

    public void recordFetch(final int partitionId) {
        fetchCounter.increment();
    }

    public void recordFetchError(final int partitionId) {
        fetchErrorCounter.increment();
    }

    public void recordAck(final int partitionId) {
        ackCounter.increment();
    }

    public void recordAckMiss(final int partitionId) {
        ackMissCounter.increment();
    }

    public void recordAckError(final int partitionId) {
        ackErrorCounter.increment();
    }

    public void recordRecovery(final int partitionId, final int count) {
        recoveryCounter.increment(count);
    }

    public void recordRecoveryError(final int partitionId) {
        recoveryErrorCounter.increment();
    }
}
