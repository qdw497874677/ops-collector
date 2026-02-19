package com.otel.gateway.infra.wal;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;

/**
 * 可靠 WAL Metrics.
 *
 * <p>用于记录 fetch、ack、recover 操作的监控指标。</p>
 */
public final class ReliableWALMetrics {

    /** Fetch counter. */
    private final Counter fetchCounter;
    /** Fetch error counter. */
    private final Counter fetchErrorCounter;
    /** ACK counter. */
    private final Counter ackCounter;
    /** ACK miss counter. */
    private final Counter ackMissCounter;
    /** ACK error counter. */
    private final Counter ackErrorCounter;
    /** Recovery counter. */
    private final Counter recoveryCounter;
    /** Recovery error counter. */
    private final Counter recoveryErrorCounter;

    /**
     * Constructor.
     *
     * @param registry meter registry
     */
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

    /**
     * Record fetch.
     *
     * @param partitionId partition id
     */
    public void recordFetch(final int partitionId) {
        fetchCounter.increment();
    }

    /**
     * Record fetch error.
     *
     * @param partitionId partition id
     */
    public void recordFetchError(final int partitionId) {
        fetchErrorCounter.increment();
    }

    /**
     * Record ACK.
     *
     * @param partitionId partition id
     */
    public void recordAck(final int partitionId) {
        ackCounter.increment();
    }

    /**
     * Record ACK miss.
     *
     * @param partitionId partition id
     */
    public void recordAckMiss(final int partitionId) {
        ackMissCounter.increment();
    }

    /**
     * Record ACK error.
     *
     * @param partitionId partition id
     */
    public void recordAckError(final int partitionId) {
        ackErrorCounter.increment();
    }

    /**
     * Record recovery.
     *
     * @param partitionId partition id
     * @param count count
     */
    public void recordRecovery(final int partitionId, final int count) {
        recoveryCounter.increment(count);
    }

    /**
     * Record recovery error.
     *
     * @param partitionId partition id
     */
    public void recordRecoveryError(final int partitionId) {
        recoveryErrorCounter.increment();
    }
}
