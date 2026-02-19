package com.otel.gateway.infra.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Partition metrics.
 */
@Component
public final class PartitionMetrics {

    /** Logger. */
    private static final Logger LOGGER = LoggerFactory.getLogger(
        PartitionMetrics.class);

    /** Heartbeat success counter. */
    private final Counter heartbeatSuccessCounter;
    /** Heartbeat failure counter. */
    private final Counter heartbeatFailureCounter;
    /** Partition count gauge. */
    private final AtomicLong partitionCountGauge;
    /** Heartbeat renewal timer. */
    private final Timer heartbeatRenewalTimer;

    /**
     * Constructor.
     *
     * @param registry meter registry
     */
    public PartitionMetrics(final MeterRegistry registry) {
        this.heartbeatSuccessCounter = Counter.builder("wal.heartbeat.success")
            .description("Number of successful heartbeat renewals")
            .register(registry);

        this.heartbeatFailureCounter = Counter.builder("wal.heartbeat.failure")
            .description("Number of failed heartbeat renewals")
            .register(registry);

        this.partitionCountGauge = new AtomicLong(0);

        Gauge.builder("wal.partition.count", this,
            PartitionMetrics::getPartitionCount)
            .description("Number of partitions assigned to this instance")
            .register(registry);

        this.heartbeatRenewalTimer =
            Timer.builder("wal.heartbeat.renewal.duration")
            .description("Heartbeat renewal operation duration")
            .register(registry);

        LOGGER.info("PartitionMetrics registered with Micrometer");
    }

    /**
     * Record heartbeat success.
     *
     * @param instanceId instance id
     */
    public void recordHeartbeatSuccess(final String instanceId) {
        heartbeatSuccessCounter.increment();
    }

    /**
     * Record heartbeat failure.
     *
     * @param instanceId instance id
     * @param error error
     */
    public void recordHeartbeatFailure(
            final String instanceId,
            final Throwable error) {
        heartbeatFailureCounter.increment();
    }

    /**
     * Set partition count.
     *
     * @param count count
     */
    public void setPartitionCount(final int count) {
        partitionCountGauge.set(count);
    }

    /**
     * Get partition count.
     *
     * @return count
     */
    public long getPartitionCount() {
        return partitionCountGauge.get();
    }

    /**
     * Start heartbeat renewal timer.
     *
     * @return timer sample
     */
    public Timer.Sample startHeartbeatRenewalTimer() {
        return Timer.start();
    }

    /**
     * Record heartbeat renewal duration.
     *
     * @param sample timer sample
     */
    public void recordHeartbeatRenewalDuration(final Timer.Sample sample) {
        sample.stop(heartbeatRenewalTimer);
    }
}
