package com.otel.gateway.infra.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PartitionMetricsTest {

    private MeterRegistry registry;
    private PartitionMetrics metrics;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new PartitionMetrics(registry);
    }

    @Test
    void testRecordHeartbeatSuccess_shouldIncrementCounter() {
        metrics.recordHeartbeatSuccess("instance-1");
        double count = registry.counter("wal.heartbeat.success").count();
        assertEquals(1.0, count, 0.001);
    }

    @Test
    void testSetPartitionCount_shouldUpdateGauge() {
        metrics.setPartitionCount(8);
        double count = registry.get("wal.partition.count").gauge().value();
        assertEquals(8.0, count, 0.001);
    }
}
