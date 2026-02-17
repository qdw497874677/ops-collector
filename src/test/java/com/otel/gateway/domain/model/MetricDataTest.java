package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class MetricDataTest {

    @Test
    void shouldCreateMetricDataWithBuilder() {
        MetricData metric = MetricData.builder()
            .name("http.requests")
            .type(MetricData.Type.COUNTER)
            .value(100.0)
            .timestamp(System.currentTimeMillis())
            .attributes(Map.of("service", "api-gateway"))
            .build();

        assertEquals("http.requests", metric.getName());
        assertEquals(MetricData.Type.COUNTER, metric.getType());
        assertEquals(100.0, metric.getValue());
        assertEquals(1, metric.getAttributes().size());
    }

    @Test
    void shouldCreateGaugeMetric() {
        MetricData metric = MetricData.gauge("cpu.usage", 75.5);
        assertEquals("cpu.usage", metric.getName());
        assertEquals(MetricData.Type.GAUGE, metric.getType());
        assertEquals(75.5, metric.getValue());
    }

    @Test
    void shouldCreateCounterMetric() {
        MetricData metric = MetricData.counter("request.count", 42.0);
        assertEquals("request.count", metric.getName());
        assertEquals(MetricData.Type.COUNTER, metric.getType());
        assertEquals(42.0, metric.getValue());
    }

    @Test
    void shouldCreateHistogramMetric() {
        MetricData metric = MetricData.histogram("latency", 150.0);
        assertEquals("latency", metric.getName());
        assertEquals(MetricData.Type.HISTOGRAM, metric.getType());
        assertEquals(150.0, metric.getValue());
    }

    @Test
    void shouldReturnImmutableAttributes() {
        MetricData metric = MetricData.builder()
            .name("test").type(MetricData.Type.GAUGE).value(1.0)
            .attributes(Map.of("key", "value")).build();

        assertThrows(UnsupportedOperationException.class, () -> 
            metric.getAttributes().put("new", "value"));
    }

    @Test
    void equalsShouldIncludeTimestamp() {
        long now = System.currentTimeMillis();
        MetricData m1 = MetricData.builder()
            .name("test").type(MetricData.Type.GAUGE).value(1.0)
            .timestamp(now).build();
        MetricData m2 = MetricData.builder()
            .name("test").type(MetricData.Type.GAUGE).value(1.0)
            .timestamp(now + 1000).build();

        assertNotEquals(m1, m2);
    }

    @Test
    void hashCodeShouldBeConsistentWithEquals() {
        long now = System.currentTimeMillis();
        MetricData m1 = MetricData.builder()
            .name("test").type(MetricData.Type.GAUGE).value(1.0)
            .timestamp(now).build();
        MetricData m2 = MetricData.builder()
            .name("test").type(MetricData.Type.GAUGE).value(1.0)
            .timestamp(now).build();

        assertEquals(m1.hashCode(), m2.hashCode());
    }
}
