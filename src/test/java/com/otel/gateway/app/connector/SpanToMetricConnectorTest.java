package com.otel.gateway.app.connector;

import static org.junit.jupiter.api.Assertions.*;

import com.otel.gateway.domain.connector.IConnector;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.MetricData;
import com.otel.gateway.domain.model.MetricsBatch;
import com.otel.gateway.domain.model.SignalType;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

class SpanToMetricConnectorTest {

    private IConnector<Window, MetricsBatch> connector;

    @BeforeEach
    void setUp() {
        connector = new SpanToMetricConnector();
    }

    @Test
    @DisplayName("inputType() should return TRACES")
    void inputTypeShouldReturnTraces() {
        assertEquals(SignalType.TRACES, connector.inputType());
    }

    @Test
    @DisplayName("outputType() should return METRICS")
    void outputTypeShouldReturnMetrics() {
        assertEquals(SignalType.METRICS, connector.outputType());
    }

    @Test
    @DisplayName("connect() with empty window should return empty MetricsBatch")
    void connectWithEmptyWindowShouldReturnEmptyMetricsBatch() {
        Window emptyWindow = new Window(new WindowKey("test-service"), System.currentTimeMillis(), Collections.emptyList());

        StepVerifier.create(connector.connect(emptyWindow))
                .assertNext(batch -> {
                    assertTrue(batch.isEmpty());
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("connect() with null window should return empty MetricsBatch")
    void connectWithNullWindowShouldReturnEmptyMetricsBatch() {
        StepVerifier.create(connector.connect(null))
                .assertNext(batch -> {
                    assertTrue(batch.isEmpty());
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("connect() with single DataPoint should generate correct metrics")
    void connectWithSingleDataPointShouldGenerateCorrectMetrics() {
        Map<String, String> attrs = new HashMap<>();
        attrs.put("latency_ms", "100");
        DataPoint dp = DataPoint.builder()
                .timestamp(1000L)
                .attributes(attrs)
                .build();
        Window window = createWindowWithPoints(Collections.singletonList(dp));

        StepVerifier.create(connector.connect(window))
                .assertNext(batch -> {
                    assertEquals(5, batch.size());
                    
                    List<MetricData> metrics = batch.getMetrics();
                    
                    MetricData countMetric = findMetricByName(metrics, "span.count");
                    assertNotNull(countMetric);
                    assertEquals(MetricData.Type.COUNTER, countMetric.getType());
                    assertEquals(1.0, countMetric.getValue());

                    MetricData minLatency = findMetricByName(metrics, "span.latency.min");
                    assertNotNull(minLatency);
                    assertEquals(MetricData.Type.GAUGE, minLatency.getType());
                    assertEquals(100.0, minLatency.getValue());

                    MetricData maxLatency = findMetricByName(metrics, "span.latency.max");
                    assertNotNull(maxLatency);
                    assertEquals(MetricData.Type.GAUGE, maxLatency.getType());
                    assertEquals(100.0, maxLatency.getValue());

                    MetricData avgLatency = findMetricByName(metrics, "span.latency.avg");
                    assertNotNull(avgLatency);
                    assertEquals(MetricData.Type.GAUGE, avgLatency.getType());
                    assertEquals(100.0, avgLatency.getValue());

                    MetricData rangeLatency = findMetricByName(metrics, "span.latency.range");
                    assertNotNull(rangeLatency);
                    assertEquals(MetricData.Type.GAUGE, rangeLatency.getType());
                    assertEquals(0.0, rangeLatency.getValue());
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("connect() with multiple DataPoints should generate aggregated metrics")
    void connectWithMultipleDataPointsShouldGenerateAggregatedMetrics() {
        Map<String, String> attrs1 = new HashMap<>();
        attrs1.put("latency_ms", "50");
        DataPoint dp1 = DataPoint.builder()
                .timestamp(1000L)
                .attributes(attrs1)
                .build();

        Map<String, String> attrs2 = new HashMap<>();
        attrs2.put("latency_ms", "150");
        DataPoint dp2 = DataPoint.builder()
                .timestamp(2000L)
                .attributes(attrs2)
                .build();

        Map<String, String> attrs3 = new HashMap<>();
        attrs3.put("latency_ms", "100");
        DataPoint dp3 = DataPoint.builder()
                .timestamp(3000L)
                .attributes(attrs3)
                .build();

        Window window = createWindowWithPoints(Arrays.asList(dp1, dp2, dp3));

        StepVerifier.create(connector.connect(window))
                .assertNext(batch -> {
                    assertEquals(5, batch.size());

                    List<MetricData> metrics = batch.getMetrics();

                    MetricData countMetric = findMetricByName(metrics, "span.count");
                    assertNotNull(countMetric);
                    assertEquals(3.0, countMetric.getValue());

                    MetricData minLatency = findMetricByName(metrics, "span.latency.min");
                    assertNotNull(minLatency);
                    assertEquals(50.0, minLatency.getValue());

                    MetricData maxLatency = findMetricByName(metrics, "span.latency.max");
                    assertNotNull(maxLatency);
                    assertEquals(150.0, maxLatency.getValue());

                    MetricData avgLatency = findMetricByName(metrics, "span.latency.avg");
                    assertNotNull(avgLatency);
                    assertEquals(100.0, avgLatency.getValue());

                    MetricData rangeLatency = findMetricByName(metrics, "span.latency.range");
                    assertNotNull(rangeLatency);
                    assertEquals(100.0, rangeLatency.getValue());
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("connect() should handle DataPoints without latency attribute")
    void connectShouldHandleDataPointsWithoutLatencyAttribute() {
        DataPoint dp = DataPoint.builder()
                .timestamp(1000L)
                .attributes(Collections.emptyMap())
                .build();
        Window window = createWindowWithPoints(Collections.singletonList(dp));

        StepVerifier.create(connector.connect(window))
                .assertNext(batch -> {
                    assertEquals(5, batch.size());
                    
                    MetricData countMetric = findMetricByName(batch.getMetrics(), "span.count");
                    assertNotNull(countMetric);
                    assertEquals(1.0, countMetric.getValue());
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("connect() should preserve window attributes in metrics")
    void connectShouldPreserveWindowAttributesInMetrics() {
        Map<String, String> attrs = new HashMap<>();
        attrs.put("latency_ms", "100");
        attrs.put("service.name", "test-service");
        DataPoint dp = DataPoint.builder()
                .timestamp(1000L)
                .attributes(attrs)
                .build();
        Window window = createWindowWithPoints(Collections.singletonList(dp));

        StepVerifier.create(connector.connect(window))
                .assertNext(batch -> {
                    MetricData countMetric = findMetricByName(batch.getMetrics(), "span.count");
                    assertNotNull(countMetric);
                    assertEquals("test-service", countMetric.getAttributes().get("service.name"));
                })
                .verifyComplete();
    }

    @Test
    @DisplayName("getName() should return simple class name")
    void getNameShouldReturnSimpleClassName() {
        assertEquals("SpanToMetricConnector", connector.getName());
    }

    @Test
    @DisplayName("getDescription() should return traces to metrics")
    void getDescriptionShouldReturnTracesToMetrics() {
        assertEquals("traces → metrics", connector.getDescription());
    }

    private Window createWindowWithPoints(List<DataPoint> dataPoints) {
        return new Window(new WindowKey("test-service"), System.currentTimeMillis(), dataPoints);
    }

    private MetricData findMetricByName(List<MetricData> metrics, String name) {
        return metrics.stream()
                .filter(m -> name.equals(m.getName()))
                .findFirst()
                .orElse(null);
    }
}
