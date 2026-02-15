package com.otel.gateway.integration;

import com.otel.gateway.app.aggregation.AggregationConfig;
import com.otel.gateway.app.aggregation.AggregationState;
import com.otel.gateway.app.aggregation.SpanAggregationEngine;
import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.TriggerType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class SpanAggregationIntegrationTest {

    private SpanAggregationEngine engine;
    private AggregationConfig config;

    @BeforeEach
    void setUp() {
        Map<String, AggregationConfig.MergeStrategy> strategies = new HashMap<>();
        strategies.put("duration", AggregationConfig.MergeStrategy.SUM);
        strategies.put("http.status_code", AggregationConfig.MergeStrategy.KEEP_LAST);

        config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(60),
            "end.window",
            strategies
        );

        engine = new SpanAggregationEngine(config);
    }

    @Test
    void testGroupByServiceName() {
        DataPoint dp1 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp2 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "150")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp3 = DataPoint.builder()
            .addAttribute("service.name", "service-b")
            .addAttribute("traceId", "trace-2")
            .addAttribute("duration", "200")
            .timestamp(System.currentTimeMillis())
            .build();

        Set<AggregatedSpan> result1 = engine.assign(dp1);
        assertTrue(result1.isEmpty(), "No span should be emitted yet");

        Set<AggregatedSpan> result2 = engine.assign(dp2);
        assertTrue(result2.isEmpty(), "No span should be emitted yet");

        Set<AggregatedSpan> result3 = engine.assign(dp3);
        assertTrue(result3.isEmpty(), "No span should be emitted yet");
    }

    @Test
    void testSumDurationStrategy() {
        DataPoint dp1 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .addAttribute("http.status_code", "200")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp2 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "150")
            .addAttribute("http.status_code", "201")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp3 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "50")
            .addAttribute("http.status_code", "200")
            .addAttribute("end.window", "true")
            .timestamp(System.currentTimeMillis())
            .build();

        Set<AggregatedSpan> result1 = engine.assign(dp1);
        assertTrue(result1.isEmpty(), "No span should be emitted after first data point");

        Set<AggregatedSpan> result2 = engine.assign(dp2);
        assertTrue(result2.isEmpty(), "No span should be emitted after second data point");

        Set<AggregatedSpan> result3 = engine.assign(dp3);
        assertFalse(result3.isEmpty(), "Spans should be emitted when end.window attribute is present");

        AggregatedSpan span = result3.iterator().next();
        Map<String, String> attrs = span.getMergedAttributes();
        String durationValue = attrs.get("duration");
        double duration = Double.parseDouble(durationValue);
        assertEquals(300.0, duration, 0.001, "Duration should be summed: 100 + 150 + 50 = 300");
    }

    @Test
    void testMultipleServicesAreGroupedSeparately() {
        DataPoint serviceA1 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint serviceA2 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .addAttribute("end.window", "true")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint serviceB1 = DataPoint.builder()
            .addAttribute("service.name", "service-b")
            .addAttribute("traceId", "trace-2")
            .addAttribute("duration", "200")
            .addAttribute("end.window", "true")
            .timestamp(System.currentTimeMillis())
            .build();

        engine.assign(serviceA1);
        Set<AggregatedSpan> resultA = engine.assign(serviceA2);
        Set<AggregatedSpan> resultB = engine.assign(serviceB1);

        assertFalse(resultA.isEmpty(), "Service A should emit aggregated span");
        assertFalse(resultB.isEmpty(), "Service B should also emit aggregated span");

        AggregatedSpan serviceASpan = resultA.iterator().next();
        assertEquals("service-a", serviceASpan.getKey().getGroupByValues().get("service.name"));

        AggregatedSpan serviceBSpan = resultB.iterator().next();
        assertEquals("service-b", serviceBSpan.getKey().getGroupByValues().get("service.name"));
    }

    @Test
    void testAttributeTrigger() {
        Map<String, AggregationConfig.MergeStrategy> strategies = new HashMap<>();
        strategies.put("duration", AggregationConfig.MergeStrategy.SUM);

        AggregationConfig triggerConfig = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(60),
            "end.window",
            strategies
        );

        SpanAggregationEngine triggerEngine = new SpanAggregationEngine(triggerConfig);

        DataPoint dp1 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp2 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "150")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp3 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "50")
            .addAttribute("end.window", "true")
            .timestamp(System.currentTimeMillis())
            .build();

        Set<AggregatedSpan> result1 = triggerEngine.assign(dp1);
        assertTrue(result1.isEmpty(), "No span should be emitted before trigger attribute");

        Set<AggregatedSpan> result2 = triggerEngine.assign(dp2);
        assertTrue(result2.isEmpty(), "No span should be emitted before trigger attribute");

        Set<AggregatedSpan> result3 = triggerEngine.assign(dp3);
        assertFalse(result3.isEmpty(), "Span should be emitted when trigger attribute is present");

        AggregatedSpan aggregated = result3.iterator().next();
        assertEquals(TriggerType.ATTRIBUTE, aggregated.getTriggerType(), "Trigger type should be ATTRIBUTE");
    }

    @Test
    void testSumAggregationResults() {
        DataPoint dp1 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .addAttribute("count", "5")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp2 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "200")
            .addAttribute("count", "10")
            .addAttribute("end.window", "true")
            .timestamp(System.currentTimeMillis())
            .build();

        engine.assign(dp1);

        Set<AggregatedSpan> results = engine.assign(dp2);
        assertFalse(results.isEmpty(), "Aggregated span should be emitted");

        AggregatedSpan span = results.iterator().next();
        Map<String, String> attrs = span.getMergedAttributes();

        String durationValue = attrs.get("duration");
        assertNotNull(durationValue, "Duration should be present in aggregated span");
        
        double duration = Double.parseDouble(durationValue);
        assertEquals(300.0, duration, 0.001, "Duration should be summed: 100 + 200 = 300");
    }

    @Test
    void testKeepLastStrategy() {
        Map<String, AggregationConfig.MergeStrategy> strategies = new HashMap<>();
        strategies.put("duration", AggregationConfig.MergeStrategy.SUM);
        strategies.put("http.status_code", AggregationConfig.MergeStrategy.KEEP_LAST);

        AggregationConfig keepLastConfig = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(60),
            "end.window",
            strategies
        );

        SpanAggregationEngine keepLastEngine = new SpanAggregationEngine(keepLastConfig);

        DataPoint dp1 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .addAttribute("http.status_code", "200")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp2 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "150")
            .addAttribute("http.status_code", "500")
            .addAttribute("end.window", "true")
            .timestamp(System.currentTimeMillis())
            .build();

        keepLastEngine.assign(dp1);

        Set<AggregatedSpan> results = keepLastEngine.assign(dp2);
        assertFalse(results.isEmpty(), "Aggregated span should be emitted");

        AggregatedSpan span = results.iterator().next();
        Map<String, String> attrs = span.getMergedAttributes();

        String statusCode = attrs.get("http.status_code");
        assertEquals("500", statusCode, "Status code should be the last value: 500");
    }

    @Test
    void testAggregationKeyEquality() {
        DataPoint dp1 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint dp2 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "200")
            .timestamp(System.currentTimeMillis())
            .build();

        AggregationKey key1 = AggregationKey.from(dp1, List.of("service.name"));
        AggregationKey key2 = AggregationKey.from(dp2, List.of("service.name"));

        assertEquals(key1, key2, "Keys with same service.name and traceId should be equal");
        assertEquals(key1.hashCode(), key2.hashCode(), "Equal keys should have same hashCode");
    }

    @Test
    void testSimpleTwoPointSum() {
        DataPoint dp1 = DataPoint.builder()
            .addAttribute("service.name", "service-a")
            .addAttribute("traceId", "trace-1")
            .addAttribute("duration", "100")
            .addAttribute("end.window", "true")
            .timestamp(System.currentTimeMillis())
            .build();

        Set<AggregatedSpan> results = engine.assign(dp1);
        assertFalse(results.isEmpty(), "Span should be emitted with end.window attribute");

        AggregatedSpan span = results.iterator().next();
        Map<String, String> attrs = span.getMergedAttributes();
        String durationValue = attrs.get("duration");
        double duration = Double.parseDouble(durationValue);
        assertEquals(100.0, duration, 0.001, "Single point duration should be 100");
    }
}
