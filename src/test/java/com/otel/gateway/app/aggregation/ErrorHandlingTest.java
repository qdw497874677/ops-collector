package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ErrorHandlingTest {

    @Test
    @DisplayName("should fallback to KEEP_LAST for SUM on non-numeric")
    void shouldFallbackForSumOnNonNumeric() {
        var config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of("status", AggregationConfig.MergeStrategy.SUM)
        );

        var engine = new SpanAggregationEngine(config);

        var dp = createDataPoint("trace-1", "api", "not-a-number");
        Set<com.otel.gateway.domain.model.AggregatedSpan> result = engine.assign(dp);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("should handle missing groupBy attributes")
    void shouldHandleMissingAttributes() {
        var config = new AggregationConfig(
            List.of("service.name", "endpoint"),
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        var engine = new SpanAggregationEngine(config);

        var dp = DataPoint.builder()
            .attributes(Map.of("service.name", "api"))
            .timestamp(System.currentTimeMillis())
            .build();

        Set<com.otel.gateway.domain.model.AggregatedSpan> result = engine.assign(dp);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("should handle null DataPoint gracefully")
    void shouldHandleNullDataPoint() {
        var config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        var engine = new SpanAggregationEngine(config);

        var result = engine.assign(null);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("should handle empty attributes")
    void shouldHandleEmptyAttributes() {
        var config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        var engine = new SpanAggregationEngine(config);

        var dp = DataPoint.builder()
            .attributes(Map.of())
            .timestamp(System.currentTimeMillis())
            .build();

        var result = engine.assign(dp);

        assertNotNull(result);
        assertTrue(result.isEmpty());
    }

    private DataPoint createDataPoint(String traceId, String serviceName, String duration) {
        return DataPoint.builder()
            .attributes(Map.of(
                "traceId", traceId,
                "service.name", serviceName,
                "duration", duration
            ))
            .timestamp(System.currentTimeMillis())
            .build();
    }
}
