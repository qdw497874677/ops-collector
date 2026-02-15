package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class SpanAggregationEngineTest {

    @Test
    @DisplayName("should create new state for first data point")
    void shouldCreateNewState() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        SpanAggregationEngine engine = new SpanAggregationEngine(config);

        DataPoint dp = createDataPoint("trace-123", "api-gateway", "200");
        Set<AggregatedSpan> result = engine.assign(dp);

        assertTrue(result.isEmpty());  // No trigger yet
    }

    @Test
    @DisplayName("should add to existing state for same key")
    void shouldAddToExistingState() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        SpanAggregationEngine engine = new SpanAggregationEngine(config);

        DataPoint dp1 = createDataPoint("trace-123", "api-gateway", "100");
        DataPoint dp2 = createDataPoint("trace-123", "api-gateway", "50");

        engine.assign(dp1);
        Set<AggregatedSpan> result = engine.assign(dp2);

        assertTrue(result.isEmpty());  // No trigger yet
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
