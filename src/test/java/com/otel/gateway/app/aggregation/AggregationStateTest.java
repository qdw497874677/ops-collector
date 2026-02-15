package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.TriggerType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AggregationStateTest {

    @Test
    @DisplayName("should add data point and merge attributes")
    void shouldAddDataPoint() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        DataPoint initialDp = DataPoint.builder()
            .addAttribute("service.name", "api")
            .addAttribute("traceId", "trace-123")
            .timestamp(System.currentTimeMillis())
            .build();

        AggregationState state = new AggregationState(
            AggregationKey.from(initialDp, List.of("service.name")),
            System.currentTimeMillis(),
            config
        );

        DataPoint dp1 = createDataPoint("duration", "100");
        DataPoint dp2 = createDataPoint("duration", "50");

        AggregationState updated1 = state.addDataPoint(dp1);
        AggregationState updated2 = updated1.addDataPoint(dp2);

        assertEquals(2, updated2.getDataPoints().size());
        assertEquals("150.0", updated2.getMergedAttributes().get("duration"));
    }

    @Test
    @DisplayName("should convert to AggregatedSpan")
    void shouldConvertToAggregatedSpan() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        long startTime = System.currentTimeMillis();

        DataPoint initialDp = DataPoint.builder()
            .addAttribute("service.name", "api")
            .addAttribute("traceId", "trace-123")
            .timestamp(startTime)
            .build();

        AggregationState state = new AggregationState(
            AggregationKey.from(initialDp, List.of("service.name")),
            startTime,
            config
        );

        DataPoint dp = createDataPoint("status", "200");
        state = state.addDataPoint(dp);

        AggregatedSpan span = state.toAggregatedSpan(TriggerType.TIMEOUT);

        assertEquals("trace-123", span.getKey().getTraceId());
        assertTrue(span.getDuration() >= 0);
        assertEquals(TriggerType.TIMEOUT, span.getTriggerType());
    }

    private DataPoint createDataPoint(String key, String value) {
        return DataPoint.builder()
            .addAttribute(key, value)
            .timestamp(System.currentTimeMillis())
            .build();
    }
}
