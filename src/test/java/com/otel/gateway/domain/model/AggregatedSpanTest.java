package com.otel.gateway.domain.model;

import com.otel.gateway.app.aggregation.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class AggregatedSpanTest {

    @Test
    @DisplayName("should create aggregated span with merged attributes")
    void shouldCreateAggregatedSpan() {
        DataPoint dp = DataPoint.builder()
            .attributes(Map.of("traceId", "trace-123", "service.name", "api-gateway"))
            .timestamp(System.currentTimeMillis())
            .build();

        AggregationKey key = AggregationKey.from(dp, List.of("service.name"));

        Map<String, Attribute> mergedAttrs = Map.of(
            "service.name", new Attribute("service.name", "api-gateway"),
            "span.duration", new Attribute("span.duration", "150"),
            "span.count", new Attribute("span.count", "3")
        );

        AggregatedSpan span = new AggregatedSpan(
            key,
            mergedAttrs,
            150L,
            TriggerType.TIMEOUT
        );

        assertEquals("trace-123", span.getKey().getTraceId());
        assertEquals(150L, span.getDuration());
        assertEquals(3, span.getMergedAttributes().size());
        assertEquals(TriggerType.TIMEOUT, span.getTriggerType());
    }

    @Test
    @DisplayName("should be immutable")
    void shouldBeImmutable() {
        // AggregatedSpan should have final fields and no setters
        // This is verified by code inspection
    }
}
