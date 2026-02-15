package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AggregationKeyTest {

    @Test
    @DisplayName("should extract key from DataPoint with groupBy attributes")
    void shouldExtractKeyFromDataPoint() {
        DataPoint dp = createDataPoint(
            "trace-123",
            Map.of("service.name", "api-gateway", "endpoint", "/users")
        );

        AggregationKey key = AggregationKey.from(dp, java.util.List.of("service.name", "endpoint"));

        assertEquals("trace-123", key.getTraceId());
        assertEquals("api-gateway", key.getGroupByValues().get("service.name"));
        assertEquals("/users", key.getGroupByValues().get("endpoint"));
    }

    @Test
    @DisplayName("should be equal when traceId and groupByValues match")
    void shouldBeEqualWhenMatch() {
        DataPoint dp1 = createDataPoint("trace-123",
            Map.of("service.name", "api-gateway"));
        DataPoint dp2 = createDataPoint("trace-123",
            Map.of("service.name", "api-gateway"));

        AggregationKey key1 = AggregationKey.from(dp1, java.util.List.of("service.name"));
        AggregationKey key2 = AggregationKey.from(dp2, java.util.List.of("service.name"));

        assertEquals(key1, key2);
        assertEquals(key1.hashCode(), key2.hashCode());
    }

    @Test
    @DisplayName("should not be equal when groupByValues differ")
    void shouldNotBeEqualWhenDiffer() {
        DataPoint dp1 = createDataPoint("trace-123",
            Map.of("service.name", "api-gateway"));
        DataPoint dp2 = createDataPoint("trace-123",
            Map.of("service.name", "user-service"));

        AggregationKey key1 = AggregationKey.from(dp1, java.util.List.of("service.name"));
        AggregationKey key2 = AggregationKey.from(dp2, java.util.List.of("service.name"));

        assertNotEquals(key1, key2);
    }

    private DataPoint createDataPoint(String traceId, Map<String, String> attributes) {
        Map<String, String> allAttrs = new java.util.HashMap<>(attributes);
        allAttrs.put("traceId", traceId);
        
        return DataPoint.builder()
            .attributes(allAttrs)
            .timestamp(System.currentTimeMillis())
            .build();
    }
}
