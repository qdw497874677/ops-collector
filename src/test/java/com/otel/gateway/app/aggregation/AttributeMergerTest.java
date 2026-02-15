package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class AttributeMergerTest {

    @Test
    @DisplayName("KEEP_LAST should replace with new value")
    void keepLastShouldReplace() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("status", AggregationConfig.MergeStrategy.KEEP_LAST)
        );

        Map<String, String> current = Map.of("status", "200");
        DataPoint newPoint = createDataPoint("status", "500");

        Map<String, String> result = merger.merge(
            List.of(newPoint),
            current
        );

        assertEquals("500", result.get("status"));
    }

    @Test
    @DisplayName("KEEP_FIRST should keep initial value")
    void keepFirstShouldKeep() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("version", AggregationConfig.MergeStrategy.KEEP_FIRST)
        );

        Map<String, String> current = Map.of("version", "1.0");
        DataPoint newPoint = createDataPoint("version", "2.0");

        Map<String, String> result = merger.merge(
            List.of(newPoint),
            current
        );

        assertEquals("1.0", result.get("version"));
    }

    @Test
    @DisplayName("SUM should add numeric values")
    void sumShouldAdd() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        Map<String, String> current = Map.of("duration", "100");
        DataPoint newPoint = createDataPoint("duration", "50");

        Map<String, String> result = merger.merge(
            List.of(newPoint),
            current
        );

        assertEquals("150.0", result.get("duration"));
    }

    @Test
    @DisplayName("CONCAT should join with semicolon")
    void concatShouldJoin() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("errors", AggregationConfig.MergeStrategy.CONCAT)
        );

        Map<String, String> current = Map.of("errors", "error1");
        DataPoint newPoint = createDataPoint("errors", "error2");

        Map<String, String> result = merger.merge(
            List.of(newPoint),
            current
        );

        assertEquals("error1;error2", result.get("errors"));
    }

    @Test
    @DisplayName("should default to KEEP_LAST for unconfigured attributes")
    void shouldDefaultToKeepLast() {
        AttributeMerger merger = new AttributeMerger(Map.of());

        Map<String, String> current = Map.of("unconfigured", "old");
        DataPoint newPoint = createDataPoint("unconfigured", "new");

        Map<String, String> result = merger.merge(
            List.of(newPoint),
            current
        );

        assertEquals("new", result.get("unconfigured"));
    }

    @Test
    @DisplayName("CONCAT should limit length to prevent OOM")
    void concatShouldLimitLength() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("errors", AggregationConfig.MergeStrategy.CONCAT)
        );

        Map<String, String> current = Map.of("errors", "a".repeat(5000));
        DataPoint newPoint = createDataPoint("errors", "b".repeat(5000));

        Map<String, String> result = merger.merge(
            List.of(newPoint),
            current
        );

        String value = result.get("errors");
        assertTrue(value.length() <= 10000, "CONCAT result should be limited to 10000 chars, was: " + value.length());
        assertTrue(value.contains("[TRUNCATED]"), "Should indicate truncation, value: " + value.substring(value.length() - 20));
    }

    private DataPoint createDataPoint(String key, String value) {
        return DataPoint.builder()
            .attributes(Map.of(key, value))
            .timestamp(System.currentTimeMillis())
            .build();
    }
}
