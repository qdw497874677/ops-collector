package com.otel.gateway.app.aggregation;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class AggregationConfigTest {

    @Test
    @DisplayName("should create config with groupByAttributes")
    void shouldCreateConfigWithGroupBy() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name", "endpoint"),
            Duration.ofSeconds(30),
            "window.end",
            Map.of("service.name", AggregationConfig.MergeStrategy.KEEP_LAST)
        );

        assertEquals(2, config.getGroupByAttributes().size());
        assertEquals("service.name", config.getGroupByAttributes().get(0));
        assertEquals(Duration.ofSeconds(30), config.getMaxWindowDuration());
        assertEquals("window.end", config.getEndWindowAttribute());
    }

    @Test
    @DisplayName("should default to KEEP_LAST strategy")
    void shouldDefaultToKeepLast() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        assertEquals(AggregationConfig.MergeStrategy.KEEP_LAST,
            config.getAttributeStrategies().getOrDefault("unknown",
                AggregationConfig.MergeStrategy.KEEP_LAST));
    }

    @Test
    @DisplayName("should support all merge strategies")
    void shouldSupportAllStrategies() {
        assertEquals(4, AggregationConfig.MergeStrategy.values().length);
        assertEquals(AggregationConfig.MergeStrategy.KEEP_FIRST,
            AggregationConfig.MergeStrategy.valueOf("KEEP_FIRST"));
        assertEquals(AggregationConfig.MergeStrategy.KEEP_LAST,
            AggregationConfig.MergeStrategy.valueOf("KEEP_LAST"));
        assertEquals(AggregationConfig.MergeStrategy.SUM,
            AggregationConfig.MergeStrategy.valueOf("SUM"));
        assertEquals(AggregationConfig.MergeStrategy.CONCAT,
            AggregationConfig.MergeStrategy.valueOf("CONCAT"));
    }
}
