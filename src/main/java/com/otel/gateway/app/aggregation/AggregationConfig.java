package com.otel.gateway.app.aggregation;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Configuration for span aggregation.
 * 
 * @since 1.0.0
 */
public class AggregationConfig {

    private final List<String> groupByAttributes;
    private final Duration maxWindowDuration;
    private final String endWindowAttribute;
    private final Map<String, MergeStrategy> attributeStrategies;

    public AggregationConfig(
        List<String> groupByAttributes,
        Duration maxWindowDuration,
        String endWindowAttribute,
        Map<String, MergeStrategy> attributeStrategies
    ) {
        this.groupByAttributes = List.copyOf(groupByAttributes);
        this.maxWindowDuration = maxWindowDuration;
        this.endWindowAttribute = endWindowAttribute;
        this.attributeStrategies = Map.copyOf(attributeStrategies);
    }

    public List<String> getGroupByAttributes() {
        return groupByAttributes;
    }

    public Duration getMaxWindowDuration() {
        return maxWindowDuration;
    }

    public String getEndWindowAttribute() {
        return endWindowAttribute;
    }

    public Map<String, MergeStrategy> getAttributeStrategies() {
        return attributeStrategies;
    }

    public enum MergeStrategy {
        KEEP_FIRST,   // 保留第一个
        KEEP_LAST,    // 保留最后一个（默认）
        SUM,          // 累加（数值型）
        CONCAT        // 拼接追加（字符串）
    }
}
