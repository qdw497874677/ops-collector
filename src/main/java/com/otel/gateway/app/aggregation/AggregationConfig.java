package com.otel.gateway.app.aggregation;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Configuration for span aggregation.
 * @since 1.0.0
 */
public final class AggregationConfig {
    /** 分组属性列表. */
    private final List<String> groupByAttributes;
    /** 最大窗口持续时间. */
    private final Duration maxWindowDuration;
    /** 结束窗口属性名. */
    private final String endWindowAttribute;
    /** 属性合并策略Map. */
    private final Map<String, MergeStrategy> attributeStrategies;

    /**
     * 构造函数.
     * @param groupBy 分组属性列表
     * @param maxWindowDuration 最大窗口持续时间
     * @param endWindowAttr 结束窗口属性名
     * @param strategies 属性合并策略Map
     */
    public AggregationConfig(
            final List<String> groupBy,
            final Duration maxWindowDuration,
            final String endWindowAttr,
            final Map<String, MergeStrategy> strategies) {
        this.groupByAttributes = List.copyOf(groupBy);
        this.maxWindowDuration = maxWindowDuration;
        this.endWindowAttribute = endWindowAttr;
        this.attributeStrategies = Map.copyOf(strategies);
    }

    /**
     * 获取分组属性列表.
     * @return 分组属性列表
     */
    public List<String> getGroupByAttributes() {
        return groupByAttributes;
    }

    /**
     * 获取最大窗口持续时间.
     * @return 最大窗口持续时间
     */
    public Duration getMaxWindowDuration() {
        return maxWindowDuration;
    }

    /**
     * 获取结束窗口属性名.
     * @return 结束窗口属性名
     */
    public String getEndWindowAttribute() {
        return endWindowAttribute;
    }

    /**
     * 获取属性合并策略Map.
     * @return 属性合并策略Map
     */
    public Map<String, MergeStrategy> getAttributeStrategies() {
        return attributeStrategies;
    }

    /**
     * 属性合并策略枚举.
     */
    public enum MergeStrategy {
        /** 保留第一个. */
        KEEP_FIRST,
        /** 保留最后一个（默认）. */
        KEEP_LAST,
        /** 累加（数值型）. */
        SUM,
        /** 拼接追加（字符串）. */
        CONCAT
    }
}
