package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.DataPoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 属性合并器.
 */
public final class AttributeMerger {
    /** 日志. */
    private static final Logger logger = LoggerFactory.getLogger(AttributeMerger.class);
    /** 最大拼接长度. */
    private static final int MAX_CONCAT_LENGTH = 10000;

    /** 属性合并策略Map. */
    private final Map<String, AggregationConfig.MergeStrategy> strategies;

    /**
     * 构造函数.
     * @param strategies 属性合并策略Map
     */
    public AttributeMerger(final Map<String, AggregationConfig.MergeStrategy> strategies) {
        this.strategies = Map.copyOf(strategies);
    }

    /**
     * 合并属性.
     * @param dataPoints 数据点列表
     * @param currentAttrs 当前属性Map
     * @return 合并后的属性Map
     */
    public Map<String, String> merge(
            final List<DataPoint> dataPoints,
            final Map<String, String> currentAttrs) {
        final Map<String, String> result = new HashMap<>(currentAttrs);

        for (final DataPoint dp : dataPoints) {
            for (final Map.Entry<String, String> entry : dp.getAttributes().entrySet()) {
                final String attrName = entry.getKey();
                final String newValue = entry.getValue();
                final AggregationConfig.MergeStrategy strategy = strategies.getOrDefault(
                    attrName,
                    AggregationConfig.MergeStrategy.KEEP_LAST
                );

                result.put(attrName, mergeByStrategy(
                    attrName,
                    newValue,
                    result.get(attrName),
                    strategy
                ));
            }
        }

        return result;
    }

    /**
     * 根据策略合并属性值.
     * @param name 属性名
     * @param newValue 新属性值
     * @param currentValue 当前属性值
     * @param strategy 合并策略
     * @return 合并后的属性值
     */
    private String mergeByStrategy(
            final String name,
            final String newValue,
            final String currentValue,
            final AggregationConfig.MergeStrategy strategy) {
        return switch (strategy) {
            case KEEP_FIRST -> currentValue != null ? currentValue : newValue;
            case KEEP_LAST -> newValue;
            case SUM -> {
                try {
                    final double currentVal = currentValue != null
                        ? Double.parseDouble(currentValue) : 0.0;
                    final double newVal = Double.parseDouble(newValue);
                    yield String.valueOf(currentVal + newVal);
                } catch (final NumberFormatException e) {
                    logger.warn(
                        "Cannot apply SUM strategy for non-numeric attribute {}: "
                        + "falling back to KEEP_LAST", name);
                    yield newValue;
                }
            }
            case CONCAT -> {
                final String merged;
                if (currentValue != null && !currentValue.isEmpty()) {
                    merged = currentValue + ";" + newValue;
                } else {
                    merged = newValue;
                }

                if (merged.length() > MAX_CONCAT_LENGTH) {
                    logger.warn(
                        "CONCAT result exceeds max length for {}, truncating", name);
                    final String truncationMarker = "...[TRUNCATED]";
                    final int maxLength = MAX_CONCAT_LENGTH - truncationMarker.length();
                    yield merged.substring(0, Math.max(0, maxLength)) + truncationMarker;
                }
                yield merged;
            }
        };
    }
}
