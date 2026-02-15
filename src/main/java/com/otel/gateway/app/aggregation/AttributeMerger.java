package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.DataPoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AttributeMerger {

    private static final Logger logger = LoggerFactory.getLogger(AttributeMerger.class);

    private final Map<String, AggregationConfig.MergeStrategy> strategies;

    public AttributeMerger(Map<String, AggregationConfig.MergeStrategy> strategies) {
        this.strategies = Map.copyOf(strategies);
    }

    public Map<String, String> merge(
        List<DataPoint> dataPoints,
        Map<String, String> currentAttrs
    ) {
        Map<String, String> result = new HashMap<>(currentAttrs);

        for (DataPoint dp : dataPoints) {
            for (Map.Entry<String, String> entry : dp.getAttributes().entrySet()) {
                String attrName = entry.getKey();
                String newValue = entry.getValue();
                AggregationConfig.MergeStrategy strategy = strategies.getOrDefault(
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

    private String mergeByStrategy(
        String name,
        String newValue,
        String currentValue,
        AggregationConfig.MergeStrategy strategy
    ) {
        return switch (strategy) {
            case KEEP_FIRST -> currentValue != null ? currentValue : newValue;
            case KEEP_LAST -> newValue;
            case SUM -> {
                try {
                    double currentVal = currentValue != null ?
                        Double.parseDouble(currentValue) : 0.0;
                    double newVal = Double.parseDouble(newValue);
                    yield String.valueOf(currentVal + newVal);
                } catch (NumberFormatException e) {
                    logger.warn("Cannot apply SUM strategy for non-numeric attribute {}: " +
                        "falling back to KEEP_LAST", name);
                    yield newValue;
                }
            }
            case CONCAT -> {
                if (currentValue != null && !currentValue.isEmpty()) {
                    yield currentValue + ";" + newValue;
                } else {
                    yield newValue;
                }
            }
        };
    }
}
