package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.AggregationConfig;
import com.otel.gateway.app.aggregation.SpanAggregationEngine;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
@ConditionalOnProperty(prefix = "gateway.aggregation", name = "enabled", havingValue = "true", matchIfMissing = false)
public class AggregationAutoConfiguration {

    private final GatewayProperties properties;

    public AggregationAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }

    @Bean
    public AggregationConfig aggregationConfig() {
        GatewayProperties.AggregationPropertiesConfig aggregationProps = properties.getAggregation();
        Map<String, AggregationConfig.MergeStrategy> strategies = convertStrategies(aggregationProps.getAttributeStrategies());
        
        return new AggregationConfig(
            aggregationProps.getGroupByAttributes(),
            aggregationProps.getMaxWindowDuration(),
            aggregationProps.getEndWindowAttribute(),
            strategies
        );
    }

    @Bean
    public SpanAggregationEngine spanAggregationEngine(AggregationConfig config) {
        return new SpanAggregationEngine(config);
    }

    private Map<String, AggregationConfig.MergeStrategy> convertStrategies(Map<String, String> strategies) {
        Map<String, AggregationConfig.MergeStrategy> result = new HashMap<>();
        
        if (strategies == null) {
            return result;
        }
        
        for (Map.Entry<String, String> entry : strategies.entrySet()) {
            String attribute = entry.getKey();
            String strategyStr = entry.getValue();
            
            if (strategyStr != null && !strategyStr.trim().isEmpty()) {
                AggregationConfig.MergeStrategy strategy = parseMergeStrategy(strategyStr);
                result.put(attribute, strategy);
            }
        }
        
        return result;
    }

    private AggregationConfig.MergeStrategy parseMergeStrategy(String strategyStr) {
        switch (strategyStr.toUpperCase().trim().replace("-", "_")) {
            case "KEEP_FIRST":
                return AggregationConfig.MergeStrategy.KEEP_FIRST;
            case "KEEP_LAST":
                return AggregationConfig.MergeStrategy.KEEP_LAST;
            case "SUM":
                return AggregationConfig.MergeStrategy.SUM;
            case "CONCAT":
                return AggregationConfig.MergeStrategy.CONCAT;
            default:
                throw new IllegalArgumentException("Unknown merge strategy: " + strategyStr);
        }
    }
}
