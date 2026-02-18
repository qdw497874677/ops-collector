package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.AggregationConfig;
import com.otel.gateway.app.aggregation.SpanAggregationEngine;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

/**
 * 聚合自动配置类.
 *
 * <p>根据配置创建聚合引擎相关Bean.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
@ConditionalOnProperty(prefix = "gateway.window.engine", name = "type",
        havingValue = "aggregation")
public final class AggregationAutoConfiguration {

    /** 网关属性配置. */
    private final GatewayProperties properties;

    /**
     * 构造聚合自动配置.
     *
     * @param props 网关属性配置
     */
    public AggregationAutoConfiguration(final GatewayProperties props) {
        this.properties = props;
    }

    /**
     * 创建聚合配置Bean.
     *
     * @return AggregationConfig实例
     */
    @Bean
    public AggregationConfig aggregationConfig() {
        GatewayProperties.AggregationPropertiesConfig aggregationProps =
                properties.getAggregation();
        Map<String, AggregationConfig.MergeStrategy> strategies =
                convertStrategies(aggregationProps.getAttributeStrategies());

        return new AggregationConfig(
            aggregationProps.getGroupByAttributes(),
            aggregationProps.getMaxWindowDuration(),
            aggregationProps.getEndWindowAttribute(),
            strategies
        );
    }

    /**
     * 创建Span聚合引擎Bean.
     *
     * @param config 聚合配置
     * @return SpanAggregationEngine实例
     */
    @Bean
    public SpanAggregationEngine spanAggregationEngine(
            final AggregationConfig config) {
        return new SpanAggregationEngine(config);
    }

    /**
     * 转换合并策略配置.
     *
     * @param strategies 策略字符串映射
     * @return 合并策略映射
     */
    private Map<String, AggregationConfig.MergeStrategy> convertStrategies(
            final Map<String, String> strategies) {
        Map<String, AggregationConfig.MergeStrategy> result = new HashMap<>();

        if (strategies == null) {
            return result;
        }

        for (Map.Entry<String, String> entry : strategies.entrySet()) {
            String attribute = entry.getKey();
            String strategyStr = entry.getValue();

            if (strategyStr != null && !strategyStr.trim().isEmpty()) {
                AggregationConfig.MergeStrategy strategy =
                        parseMergeStrategy(strategyStr);
                result.put(attribute, strategy);
            }
        }

        return result;
    }

    /**
     * 解析合并策略字符串.
     *
     * @param strategyStr 策略字符串
     * @return 合并策略枚举值
     */
    private AggregationConfig.MergeStrategy parseMergeStrategy(
            final String strategyStr) {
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
                throw new IllegalArgumentException(
                        "Unknown merge strategy: " + strategyStr);
        }
    }
}
