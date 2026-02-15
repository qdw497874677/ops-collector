package com.otel.gateway.config;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.SessionWindower;
import com.otel.gateway.app.window.Watermark;
import com.otel.gateway.app.aggregation.SpanAggregationEngine;
import com.otel.gateway.app.aggregation.AggregationConfig;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * 窗口自动配置类。
 *
 * <p>根据配置创建窗口相关的Bean，包括Watermark、SessionWindower或SpanAggregationEngine。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class WindowAutoConfiguration {

    /** 网关属性配置. */
    private final GatewayProperties properties;

    /**
     * 构造窗口自动配置。
     *
     * @param properties 网关属性配置
     */
    public WindowAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }

    /**
     * 创建水位线Bean。
     *
     * @return 水位线实例
     */
    @Bean
    public Watermark watermark() {
        var allowedLateness = properties.getWindow().getEngine().getWatermark().getAllowedLateness();
        return new Watermark(allowedLateness);
    }

    /**
     * 创建会话窗口器Bean。
     *
     * <p>当gateway.window.engine.type=session或未设置时创建（默认）。</p>
     *
     * @param watermark 水位线
     * @return 会话窗口器实例
     */
    @Bean
    @ConditionalOnProperty(prefix = "gateway.window.engine", name = "type", havingValue = "session", matchIfMissing = true)
    public IWindower<?> sessionWindower(Watermark watermark) {
        var sessionConfig = properties.getWindow().getEngine().getSession();
        var gap = sessionConfig.getGap();
        var maxDuration = sessionConfig.getMaxDuration();

        return new SessionWindower(gap, maxDuration, watermark);
    }
}
