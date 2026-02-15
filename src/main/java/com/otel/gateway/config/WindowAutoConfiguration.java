package com.otel.gateway.config;

import com.otel.gateway.app.window.Watermark;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 窗口自动配置类。
 *
 * <p>创建窗口相关的通用Bean，包括Watermark。</p>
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
}
