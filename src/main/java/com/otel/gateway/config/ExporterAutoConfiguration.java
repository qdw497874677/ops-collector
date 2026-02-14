package com.otel.gateway.config;

import com.otel.gateway.app.exporter.OTLPGrpcExporter;
import com.otel.gateway.app.exporter.OTLPGrpcExporterConfig;
import com.otel.gateway.app.service.IExporter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 导出器自动配置类。
 *
 * <p>根据配置创建相应的导出器Bean。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class ExporterAutoConfiguration {

    /** 网关属性配置. */
    private final GatewayProperties properties;

    /**
     * 构造导出器自动配置。
     *
     * @param properties 网关属性配置
     */
    public ExporterAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }

    /**
     * 创建导出器Bean。
     *
     * @return 导出器实例
     */
    @Bean
    @ConditionalOnMissingBean
    public IExporter exporter() {
        if (properties.getExporters() == null || properties.getExporters().isEmpty()) {
            return null;
        }
        
        GatewayProperties.ExporterConfig config = properties.getExporters().get(0);
        IExporter exporter = createExporter(config);
        
        return exporter;
    }

    /**
     * 创建单个导出器。
     *
     * @param config 导出器配置
     * @return 导出器实例
     */
    private IExporter createExporter(GatewayProperties.ExporterConfig config) {
        String type = config.getType();
        if (type == null || type.trim().isEmpty()) {
            return null;
        }

        switch (type.toLowerCase()) {
            case "otlp-grpc":
                return createOTLPGrpcExporter(config);
            default:
                return null;
        }
    }

    /**
     * 创建OTLP gRPC导出器。
     *
     * @param exporterConfig 导出器配置
     * @return OTLP gRPC导出器实例
     */
    private IExporter createOTLPGrpcExporter(GatewayProperties.ExporterConfig exporterConfig) {
        OTLPGrpcExporterConfig config = createConfig(exporterConfig);
        return new OTLPGrpcExporter(config);
    }

    /**
     * 创建OTLP gRPC导出器配置。
     *
     * @param exporterConfig 导出器配置
     * @return OTLP gRPC导出器配置实例
     */
    private OTLPGrpcExporterConfig createConfig(GatewayProperties.ExporterConfig exporterConfig) {
        String endpoint = exporterConfig.getEndpoint() != null ? exporterConfig.getEndpoint() : "localhost:4317";
        String timeoutStr = exporterConfig.getTimeout() != null ? exporterConfig.getTimeout() : "30s";

        try {
            if (endpoint == null || endpoint.isEmpty()) {
                throw new IllegalArgumentException("Endpoint cannot be null or empty");
            }
            
            String[] parts = endpoint.split(":");
            String host = parts[0];
            if (host.isEmpty()) {
                throw new IllegalArgumentException("Endpoint cannot have empty host");
            }
            int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 4317;

            int timeout = 30;
            if (timeoutStr != null && !timeoutStr.isEmpty() && timeoutStr.endsWith("s")) {
                timeout = Integer.parseInt(timeoutStr.substring(0, timeoutStr.length() - 1));
            }

            try {
                return OTLPGrpcExporterConfig.builder()
                    .host(host)
                    .port(port)
                    .timeout(timeout)
                    .unit("SECONDS")
                    .build();
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid exporter configuration: " + e.getMessage(), e);
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid exporter configuration: " + e.getMessage(), e);
        }
    }
}
