package com.otel.gateway.config;

import com.otel.gateway.app.exporter.OTLPGrpcExporter;
import com.otel.gateway.app.exporter.OTLPGrpcExporterConfig;
import com.otel.gateway.app.service.IExporter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 导出器自动配置类.
 *
 * <p>根据配置创建相应的导出器Bean.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public final class ExporterAutoConfiguration {

    /** 默认OTLP gRPC端口. */
    private static final int DEFAULT_OTLP_PORT = 4317;

    /** 默认超时秒数. */
    private static final int DEFAULT_TIMEOUT_SECONDS = 30;

    /** 网关属性配置. */
    private final GatewayProperties properties;

    /**
     * 构造导出器自动配置.
     *
     * @param props 网关属性配置
     */
    public ExporterAutoConfiguration(final GatewayProperties props) {
        this.properties = props;
    }

    /**
     * 创建导出器Bean.
     *
     * @return 导出器实例
     */
    @Bean
    @ConditionalOnMissingBean
    public IExporter exporter() {
        if (properties.getExporters() == null
                || properties.getExporters().isEmpty()) {
            return null;
        }

        GatewayProperties.ExporterConfig config =
                properties.getExporters().get(0);
        IExporter exporter = createExporter(config);

        return exporter;
    }

    /**
     * 创建单个导出器.
     *
     * @param config 导出器配置
     * @return 导出器实例
     */
    private IExporter createExporter(
            final GatewayProperties.ExporterConfig config) {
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
     * 创建OTLP gRPC导出器.
     *
     * @param exporterConfig 导出器配置
     * @return OTLP gRPC导出器实例
     */
    private IExporter createOTLPGrpcExporter(
            final GatewayProperties.ExporterConfig exporterConfig) {
        OTLPGrpcExporterConfig config = createConfig(exporterConfig);
        return new OTLPGrpcExporter(config);
    }

    /**
     * 创建OTLP gRPC导出器配置.
     *
     * @param exporterConfig 导出器配置
     * @return OTLP gRPC导出器配置实例
     */
    private OTLPGrpcExporterConfig createConfig(
            final GatewayProperties.ExporterConfig exporterConfig) {
        String endpoint = exporterConfig.getEndpoint() != null
                ? exporterConfig.getEndpoint() : "localhost:4317";
        String timeoutStr = exporterConfig.getTimeout() != null
                ? exporterConfig.getTimeout() : "30s";

        try {
            if (endpoint == null || endpoint.isEmpty()) {
                throw new IllegalArgumentException(
                        "Endpoint cannot be null or empty");
            }

            String[] parts = endpoint.split(":");
            String host = parts[0];
            if (host.isEmpty()) {
                throw new IllegalArgumentException(
                        "Endpoint cannot have empty host");
            }
            int port = parts.length > 1
                    ? Integer.parseInt(parts[1]) : DEFAULT_OTLP_PORT;

            int timeout = DEFAULT_TIMEOUT_SECONDS;
            if (timeoutStr != null && !timeoutStr.isEmpty()
                    && timeoutStr.endsWith("s")) {
                timeout = Integer.parseInt(
                        timeoutStr.substring(0, timeoutStr.length() - 1));
            }

            try {
                return OTLPGrpcExporterConfig.builder()
                    .host(host)
                    .port(port)
                    .timeout(timeout)
                    .unit("SECONDS")
                    .build();
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                        "Invalid exporter configuration: " + e.getMessage(), e);
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Invalid exporter configuration: " + e.getMessage(), e);
        }
    }
}
