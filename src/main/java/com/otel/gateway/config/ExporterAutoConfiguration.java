package com.otel.gateway.config;

import com.otel.gateway.app.exporter.OTLPGrpcExporter;
import com.otel.gateway.app.exporter.OTLPGrpcExporterConfig;
import com.otel.gateway.app.service.IExporter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class ExporterAutoConfiguration {

    private final GatewayProperties properties;

    public ExporterAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }

    @Bean
    @ConditionalOnMissingBean(name = "exporters")
    public Map<String, IExporter> exporters() {
        Map<String, IExporter> exporterMap = new HashMap<>();
        
        if (properties.getExporters() != null) {
            for (GatewayProperties.ExporterConfig exporterConfig : properties.getExporters()) {
                IExporter exporter = createExporter(exporterConfig);
                if (exporter != null) {
                    String name = exporterConfig.getName() != null ? exporterConfig.getName() : exporter.getName();
                    exporterMap.put(name, exporter);
                }
            }
        }
        
        return exporterMap;
    }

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

    private IExporter createOTLPGrpcExporter(GatewayProperties.ExporterConfig exporterConfig) {
        OTLPGrpcExporterConfig config = createConfig(exporterConfig);
        return new OTLPGrpcExporter(config);
    }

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
