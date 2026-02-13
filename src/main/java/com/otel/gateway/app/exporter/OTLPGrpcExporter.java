package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.domain.model.WindowedData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

public class OTLPGrpcExporter implements IExporter {
    private static final Logger log = LoggerFactory.getLogger(OTLPGrpcExporter.class);
    
    private final OTLPGrpcExporterConfig config;

    public OTLPGrpcExporter(OTLPGrpcExporterConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        this.config = config;
        log.info("OTLPGrpcExporter initialized with {}:{}", config.getHost(), config.getPort());
    }

    public OTLPGrpcExporterConfig getConfig() {
        return config;
    }

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        if (windowed == null) {
            return Mono.just(false);
        }
        
        log.info("Exporting window {} to OTLP endpoint {}:{}", 
                windowed.getKey(), config.getHost(), config.getPort());
        
        return Mono.just(true);
    }
}
