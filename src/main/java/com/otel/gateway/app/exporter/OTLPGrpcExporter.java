package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.domain.model.WindowedData;
import reactor.core.publisher.Mono;

public class OTLPGrpcExporter implements IExporter {
    
    private final OTLPGrpcExporterConfig config;

    public OTLPGrpcExporter(OTLPGrpcExporterConfig config) {
        this.config = config;
    }

    public OTLPGrpcExporterConfig getConfig() {
        return config;
    }

    @Override
    public String getName() {
        return "otlp-grpc";
    }

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        return Mono.just(true);
    }
}
