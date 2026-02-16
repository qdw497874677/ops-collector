package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.domain.model.WindowedData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

/**
 * OTLP gRPC Exporter - STUB IMPLEMENTATION.
 *
 * <p><b>WARNING:</b> This is a stub implementation that does not actually
 * export data. It always returns success without performing any network I/O.</p>
 *
 * <p>Use this for testing and development only. For production, implement
 * actual gRPC export logic or use a different exporter.</p>
 *
 * @see IExporter
 */
public class OTLPGrpcExporter implements IExporter {

    private static final Logger log = LoggerFactory.getLogger(OTLPGrpcExporter.class);

    private final OTLPGrpcExporterConfig config;

    public OTLPGrpcExporter(OTLPGrpcExporterConfig config) {
        this.config = config;
    }

    public OTLPGrpcExporterConfig getConfig() {
        return config;
    }

    @Override
    public String getName() {
        return "otlp-grpc-stub";
    }

    /**
     * Exports windowed data via OTLP gRPC.
     *
     * <p><b>STUB IMPLEMENTATION:</b> This method does not perform actual export.
     * It logs a warning and returns success.</p>
     *
     * @param windowed The windowed data to export
     * @return Always returns {@code Mono.just(true)}
     */
    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        log.warn("OTLPGrpcExporter is a stub. Data not exported. windowKey={}, dataPoints={}",
                 windowed.getKey(), windowed.getDataPoints().size());
        return Mono.just(true);
    }
}
