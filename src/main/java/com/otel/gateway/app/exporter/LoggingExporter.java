package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.domain.model.WindowedData;
import reactor.core.publisher.Mono;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class LoggingExporter implements IExporter {
    private static final Logger log = LoggerFactory.getLogger(LoggingExporter.class);
    
    @Override
    public String getName() {
        return "logging";
    }
    
    @Override
    public Mono<Boolean> export(WindowedData data) {
        log.info("Exporter: {} - Window: {}, Points: {}", 
            getName(),
            data.getKey(), 
            data.getDataPoints().size());
        data.getDataPoints().forEach(point -> {
            log.debug("  - Attributes: {}, Timestamp: {}", 
                point.getAttributes(), 
                point.getTimestamp());
        });
        return Mono.just(true);
    }
}
