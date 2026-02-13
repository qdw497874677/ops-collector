package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowedData;
import com.otel.gateway.domain.model.WindowType;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class OTLPGrpcExporterTest {

    @Test
    void testExporterExists() {
        assertDoesNotThrow(() -> {
            Class.forName("com.otel.gateway.app.exporter.OTLPGrpcExporter");
        });
    }

    @Test
    void testConstructorWithConfig() {
        OTLPGrpcExporterConfig config = new OTLPGrpcExporterConfig("localhost", 4317, 30, "s");
        
        OTLPGrpcExporter exporter = new OTLPGrpcExporter(config);
        
        assertNotNull(exporter);
        assertNotNull(exporter.getConfig());
        assertEquals(config, exporter.getConfig());
    }

    @Test
    void testConstructorWithNullConfig() {
        assertThrows(IllegalArgumentException.class, () -> {
            new OTLPGrpcExporter(null);
        });
    }

    @Test
    void testImplementsIExporter() {
        OTLPGrpcExporterConfig config = new OTLPGrpcExporterConfig("localhost", 4317, 30, "s");
        OTLPGrpcExporter exporter = new OTLPGrpcExporter(config);
        
        assertTrue(exporter instanceof IExporter);
    }

    @Test
    void testExportReturnsMono() {
        OTLPGrpcExporterConfig config = new OTLPGrpcExporterConfig("localhost", 4317, 30, "s");
        OTLPGrpcExporter exporter = new OTLPGrpcExporter(config);
        
        WindowKey key = new WindowKey("test-key");
        DataPoint dataPoint = new DataPoint.Builder()
                .timestamp(Instant.now().toEpochMilli())
                .build();
        WindowedData windowedData = new WindowedData(key, List.of(dataPoint), WindowType.SESSION_MERGED);
        
        Mono<Boolean> result = exporter.export(windowedData);
        
        assertNotNull(result);
        StepVerifier.create(result)
                .expectNextMatches(Boolean::booleanValue)
                .verifyComplete();
    }
}
