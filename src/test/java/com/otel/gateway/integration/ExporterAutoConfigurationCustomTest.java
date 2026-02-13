package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.config.GatewayProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
@TestPropertySource(properties = {
    "gateway.exporters[0].type=otlp-grpc",
    "gateway.exporters[0].endpoint=localhost:5555"
})
class ExporterAutoConfigurationCustomTest {

    @Autowired
    private GatewayProperties properties;

    @Autowired(required = false)
    private Map<String, IExporter> exporters;

    @AfterAll
    static void cleanup() {
        GatewayApplication.stop();
    }

    @Test
    void testCustomExporter() {
        assertNotNull(properties, "Properties should be loaded");
        assertNotNull(exporters, "Exporters map should be created");
        assertFalse(exporters.isEmpty(), "At least one exporter should be configured");
        
        IExporter exporter = exporters.values().iterator().next();
        assertEquals("otlp-grpc", exporter.getName());
    }
}
