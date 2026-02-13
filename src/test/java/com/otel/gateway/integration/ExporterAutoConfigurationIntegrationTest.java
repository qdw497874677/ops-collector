package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.config.GatewayProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
class ExporterAutoConfigurationIntegrationTest {

    @Autowired
    private GatewayProperties properties;

    @Autowired(required = false)
    private Map<String, IExporter> exporters;

    @AfterAll
    static void cleanup() {
        GatewayApplication.stop();
    }

    @Test
    void testDefaultExporter() {
        assertNotNull(properties, "Properties should be loaded");
        assertTrue(exporters == null || exporters.isEmpty(), "No exporters should be created when no configuration");
    }

    @Nested
    @TestPropertySource(properties = {
        "gateway.exporters[0].type=otlp-grpc",
        "gateway.exporters[0].endpoint=localhost:5555"
    })
    class CustomExporterTest {

        @Autowired
        private GatewayProperties properties;

        @Autowired
        private Map<String, IExporter> exporters;

        @Test
        void testCustomExporter() {
            assertNotNull(properties, "Properties should be loaded");
            assertNotNull(exporters, "Exporters map should be created");
            assertFalse(exporters.isEmpty(), "Exporters should be created when configured");

            assertFalse(properties.getExporters().isEmpty(), "Exporters config should not be empty");
            assertEquals(1, properties.getExporters().size(), "Should have 1 exporter configured");

            GatewayProperties.ExporterConfig config = properties.getExporters().get(0);
            assertEquals("otlp-grpc", config.getType(), "Exporter type should be otlp-grpc");
            assertEquals("localhost:5555", config.getEndpoint(), "Exporter endpoint should be localhost:5555");
        }
    }
}
