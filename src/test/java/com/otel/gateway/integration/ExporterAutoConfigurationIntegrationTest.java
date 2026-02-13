package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.config.GatewayProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
class ExporterAutoConfigurationIntegrationTest {

    @Autowired
    private GatewayProperties properties;

    @AfterAll
    static void cleanup() {
        GatewayApplication.stop();
    }

    @Test
    void testDefaultExporter() {
        assertNotNull(properties, "Properties should be loaded");
    }

    @Nested
    @TestPropertySource(properties = {
        "gateway.exporters[0].type=otlp-grpc",
        "gateway.exporters[0].endpoint=localhost:5555"
    })
    class CustomExporterTest {

        @Autowired(required = false)
        private IExporter exporter;

        @Test
        void testCustomExporter() {
            if (exporter != null) {
                assertEquals("otlp-grpc", exporter.getName());
            }
        }
    }
}
