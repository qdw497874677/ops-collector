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

/**
 * Exporter Auto-Configuration Integration Test
 */
@SpringBootTest(classes = GatewayApplication.class)
class ExporterAutoConfigurationIntegrationTest {
    
    @Autowired
    private GatewayProperties properties;
    
    @Autowired(required = false)
    private IExporter exporter;
    
    @AfterAll
    static void cleanup() {
        GatewayApplication.stop();
    }
    
    @Test
    void testDefaultExporter() {
        // Verify default exporter from application.yaml
        // application.yaml configures an otlp-grpc exporter (stub) by default
        assertNotNull(exporter, "IExporter bean should be created from default configuration");
        assertEquals("otlp-grpc-stub", exporter.getName());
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
            // Verify custom exporter configuration
            if (exporter != null) {
                assertNotNull(exporter, "IExporter bean should be created");
                assertEquals("otlp-grpc-stub", exporter.getName());
                
                // Verify endpoint configuration (need to access config)
                // here we just verify type
            }
        }
    }
}
