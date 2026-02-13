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
        assertNotNull(exporters, "Exporters map should be created");
        
        if (properties.getExporters() == null || properties.getExporters().isEmpty()) {
            assertTrue(exporters.isEmpty(), "Exporters map should be empty when no exporters configured");
        }
    }
    
    @Nested
    @TestPropertySource(properties = {
        "gateway.exporters[0].type=otlp-grpc",
        "gateway.exporters[0].endpoint=localhost:5555"
    })
    class WithCustomExporter {
        
        @Autowired
        private GatewayProperties properties;
        
        @Autowired(required = false)
        private Map<String, IExporter> exporters;
        
        @Test
        void testCustomExporter() {
            assertNotNull(properties, "Properties should be loaded");
            assertNotNull(exporters, "Exporters map should be created");
            
            assertFalse(properties.getExporters().isEmpty(), "Exporters config should not be empty");
            assertEquals(1, properties.getExporters().size(), "Should have 1 exporter configured");
            
            GatewayProperties.ExporterConfig config = properties.getExporters().get(0);
            assertEquals("otlp-grpc", config.getType(), "Exporter type should be otlp-grpc");
            assertEquals("localhost:5555", config.getEndpoint(), "Exporter endpoint should be localhost:5555");
        }
    }
    
    @Nested
    @TestPropertySource(properties = {
        "gateway.exporters[0].type=otlp-grpc",
        "gateway.exporters[0].name=test-exporter",
        "gateway.exporters[0].endpoint=localhost:5555",
        "gateway.exporters[0].timeout=60s"
    })
    class WithAllProperties {
        
        @Autowired
        private GatewayProperties properties;
        
        @Autowired(required = false)
        private Map<String, IExporter> exporters;
        
        @Test
        void testExporterWithAllProperties() {
            assertNotNull(properties, "Properties should be loaded");
            assertNotNull(exporters, "Exporters map should be created");
            
            assertFalse(properties.getExporters().isEmpty(), "Exporters config should not be empty");
            assertEquals(1, properties.getExporters().size(), "Should have 1 exporter configured");
            
            GatewayProperties.ExporterConfig config = properties.getExporters().get(0);
            assertEquals("otlp-grpc", config.getType(), "Exporter type should be otlp-grpc");
            assertEquals("test-exporter", config.getName(), "Exporter name should be test-exporter");
            assertEquals("localhost:5555", config.getEndpoint(), "Exporter endpoint should be localhost:5555");
            assertEquals("60s", config.getTimeout(), "Exporter timeout should be 60s");
        }
    }
    
    @Nested
    @TestPropertySource(properties = {
        "gateway.exporters[0].type=otlp-grpc",
        "gateway.exporters[0].endpoint=localhost:5555",
        "gateway.exporters[1].type=otlp-grpc",
        "gateway.exporters[1].endpoint=localhost:6666"
    })
    class WithMultipleExporters {
        
        @Autowired
        private GatewayProperties properties;
        
        @Autowired(required = false)
        private Map<String, IExporter> exporters;
        
        @Test
        void testMultipleExporters() {
            assertNotNull(properties, "Properties should be loaded");
            assertNotNull(exporters, "Exporters map should be created");
            
            assertEquals(2, properties.getExporters().size(), "Should have 2 exporters configured");
            
            GatewayProperties.ExporterConfig config1 = properties.getExporters().get(0);
            assertEquals("otlp-grpc", config1.getType());
            assertEquals("localhost:5555", config1.getEndpoint());
            
            GatewayProperties.ExporterConfig config2 = properties.getExporters().get(1);
            assertEquals("otlp-grpc", config2.getType());
            assertEquals("localhost:6666", config2.getEndpoint());
        }
    }
}
