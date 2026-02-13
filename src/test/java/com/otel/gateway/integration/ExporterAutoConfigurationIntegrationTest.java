package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.config.GatewayProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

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
}
