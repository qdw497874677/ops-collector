package com.otel.gateway.app.exporter;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class LoggingExporterTest {
    
    @Test
    void testExporterExists() {
        // Test implementation class exists
        assertDoesNotThrow(() -> {
            Class.forName("com.otel.gateway.app.exporter.LoggingExporter");
        });
    }
}
