package com.otel.gateway.config;

import com.otel.gateway.app.exporter.OTLPGrpcExporter;
import com.otel.gateway.app.service.IExporter;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class ExporterAutoConfigurationTest {

    @Autowired(required = false)
    private Map<String, IExporter> exporters;

    @Test
    void testExporterBeanCreated() {
        assertNotNull(exporters, "Exporters map should be created");
    }

    @Test
    void testExporterType() {
        if (exporters != null && !exporters.isEmpty()) {
            IExporter exporter = exporters.values().iterator().next();
            assertTrue(exporter instanceof OTLPGrpcExporter);
        }
    }
}
