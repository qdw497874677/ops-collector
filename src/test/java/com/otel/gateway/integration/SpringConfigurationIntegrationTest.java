package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.config.GatewayProperties;
import com.otel.gateway.infra.wal.IWAL;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
class SpringConfigurationIntegrationTest {

    @Autowired
    private GatewayProperties properties;

    @Autowired(required = false)
    private IWindower windower;

    @Autowired
    private IWAL wal;

    @Test
    void testPropertiesLoaded() {
        assertNotNull(properties, "Properties should be loaded");
        assertNotNull(properties.getReceivers(), "Receivers config should exist");
        assertEquals(4317, properties.getReceivers().getOtlp().getGrpc().getPort());
        assertEquals(4318, properties.getReceivers().getOtlp().getHttp().getPort());
    }

    @Test
    void testWindowConfiguration() {
        assertNotNull(properties.getWindow(), "Window config should exist");
        assertEquals("session", properties.getWindow().getEngine().getType());

        if ("aggregation".equals(properties.getWindow().getEngine().getType())) {
            assertNotNull(windower, "IWindower bean should be created when aggregation engine is enabled");
        } else {
            assertNull(windower, "IWindower bean should not be created for session engine type (not implemented)");
        }
    }

    @Test
    void testWalConfiguration() {
        assertNotNull(wal, "IWAL bean should be created");
        assertNotNull(properties.getWal(), "WAL config should exist");
        assertEquals("memory", properties.getWal().getReceive().getType());
    }
}
