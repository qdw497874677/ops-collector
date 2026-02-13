package com.otel.gateway.config;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = TestApplication.class)
class GatewayPropertiesTest {
    
    @Autowired
    private GatewayProperties properties;
    
    @Test
    void testPropertiesLoaded() {
        assertNotNull(properties, "GatewayProperties should be loaded");
    }
    
    @Test
    void testReceiverConfiguration() {
        assertNotNull(properties.getReceivers().getOtlp(), 
            "OTLP receiver config should exist");
        assertEquals(4317, properties.getReceivers().getOtlp().getGrpc().getPort());
    }
}
