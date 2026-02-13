package com.otel.gateway.config;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.Watermark;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class WindowAutoConfigurationTest {
    
    @Autowired(required = false)
    private IWindower windower;
    
    @Autowired(required = false)
    private Watermark watermark;
    
    @Test
    void testWindowerBeanCreated() {
        assertNotNull(windower, "IWindower bean should be created");
    }
    
    @Test
    void testWatermarkBeanCreated() {
        assertNotNull(watermark, "Watermark bean should be created");
    }
}
