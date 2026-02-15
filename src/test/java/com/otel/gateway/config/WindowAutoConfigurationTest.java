package com.otel.gateway.config;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.Watermark;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@TestPropertySource(properties = {
    "gateway.window.engine.type=aggregation",
    "gateway.aggregation.group-by-attributes=service.name",
    "gateway.aggregation.max-window-duration=60s",
    "gateway.aggregation.end-window-attribute=window.end"
})
class WindowAutoConfigurationTest {
    
    @Autowired(required = false)
    private IWindower windower;
    
    @Autowired(required = false)
    private Watermark watermark;
    
    @Test
    void testWindowerBeanCreated() {
        assertNotNull(windower, "IWindower bean should be created when aggregation engine is enabled");
    }
    
    @Test
    void testWatermarkBeanCreated() {
        assertNotNull(watermark, "Watermark bean should be created");
    }
}
