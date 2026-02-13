package com.otel.gateway.config;

import com.otel.gateway.app.service.IProcessor;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class ProcessorAutoConfigurationTest {
    
    @Autowired(required = false)
    private IProcessor processor;
    
    @Test
    void testProcessorBeanCreated() {
        assertNotNull(processor, "IProcessor bean should be created");
    }
    
    @Test
    void testProcessorType() {
        if (processor != null) {
            assertTrue(processor.getClass().getSimpleName().contains("Batch") ||
                      processor.getClass().getSimpleName().contains("Filter") ||
                      processor.getClass().getSimpleName().contains("Chain"));
        }
    }
}
