package com.otel.gateway.config;

import com.otel.gateway.app.processor.ProcessorChainApp;
import com.otel.gateway.app.service.IProcessor;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import java.util.Collections;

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
    
    @Test
    @DisplayName("processorChain() should return empty chain when no processors configured")
    void testProcessorChainReturnsEmptyWhenNoProcessors() {
        GatewayProperties props = new GatewayProperties();
        props.setProcessors(Collections.emptyList());
        ProcessorAutoConfiguration config = new ProcessorAutoConfiguration(props);
        IProcessor result = config.processor();
        assertNotNull(result);
        assertTrue(result instanceof ProcessorChainApp);
    }
}
