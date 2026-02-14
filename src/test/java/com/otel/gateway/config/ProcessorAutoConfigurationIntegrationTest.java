package com.otel.gateway.config;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.app.processor.SessionWindowProcessor;
import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.WindowEngineApp;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
class ProcessorAutoConfigurationIntegrationTest {
    
    @Autowired
    private ApplicationContext context;
    
    @Autowired(required = false)
    private WindowEngineApp windowEngineApp;
    
    @Autowired(required = false)
    private IWindower windower;
    
    @Test
    void shouldLoadWindowEngineAppBean() {
        assertNotNull(windowEngineApp, "WindowEngineApp bean should be loaded");
    }
    
    @Test
    void shouldLoadSessionWindowProcessor() {
        IProcessor<DataPoint> processor = context.getBean(SessionWindowProcessor.class);
        assertNotNull(processor, "SessionWindowProcessor should be loaded");
    }
    
    @Test
    void shouldLoadProcessorChain() {
        IProcessor<DataPoint> chain = context.getBean("processorChain", IProcessor.class);
        assertNotNull(chain, "ProcessorChain should be loaded");
        assertTrue(chain instanceof ProcessorChain, "Should be ProcessorChain instance");
    }
    
    @Test
    void windowEngineAppShouldUseProcessorChain() {
        assertNotNull(windowEngineApp, "WindowEngineApp should be available");
        
        DataPoint testData = createTestDataPoint();
        
        assertDoesNotThrow(() -> {
            windowEngineApp.process(testData).block();
        }, "WindowEngineApp should process data without error");
    }
    
    private DataPoint createTestDataPoint() {
        return DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .addAttribute("trace_id", "test-123")
            .traceData("test-trace-data".getBytes())
            .build();
    }
}
