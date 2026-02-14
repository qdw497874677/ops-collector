package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.processor.BatchProcessorApp;
import com.otel.gateway.app.processor.FilterProcessorApp;
import com.otel.gateway.app.processor.ProcessorChainApp;
import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.config.GatewayProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
class ProcessorAutoConfigurationIntegrationTest {
    
    @Autowired
    private GatewayProperties properties;
    
    @Autowired(required = false)
    private IProcessor processor;
    
    @AfterAll
    static void cleanup() {
        GatewayApplication.stop();
    }
    
    @Test
    void testDefaultProcessor() {
        assertNotNull(properties, "GatewayProperties should be autowired");
        
        List<GatewayProperties.ProcessorConfig> processors = properties.getProcessors();
        assertNotNull(processors, "Processors should not be null");
        assertFalse(processors.isEmpty(), "Processors should be configured by default");
        
        assertNotNull(processor, "IProcessor bean should be created from default configuration");
        
        GatewayProperties.ProcessorConfig firstConfig = processors.get(0);
        assertEquals("batch", firstConfig.getType(), "First processor should be batch type");
        assertInstanceOf(BatchProcessorApp.class, processor, 
            "First processor in config should be created, which is BatchProcessorApp");
    }
    
    @Nested
    @TestPropertySource(properties = {
        "gateway.processors[0].type=batch",
        "gateway.processors[0].name=BatchProcessor",
        "gateway.processors[0].config.max_wait=5s",
        "gateway.processors[0].config.max_batch_size=1000"
    })
    class BatchProcessorTest {
        
        @Autowired(required = false)
        private IProcessor processor;
        
        @Test
        void testBatchProcessor() {
            assertNotNull(processor, "IProcessor bean should be created");
            assertInstanceOf(BatchProcessorApp.class, processor, 
                "Processor should be BatchProcessorApp instance");
        }
    }
    
    @Nested
    @TestPropertySource(properties = {
        "gateway.processors[0].type=filter",
        "gateway.processors[0].name=EnvFilter",
        "gateway.processors[0].config.expression=true"
    })
    class FilterProcessorTest {
        
        @Autowired(required = false)
        private IProcessor processor;
        
        @Test
        void testFilterProcessor() {
            assertNotNull(processor, "IProcessor bean should be created");
            assertInstanceOf(FilterProcessorApp.class, processor, 
                "Processor should be FilterProcessorApp instance");
        }
    }
    
    @Nested
    @TestPropertySource(properties = {
        "gateway.processors[0].type=attribute-filter",
        "gateway.processors[0].name=AttributeFilter",
        "gateway.processors[0].config.expression=true"
    })
    class AttributeFilterProcessorTest {
        
        @Autowired(required = false)
        private IProcessor processor;
        
        @Test
        void testAttributeFilterProcessor() {
            assertNotNull(processor, "IProcessor bean should be created");
            assertInstanceOf(FilterProcessorApp.class, processor, 
                "Processor should be FilterProcessorApp instance");
        }
    }
    
    @Nested
    @TestPropertySource(properties = {
        "gateway.processors[0].type=chain",
        "gateway.processors[0].name=ProcessorChain"
    })
    class ProcessorChainTest {
        
        @Autowired(required = false)
        private IProcessor processor;
        
        @Test
        void testProcessorChain() {
            assertNotNull(processor, "IProcessor bean should be created");
            assertInstanceOf(ProcessorChainApp.class, processor, 
                "Processor should be ProcessorChainApp instance");
            
            ProcessorChainApp chain = (ProcessorChainApp) processor;
            assertFalse(chain.isShortCircuit(), "Short circuit should be false by default");
        }
    }
    
    @Nested
    @TestPropertySource(properties = {
        "gateway.processors[0].type=chain",
        "gateway.processors[0].name=ProcessorChain",
        "gateway.processors[0].config.processors[0].ref=batch_processor",
        "gateway.processors[0].config.processors[0].type=batch",
        "gateway.processors[0].config.processors[1].ref=filter_processor",
        "gateway.processors[0].config.processors[1].type=filter"
    })
    class ProcessorChainWithMultipleProcessorsTest {
        
        @Autowired(required = false)
        private IProcessor processor;
        
        @Test
        void testProcessorChainWithMultipleProcessors() {
            assertNotNull(processor, "ProcessorChain should be created");
            assertInstanceOf(ProcessorChainApp.class, processor, 
                "Processor should be ProcessorChainApp instance");
            
            ProcessorChainApp chain = (ProcessorChainApp) processor;
            assertNotNull(chain.getProcessors(), "Processors list should not be null");
            assertFalse(chain.getProcessors().isEmpty(), "Processors list should not be empty");
            assertTrue(chain.getProcessors().size() >= 2, 
                "Processor chain should contain at least 2 processors");
        }
    }
}
