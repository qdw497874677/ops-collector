package com.otel.gateway.app.processor;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import static org.junit.jupiter.api.Assertions.*;

class IProcessorTest {
    
    @Test
    void interfaceShouldExist() {
        // Verify interface can create implementation class
        IProcessor<String> processor = input -> Mono.just(input.toUpperCase());
        
        assertNotNull(processor, "Processor should be created");
    }
    
    @Test
    void processShouldReturnMono() {
        IProcessor<String> processor = input -> Mono.just(input + "-processed");
        
        Mono<String> result = processor.process("test");
        
        assertNotNull(result, "Process should return Mono");
        assertEquals("test-processed", result.block(), "Result should be processed");
    }
    
    @Test
    void capabilitiesShouldHaveDefault() {
        IProcessor<String> processor = input -> Mono.just(input);
        
        IProcessor.Capabilities caps = processor.getCapabilities();
        
        assertNotNull(caps, "Capabilities should not be null");
        assertFalse(caps.mutatesData(), "Default should not mutate data");
    }
}
