package com.otel.gateway.app.processor;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class ProcessorChainTest {
    
    @Test
    void chainShouldExecuteProcessorsInOrder() {
        IProcessor<String> p1 = input -> Mono.just(input + "-1");
        IProcessor<String> p2 = input -> Mono.just(input + "-2");
        IProcessor<String> p3 = input -> Mono.just(input + "-3");
        
        ProcessorChain<String> chain = new ProcessorChain<>(List.of(p1, p2, p3));
        
        Mono<String> result = chain.process("test");
        
        assertEquals("test-1-2-3", result.block(), "Should execute in order");
    }
    
    @Test
    void chainWithEmptyListShouldReturnInput() {
        ProcessorChain<String> chain = new ProcessorChain<>(List.of());
        
        Mono<String> result = chain.process("test");
        
        assertEquals("test", result.block(), "Should return input unchanged");
    }
    
    @Test
    void chainWithSingleProcessor() {
        IProcessor<String> processor = input -> Mono.just(input.toUpperCase());
        
        ProcessorChain<String> chain = new ProcessorChain<>(List.of(processor));
        
        Mono<String> result = chain.process("test");
        
        assertEquals("TEST", result.block(), "Should execute single processor");
    }
    
    @Test
    void chainShouldPropagateError() {
        IProcessor<String> p1 = input -> Mono.just(input);
        IProcessor<String> p2 = input -> Mono.error(new RuntimeException("Processing failed"));
        
        ProcessorChain<String> chain = new ProcessorChain<>(List.of(p1, p2));
        
        Mono<String> result = chain.process("test");
        
        assertThrows(RuntimeException.class, () -> result.block(), "Should propagate error");
    }
    
    @Test
    void capabilitiesShouldIndicateMutationIfAnyProcessorMutates() {
        IProcessor<String> mutatingProcessor = new IProcessor<>() {
            @Override
            public Mono<String> process(String input) {
                return Mono.just(input);
            }
            
            @Override
            public Capabilities getCapabilities() {
                return new Capabilities(true);
            }
        };
        
        IProcessor<String> p1 = input -> Mono.just(input);
        IProcessor<String> p3 = input -> Mono.just(input);
        
        ProcessorChain<String> chain = new ProcessorChain<>(
            List.of(p1, mutatingProcessor, p3)
        );
        
        IProcessor.Capabilities caps = chain.getCapabilities();
        
        assertTrue(caps.mutatesData(), "Chain should indicate mutation if any processor mutates");
    }
}
