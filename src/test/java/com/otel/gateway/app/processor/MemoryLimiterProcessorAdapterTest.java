package com.otel.gateway.app.processor;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.*;

class MemoryLimiterProcessorAdapterTest {

    @Test
    @DisplayName("should implement IProcessor interface")
    void shouldImplementIProcessorInterface() {
        MemoryLimiterProcessorAdapter adapter = new MemoryLimiterProcessorAdapter(100, 50);
        assertTrue(adapter instanceof IProcessor);
    }

    @Test
    @DisplayName("should wrap MemoryLimiterProcessor")
    void shouldWrapMemoryLimiterProcessor() {
        MemoryLimiterProcessorAdapter adapter = new MemoryLimiterProcessorAdapter(100, 50);
        
        DataPoint dp = DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .traceData(new byte[]{1, 2, 3})
            .build();

        StepVerifier.create(adapter.process(dp))
            .expectNext(dp)
            .verifyComplete();
    }
}
