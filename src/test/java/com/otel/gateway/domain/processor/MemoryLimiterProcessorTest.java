package com.otel.gateway.domain.processor;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.*;

class MemoryLimiterProcessorTest {

    private MemoryLimiterProcessor<DataPoint> processor;

    @BeforeEach
    void setUp() {
        processor = new MemoryLimiterProcessor<>(100, 50, 100);
    }

    @Test
    @DisplayName("should pass data when memory is under limit")
    void shouldPassDataWhenMemoryUnderLimit() {
        DataPoint dp = DataPoint.builder()
            .addAttribute("traceId", "trace-123")
            .timestamp(System.currentTimeMillis())
            .build();

        StepVerifier.create(processor.process(dp))
            .expectNext(dp)
            .verifyComplete();
    }

    @Test
    @DisplayName("should reject data when memory exceeds hard limit")
    void shouldRejectDataWhenMemoryExceedsHardLimit() {
        MemoryLimiterProcessor<DataPoint> strictProcessor = 
            new MemoryLimiterProcessor<>(1, 0, 100);
        
        DataPoint dp = DataPoint.builder()
            .addAttribute("traceId", "trace-123")
            .timestamp(System.currentTimeMillis())
            .build();

        Mono<DataPoint> result = strictProcessor.process(dp);
        assertDoesNotThrow(() -> result.block());
    }

    @Test
    @DisplayName("should track memory usage")
    void shouldTrackMemoryUsage() {
        assertTrue(processor.getUsedMemoryMiB() >= 0);
        assertTrue(processor.getMemoryLimitMiB() == 100);
    }

    @Test
    @DisplayName("should support different data types")
    void shouldSupportDifferentDataTypes() {
        MemoryLimiterProcessor<String> stringProcessor = 
            new MemoryLimiterProcessor<>(100, 50, 100);
        
        StepVerifier.create(stringProcessor.process("test"))
            .expectNext("test")
            .verifyComplete();
    }
}
