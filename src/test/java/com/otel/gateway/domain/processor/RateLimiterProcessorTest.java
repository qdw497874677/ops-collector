package com.otel.gateway.domain.processor;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RateLimiterProcessorTest {

    private RateLimiterProcessor<DataPoint> processor;

    @BeforeEach
    void setUp() {
        processor = new RateLimiterProcessor<>(10.0);
    }

    @Test
    @DisplayName("should allow data under rate limit")
    void shouldAllowDataUnderRateLimit() {
        DataPoint dp = createDataPoint(1);

        StepVerifier.create(processor.process(dp))
            .expectNext(dp)
            .verifyComplete();
    }

    @Test
    @DisplayName("should drop data when rate limit exceeded")
    void shouldDropDataWhenRateLimitExceeded() {
        AtomicInteger successCount = new AtomicInteger(0);
        
        Flux.range(0, 20)
            .flatMap(i -> processor.process(createDataPoint(i)))
            .doOnNext(dp -> successCount.incrementAndGet())
            .blockLast(Duration.ofSeconds(2));

        assertTrue(successCount.get() <= 15, 
            "Expected <= 15 successful requests, got " + successCount.get());
    }

    @Test
    @DisplayName("should support configurable rate")
    void shouldSupportConfigurableRate() {
        RateLimiterProcessor<DataPoint> highRate = new RateLimiterProcessor<>(1000.0);
        assertEquals(1000.0, highRate.getRateLimit());
    }

    private DataPoint createDataPoint(int id) {
        return DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .traceData(new byte[]{(byte) id})
            .build();
    }
}
