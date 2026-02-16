package com.otel.gateway.infra.redis;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RedisCircuitBreakerTest {

    private RedisCircuitBreaker circuitBreaker;

    @BeforeEach
    void setUp() {
        circuitBreaker = new RedisCircuitBreaker();
    }

    @Test
    void testExecute_withSuccess_shouldReturnResult() {
        String result = circuitBreaker.execute(() -> "success");
        assertEquals("success", result);
        assertEquals(CircuitBreaker.State.CLOSED, circuitBreaker.getState());
    }
}
