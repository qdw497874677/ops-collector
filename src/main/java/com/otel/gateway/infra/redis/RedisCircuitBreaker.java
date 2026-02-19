package com.otel.gateway.infra.redis;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.function.Supplier;

/**
 * Redis circuit breaker.
 */
@Component
public final class RedisCircuitBreaker {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        RedisCircuitBreaker.class);
    private final CircuitBreaker circuitBreaker;

    public RedisCircuitBreaker() {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
            .slidingWindowSize(10)
            .failureRateThreshold(50)
            .waitDurationInOpenState(Duration.ofSeconds(30))
            .permittedNumberOfCallsInHalfOpenState(3)
            .build();

        this.circuitBreaker = CircuitBreaker.of("redis", config);
        LOGGER.info("RedisCircuitBreaker initialized");
    }

    public <T> T execute(final Supplier<T> supplier) {
        return CircuitBreaker.decorateSupplier(circuitBreaker, supplier)
            .get();
    }

    public CircuitBreaker.State getState() {
        return circuitBreaker.getState();
    }
}
