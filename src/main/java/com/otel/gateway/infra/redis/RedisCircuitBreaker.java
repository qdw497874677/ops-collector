package com.otel.gateway.infra.redis;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.function.Supplier;

@Component
public class RedisCircuitBreaker {

    private static final Logger logger = LoggerFactory.getLogger(RedisCircuitBreaker.class);
    private final CircuitBreaker circuitBreaker;

    public RedisCircuitBreaker() {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
            .slidingWindowSize(10)
            .failureRateThreshold(50)
            .waitDurationInOpenState(Duration.ofSeconds(30))
            .permittedNumberOfCallsInHalfOpenState(3)
            .build();

        this.circuitBreaker = CircuitBreaker.of("redis", config);
        logger.info("RedisCircuitBreaker initialized");
    }

    public <T> T execute(Supplier<T> supplier) {
        return CircuitBreaker.decorateSupplier(circuitBreaker, supplier).get();
    }

    public CircuitBreaker.State getState() {
        return circuitBreaker.getState();
    }
}
