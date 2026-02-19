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

    /** Logger. */
    private static final Logger LOGGER = LoggerFactory.getLogger(
        RedisCircuitBreaker.class);
    /** Sliding window size. */
    private static final int SLIDING_WINDOW_SIZE = 10;
    /** Failure rate threshold. */
    private static final int FAILURE_RATE_THRESHOLD = 50;
    /** Wait duration in open state in seconds. */
    private static final int WAIT_DURATION_SECONDS = 30;
    /** Permitted number of calls in half-open state. */
    private static final int PERMITTED_CALLS_IN_HALF_OPEN = 3;

    /** Circuit breaker. */
    private final CircuitBreaker circuitBreaker;

    /**
     * Constructor.
     */
    public RedisCircuitBreaker() {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
            .slidingWindowSize(SLIDING_WINDOW_SIZE)
            .failureRateThreshold(FAILURE_RATE_THRESHOLD)
            .waitDurationInOpenState(
                Duration.ofSeconds(WAIT_DURATION_SECONDS))
            .permittedNumberOfCallsInHalfOpenState(PERMITTED_CALLS_IN_HALF_OPEN)
            .build();

        this.circuitBreaker = CircuitBreaker.of("redis", config);
        LOGGER.info("RedisCircuitBreaker initialized");
    }

    /**
     * Execute with circuit breaker.
     *
     * @param supplier supplier
     * @param <T> return type
     * @return result
     */
    public <T> T execute(final Supplier<T> supplier) {
        return CircuitBreaker.decorateSupplier(circuitBreaker, supplier)
            .get();
    }

    /**
     * Get circuit breaker state.
     *
     * @return state
     */
    public CircuitBreaker.State getState() {
        return circuitBreaker.getState();
    }
}
