package com.otel.gateway.domain.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class RateLimiterProcessor<T> {

    private static final Logger logger = LoggerFactory.getLogger(RateLimiterProcessor.class);

    private final double rateLimit;
    private final Semaphore semaphore;
    private final AtomicLong lastRefillTime = new AtomicLong(System.nanoTime());
    private final int maxTokens;

    public RateLimiterProcessor(double rateLimit) {
        this(rateLimit, (int) Math.ceil(rateLimit));
    }

    public RateLimiterProcessor(double rateLimit, int maxTokens) {
        if (rateLimit <= 0) {
            throw new IllegalArgumentException("rateLimit must be positive");
        }
        this.rateLimit = rateLimit;
        this.maxTokens = Math.max(1, maxTokens);
        this.semaphore = new Semaphore(this.maxTokens);
    }

    public Mono<T> process(T input) {
        refillTokens();
        
        if (semaphore.tryAcquire()) {
            return Mono.justOrEmpty(input);
        }
        
        logger.debug("Rate limit exceeded, dropping data");
        return Mono.empty();
    }

    private void refillTokens() {
        long now = System.nanoTime();
        long last = lastRefillTime.get();
        long elapsedNanos = now - last;
        
        if (elapsedNanos >= TimeUnit.SECONDS.toNanos(1)) {
            if (lastRefillTime.compareAndSet(last, now)) {
                int tokensToAdd = (int) Math.min(
                    rateLimit * elapsedNanos / TimeUnit.SECONDS.toNanos(1),
                    maxTokens
                );
                semaphore.release(tokensToAdd - semaphore.availablePermits());
            }
        }
    }

    public double getRateLimit() {
        return rateLimit;
    }

    public int getAvailableTokens() {
        return semaphore.availablePermits();
    }
}
