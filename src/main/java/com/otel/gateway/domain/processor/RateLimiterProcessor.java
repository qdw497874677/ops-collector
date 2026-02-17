package com.otel.gateway.domain.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 速率限制处理器.
 * 基于令牌桶算法限制数据处理速率.
 *
 * @param <T> 处理的数据类型
 */
public final class RateLimiterProcessor<T> {

    /** 日志记录器. */
    private static final Logger LOGGER =
            LoggerFactory.getLogger(RateLimiterProcessor.class);

    /** 速率限制值. */
    private final double rateLimit;

    /** 信号量. */
    private final Semaphore semaphore;

    /** 上次填充时间. */
    private final AtomicLong lastRefillTime =
            new AtomicLong(System.nanoTime());

    /** 最大令牌数. */
    private final int maxTokens;

    /**
     * 构造速率限制处理器.
     * @param limit 每秒限制数
     */
    public RateLimiterProcessor(final double limit) {
        this(limit, (int) Math.ceil(limit));
    }

    /**
     * 构造速率限制处理器.
     * @param limit 每秒限制数
     * @param tokens 最大令牌数
     */
    public RateLimiterProcessor(final double limit, final int tokens) {
        if (limit <= 0) {
            throw new IllegalArgumentException("rateLimit must be positive");
        }
        this.rateLimit = limit;
        this.maxTokens = Math.max(1, tokens);
        this.semaphore = new Semaphore(this.maxTokens);
    }

    /**
     * 处理数据.
     * @param input 输入数据
     * @return 处理结果，超限返回空
     */
    public Mono<T> process(final T input) {
        refillTokens();

        if (semaphore.tryAcquire()) {
            return Mono.justOrEmpty(input);
        }

        LOGGER.debug("Rate limit exceeded, dropping data");
        return Mono.empty();
    }

    /**
     * 填充令牌.
     */
    private void refillTokens() {
        long now = System.nanoTime();
        long last = lastRefillTime.get();
        long elapsedNanos = now - last;

        if (elapsedNanos >= TimeUnit.SECONDS.toNanos(1)) {
            if (lastRefillTime.compareAndSet(last, now)) {
                int tokensToAdd = (int) Math.min(
                        rateLimit * elapsedNanos
                                / TimeUnit.SECONDS.toNanos(1),
                        maxTokens);
                semaphore.release(tokensToAdd);
            }
        }
    }

    /**
     * 获取速率限制值.
     * @return 速率限制值
     */
    public double getRateLimit() {
        return rateLimit;
    }

    /**
     * 获取可用令牌数.
     * @return 可用令牌数
     */
    public int getAvailableTokens() {
        return semaphore.availablePermits();
    }
}
