package com.otel.gateway.app.processor;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.processor.MemoryLimiterProcessor;
import reactor.core.publisher.Mono;

/**
 * MemoryLimiterProcessor 适配器.
 * 适配 Domain 层处理器到 IProcessor 接口.
 */
public final class MemoryLimiterProcessorAdapter
        implements IProcessor<DataPoint> {

    /** 默认检查间隔毫秒数. */
    private static final long DEFAULT_CHECK_INTERVAL_MS = 100L;

    /** 委托的内存限制处理器. */
    private final MemoryLimiterProcessor<DataPoint> delegate;

    /**
     * 构造适配器.
     * @param memoryLimitMiB 内存限制 MiB
     * @param softLimitMiB 软限制 MiB
     */
    public MemoryLimiterProcessorAdapter(final long memoryLimitMiB,
            final long softLimitMiB) {
        this(memoryLimitMiB, softLimitMiB, DEFAULT_CHECK_INTERVAL_MS);
    }

    /**
     * 构造适配器.
     * @param memoryLimitMiB 内存限制 MiB
     * @param softLimitMiB 软限制 MiB
     * @param checkIntervalMs 检查间隔毫秒
     */
    public MemoryLimiterProcessorAdapter(final long memoryLimitMiB,
            final long softLimitMiB, final long checkIntervalMs) {
        this.delegate = new MemoryLimiterProcessor<>(
                memoryLimitMiB, softLimitMiB, checkIntervalMs);
    }

    @Override
    public Mono<DataPoint> process(final DataPoint input) {
        return delegate.process(input);
    }
}
