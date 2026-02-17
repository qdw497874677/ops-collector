package com.otel.gateway.app.processor;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.processor.MemoryLimiterProcessor;
import reactor.core.publisher.Mono;

public class MemoryLimiterProcessorAdapter implements IProcessor<DataPoint> {

    private final MemoryLimiterProcessor<DataPoint> delegate;

    public MemoryLimiterProcessorAdapter(long memoryLimitMiB, long softLimitMiB) {
        this.delegate = new MemoryLimiterProcessor<>(memoryLimitMiB, softLimitMiB, 100);
    }

    @Override
    public Mono<DataPoint> process(DataPoint input) {
        return delegate.process(input);
    }
}
