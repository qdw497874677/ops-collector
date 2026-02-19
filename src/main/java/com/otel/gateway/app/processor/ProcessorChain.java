package com.otel.gateway.app.processor;

import reactor.core.publisher.Mono;
import java.util.List;

/**
 * 处理器链.
 *
 * @param <T> 处理的数据类型
 */
public final class ProcessorChain<T> implements IProcessor<T> {

    private final List<IProcessor<T>> processors;

    /**
     * 构造处理器链.
     *
     * @param processors 处理器列表
     * @throws IllegalArgumentException 如果 processors 为 null
     */
    public ProcessorChain(final List<IProcessor<T>> processors) {
        if (processors == null) {
            throw new IllegalArgumentException("processors cannot be null");
        }
        this.processors = List.copyOf(processors);
    }

    @Override
    public Mono<T> process(final T input) {
        Mono<T> result = Mono.just(input);

        for (IProcessor<T> processor : processors) {
            result = result.flatMap(processor::process);
        }

        return result;
    }

    @Override
    public Capabilities getCapabilities() {
        boolean mutates = processors.stream()
            .anyMatch(p -> p.getCapabilities().mutatesData());
        return new Capabilities(mutates);
    }
}
