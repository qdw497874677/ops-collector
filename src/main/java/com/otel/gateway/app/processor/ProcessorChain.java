package com.otel.gateway.app.processor;

import reactor.core.publisher.Mono;
import java.util.List;

public final class ProcessorChain<T> implements IProcessor<T> {

    private final List<IProcessor<T>> processors;

    public ProcessorChain(List<IProcessor<T>> processors) {
        if (processors == null) {
            throw new IllegalArgumentException("processors cannot be null");
        }
        this.processors = List.copyOf(processors);
    }

    @Override
    public Mono<T> process(T input) {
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
