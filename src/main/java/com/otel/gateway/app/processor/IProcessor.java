package com.otel.gateway.app.processor;

import reactor.core.publisher.Mono;

/**
 * Unified processor interface, supporting chain-style processing
 *
 * <p>Each processor receives an input and returns a Mono-wrapped output.
 * Supports asynchronous processing and error propagation.</p>
 *
 * @param <T> Input and output type (supports stream transformation)
 */
public interface IProcessor<T> {

    /**
     * Process data and return result
     *
     * @param input Input data
     * @return Processed data, wrapped in Mono
     */
    Mono<T> process(T input);

    /**
     * Processor capability declaration
     *
     * @return Capability description
     */
    default Capabilities getCapabilities() {
        return new Capabilities(false);
    }

    /**
     * Capability description
     *
     * @param mutatesData Whether input data is modified
     */
    record Capabilities(
        boolean mutatesData  // Whether input data is modified
    ) { }
}
