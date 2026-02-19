package com.otel.gateway.app.service;

import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;

/**
 * Processor interface.
 * COLA: App layer interface definition.
 *
 * <p>This interface defines the core operations for data stream processing,
 * used to transform and process streaming data.</p>
 *
 * <h2>Responsibilities</h2>
 * <ul>
 *   <li>Receive and process continuous data point streams</li>
 *   <li>Transform, filter, or aggregate data</li>
 *   <li>Return processed data stream</li>
 * </ul>
 *
 * <h2>Usage Example</h2>
 * <pre>{@code
 * IProcessor processor = serviceProvider.getProcessor();
 * Flux<DataPoint> processed = processor.process(dataStream);
 * processed.subscribe(data -> System.out.println("Processed: " + data));
 * }</pre>
 *
 * <h2>Thread Safety</h2>
 * <p>Implementations of this interface should be thread-safe. Multiple
 * concurrent calls to process() are supported.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IProcessor {
    /**
     * Process data stream.
     *
     * <p>This method receives a data point stream, performs transformation,
     * filtering, or aggregation based on specific processing logic, and
     * returns the processed data stream.</p>
     *
     * <h3>Parameter Validation</h3>
     * <ul>
 *   <li>input must not be null, otherwise throws IllegalArgumentException</li>
 *   </ul>
     *
     * <h3>Behavior Characteristics</h3>
     * <ul>
 *   <li>Supports backpressure - strategy determined by implementation</li>
 *   <li>Maintains non-blocking characteristics of stream processing</li>
 *   <li>Supports reactive programming model</li>
 *   </ul>
     *
     * @param input input data stream, must not be null
     * @return processed data stream, never returns null
     * @throws IllegalArgumentException if input is null
     */
    Flux<DataPoint> process(Flux<DataPoint> input);
}
