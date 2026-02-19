package com.otel.gateway.app.service;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.WindowedData;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Window engine interface.
 * COLA: App layer interface definition.
 *
 * <p>This interface defines the core operations for streaming window
 * processing, used to window data streams.</p>
 *
 * <h2>Responsibilities</h2>
 * <ul>
 *   <li>Process continuous data streams and generate windowed results</li>
 *   <li>Maintain watermark position for late data handling</li>
 *   <li>Provide graceful shutdown mechanism</li>
 * </ul>
 *
 * <h2>Usage Example</h2>
 * <pre>{@code
 * IWindowEngine engine = serviceProvider.getWindowEngine();
 * Flux<WindowedData> windowed = engine.process(dataStream);
 * windowed.subscribe(data -> System.out.println("Window: " + data));
 * }</pre>
 *
 * <h2>Thread Safety</h2>
 * <p>Implementations of this interface are thread-safe. Multiple concurrent
 * calls to process() are supported.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IWindowEngine {
    /**
     * Process data stream and return windowed data.
     *
     * <p>This method receives a data point stream, performs windowing
     * according to the configured window strategy, and returns a
     * windowed data stream.</p>
     *
     * <h3>Parameter Validation</h3>
     * <ul>
 *   <li>stream must not be null, otherwise throws IllegalArgumentException</li>
 *   </ul>
     *
     * <h3>Behavior Characteristics</h3>
     * <ul>
 *   <li>Supports backpressure - strategy determined by implementation</li>
 *   <li>Triggers windows by time or count</li>
 *   <li>Handles out-of-order data (based on watermark mechanism)</li>
 *   </ul>
     *
     * @param stream input data stream, must not be null
     * @return windowed data stream, never returns null
     * @throws IllegalArgumentException if stream is null
     */
    Flux<WindowedData> process(Flux<DataPoint> stream);

    /**
     * Gets current watermark position.
     *
     * <p>Watermark represents the point in time that the system considers
     * fully processed. Data earlier than the watermark is considered late and
     * may be discarded or handled specially.</p>
     *
     * <h3>Return Value</h3>
     * <ul>
 *   <li>Returns current watermark timestamp in milliseconds</li>
 *   <li>Returns 0 if engine has not started</li>
 *   </ul>
     *
     * @return current watermark position timestamp in milliseconds
     */
    long getCurrentWatermark();

    /**
     * Closes the window engine gracefully.
     *
     * <p>Gracefully closes the window engine, performing the following:</p>
     * <ul>
 *   <li>Stop receiving new data</li>
 *   <li>Trigger all active windows to complete</li>
 *   <li>Release related resources</li>
 *   </ul>
     *
     * <h3>Shutdown Guarantees</h3>
     * <ul>
 *   <li>Received data will complete processing</li>
 *   <li>Triggered windows will not be dropped</li>
 *   <li>Idempotent operation, safe to call multiple times</li>
 *   </ul>
     *
     * @return completion signal, never returns null
     */
    Mono<Void> close();
}
