package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.WindowedData;
import reactor.core.publisher.Flux;

/**
 * Window processing engine interface.
 *
 * <p>This interface defines the contract for window computation engines without
 * coupling to any specific persistence mechanism.</p>
 *
 * <p><b>Key Design Principles:</b></p>
 * <ul>
 *   <li>Pure computation: Stateless or uses local state only</li>
 *   <li>Reactive streaming: Non-blocking processing</li>
 *   <li>Technology agnostic: No dependency on Redis/SQLite/etc.</li>
 * </ul>
 *
 * <h3>Contract</h3>
 * <p>Implementations guarantee:</p>
 * <ul>
 *   <li>All input data points are eventually processed</li>
 *   <li>Windowing logic is deterministic and repeatable</li>
 *   <li>Late data handling respects watermark</li>
 * </ul>
 *
 * <h3>Separation of Concerns</h3>
 * <pre>
 * Domain Layer:   IWindowEngine (this interface) → Defines "what" to do
 * App Layer:      WindowEngineApp, SpanAggregationEngine → Implements "how" to do it
 * Infra Layer:    IWindowRepository, IWAL → Provides "where" to store state
 * Adapter Layer:   Receivers → Bridge external data to domain model
 * </pre>
 *
 * @param <T> Type of windowed data (e.g., Window, AggregatedSpan)
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IWindowEngine<T> {

    /**
     * Process a stream of data points.
     *
     * <p>This method initiates reactive stream processing. Implementations must:</p>
     * <ul>
     *   <li>Process all data points eventually (no drops)</li>
     *   <li>Handle backpressure gracefully</li>
     *   <li>Emit windowed data when windows trigger</li>
     *   <li>Filter late data based on watermark</li>
     * </ul>
     *
     * <p><b>Important:</b> This method must NOT depend on any persistence
     * mechanism. State management (if any) is implementation-specific.</p>
     *
     * @param stream Reactive stream of data points
     * @return Reactive stream of windowed data
     * @throws IllegalArgumentException if stream is null
     */
    Flux<T> process(Flux<DataPoint> stream);

    /**
     * Get current watermark for late data detection.
     *
     * <p>Watermark represents the "acceptable lateness" threshold.</p>
     * <p>Data with timestamp < (currentWatermark - allowedLateness)
     * is considered "late" and may be dropped.</p>
     *
     * @return Current watermark timestamp
     */
    long getCurrentWatermark();

    /**
     * Close the window engine gracefully.
     *
     * <p>Implementations must:</p>
     * <ul>
     *   <li>Complete all in-flight window processing</li>
     *   <li>Emit final windowed data</li>
     *   <li>Release resources</li>
     * </ul>
     *
     * @return Completion signal
     */
    reactor.core.publisher.Mono<Void> close();
}
