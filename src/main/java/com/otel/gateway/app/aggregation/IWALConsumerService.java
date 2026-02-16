package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import reactor.core.publisher.Flux;

/**
 * WAL Consumer Service Interface
 * COLA: Application Layer
 *
 * <p>Consumes data points from WAL and invokes window engine for aggregation.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IWALConsumerService {

    /**
     * Start consuming from WAL
     *
     * <p>Reads all records from WAL, deserializes to DataPoint, invokes window engine,
     * and returns aggregated result stream.</p>
     *
     * @return Flux of aggregated spans
     */
    Flux<AggregatedSpan> startConsumption();
}
