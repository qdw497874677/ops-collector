package com.otel.gateway.app.service;

import com.otel.gateway.domain.model.WindowedData;
import reactor.core.publisher.Mono;

/**
 * Exporter interface.
 * Exports windowed data to external systems (SQLite, file, Kafka, etc.).
 *
 * <h2>Responsibilities</h2>
 * <ul>
 *   <li>Receive WindowedData and export to external systems</li>
 *   <li>Asynchronous processing, does not block main flow</li>
 *   <li>Error handling: export failure does not affect main flow</li>
 * </ul>
 *
 * <h2>Implementation Examples</h2>
 * <ul>
 *   <li>SQLiteExporter - Export to SQLite database</li>
 *   <li>FileExporter - Export to file</li>
 *   <li>KafkaExporter - Export to Kafka</li>
 *   <li>HttpExporter - Send via HTTP</li>
 * </ul>
 */
public interface IExporter {
    /**
     * Gets exporter name.
     *
     * @return exporter name (e.g., "logging", "sqlite")
     */
    String getName();

    /**
     * Exports windowed data.
     *
     * @param windowed windowed data
     * @return export success
     */
    Mono<Boolean> export(WindowedData windowed);
}
