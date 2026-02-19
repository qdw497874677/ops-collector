package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.app.window.WindowedDataSerializer;
import com.otel.gateway.domain.model.WindowedData;
import com.otel.gateway.domain.repository.ITraceStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * SQLite exporter for WindowedData persistence.
 *
 * <h2>Responsibilities</h2>
 * <ul>
 *   <li>Serialize WindowedData to byte[]</li>
 *   <li>Call ITraceStorage for persistence</li>
 *   <li>Error handling: failures don't block main flow</li>
 * </ul>
 *
 * <h2>Use Cases</h2>
 * <ul>
 *   <li>Testing: persist window data for verification</li>
 *   <li>Offline analysis: export for trace analysis</li>
 *   <li>Data archiving: long-term storage of window data</li>
 * </ul>
 */
public final class SQLiteExporter implements IExporter {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(SQLiteExporter.class);

    private final ITraceStorage storage;

    public SQLiteExporter(final ITraceStorage storage) {
        if (storage == null) {
            throw new IllegalArgumentException("storage cannot be null");
        }
        this.storage = storage;
    }

    @Override
    public String getName() {
        return "sqlite";
    }

    @Override
    public Mono<Boolean> export(final WindowedData windowed) {
        if (windowed == null) {
            return Mono.just(false);
        }

        return Mono.fromCallable(
                () -> WindowedDataSerializer.serialize(windowed))
            .onErrorResume(e -> {
                LOGGER.warn(
                        "Failed to serialize windowed {}, skipping: {}",
                        windowed.getKey(),
                        e.getMessage());
                return Mono.just((byte[]) null);
            })
            .flatMap(serialized -> {
                if (serialized == null) {
                    return Mono.just(false);
                }
                return storage.save(windowed.getKey().getValue(), serialized)
                    .onErrorResume(e -> {
                        LOGGER.warn(
                                "Failed to save windowed {} to SQLite: {}",
                                windowed.getKey(),
                                e.getMessage());
                        return Mono.just(false);
                    });
            })
            .subscribeOn(Schedulers.boundedElastic());
    }
}
