package com.otel.gateway.infra.memory;

import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.domain.model.Position;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Memory position repository implementation.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class MemoryPositionRepository implements IPositionRepository {

    /** Logger. */
    private static final Logger LOGGER = LoggerFactory.getLogger(
        MemoryPositionRepository.class);

    /** Last position. */
    private final AtomicReference<Position> lastPosition =
        new AtomicReference<>();

    @Override
    public CompletableFuture<Void> save(final Position position) {
        return CompletableFuture.runAsync(() -> {
            lastPosition.set(position);
            LOGGER.debug("Saved position: {}", position);
        });
    }

    @Override
    public CompletableFuture<Position> load() {
        return CompletableFuture.supplyAsync(() -> {
            Position pos = lastPosition.get();
            LOGGER.debug("Loaded position: {}", pos);
            return pos;
        });
    }

    @Override
    public Position last() {
        return lastPosition.get();
    }
}
