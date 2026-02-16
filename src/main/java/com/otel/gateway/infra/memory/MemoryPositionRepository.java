package com.otel.gateway.infra.memory;

import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.domain.model.Position;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 内存Position仓储实现
 * COLA: Infrastructure层实现
 *
 * <p>基于内存的Position存储，适用于单实例和测试环境。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class MemoryPositionRepository implements IPositionRepository {

    private static final Logger logger = LoggerFactory.getLogger(MemoryPositionRepository.class);

    private final AtomicReference<Position> lastPosition = new AtomicReference<>();

    @Override
    public CompletableFuture<Void> save(Position position) {
        return CompletableFuture.runAsync(() -> {
            lastPosition.set(position);
            logger.debug("Saved position: {}", position);
        });
    }

    @Override
    public CompletableFuture<Position> load() {
        return CompletableFuture.supplyAsync(() -> {
            Position pos = lastPosition.get();
            logger.debug("Loaded position: {}", pos);
            return pos;
        });
    }

    @Override
    public Position last() {
        return lastPosition.get();
    }
}
