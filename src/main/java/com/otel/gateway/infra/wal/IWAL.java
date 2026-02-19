package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.model.Position;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * WAL (Write-Ahead Log) 接口.
 *
 * <p>COLA: Infrastructure层接口定义。提供异步的写前日志功能，用于数据持久化和恢复。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IWAL {

    /**
     * Appends data to WAL.
     *
     * @param data data to append
     * @return position after append
     * @throws WALFullException when WAL is full
     */
    CompletableFuture<Position> append(byte[] data);

    /**
     * Reads records from specified position.
     *
     * @param position start position
     * @param limit max records to read
     * @return list of records
     * @throws PositionNotFoundException when position not found
     */
    CompletableFuture<List<Record>> read(Position position, int limit);

    /**
     * Acknowledges up to specified position.
     *
     * <p>After acknowledgment, records before position can be cleaned.</p>
     *
     * @param position position to acknowledge
     * @return position after acknowledgment
     */
    CompletableFuture<Position> ack(Position position);

    /**
     * Saves state to WAL.
     *
     * @param key state key
     * @param state state data
     * @return completion signal
     */
    CompletableFuture<Void> saveState(String key, byte[] state);

    /**
     * Loads state from WAL.
     *
     * @param key state key
     * @return state data or null if not exists
     */
    CompletableFuture<byte[]> loadState(String key);

    /**
     * Gets WAL used size.
     *
     * @return used bytes
     */
    CompletableFuture<Long> getUsedSize();

    /**
     * Gets WAL max capacity.
     *
     * @return max capacity in bytes
     */
    CompletableFuture<Long> getMaxSize();

    /**
     * Closes WAL.
     *
     * <p>After close, no more read/write operations allowed.</p>
     *
     * @return completion signal
     */
    CompletableFuture<Void> close();

    /**
     * Gets WAL health status.
     *
     * @return health status info
     */
    CompletableFuture<HealthStatus> health();

    /**
     * Reads all WAL records.
     *
     * <p>Reads all records from position 0, returns reactive stream.</p>
     *
     * @return reactive stream of all records
     */
    Flux<Record> readAll();
}
