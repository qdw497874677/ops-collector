package com.otel.gateway.infra.sqlite;

import com.otel.gateway.domain.repository.ITraceStorage;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * SQLite implementation of trace storage.
 * Used for testing environment.
 */
public final class SQLiteTraceStorage implements ITraceStorage, AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        SQLiteTraceStorage.class);
    private static final int COLUMN_INDEX_TIMESTAMP = 3;

    private final Connection connection;
    private final String tableName;

    public SQLiteTraceStorage(final String jdbcUrl) {
        this(jdbcUrl, "traces");
    }

    public SQLiteTraceStorage(final String jdbcUrl, final String tableName) {
        this.tableName = tableName;
        try {
            this.connection = DriverManager.getConnection(jdbcUrl);
            initializeTable();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to connect to SQLite", e);
        }
    }

    private void initializeTable() throws SQLException {
        StringBuilder sql = new StringBuilder();
        sql.append("CREATE TABLE IF NOT EXISTS ");
        sql.append(tableName);
        sql.append(" (trace_id TEXT PRIMARY KEY, ");
        sql.append("span_data BLOB, timestamp BIGINT)");
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(sql.toString());
        }
    }

    @Override
    public Mono<Boolean> save(final String traceId, final byte[] spanData) {
        return Mono.fromCallable(() -> {
            StringBuilder sql = new StringBuilder();
            sql.append("INSERT OR REPLACE INTO ");
            sql.append(tableName);
            sql.append(" (trace_id, span_data, timestamp) VALUES (?, ?, ?)");
            try (PreparedStatement pstmt = connection.prepareStatement(
                    sql.toString())) {
                pstmt.setString(1, traceId);
                pstmt.setBytes(2, spanData);
                pstmt.setLong(COLUMN_INDEX_TIMESTAMP,
                    System.currentTimeMillis());
                return pstmt.executeUpdate() > 0;
            }
        }).subscribeOn(Schedulers.boundedElastic())
         .onErrorReturn(false);
    }

    @Override
    public Mono<byte[]> get(final String traceId) {
        return Mono.fromCallable(() -> {
            StringBuilder sql = new StringBuilder();
            sql.append("SELECT span_data FROM ");
            sql.append(tableName);
            sql.append(" WHERE trace_id = ?");
            try (PreparedStatement pstmt = connection.prepareStatement(
                    sql.toString())) {
                pstmt.setString(1, traceId);
                ResultSet rs = pstmt.executeQuery();
                if (rs.next()) {
                    return rs.getBytes("span_data");
                }
                return null;
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Flux<String> listTraces() {
        return Flux.<String>create(sink -> {
            StringBuilder sql = new StringBuilder();
            sql.append("SELECT trace_id FROM ");
            sql.append(tableName);
            sql.append(" ORDER BY timestamp DESC");
            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery(sql.toString())) {
                while (rs.next()) {
                    sink.next(rs.getString("trace_id"));
                }
                sink.complete();
            } catch (SQLException e) {
                sink.error(e);
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<Boolean> delete(final String traceId) {
        return Mono.fromCallable(() -> {
            StringBuilder sql = new StringBuilder();
            sql.append("DELETE FROM ");
            sql.append(tableName);
            sql.append(" WHERE trace_id = ?");
            try (PreparedStatement pstmt = connection.prepareStatement(
                    sql.toString())) {
                pstmt.setString(1, traceId);
                return pstmt.executeUpdate() > 0;
            }
        }).subscribeOn(Schedulers.boundedElastic())
         .onErrorReturn(false);
    }

    @Override
    @PreDestroy
    public void close() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
                LOGGER.info("SQLite connection closed");
            }
        } catch (SQLException e) {
            LOGGER.error("Failed to close connection", e);
        }
    }
}
