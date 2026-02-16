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
 * SQLite实现的Trace存储
 * 用于测试环境，本地持久化trace数据
 */
public class SQLiteTraceStorage implements ITraceStorage, AutoCloseable {
    private static final Logger logger = LoggerFactory.getLogger(SQLiteTraceStorage.class);

    private final Connection connection;
    private final String tableName;

    public SQLiteTraceStorage(String jdbcUrl) {
        this(jdbcUrl, "traces");
    }

    public SQLiteTraceStorage(String jdbcUrl, String tableName) {
        this.tableName = tableName;
        try {
            this.connection = DriverManager.getConnection(jdbcUrl);
            initializeTable();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to connect to SQLite", e);
        }
    }

    private void initializeTable() throws SQLException {
        String sql = String.format(
            "CREATE TABLE IF NOT EXISTS %s (" +
            "trace_id TEXT PRIMARY KEY, " +
            "span_data BLOB, " +
            "timestamp BIGINT" +
            ")",
            tableName
        );
        try (Statement stmt = connection.createStatement()) {
            stmt.execute(sql);
        }
    }

    @Override
    public Mono<Boolean> save(String traceId, byte[] spanData) {
        return Mono.fromCallable(() -> {
            String sql = String.format(
                "INSERT OR REPLACE INTO %s (trace_id, span_data, timestamp) VALUES (?, ?, ?)",
                tableName
            );
            try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
                pstmt.setString(1, traceId);
                pstmt.setBytes(2, spanData);
                pstmt.setLong(3, System.currentTimeMillis());
                return pstmt.executeUpdate() > 0;
            }
        }).subscribeOn(Schedulers.boundedElastic())
         .onErrorReturn(false);
    }

    @Override
    public Mono<byte[]> get(String traceId) {
        return Mono.fromCallable(() -> {
            String sql = String.format("SELECT span_data FROM %s WHERE trace_id = ?", tableName);
            try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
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
            String sql = String.format("SELECT trace_id FROM %s ORDER BY timestamp DESC", tableName);
            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery(sql)) {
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
    public Mono<Boolean> delete(String traceId) {
        return Mono.fromCallable(() -> {
            String sql = String.format("DELETE FROM %s WHERE trace_id = ?", tableName);
            try (PreparedStatement pstmt = connection.prepareStatement(sql)) {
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
                logger.info("SQLite connection closed");
            }
        } catch (SQLException e) {
            logger.error("Failed to close connection", e);
        }
    }
}
