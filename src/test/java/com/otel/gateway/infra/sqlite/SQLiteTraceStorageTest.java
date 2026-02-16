package com.otel.gateway.infra.sqlite;

import com.otel.gateway.domain.repository.ITraceStorage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TDD Test for SQLiteTraceStorage
 */
public class SQLiteTraceStorageTest {

    private ITraceStorage storage;
    private static final String TEST_DB = "jdbc:sqlite::memory:";

    @BeforeEach
    void setUp() {
        storage = new SQLiteTraceStorage(TEST_DB);
    }

    @AfterEach
    void tearDown() {
        if (storage instanceof SQLiteTraceStorage) {
            ((SQLiteTraceStorage) storage).close();
        }
    }

    @Test
    void testSaveAndRetrieve() {
        String traceId = "trace-123";
        byte[] spanData = "test span data".getBytes(StandardCharsets.UTF_8);

        StepVerifier.create(storage.save(traceId, spanData))
            .expectNext(true)
            .verifyComplete();

        StepVerifier.create(storage.get(traceId))
            .expectNextMatches(data -> new String(data, StandardCharsets.UTF_8).equals("test span data"))
            .verifyComplete();
    }

    @Test
    void testGetNonExistentTrace() {
        StepVerifier.create(storage.get("non-existent"))
            .verifyComplete();
    }

    @Test
    void testListTraces() {
        String trace1 = "trace-001";
        String trace2 = "trace-002";
        byte[] data1 = "data1".getBytes(StandardCharsets.UTF_8);
        byte[] data2 = "data2".getBytes(StandardCharsets.UTF_8);

        storage.save(trace1, data1).block();
        storage.save(trace2, data2).block();

        StepVerifier.create(storage.listTraces()
            .collectList())
            .expectNextMatches(list -> list.size() == 2 && list.contains(trace1) && list.contains(trace2))
            .verifyComplete();
    }

    @Test
    void testDelete() {
        String traceId = "trace-to-delete";
        byte[] data = "data".getBytes(StandardCharsets.UTF_8);

        StepVerifier.create(storage.save(traceId, data))
            .expectNext(true)
            .verifyComplete();

        StepVerifier.create(storage.delete(traceId))
            .expectNext(true)
            .verifyComplete();

        StepVerifier.create(storage.get(traceId))
            .verifyComplete();
    }

    @Test
    void testDeleteNonExistent() {
        StepVerifier.create(storage.delete("non-existent"))
            .expectNext(false)
            .verifyComplete();
    }

    @Test
    void shouldImplementAutoCloseable(@TempDir Path tempDir) {
        String dbPath = tempDir.resolve("test.db").toString();
        SQLiteTraceStorage storage = new SQLiteTraceStorage("jdbc:sqlite:" + dbPath);

        assertTrue(storage instanceof AutoCloseable,
            "SQLiteTraceStorage should implement AutoCloseable");

        storage.close();
    }

    @Test
    void shouldHaveCloseMethodWithPreDestroy(@TempDir Path tempDir) throws Exception {
        String dbPath = tempDir.resolve("test2.db").toString();
        SQLiteTraceStorage storage = new SQLiteTraceStorage("jdbc:sqlite:" + dbPath);

        assertDoesNotThrow(() -> storage.close());

        assertDoesNotThrow(() -> storage.close());
    }
}
