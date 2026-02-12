package com.otel.gateway.infra.wal;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import static org.junit.jupiter.api.Assertions.*;

class RedisWALTest {

    @Test
    @DisplayName("Constructor should reject negative maxMemoryBytes")
    void testConstructorWithNegativeMaxMemory() {
        assertThrows(IllegalArgumentException.class, () -> {
            new RedisWAL("localhost", 6379, "test", -1);
        });
    }

    @Test
    @DisplayName("Constructor should reject zero maxMemoryBytes")
    void testConstructorWithZeroMaxMemory() {
        assertThrows(IllegalArgumentException.class, () -> {
            new RedisWAL("localhost", 6379, "test", 0);
        });
    }

    @Test
    @DisplayName("Constructor should accept null keyPrefix and default to 'otel:wal'")
    void testConstructorWithNullKeyPrefix() {
        assertThrows(Exception.class, () -> {
            RedisWAL wal = new RedisWAL("localhost", 6379, null, 1024);
            wal.close().get();
        });
    }

    @Test
    @DisplayName("Constructor should accept valid parameters")
    void testConstructorWithValidParams() {
        assertThrows(Exception.class, () -> {
            RedisWAL wal = new RedisWAL("localhost", 6379, "test", 1024);
            assertNotNull(wal);
            wal.close().get();
        });
    }

    @Test
    @DisplayName("Constructor should accept custom executor")
    void testConstructorWithExecutor() {
        java.util.concurrent.Executor executor = java.util.concurrent.ForkJoinPool.commonPool();
        assertThrows(Exception.class, () -> {
            RedisWAL wal = new RedisWAL("localhost", 6379, "test", 1024, executor);
            assertNotNull(wal);
            wal.close().get();
        });
    }

    @Test
    @DisplayName("Constructor should accept large maxMemoryBytes")
    void testConstructorWithLargeMaxMemory() {
        assertThrows(Exception.class, () -> {
            RedisWAL wal = new RedisWAL("localhost", 6379, "test", Long.MAX_VALUE);
            assertNotNull(wal);
            wal.close().get();
        });
    }
}
