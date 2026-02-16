package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.repository.IReliableWAL;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import org.apache.commons.pool2.ObjectPool;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class RedisReliableWALTest {

    @Mock
    private ObjectPool<StatefulRedisConnection<String, byte[]>> pool;

    @Mock
    private StatefulRedisConnection<String, byte[]> connection;

    @Mock
    private RedisCommands<String, byte[]> commands;

    @Mock
    private ReliableWALMetrics metrics;

    private ReliableWALConfig config;

    @BeforeEach
    void setUp() throws Exception {
        config = new ReliableWALConfig();
        lenient().when(pool.borrowObject()).thenReturn(connection);
        lenient().when(connection.sync()).thenReturn(commands);
    }

    @Test
    @DisplayName("fetch should return null when queue is empty")
    void testFetchReturnsNullWhenQueueEmpty() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        when(commands.evalsha(anyString(), any(ScriptOutputType.class), any(String[].class), any()))
                .thenReturn(null);

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        IReliableWAL.FetchResult result = wal.fetch(0);

        assertNull(result);
    }

    @Test
    @DisplayName("fetch should return data when queue has items")
    void testFetchReturnsData() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        byte[] expectedData = "test-data".getBytes();
        Object[] mockResult = new Object[]{expectedData, "1234567890"};
        when(commands.evalsha(anyString(), any(ScriptOutputType.class), any(String[].class), any()))
                .thenReturn(mockResult);

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        IReliableWAL.FetchResult result = wal.fetch(0);

        assertNotNull(result);
        assertArrayEquals(expectedData, result.data());
        assertEquals(1234567890L, result.fetchTime());
        verify(metrics).recordFetch(0);
    }

    @Test
    @DisplayName("ack should return true on success")
    void testAckReturnsTrueOnSuccess() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        when(commands.evalsha(anyString(), any(ScriptOutputType.class), any(String[].class), any()))
                .thenReturn(1L);

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        boolean result = wal.ack(0, "test-data".getBytes());

        assertTrue(result);
        verify(metrics).recordAck(0);
    }

    @Test
    @DisplayName("ack should return false when not found")
    void testAckReturnsFalseWhenNotFound() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        when(commands.evalsha(anyString(), any(ScriptOutputType.class), any(String[].class), any()))
                .thenReturn(0L);

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        boolean result = wal.ack(0, "test-data".getBytes());

        assertFalse(result);
        verify(metrics).recordAckMiss(0);
    }

    @Test
    @DisplayName("recoverPending should return zero when no pending messages")
    void testRecoverPendingReturnsZero() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        int result = wal.recoverPending(0, System.currentTimeMillis() - 300000);

        assertEquals(0, result);
    }

    @Test
    @DisplayName("getPendingSize should return queue length")
    void testGetPendingSize() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        when(commands.llen(anyString())).thenReturn(10L);

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        long size = wal.getPendingSize(0);

        assertEquals(10L, size);
    }

    @Test
    @DisplayName("getPendingSize should return zero on error")
    void testGetPendingSizeOnError() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        when(commands.llen(anyString())).thenThrow(new RuntimeException("Redis error"));

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        long size = wal.getPendingSize(0);

        assertEquals(0L, size);
    }

    @Test
    @DisplayName("fetch should return empty on error")
    void testFetchReturnsEmptyOnError() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        when(commands.evalsha(anyString(), any(ScriptOutputType.class), any(String[].class), any()))
                .thenThrow(new RuntimeException("Redis error"));

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        IReliableWAL.FetchResult result = wal.fetch(0);

        assertNull(result);
        verify(metrics).recordFetchError(0);
    }

    @Test
    @DisplayName("ack should return false on error")
    void testAckReturnsFalseOnError() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        when(commands.evalsha(anyString(), any(ScriptOutputType.class), any(String[].class), any()))
                .thenThrow(new RuntimeException("Redis error"));

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        boolean result = wal.ack(0, "test-data".getBytes());

        assertFalse(result);
        verify(metrics).recordAckError(0);
    }

    @Test
    @DisplayName("recoverPending should return zero on error")
    void testRecoverPendingReturnsZeroOnError() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");
        when(commands.evalsha(anyString(), any(ScriptOutputType.class), any(String[].class), any()))
                .thenThrow(new RuntimeException("Redis error"));

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        int result = wal.recoverPending(0, System.currentTimeMillis() - 300000);

        assertEquals(0, result);
        verify(metrics).recordRecoveryError(0);
    }

    @Test
    @DisplayName("constructor should throw when script loading fails")
    void testConstructorThrowsOnScriptLoadError() throws Exception {
        when(commands.scriptLoad(anyString())).thenThrow(new RuntimeException("Script load failed"));

        assertThrows(RuntimeException.class, () -> new RedisReliableWAL(pool, config, metrics));
    }

    @Test
    @DisplayName("key should use configured prefix")
    void testKeyUsesConfiguredPrefix() throws Exception {
        when(commands.scriptLoad(anyString())).thenReturn("sha");

        config.setKeyPrefix("custom:prefix");

        RedisReliableWAL wal = new RedisReliableWAL(pool, config, metrics);

        assertEquals("custom:prefix:5", wal.key(5));
    }
}
