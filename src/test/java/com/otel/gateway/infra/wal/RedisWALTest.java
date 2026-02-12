package com.otel.gateway.infra.wal;

import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.codec.RedisCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for RedisWAL using Mockito to mock Redis connections.
 * These tests can run without a real Redis instance.
 */
class RedisWALTest {
    
    @Mock
    private RedisClient mockRedisClient;
    
    @Mock
    private StatefulRedisConnection<String, byte[]> mockConnection;
    
    @Mock
    private RedisAsyncCommands<String, byte[]> mockCommands;
    
    private RedisWAL redisWAL;
    
    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        
        // Setup mock connection - must be configured before RedisWAL is created
        when(mockConnection.async()).thenReturn(mockCommands);
        when(mockRedisClient.connect(any(RedisCodec.class))).thenReturn(mockConnection);
    }
    
    @AfterEach
    void tearDown() {
        if (redisWAL != null) {
            try {
                redisWAL.close().get();
            } catch (Exception e) {
                // Ignore
            }
        }
    }
    
    @Test
    void testConstructorWithValidParameters() {
        // Should not throw
        assertDoesNotThrow(() -> {
            redisWAL = new RedisWAL(mockRedisClient, "localhost", 6379, "test", 1024 * 1024, null);
        });
        
        // Verify client was created (in constructor)
        verify(mockRedisClient, atLeastOnce()).connect(any(RedisCodec.class));
    }
    
    @Test
    void testConstructorWithNegativeMaxMemoryBytes() {
        Exception ex = assertThrows(IllegalArgumentException.class, () -> {
            redisWAL = new RedisWAL(mockRedisClient, "localhost", 6379, "test", -1, null);
        });
        
        assertTrue(ex.getMessage().contains("must be positive"));
    }
    
    @Test
    void testConstructorWithZeroMaxMemoryBytes() {
        Exception ex = assertThrows(IllegalArgumentException.class, () -> {
            redisWAL = new RedisWAL(mockRedisClient, "localhost", 6379, "test", 0, null);
        });
        
        assertTrue(ex.getMessage().contains("must be positive"));
    }
    
    @Test
    void testConstructorWithNullKeyPrefix() {
        // Should not throw - null keyPrefix is allowed, gets default
        assertDoesNotThrow(() -> {
            redisWAL = new RedisWAL(mockRedisClient, "localhost", 6379, null, 1024, null);
        });
    }
    
    @Test
    void testClose() throws Exception {
        redisWAL = new RedisWAL(mockRedisClient, "localhost", 6379, "test", 1024, null);
        redisWAL.close().get();
        
        // Verify close was called
        verify(mockConnection).close();
        verify(mockRedisClient).shutdown();
    }
    
    @Test
    void testHealthCheckWithPingFailure() throws Exception {
        RedisFuture<String> pingFuture = mockRedisFuture("FAIL");
        when(mockCommands.ping()).thenReturn(pingFuture);
        
        redisWAL = new RedisWAL(mockRedisClient, "localhost", 6379, "test", 1024, null);
        HealthStatus status = redisWAL.health().get();
        
        assertFalse(status.isHealthy());
        assertTrue(status.getMessage().contains("ping failed"));
    }
    
    @Test
    void testOperationAfterCloseThrowsException() throws Exception {
        redisWAL = new RedisWAL(mockRedisClient, "localhost", 6379, "test", 1024, null);
        redisWAL.close().get();
        
        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> {
            redisWAL.append("test".getBytes()).get();
        });
        
        assertTrue(ex.getMessage().contains("closed"));
    }
    
    @Test
    void testAsyncCreationWithMockedClient() throws Exception {
        CompletableFuture<RedisWAL> futureWal = RedisWAL.createAsync(mockRedisClient, "localhost", 6379, "test:wal", 1024, ForkJoinPool.commonPool());
        
        assertNotNull(futureWal);
        assertFalse(futureWal.isCompletedExceptionally());
        
        RedisWAL wal = futureWal.get(5, TimeUnit.SECONDS);
        assertNotNull(wal);
        
        redisWAL = wal;
        
        verify(mockRedisClient, atLeastOnce()).connect(any(RedisCodec.class));
    }
    
    // Helper methods
    
    @SuppressWarnings("unchecked")
    private <T> RedisFuture<T> mockRedisFuture(T value) {
        RedisFuture<T> mockFuture = mock(RedisFuture.class);
        CompletableFuture<T> completed = CompletableFuture.completedFuture(value);
        
        when(mockFuture.toCompletableFuture()).thenReturn(completed);
        
        // Mock CompletionStage methods by delegating to CompletableFuture
        when(mockFuture.thenApply(any())).thenAnswer(invocation -> {
            CompletableFuture<?> result = completed.thenApply(invocation.getArgument(0));
            return new CompletionStageWrapper<>(result);
        });
        
        when(mockFuture.thenCompose(any())).thenAnswer(invocation -> {
            CompletableFuture<?> result = completed.thenCompose(invocation.getArgument(0));
            return new CompletionStageWrapper<>(result);
        });
        
        when(mockFuture.exceptionally(any())).thenAnswer(invocation -> {
            CompletableFuture<?> result = completed.exceptionally(invocation.getArgument(0));
            return new CompletionStageWrapper<>(result);
        });
        
        return mockFuture;
    }
    
    @SuppressWarnings("unchecked")
    private static class CompletionStageWrapper<T> extends CompletableFuture<T> implements RedisFuture<T> {
        CompletionStageWrapper(CompletableFuture<T> future) {
            // Copy the completion state from the source future
            future.whenComplete((result, ex) -> {
                if (ex != null) {
                    this.completeExceptionally(ex);
                } else {
                    this.complete(result);
                }
            });
        }
        
        @Override
        public String getError() {
            return null;
        }
        
        @Override
        public boolean await(long timeout, java.util.concurrent.TimeUnit unit) throws InterruptedException {
            return true;
        }
    }
}
