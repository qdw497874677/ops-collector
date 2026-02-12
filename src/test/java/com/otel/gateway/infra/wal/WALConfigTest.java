package com.otel.gateway.infra.wal;

import org.junit.jupiter.api.Test;
import java.util.concurrent.ForkJoinPool;
import static org.junit.jupiter.api.Assertions.*;

class WALConfigTest {
    
    @Test
    void testBuilderWithDefaults() {
        WALConfig config = WALConfig.builder().build();
        
        assertEquals("localhost", config.getHost());
        assertEquals(6379, config.getPort());
        assertEquals("otel:wal", config.getKeyPrefix());
        assertEquals(1024 * 1024 * 1024, config.getMaxMemoryBytes());
    }
    
    @Test
    void testBuilderWithCustomValues() {
        WALConfig config = WALConfig.builder()
            .host("redis.example.com")
            .port(6380)
            .keyPrefix("custom:prefix")
            .maxMemoryBytes(512 * 1024 * 1024)
            .executor(ForkJoinPool.commonPool())
            .build();
        
        assertEquals("redis.example.com", config.getHost());
        assertEquals(6380, config.getPort());
        assertEquals("custom:prefix", config.getKeyPrefix());
        assertEquals(512 * 1024 * 1024, config.getMaxMemoryBytes());
        assertNotNull(config.getExecutor());
    }
    
    @Test
    void testBuilderWithNegativeMemoryThrowsException() {
        assertThrows(IllegalArgumentException.class, () -> {
            WALConfig.builder()
                .maxMemoryBytes(-1)
                .build();
        });
    }
}
