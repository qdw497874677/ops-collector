package com.otel.gateway.infra.wal;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WALFactoryTest {
    
    @Test
    void testCreateMemoryWAL() {
        WALConfig config = WALConfig.builder()
            .maxMemoryBytes(1024 * 1024)
            .build();
        
        IWAL wal = WALFactory.create(WALFactory.WALType.MEMORY, config);
        
        assertNotNull(wal);
        assertTrue(wal instanceof MemoryWAL);
        
        wal.close();
    }
    
    @Test
    void testCreateWithNullTypeThrowsException() {
        WALConfig config = WALConfig.builder().build();
        
        assertThrows(NullPointerException.class, () -> {
            WALFactory.create(null, config);
        });
    }
    
    @Test
    void testWALTypeEnum() {
        assertEquals(2, WALFactory.WALType.values().length);
        assertEquals("MEMORY", WALFactory.WALType.MEMORY.name());
        assertEquals("REDIS", WALFactory.WALType.REDIS.name());
    }
}
