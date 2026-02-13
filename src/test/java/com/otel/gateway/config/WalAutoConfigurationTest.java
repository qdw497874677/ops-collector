package com.otel.gateway.config;

import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.WALFactory;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class WalAutoConfigurationTest {
    
    @Autowired(required = false)
    private IWAL wal;
    
    @Test
    void testWalBeanCreated() {
        assertNotNull(wal, "IWAL bean should be created");
    }
    
    @Test
    void testWalType() {
        if (wal != null) {
            assertTrue(wal.getClass().getSimpleName().contains("MemoryWAL") ||
                      wal.getClass().getSimpleName().contains("RedisWAL"));
        }
    }
    
    @Nested
    @org.springframework.test.context.TestPropertySource(properties = {
        "gateway.wal.receive.type=memory",
        "gateway.wal.receive.buffer-size=50000"
    })
    @SpringBootTest
    class MemoryConfigTest {
        
        @Autowired(required = false)
        private IWAL wal;
        
        @Test
        void testWalBeanCreatedWithMemoryConfig() {
            assertNotNull(wal, "IWAL bean should be created with memory config");
            assertTrue(wal.getClass().getSimpleName().contains("MemoryWAL"));
        }
    }
}
