package com.otel.gateway.config;

import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.WALFactory;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.UnsatisfiedDependencyException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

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
    @TestPropertySource(properties = {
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

    @Nested
    @TestPropertySource(properties = {
        "gateway.wal.type=redis",
        "gateway.wal.auto-partitioning=true",
        "gateway.wal.redis-host=localhost",
        "gateway.wal.redis-port=6379"
    })
    @SpringBootTest
    class AutoPartitioningWithoutInstanceIdTest {

        @Autowired(required = false)
        private PartitionManager partitionManager;

        @Test
        void testAutoPartitioning_withoutInstanceId_shouldFail() {
            assertNull(partitionManager,
                "PartitionManager should not be created without instanceId");
        }
    }
}
