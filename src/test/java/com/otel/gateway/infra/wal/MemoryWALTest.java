package com.otel.gateway.infra.wal;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class MemoryWALTest {
    @Test
    void testConstructor() {
        MemoryWAL wal = new MemoryWAL(1024 * 1024); // 1MB
        assertNotNull(wal);
    }

    @Test
    void testAppend() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024);
        byte[] data = "test".getBytes();
        Position pos = wal.append(data).get();
        assertNotNull(pos);
        assertTrue(pos.getSequence() >= 0);
    }

    @Test
    void testRead() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024);
        byte[] data1 = "test1".getBytes();
        byte[] data2 = "test2".getBytes();

        Position pos1 = wal.append(data1).get();
        Position pos2 = wal.append(data2).get();

        List<Record> records = wal.read(pos1, 10).get();
        assertEquals(2, records.size());
        assertArrayEquals(data1, records.get(0).getData());
        assertArrayEquals(data2, records.get(1).getData());
    }

    @Test
    void testHealth() throws Exception {
        MemoryWAL wal = new MemoryWAL(100);
        HealthStatus status = wal.health().get();
        assertTrue(status.isHealthy());
        assertEquals(0, status.getUsedSize());

        byte[] data = new byte[89];
        wal.append(data).get();
        status = wal.health().get();
        assertTrue(status.isHealthy());

        byte[] largeData = new byte[11];
        wal.append(largeData).get();
        status = wal.health().get();
        assertFalse(status.isHealthy());
    }
}
