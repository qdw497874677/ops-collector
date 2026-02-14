package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import java.util.HashMap;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class DataPointTest {
    
    @Test
    void testCreateWithBuilder() {
        DataPoint point = DataPoint.builder()
            .timestamp(12345L)
            .traceData("test-data".getBytes())
            .addAttribute("service", "api")
            .addAttribute("env", "prod")
            .build();
        
        assertEquals(12345L, point.getTimestamp());
        assertEquals("test-data", new String(point.getTraceData()));
        assertEquals("api", point.getAttributes().get("service"));
        assertEquals("prod", point.getAttributes().get("env"));
    }
    
    @Test
    void testImmutableAttributes() {
        Map<String, String> attrs = new HashMap<>();
        attrs.put("key", "value");
        
        DataPoint point = DataPoint.builder()
            .attributes(attrs)
            .build();
        
        // Modify original map
        attrs.put("key2", "value2");
        
        // DataPoint should not be affected
        assertFalse(point.getAttributes().containsKey("key2"));
        assertEquals(1, point.getAttributes().size());
    }
    
    @Test
    void testImmutableTraceData() {
        byte[] data = "original".getBytes();
        
        DataPoint point = DataPoint.builder()
            .traceData(data)
            .build();
        
        // Modify original array
        data[0] = 'X';
        
        // DataPoint should not be affected
        assertEquals('o', point.getTraceData()[0]);
    }
    
    @Test
    void testDefaultValues() {
        DataPoint point = DataPoint.builder().build();
        
        assertEquals(0, point.getTimestamp());
        assertEquals(0, point.getTraceData().length);
        assertTrue(point.getAttributes().isEmpty());
    }
    
    @Test
    void testTraceDataImmutability() {
        byte[] originalData = "test-trace".getBytes();
        DataPoint dataPoint = new DataPoint.Builder()
            .traceData(originalData)
            .build();

        // getTraceData() returns a copy - modifying it doesn't affect DataPoint
        byte[] firstAccess = dataPoint.getTraceData();
        firstAccess[0] = 'X';

        // Second access returns a new copy with original data
        byte[] secondAccess = dataPoint.getTraceData();
        assertEquals('t', secondAccess[0]);

        // Safe copy also returns a copy
        byte[] safeCopy = dataPoint.getTraceDataCopy();
        safeCopy[0] = 'Y';

        // Both methods return copies, different from internal array
        assertNotSame(firstAccess, secondAccess);
        assertNotSame(safeCopy, dataPoint.getTraceData());
    }
    
    @Test
    void testDataPointImmutability() {
        byte[] originalData = new byte[]{1, 2, 3, 4, 5};
        DataPoint dataPoint = DataPoint.builder()
            .attributes(Map.of())
            .timestamp(1000L)
            .traceData(originalData)
            .build();

        byte[] retrievedData = dataPoint.getTraceData();
        retrievedData[0] = 99; // Try to modify

        // Should NOT affect the original DataPoint
        assertNotEquals(99, dataPoint.getTraceData()[0]);
        assertEquals(1, dataPoint.getTraceData()[0]);
    }
}
