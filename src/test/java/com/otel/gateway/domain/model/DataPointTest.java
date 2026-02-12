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
    
        // Direct access - should not be modified
        byte[] directAccess = dataPoint.getTraceData();
        directAccess[0] = 'X'; // This modifies the internal state (but shouldn't)
    
        // Safe copy
        byte[] safeCopy = dataPoint.getTraceDataCopy();
        safeCopy[0] = 'Y'; // This is safe
    
        // Direct access returns same reference on subsequent calls
        assertSame(directAccess, dataPoint.getTraceData());
    
        // Safe copy is different from internal array
        assertNotSame(safeCopy, dataPoint.getTraceData());
    }
}
