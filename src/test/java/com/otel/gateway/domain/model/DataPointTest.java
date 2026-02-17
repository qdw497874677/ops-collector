package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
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
        
        attrs.put("key2", "value2");
        
        assertFalse(point.getAttributes().containsKey("key2"));
        assertEquals(1, point.getAttributes().size());
    }
    
    @Test
    void testImmutableTraceData() {
        byte[] data = "original".getBytes();
        
        DataPoint point = DataPoint.builder()
            .traceData(data)
            .build();
        
        data[0] = 'X';
        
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
    @DisplayName("getTraceData should return defensive copy")
    void getTraceDataShouldReturnDefensiveCopy() {
        byte[] originalData = new byte[]{1, 2, 3, 4, 5};
        DataPoint dp = DataPoint.builder()
            .traceData(originalData)
            .timestamp(System.currentTimeMillis())
            .build();
        
        byte[] copy1 = dp.getTraceData();
        byte[] copy2 = dp.getTraceData();
        
        assertNotSame(originalData, copy1);
        assertNotSame(copy1, copy2);
        
        copy1[0] = 99;
        assertEquals(1, dp.getTraceData()[0]);
    }
    
    @Test
    void testTraceDataImmutability() {
        byte[] originalData = "test-trace".getBytes();
        DataPoint dataPoint = new DataPoint.Builder()
            .traceData(originalData)
            .build();

        byte[] firstAccess = dataPoint.getTraceData();
        firstAccess[0] = 'X';

        byte[] secondAccess = dataPoint.getTraceData();
        assertEquals('t', secondAccess[0]);

        assertNotSame(firstAccess, secondAccess);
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
        retrievedData[0] = 99;

        assertNotEquals(99, dataPoint.getTraceData()[0]);
        assertEquals(1, dataPoint.getTraceData()[0]);
    }
}
