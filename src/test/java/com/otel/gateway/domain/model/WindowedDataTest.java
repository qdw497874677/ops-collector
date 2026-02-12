package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;

class WindowedDataTest {
    
    @Test
    void testConstructorWithData() {
        WindowKey key = new WindowKey("test-key");
        List<DataPoint> points = new ArrayList<>();
        points.add(DataPoint.builder().timestamp(100L).build());
        points.add(DataPoint.builder().timestamp(200L).build());
        
        WindowedData data = new WindowedData(key, points, WindowType.SESSION_MERGED);
        
        assertEquals(key, data.getKey());
        assertEquals(2, data.getDataPoints().size());
        assertEquals(WindowType.SESSION_MERGED, data.getType());
    }
    
    @Test
    void testConstructorWithNullData() {
        WindowKey key = new WindowKey("test-key");
        WindowedData data = new WindowedData(key, null, WindowType.SESSION_PARTIAL);
        
        assertEquals(key, data.getKey());
        assertTrue(data.getDataPoints().isEmpty());
        assertEquals(WindowType.SESSION_PARTIAL, data.getType());
    }
    
    @Test
    void testImmutableDataPoints() {
        List<DataPoint> originalPoints = new ArrayList<>();
        originalPoints.add(DataPoint.builder().timestamp(100L).build());
        
        WindowedData data = new WindowedData(
            new WindowKey("test"), 
            originalPoints, 
            WindowType.TUMBLING
        );
        
        // Modify original list
        originalPoints.add(DataPoint.builder().timestamp(200L).build());
        
        // WindowedData should not be affected
        assertEquals(1, data.getDataPoints().size());
    }
    
    @Test
    void testToString() {
        WindowKey key = new WindowKey("test-key");
        List<DataPoint> points = new ArrayList<>();
        points.add(DataPoint.builder().timestamp(100L).build());
        
        WindowedData data = new WindowedData(key, points, WindowType.CUSTOM);
        
        String str = data.toString();
        assertTrue(str.contains("test-key"));
        assertTrue(str.contains("dataPoints=1"));
        assertTrue(str.contains("CUSTOM"));
    }

    @Test
    void testEqualsAndHashCode() {
        WindowKey key1 = new WindowKey("trace-1");
        WindowKey key2 = new WindowKey("trace-1");
        WindowKey key3 = new WindowKey("trace-2");

        List<DataPoint> dataPoints = new ArrayList<>();
        dataPoints.add(DataPoint.builder().timestamp(100L).build());

        WindowedData wd1 = new WindowedData(key1, dataPoints, WindowType.SESSION_MERGED);
        WindowedData wd2 = new WindowedData(key2, dataPoints, WindowType.SESSION_MERGED);
        WindowedData wd3 = new WindowedData(key3, dataPoints, WindowType.SESSION_MERGED);
        WindowedData wd4 = new WindowedData(key1, dataPoints, WindowType.SESSION_PARTIAL);

        // Same key, dataPoints, type = equal
        assertEquals(wd1, wd2);
        assertEquals(wd1.hashCode(), wd2.hashCode());

        // Different key = not equal
        assertNotEquals(wd1, wd3);

        // Different type = not equal
        assertNotEquals(wd1, wd4);
    }
}
