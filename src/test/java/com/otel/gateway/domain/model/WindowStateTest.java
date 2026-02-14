package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import static org.junit.jupiter.api.Assertions.*;

import java.util.List;

class WindowStateTest {
    
    @Test
    @DisplayName("Constructor should create WindowState with given key")
    void testConstructor() {
        WindowKey key = new WindowKey("test-key");
        WindowState state = new WindowState(key);
        
        assertEquals(key, state.getKey());
        assertNotNull(state.getDataPoints());
        assertTrue(state.getDataPoints().isEmpty());
        assertEquals(0, state.getLastUpdate());
    }
    
    @Test
    @DisplayName("addDataPoint should add data point to list")
    void testAddDataPoint() {
        WindowState state = new WindowState(new WindowKey("test-key"));
        DataPoint point = DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .addAttribute("trace.id", "trace-123")
            .addAttribute("span.id", "span-456")
            .build();
        
        state.addDataPoint(point);
        
        assertEquals(1, state.getDataPoints().size());
        assertEquals(point, state.getDataPoints().get(0));
    }
    
    @Test
    @DisplayName("addDataPoint should add multiple data points")
    void testAddMultipleDataPoints() {
        WindowState state = new WindowState(new WindowKey("test-key"));
        
        DataPoint point1 = DataPoint.builder()
            .timestamp(1000L)
            .addAttribute("trace.id", "trace-1")
            .build();
        DataPoint point2 = DataPoint.builder()
            .timestamp(2000L)
            .addAttribute("trace.id", "trace-2")
            .build();
        
        state.addDataPoint(point1);
        state.addDataPoint(point2);
        
        assertEquals(2, state.getDataPoints().size());
    }
    
    @Test
    @DisplayName("getDataPoints() should return unmodifiable view")
    void testGetDataPointsReturnsUnmodifiable() {
        WindowState state = new WindowState(new WindowKey("test-key"));
        List<DataPoint> points = state.getDataPoints();
        
        assertThrows(UnsupportedOperationException.class, () -> points.add(DataPoint.builder().build()));
    }
    
    @Test
    @DisplayName("toString should contain key and data point count")
    void testToString() {
        WindowKey key = new WindowKey("test-key");
        WindowState state = new WindowState(key);
        
        String str = state.toString();
        assertTrue(str.contains("key="));
        assertTrue(str.contains("dataPoints=0"));
    }
}
