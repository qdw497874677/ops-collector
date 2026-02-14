package com.otel.gateway.domain.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class WindowTest {
    
    @Test
    void testConstructor() {
        WindowKey key = new WindowKey("test-key");
        long startTime = 1000L;
        List<DataPoint> points = new ArrayList<>();
        points.add(DataPoint.builder().timestamp(1500L).build());
        
        Window window = new Window(key, startTime, points);
        
        assertEquals(key, window.getKey());
        assertEquals(startTime, window.getStartTime());
        assertEquals(1, window.getDataPoints().size());
    }
    
    @Test
    void testConstructorWithNullDataPoints() {
        Window window = new Window(
            new WindowKey("test"),
            1000L,
            null
        );
        
        assertTrue(window.getDataPoints().isEmpty());
    }
    
    @Test
    void testGetLastUpdateTimeWithData() {
        List<DataPoint> points = new ArrayList<>();
        points.add(DataPoint.builder().timestamp(1000L).build());
        points.add(DataPoint.builder().timestamp(2000L).build());
        points.add(DataPoint.builder().timestamp(3000L).build());
        
        Window window = new Window(new WindowKey("test"), 500L, points);
        
        assertEquals(3000L, window.getLastUpdateTime());
    }
    
    @Test
    void testGetLastUpdateTimeWithoutData() {
        Window window = new Window(
            new WindowKey("test"),
            1000L,
            new ArrayList<>()
        );
        
        assertEquals(1000L, window.getLastUpdateTime());
    }
    
    @Test
    void testIsExpiredWithEmptyWindow() {
        Window window = new Window(
            new WindowKey("test"),
            1000L,
            new ArrayList<>()
        );
        
        // currentTime=5000, sessionGap=1s, 5000-1000=4000 > 2000
        assertTrue(window.isExpired(5000L, Duration.ofSeconds(1)));
    }
    
    @Test
    void testIsExpiredWithData() {
        List<DataPoint> points = new ArrayList<>();
        points.add(DataPoint.builder().timestamp(2000L).build());
        
        Window window = new Window(new WindowKey("test"), 1000L, points);
        
        // Has data, so not expired regardless of time
        assertFalse(window.isExpired(10000L, Duration.ofSeconds(1)));
    }
    
    @Test
    void testIsExpiredNotExpiredYet() {
        Window window = new Window(
            new WindowKey("test"),
            4000L,
            new ArrayList<>()
        );
        
        // currentTime=5000, sessionGap=1s, 5000-4000=1000 < 2000
        assertFalse(window.isExpired(5000L, Duration.ofSeconds(1)));
    }
    
    @Test
    void testWindowImmutability() {
        List<DataPoint> originalPoints = new ArrayList<>();
        originalPoints.add(DataPoint.builder()
            .timestamp(1000L)
            .build());

        Window window = new Window(
            new WindowKey("trace-span"),
            1000L,
            originalPoints
        );

        List<DataPoint> retrievedPoints = window.getDataPoints();

        // Try to modify - should throw UnsupportedOperationException
        assertThrows(UnsupportedOperationException.class, () -> {
            retrievedPoints.add(DataPoint.builder()
                .timestamp(2000L)
                .build());
        });

        // Original Window should remain unchanged
        assertEquals(1, window.getDataPoints().size());
    }

    @Test
    void testWindowDefensiveCopy() {
        List<DataPoint> originalPoints = new ArrayList<>();
        originalPoints.add(DataPoint.builder()
            .timestamp(1000L)
            .build());

        Window window = new Window(
            new WindowKey("trace-span"),
            1000L,
            originalPoints
        );

        // Modify the original list
        originalPoints.add(DataPoint.builder()
            .timestamp(2000L)
            .build());

        // Window should not be affected
        assertEquals(1, window.getDataPoints().size());
    }

    @Test
    @DisplayName("withWindowType() should create new Window with new type")
    void testWithWindowTypeCreatesNewInstance() {
        // Arrange
        WindowKey key = new WindowKey("service1");
        List<DataPoint> points = new ArrayList<>();
        Window original = new Window(key, 1000L, points);

        // Act
        Window modified = original.withWindowType(WindowType.SESSION_MERGED);

        // Assert
        assertNotSame(original, modified);
        assertEquals(WindowType.SESSION_MERGED, modified.getWindowType());
        assertEquals(original.getKey(), modified.getKey());
        assertEquals(original.getStartTime(), modified.getStartTime());
        assertEquals(original.getDataPoints(), modified.getDataPoints());
    }
}
