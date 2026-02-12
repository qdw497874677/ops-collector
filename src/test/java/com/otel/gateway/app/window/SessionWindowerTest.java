package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link SessionWindower}.
 */
class SessionWindowerTest {

    private SessionWindower windower;
    private Watermark watermark;
    private static final Duration SESSION_GAP = Duration.ofSeconds(60);
    private static final Duration ALLOWED_LATENESS = Duration.ofSeconds(5);

    @BeforeEach
    void setUp() {
        watermark = new Watermark(ALLOWED_LATENESS);
        windower = new SessionWindower(SESSION_GAP, watermark);
    }

    @Test
    void testConstructorWithValidParameters() {
        assertDoesNotThrow(() -> new SessionWindower(SESSION_GAP, watermark));
    }

    @Test
    void testConstructorRejectsNullSessionGap() {
        assertThrows(IllegalArgumentException.class, () -> new SessionWindower(null, watermark));
    }

    @Test
    void testConstructorRejectsNullWatermark() {
        assertThrows(IllegalArgumentException.class, () -> new SessionWindower(SESSION_GAP, null));
    }

    @Test
    void testConstructorRejectsNegativeSessionGap() {
        assertThrows(IllegalArgumentException.class, 
            () -> new SessionWindower(Duration.ofSeconds(-1), watermark));
    }

    @Test
    void testConstructorRejectsZeroSessionGap() {
        assertThrows(IllegalArgumentException.class, 
            () -> new SessionWindower(Duration.ZERO, watermark));
    }

    @Test
    void testAssignWithNullData() {
        Set<Window> result = windower.assign(null);
        assertTrue(result.isEmpty());
    }

    @Test
    void testAssignWithNewSessionCreatesWindow() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-123", Map.of("trace_id", "trace-123"));

        Set<Window> windows = windower.assign(data);

        assertEquals(1, windows.size());
        Window window = windows.iterator().next();
        assertEquals("session:trace-123", window.getKey().getValue());
        assertEquals(1, window.getDataPoints().size());
        assertEquals(now, window.getStartTime());
        assertEquals(now, window.getLastUpdateTime());
    }

    @Test
    void testAssignWithExistingSessionMergesData() {
        long now = System.currentTimeMillis();
        DataPoint data1 = createDataPoint(now, "trace-456", Map.of("trace_id", "trace-456"));
        DataPoint data2 = createDataPoint(now + 1000, "trace-456", Map.of("trace_id", "trace-456"));

        Set<Window> windows1 = windower.assign(data1);
        Set<Window> windows2 = windower.assign(data2);

        assertEquals(1, windows2.size());
        Window window = windows2.iterator().next();
        assertEquals(2, window.getDataPoints().size());
    }

    @Test
    void testAssignWithMissingTraceIdReturnsEmpty() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-789", Map.of());

        Set<Window> windows = windower.assign(data);

        assertTrue(windows.isEmpty());
    }

    @Test
    void testAssignWithSessionIdAttribute() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "session-abc", 
            Map.of("session_id", "session-abc"));

        Set<Window> windows = windower.assign(data);

        assertEquals(1, windows.size());
        Window window = windows.iterator().next();
        assertEquals("session:session-abc", window.getKey().getValue());
    }

    @Test
    void testShouldTriggerWithNullWindow() {
        assertFalse(windower.shouldTrigger(null, System.currentTimeMillis()));
    }

    @Test
    void testShouldTriggerWithExpiredWindow() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now - SESSION_GAP.toMillis() - 1000, 
            "trace-expire", Map.of("trace_id", "trace-expire"));
        Set<Window> windows = windower.assign(data);
        Window window = windows.iterator().next();

        assertTrue(windower.shouldTrigger(window, now));
    }

    @Test
    void testShouldTriggerWithActiveWindow() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-active", 
            Map.of("trace_id", "trace-active"));
        Set<Window> windows = windower.assign(data);
        Window window = windows.iterator().next();

        assertFalse(windower.shouldTrigger(window, now));
    }

    @Test
    void testShouldTriggerAtBoundary() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now - SESSION_GAP.toMillis(), 
            "trace-boundary", Map.of("trace_id", "trace-boundary"));
        Set<Window> windows = windower.assign(data);
        Window window = windows.iterator().next();

        assertTrue(windower.shouldTrigger(window, now));
    }

    @Test
    void testMergeTwoWindows() {
        long now = System.currentTimeMillis();
        WindowKey key = new WindowKey("session:merge-test");
        
        DataPoint data1 = createDataPoint(now, "trace-1", Map.of("trace_id", "trace-1"));
        DataPoint data2 = createDataPoint(now + 1000, "trace-2", Map.of("trace_id", "trace-2"));
        
        Window w1 = new Window(key, now, null);
        w1.getDataPoints().add(data1);
        
        Window w2 = new Window(key, now + 1000, null);
        w2.getDataPoints().add(data2);

        Window merged = windower.merge(w1, w2);

        assertEquals(key, merged.getKey());
        assertEquals(now, merged.getStartTime());
        assertEquals(2, merged.getDataPoints().size());
        assertTrue(merged.getDataPoints().contains(data1));
        assertTrue(merged.getDataPoints().contains(data2));
    }

    @Test
    void testMergeWithFirstNull() {
        long now = System.currentTimeMillis();
        WindowKey key = new WindowKey("session:merge-null1");
        DataPoint data = createDataPoint(now, "trace-3", Map.of("trace_id", "trace-3"));
        Window w2 = new Window(key, now, null);
        w2.getDataPoints().add(data);

        Window merged = windower.merge(null, w2);

        assertEquals(w2, merged);
    }

    @Test
    void testMergeWithSecondNull() {
        long now = System.currentTimeMillis();
        WindowKey key = new WindowKey("session:merge-null2");
        DataPoint data = createDataPoint(now, "trace-4", Map.of("trace_id", "trace-4"));
        Window w1 = new Window(key, now, null);
        w1.getDataPoints().add(data);

        Window merged = windower.merge(w1, null);

        assertEquals(w1, merged);
    }

    @Test
    void testMergeWithBothNull() {
        Window merged = windower.merge(null, null);
        assertNull(merged);
    }

    @Test
    void testNormalFlowAPlusBToC() {
        long now = System.currentTimeMillis();
        
        DataPoint request = createDataPoint(now, "trace-normal", 
            Map.of("trace_id", "trace-normal", "type", "request"));
        DataPoint response = createDataPoint(now + 1000, "trace-normal", 
            Map.of("trace_id", "trace-normal", "type", "response"));

        Set<Window> requestWindows = windower.assign(request);
        assertEquals(1, requestWindows.size());
        assertTrue(windower.hasSession("session:trace-normal"));

        Set<Window> responseWindows = windower.assign(response);
        assertEquals(1, responseWindows.size());
        
        Window window = responseWindows.iterator().next();
        assertEquals(2, window.getDataPoints().size());
        assertTrue(window.getDataPoints().contains(request));
        assertTrue(window.getDataPoints().contains(response));
    }

    @Test
    void testTimeoutFlowPartialWindow() {
        long now = System.currentTimeMillis();
        
        DataPoint request = createDataPoint(now - SESSION_GAP.toMillis() - 1000, 
            "trace-timeout", Map.of("trace_id", "trace-timeout", "type", "request"));

        Set<Window> windows = windower.assign(request);
        assertEquals(1, windows.size());
        
        Window window = windows.iterator().next();
        assertTrue(windower.shouldTrigger(window, now));
        assertEquals(1, window.getDataPoints().size());
    }

    @Test
    void testLateDataDropped() {
        long now = System.currentTimeMillis();
        watermark.update();
        
        long lateTime = watermark.getCurrent() - 1000;
        DataPoint lateData = createDataPoint(lateTime, "trace-late", 
            Map.of("trace_id", "trace-late"));

        Set<Window> windows = windower.assign(lateData);

        assertTrue(windows.isEmpty());
    }

    @Test
    void testLateDataWithinAllowedLateness() {
        long now = System.currentTimeMillis();
        watermark.update();
        
        long onTime = watermark.getCurrent() + 1000;
        DataPoint onTimeData = createDataPoint(onTime, "trace-ontime", 
            Map.of("trace_id", "trace-ontime"));

        Set<Window> windows = windower.assign(onTimeData);

        assertEquals(1, windows.size());
    }

    @Test
    void testStateTransitions() {
        long now = System.currentTimeMillis();
        
        DataPoint data1 = createDataPoint(now, "trace-state", 
            Map.of("trace_id", "trace-state"));
        Set<Window> windows1 = windower.assign(data1);
        assertEquals(1, windows1.size());

        DataPoint data2 = createDataPoint(now + 1000, "trace-state", 
            Map.of("trace_id", "trace-state"));
        Set<Window> windows2 = windower.assign(data2);
        assertEquals(1, windows2.size());

        Window window = windows2.iterator().next();
        assertEquals(2, window.getDataPoints().size());
    }

    @Test
    void testMultipleIndependentSessions() {
        long now = System.currentTimeMillis();
        
        DataPoint data1 = createDataPoint(now, "trace-1", Map.of("trace_id", "trace-1"));
        DataPoint data2 = createDataPoint(now, "trace-2", Map.of("trace_id", "trace-2"));
        DataPoint data3 = createDataPoint(now, "trace-3", Map.of("trace_id", "trace-3"));

        windower.assign(data1);
        windower.assign(data2);
        windower.assign(data3);

        assertEquals(3, windower.getActiveSessionCount());
        assertTrue(windower.hasSession("session:trace-1"));
        assertTrue(windower.hasSession("session:trace-2"));
        assertTrue(windower.hasSession("session:trace-3"));
    }

    @Test
    void testRemoveSession() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-remove", 
            Map.of("trace_id", "trace-remove"));

        windower.assign(data);
        assertTrue(windower.hasSession("session:trace-remove"));

        windower.removeSession("session:trace-remove");
        assertFalse(windower.hasSession("session:trace-remove"));
    }

    @Test
    void testGetSessionGap() {
        assertEquals(SESSION_GAP, windower.getSessionGap());
    }

    @Test
    void testGetWatermark() {
        assertEquals(watermark, windower.getWatermark());
    }

    @Test
    void testGetActiveSessionCountInitiallyZero() {
        assertEquals(0, windower.getActiveSessionCount());
    }

    @Test
    void testGetActiveSessionCountIncreases() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-count", 
            Map.of("trace_id", "trace-count"));

        windower.assign(data);
        assertEquals(1, windower.getActiveSessionCount());
    }

    @Test
    void testOutOfOrderDataInSameSession() {
        long now = System.currentTimeMillis();
        
        DataPoint data2 = createDataPoint(now + 2000, "trace-ooo", 
            Map.of("trace_id", "trace-ooo", "seq", "2"));
        DataPoint data1 = createDataPoint(now + 1000, "trace-ooo", 
            Map.of("trace_id", "trace-ooo", "seq", "1"));

        Set<Window> windows2 = windower.assign(data2);
        Set<Window> windows1 = windower.assign(data1);

        assertEquals(1, windows1.size());
        Window window = windows1.iterator().next();
        assertEquals(2, window.getDataPoints().size());
    }

    @Test
    void testSessionTimeoutTriggersWindow() {
        long now = System.currentTimeMillis();
        
        DataPoint data = createDataPoint(now, "session-timeout-test", 
            Map.of("trace_id", "session-timeout-test"));
        Set<Window> windows = windower.assign(data);
        Window window = windows.iterator().next();

        long triggerTime = now + SESSION_GAP.toMillis() + 1000;
        assertTrue(windower.shouldTrigger(window, triggerTime));
    }

    @Test
    void testAssignWithEmptyAttributes() {
        long now = System.currentTimeMillis();
        DataPoint data = DataPoint.builder()
            .timestamp(now)
            .build();

        Set<Window> windows = windower.assign(data);

        assertTrue(windows.isEmpty());
    }

    @Test
    void testAssignWithNullAttributes() {
        long now = System.currentTimeMillis();
        DataPoint data = DataPoint.builder()
            .timestamp(now)
            .attributes(null)
            .build();

        Set<Window> windows = windower.assign(data);

        assertTrue(windows.isEmpty());
    }

    @Test
    void testMultipleDataPointsSameSession() {
        long now = System.currentTimeMillis();
        String traceId = "trace-multiple";
        
        for (int i = 0; i < 5; i++) {
            DataPoint data = createDataPoint(now + i * 1000, traceId, 
                Map.of("trace_id", traceId, "seq", String.valueOf(i)));
            Set<Window> windows = windower.assign(data);
            assertEquals(1, windows.size());
            
            if (i > 0) {
                Window window = windows.iterator().next();
                assertEquals(i + 1, window.getDataPoints().size());
            }
        }

        assertEquals(1, windower.getActiveSessionCount());
    }

    @Test
    void testSessionWithDifferentTimestamps() {
        long now = System.currentTimeMillis();
        String traceId = "trace-ts";
        
        DataPoint data1 = createDataPoint(now, traceId, Map.of("trace_id", traceId));
        DataPoint data2 = createDataPoint(now + 5000, traceId, Map.of("trace_id", traceId));
        
        windower.assign(data1);
        Set<Window> windows2 = windower.assign(data2);
        
        Window window = windows2.iterator().next();
        assertEquals(now, window.getStartTime());
        assertEquals(now + 5000, window.getLastUpdateTime());
        assertEquals(2, window.getDataPoints().size());
    }

    private DataPoint createDataPoint(long timestamp, String traceData, Map<String, String> attributes) {
        return DataPoint.builder()
            .timestamp(timestamp)
            .traceData(traceData.getBytes())
            .attributes(attributes)
            .build();
    }
}
