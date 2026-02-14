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
    private static final Duration MAX_DURATION = Duration.ofSeconds(3600);
    private static final Duration ALLOWED_LATENESS = Duration.ofSeconds(5);

    @BeforeEach
    void setUp() {
        watermark = new Watermark(ALLOWED_LATENESS);
        windower = new SessionWindower(SESSION_GAP, MAX_DURATION, watermark);
    }

    @Test
    void testConstructorWithValidParameters() {
        assertDoesNotThrow(() -> new SessionWindower(SESSION_GAP, MAX_DURATION, watermark));
    }

    @Test
    void testConstructorRejectsNullSessionGap() {
        assertThrows(IllegalArgumentException.class, () -> new SessionWindower(null, MAX_DURATION, watermark));
    }

    @Test
    void testConstructorRejectsNullMaxDuration() {
        assertThrows(IllegalArgumentException.class, () -> new SessionWindower(SESSION_GAP, null, watermark));
    }

    @Test
    void testConstructorRejectsNullWatermark() {
        assertThrows(IllegalArgumentException.class, () -> new SessionWindower(SESSION_GAP, MAX_DURATION, null));
    }

    @Test
    void testConstructorRejectsNegativeSessionGap() {
        assertThrows(IllegalArgumentException.class, 
            () -> new SessionWindower(Duration.ofSeconds(-1), MAX_DURATION, watermark));
    }

    @Test
    void testConstructorRejectsZeroSessionGap() {
        assertThrows(IllegalArgumentException.class, 
            () -> new SessionWindower(Duration.ZERO, MAX_DURATION, watermark));
    }

    @Test
    void testConstructorRejectsNegativeMaxDuration() {
        assertThrows(IllegalArgumentException.class,
            () -> new SessionWindower(SESSION_GAP, Duration.ofSeconds(-1), watermark));
    }

    @Test
    void testConstructorRejectsZeroMaxDuration() {
        assertThrows(IllegalArgumentException.class,
            () -> new SessionWindower(SESSION_GAP, Duration.ZERO, watermark));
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
    void testGetMaxDuration() {
        assertEquals(MAX_DURATION, windower.getMaxDuration());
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
    void testShouldTriggerWhenMaxDurationExceeded() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-max-duration", 
            Map.of("trace_id", "trace-max-duration"));
        Set<Window> windows = windower.assign(data);
        Window window = windows.iterator().next();

        long triggerTime = now + MAX_DURATION.toMillis() + 1000;
        assertTrue(windower.shouldTrigger(window, triggerTime),
            "Window should trigger when max duration is exceeded");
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
        
        java.util.List<DataPoint> points1 = new java.util.ArrayList<>();
        points1.add(data1);
        Window w1 = new Window(key, now, points1);
        
        java.util.List<DataPoint> points2 = new java.util.ArrayList<>();
        points2.add(data2);
        Window w2 = new Window(key, now + 1000, points2);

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
        java.util.List<DataPoint> points = new java.util.ArrayList<>();
        points.add(data);
        Window w2 = new Window(key, now, points);

        Window merged = windower.merge(null, w2);

        assertEquals(w2, merged);
    }

    @Test
    void testMergeWithSecondNull() {
        long now = System.currentTimeMillis();
        WindowKey key = new WindowKey("session:merge-null2");
        DataPoint data = createDataPoint(now, "trace-4", Map.of("trace_id", "trace-4"));
        java.util.List<DataPoint> points = new java.util.ArrayList<>();
        points.add(data);
        Window w1 = new Window(key, now, points);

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

    @Test
    void testTriggerWindowWithMergedType() {
        long now = System.currentTimeMillis();
        String traceId = "trace-merged";
        
        DataPoint request = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "request"));
        DataPoint response = createDataPoint(now + 1000, traceId, 
            Map.of("trace_id", traceId, "type", "response"));

        windower.assign(request);
        windower.assign(response);

        String sessionKey = "session:" + traceId;
        Window triggeredWindow = windower.triggerWindow(sessionKey, now + SESSION_GAP.toMillis() + 1000);

        assertNotNull(triggeredWindow);
        assertEquals(WindowType.SESSION_MERGED, triggeredWindow.getWindowType());
        assertEquals(2, triggeredWindow.getDataPoints().size());
    }

    @Test
    void testTriggerWindowWithPartialType() {
        long now = System.currentTimeMillis();
        String traceId = "trace-partial";
        
        DataPoint request = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "request"));

        windower.assign(request);

        String sessionKey = "session:" + traceId;
        Window triggeredWindow = windower.triggerWindow(sessionKey, now + SESSION_GAP.toMillis() + 1000);

        assertNotNull(triggeredWindow);
        assertEquals(WindowType.SESSION_PARTIAL, triggeredWindow.getWindowType());
        assertEquals(1, triggeredWindow.getDataPoints().size());
    }

    @Test
    void testTriggerWindowNotReady() {
        long now = System.currentTimeMillis();
        String traceId = "trace-notready";
        
        DataPoint request = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "request"));

        windower.assign(request);

        String sessionKey = "session:" + traceId;
        Window triggeredWindow = windower.triggerWindow(sessionKey, now + 1000);

        assertNull(triggeredWindow);
        assertTrue(windower.hasSession(sessionKey));
    }

    @Test
    void testStateTransitionIdleToWaitingToMerged() {
        long now = System.currentTimeMillis();
        String traceId = "trace-state-full";
        
        DataPoint request = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "request"));
        Set<Window> requestWindows = windower.assign(request);
        
        assertEquals(1, requestWindows.size());
        assertTrue(windower.hasSession("session:" + traceId));

        DataPoint response = createDataPoint(now + 1000, traceId, 
            Map.of("trace_id", traceId, "type", "response"));
        Set<Window> responseWindows = windower.assign(response);

        assertEquals(1, responseWindows.size());
        Window window = responseWindows.iterator().next();
        assertEquals(2, window.getDataPoints().size());
        assertEquals(WindowType.SESSION_MERGED, window.getWindowType());
    }

    @Test
    void testRemoveSessionReturnsState() {
        long now = System.currentTimeMillis();
        String traceId = "trace-removestate";
        
        DataPoint request = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "request"));
        windower.assign(request);

        String sessionKey = "session:" + traceId;
        assertTrue(windower.hasSession(sessionKey));

        var removedState = windower.removeSession(sessionKey);
        
        assertNotNull(removedState);
        assertFalse(windower.hasSession(sessionKey));
    }

    @Test
    void testRequestThenResponseSequence() {
        long now = System.currentTimeMillis();
        String traceId = "trace-req-resp";
        
        DataPoint request = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "request"));
        Set<Window> windows1 = windower.assign(request);
        
        assertEquals(1, windows1.size());
        Window window1 = windows1.iterator().next();
        assertEquals(1, window1.getDataPoints().size());
        assertEquals(WindowType.SESSION, window1.getWindowType());

        DataPoint response = createDataPoint(now + 1000, traceId, 
            Map.of("trace_id", traceId, "type", "response"));
        Set<Window> windows2 = windower.assign(response);
        
        assertEquals(1, windows2.size());
        Window window2 = windows2.iterator().next();
        assertEquals(2, window2.getDataPoints().size());
        assertEquals(WindowType.SESSION_MERGED, window2.getWindowType());
    }

    @Test
    void testResponseThenRequestSequence() {
        long now = System.currentTimeMillis();
        String traceId = "trace-resp-req";
        
        DataPoint response = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "response"));
        Set<Window> windows1 = windower.assign(response);
        
        assertEquals(1, windows1.size());

        DataPoint request = createDataPoint(now + 1000, traceId, 
            Map.of("trace_id", traceId, "type", "request"));
        Set<Window> windows2 = windower.assign(request);
        
        assertEquals(1, windows2.size());
        Window window2 = windows2.iterator().next();
        assertEquals(2, window2.getDataPoints().size());
        assertEquals(WindowType.SESSION_MERGED, window2.getWindowType());
    }

    @Test
    void testOnlyRequestPartialWindow() {
        long now = System.currentTimeMillis();
        String traceId = "trace-req-only";
        
        DataPoint request = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "request"));
        Set<Window> windows = windower.assign(request);
        
        assertEquals(1, windows.size());

        String sessionKey = "session:" + traceId;
        Window triggeredWindow = windower.triggerWindow(sessionKey, now + SESSION_GAP.toMillis() + 1000);

        assertNotNull(triggeredWindow);
        assertEquals(WindowType.SESSION_PARTIAL, triggeredWindow.getWindowType());
        assertEquals(1, triggeredWindow.getDataPoints().size());
        assertFalse(windower.hasSession(sessionKey));
    }

    @Test
    void testOnlyResponsePartialWindow() {
        long now = System.currentTimeMillis();
        String traceId = "trace-resp-only";
        
        DataPoint response = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "response"));
        Set<Window> windows = windower.assign(response);
        
        assertEquals(1, windows.size());

        String sessionKey = "session:" + traceId;
        Window triggeredWindow = windower.triggerWindow(sessionKey, now + SESSION_GAP.toMillis() + 1000);

        assertNotNull(triggeredWindow);
        assertEquals(WindowType.SESSION_PARTIAL, triggeredWindow.getWindowType());
        assertEquals(1, triggeredWindow.getDataPoints().size());
        assertFalse(windower.hasSession(sessionKey));
    }

    @Test
    void testMultipleRequestsThenResponse() {
        long now = System.currentTimeMillis();
        String traceId = "trace-multi-req";
        
        DataPoint request1 = createDataPoint(now, traceId, 
            Map.of("trace_id", traceId, "type", "request"));
        DataPoint request2 = createDataPoint(now + 1000, traceId, 
            Map.of("trace_id", traceId, "type", "request"));
        DataPoint response = createDataPoint(now + 2000, traceId, 
            Map.of("trace_id", traceId, "type", "response"));

        windower.assign(request1);
        windower.assign(request2);
        Set<Window> windows3 = windower.assign(response);
        
        assertEquals(1, windows3.size());
        Window window = windows3.iterator().next();
        assertEquals(3, window.getDataPoints().size());
        assertEquals(WindowType.SESSION_MERGED, window.getWindowType());
    }

    @Test
    void testRemoveSessionReturnsNullForNonExistent() {
        var removedState = windower.removeSession("session:nonexistent");
        assertNull(removedState);
    }

    @Test
    void testTriggerWindowReturnsNullForNonExistent() {
        Window triggeredWindow = windower.triggerWindow("session:nonexistent", System.currentTimeMillis());
        assertNull(triggeredWindow);
    }

    @Test
    void testConcurrentAssignmentsToSameSession() throws InterruptedException {
        long now = System.currentTimeMillis();
        String traceId = "trace-concurrent";
        int threadCount = 10;
        int dataPointsPerThread = 100;
        
        Thread[] threads = new Thread[threadCount];
        
        for (int i = 0; i < threadCount; i++) {
            final int threadId = i;
            threads[i] = new Thread(() -> {
                for (int j = 0; j < dataPointsPerThread; j++) {
                    long timestamp = now + threadId * 1000 + j * 10;
                    DataPoint data = createDataPoint(timestamp, traceId, 
                        Map.of("trace_id", traceId, "thread", String.valueOf(threadId), "seq", String.valueOf(j)));
                    windower.assign(data);
                }
            });
            threads[i].start();
        }
        
        for (Thread thread : threads) {
            thread.join();
        }
        
        assertEquals(1, windower.getActiveSessionCount());
        
        String sessionKey = "session:" + traceId;
        Window triggeredWindow = windower.triggerWindow(sessionKey, now + SESSION_GAP.toMillis() + 10000);
        
        assertNotNull(triggeredWindow);
        assertEquals(threadCount * dataPointsPerThread, triggeredWindow.getDataPoints().size());
    }

    @Test
    void testConcurrentAssignmentsRequestResponse() throws InterruptedException {
        long now = System.currentTimeMillis();
        String traceId = "trace-concurrent-rr";
        int pairCount = 50;
        
        Thread requestThread = new Thread(() -> {
            for (int i = 0; i < pairCount; i++) {
                long timestamp = now + i * 100;
                DataPoint request = createDataPoint(timestamp, traceId, 
                    Map.of("trace_id", traceId, "type", "request", "seq", "req-" + i));
                windower.assign(request);
            }
        });
        
        Thread responseThread = new Thread(() -> {
            for (int i = 0; i < pairCount; i++) {
                long timestamp = now + i * 100 + 50;
                DataPoint response = createDataPoint(timestamp, traceId, 
                    Map.of("trace_id", traceId, "type", "response", "seq", "resp-" + i));
                windower.assign(response);
            }
        });
        
        requestThread.start();
        responseThread.start();
        requestThread.join();
        responseThread.join();
        
        assertEquals(1, windower.getActiveSessionCount());
        
        String sessionKey = "session:" + traceId;
        Window triggeredWindow = windower.triggerWindow(sessionKey, now + SESSION_GAP.toMillis() + 10000);
        
        assertNotNull(triggeredWindow);
        assertEquals(pairCount * 2, triggeredWindow.getDataPoints().size());
    }

    @Test
    void testConcurrentDataPointAddsToSameWindow() throws InterruptedException {
        WindowKey key = new WindowKey("test-trace-id");
        long now = System.currentTimeMillis();
        DataPoint dp1 = DataPoint.builder()
            .attributes(Map.of("trace_id", "test-trace-id"))
            .timestamp(now)
            .build();

        int threadCount = 10;
        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(threadCount);
        java.util.concurrent.ExecutorService executor = java.util.concurrent.Executors.newFixedThreadPool(threadCount);

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    windower.assign(dp1);
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(5, java.util.concurrent.TimeUnit.SECONDS);
        executor.shutdown();

        String sessionKey = "session:test-trace-id";
        Window triggeredWindow = windower.triggerWindow(sessionKey, now + SESSION_GAP.toMillis() + 1000);
        
        assertNotNull(triggeredWindow, "Window should be triggered");
        assertEquals(threadCount, triggeredWindow.getDataPoints().size(), 
            "All data points should be added to the window without data loss");
    }

    @Test
    void testMergeDoesNotModifyImmutableWindows() {
        WindowKey key = new WindowKey("service1:trace1");
        DataPoint dp1 = DataPoint.builder()
                .timestamp(1000L)
                .addAttribute("trace_id", "trace1")
                .build();
        DataPoint dp2 = DataPoint.builder()
                .timestamp(2000L)
                .addAttribute("trace_id", "trace1")
                .build();
        
        java.util.List<DataPoint> points1 = new java.util.ArrayList<>();
        points1.add(dp1);
        Window w1 = new Window(key, 1000L, points1);
        
        java.util.List<DataPoint> points2 = new java.util.ArrayList<>();
        points2.add(dp2);
        Window w2 = new Window(key, 2000L, points2);
        
        Window merged = windower.merge(w1, w2);
        
        assertNotNull(merged);
        assertEquals(2, merged.getDataPoints().size());
        assertEquals(dp1, merged.getDataPoints().get(0));
        assertEquals(dp2, merged.getDataPoints().get(1));
        
        assertEquals(1, w1.getDataPoints().size());
        assertEquals(1, w2.getDataPoints().size());
    }

    private DataPoint createDataPoint(long timestamp, String traceData, Map<String, String> attributes) {
        return DataPoint.builder()
            .timestamp(timestamp)
            .traceData(traceData.getBytes())
            .attributes(attributes)
            .build();
    }
}
