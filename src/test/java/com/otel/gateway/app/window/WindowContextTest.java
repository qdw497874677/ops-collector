package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.domain.model.WindowType;
import com.otel.gateway.domain.model.WindowedData;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link WindowContext}.
 */
class WindowContextTest {

    private WindowKey windowKey;
    private Window window;
    private WindowContext context;

    @BeforeEach
    void setUp() {
        windowKey = new WindowKey("test-window");
        long now = System.currentTimeMillis();
        window = new Window(windowKey, now, null);
        context = new WindowContext(windowKey, window);
    }

    @Test
    void testConstructorWithValidParameters() {
        assertDoesNotThrow(() -> new WindowContext(windowKey, window));
    }

    @Test
    void testConstructorRejectsNullKey() {
        assertThrows(IllegalArgumentException.class, () -> new WindowContext(null, window));
    }

    @Test
    void testConstructorRejectsNullWindow() {
        assertThrows(IllegalArgumentException.class, () -> new WindowContext(windowKey, null));
    }

    @Test
    void testConstructorRejectsBothNull() {
        assertThrows(IllegalArgumentException.class, () -> new WindowContext(null, null));
    }

    @Test
    void testGetKey() {
        assertEquals(windowKey, context.getKey());
    }

    @Test
    void testGetWindow() {
        assertEquals(window, context.getWindow());
    }

    @Test
    void testGetDataPointsInitiallyEmpty() {
        assertTrue(context.getDataPoints().isEmpty());
        assertTrue(context.isEmpty());
        assertEquals(0, context.getDataPointCount());
    }

    @Test
    void testAddSingleDataPoint() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-1");

        context.addDataPoint(data);

        assertEquals(1, context.getDataPointCount());
        assertFalse(context.isEmpty());
        List<DataPoint> points = context.getDataPoints();
        assertEquals(1, points.size());
        assertEquals(data, points.get(0));
    }

    @Test
    void testAddMultipleDataPoints() {
        long now = System.currentTimeMillis();

        for (int i = 0; i < 5; i++) {
            DataPoint data = createDataPoint(now + i * 1000, "trace-" + i);
            context.addDataPoint(data);
        }

        assertEquals(5, context.getDataPointCount());
        List<DataPoint> points = context.getDataPoints();
        assertEquals(5, points.size());
    }

    @Test
    void testAddDataPointRejectsNull() {
        assertThrows(IllegalArgumentException.class, () -> context.addDataPoint(null));
    }

    @Test
    void testGetDataPointsReturnsDefensiveCopy() {
        long now = System.currentTimeMillis();
        DataPoint data1 = createDataPoint(now, "trace-1");
        DataPoint data2 = createDataPoint(now + 1000, "trace-2");

        context.addDataPoint(data1);
        context.addDataPoint(data2);

        List<DataPoint> points1 = context.getDataPoints();
        List<DataPoint> points2 = context.getDataPoints();

        assertEquals(2, points1.size());
        assertEquals(2, points2.size());

        assertNotSame(points1, points2, "Should return different list instances");

        points1.clear();
        assertEquals(0, points1.size());
        assertEquals(2, points2.size(), "Original context should not be affected");
        assertEquals(2, context.getDataPoints().size());
    }

    @Test
    void testGetLastUpdateInitiallyZero() {
        assertEquals(0, context.getLastUpdate());
    }

    @Test
    void testGetLastUpdateUpdatesWithTimestamp() {
        long now = System.currentTimeMillis();
        DataPoint data1 = createDataPoint(now, "trace-1");
        DataPoint data2 = createDataPoint(now + 5000, "trace-2");

        context.addDataPoint(data1);
        assertEquals(now, context.getLastUpdate());

        context.addDataPoint(data2);
        assertEquals(now + 5000, context.getLastUpdate());
    }

    @Test
    void testGetLastUpdateWithOutOfOrderTimestamps() {
        long now = System.currentTimeMillis();
        DataPoint data1 = createDataPoint(now + 5000, "trace-1");
        DataPoint data2 = createDataPoint(now, "trace-2");

        context.addDataPoint(data1);
        assertEquals(now + 5000, context.getLastUpdate());

        context.addDataPoint(data2);
        assertEquals(now + 5000, context.getLastUpdate(), "Should keep max timestamp");
    }

    @Test
    void testEmitAndResetReturnsWindowedData() {
        long now = System.currentTimeMillis();
        DataPoint data1 = createDataPoint(now, "trace-1");
        DataPoint data2 = createDataPoint(now + 1000, "trace-2");

        context.addDataPoint(data1);
        context.addDataPoint(data2);

        WindowedData result = context.emitAndReset();

        assertNotNull(result);
        assertEquals(windowKey, result.getKey());
        assertEquals(WindowType.SESSION_MERGED, result.getType());
        assertEquals(2, result.getDataPoints().size());
        assertTrue(result.getDataPoints().contains(data1));
        assertTrue(result.getDataPoints().contains(data2));
    }

    @Test
    void testEmitAndResetClearsData() {
        long now = System.currentTimeMillis();
        DataPoint data1 = createDataPoint(now, "trace-1");
        DataPoint data2 = createDataPoint(now + 1000, "trace-2");

        context.addDataPoint(data1);
        context.addDataPoint(data2);
        assertEquals(2, context.getDataPointCount());

        WindowedData result = context.emitAndReset();

        assertEquals(0, context.getDataPointCount(), "Data should be cleared after emit");
        assertTrue(context.isEmpty());
        assertEquals(2, result.getDataPoints().size(), "Result should contain original data");
    }

    @Test
    void testEmitAndResetWithEmptyContext() {
        WindowedData result = context.emitAndReset();

        assertNotNull(result);
        assertEquals(windowKey, result.getKey());
        assertEquals(WindowType.SESSION_MERGED, result.getType());
        assertTrue(result.getDataPoints().isEmpty());
    }

    @Test
    void testEmitAndResetMultipleTimes() {
        long now = System.currentTimeMillis();

        context.addDataPoint(createDataPoint(now, "trace-1"));
        WindowedData result1 = context.emitAndReset();
        assertEquals(1, result1.getDataPoints().size());

        context.addDataPoint(createDataPoint(now + 1000, "trace-2"));
        context.addDataPoint(createDataPoint(now + 2000, "trace-3"));
        WindowedData result2 = context.emitAndReset();
        assertEquals(2, result2.getDataPoints().size());
    }

    @Test
    void testToStateCreatesWindowState() {
        long now = System.currentTimeMillis();
        DataPoint data1 = createDataPoint(now, "trace-1");
        DataPoint data2 = createDataPoint(now + 1000, "trace-2");

        context.addDataPoint(data1);
        context.addDataPoint(data2);

        WindowState state = context.toState();

        assertNotNull(state);
        assertEquals(windowKey, state.getKey());
        assertEquals(2, state.getDataPoints().size());
    }

    @Test
    void testToStateWithEmptyContext() {
        WindowState state = context.toState();

        assertNotNull(state);
        assertEquals(windowKey, state.getKey());
        assertTrue(state.getDataPoints().isEmpty());
    }

    @Test
    void testToStateDoesNotClearData() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-1");

        context.addDataPoint(data);
        assertEquals(1, context.getDataPointCount());

        WindowState state = context.toState();

        assertEquals(1, context.getDataPointCount(), "toState should not clear data");
        assertEquals(1, state.getDataPoints().size());
    }

    @Test
    void testToString() {
        long now = System.currentTimeMillis();
        context.addDataPoint(createDataPoint(now, "trace-1"));
        context.addDataPoint(createDataPoint(now + 1000, "trace-2"));

        String str = context.toString();

        assertTrue(str.contains("test-window"));
        assertTrue(str.contains("dataPoints=2"));
        assertTrue(str.contains("lastUpdate="));
    }

    @Test
    void testConcurrentDataPointAddition() throws InterruptedException {
        int threadCount = 10;
        int dataPointsPerThread = 100;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger errorCount = new AtomicInteger(0);

        for (int i = 0; i < threadCount; i++) {
            final int threadId = i;
            executor.submit(() -> {
                try {
                    for (int j = 0; j < dataPointsPerThread; j++) {
                        long timestamp = System.currentTimeMillis() + threadId * 1000 + j;
                        DataPoint data = createDataPoint(timestamp, "trace-" + threadId + "-" + j);
                        context.addDataPoint(data);
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        assertEquals(0, errorCount.get(), "No errors should occur during concurrent access");
        assertEquals(threadCount * dataPointsPerThread, context.getDataPointCount());
    }

    @Test
    void testConcurrentEmitAndReset() throws InterruptedException {
        int threadCount = 5;
        int iterationsPerThread = 20;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        List<WindowedData> results = new ArrayList<>();
        AtomicInteger errorCount = new AtomicInteger(0);

        for (int i = 0; i < threadCount; i++) {
            final int threadId = i;
            executor.submit(() -> {
                try {
                    for (int j = 0; j < iterationsPerThread; j++) {
                        DataPoint data = createDataPoint(
                            System.currentTimeMillis() + threadId * 1000 + j,
                            "trace-" + threadId + "-" + j
                        );
                        context.addDataPoint(data);

                        WindowedData result = context.emitAndReset();
                        if (result != null && !result.getDataPoints().isEmpty()) {
                            synchronized (results) {
                                results.add(result);
                            }
                        }
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(15, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        assertEquals(0, errorCount.get(), "No errors should occur");
        assertTrue(results.size() > 0, "Should have some results");
    }

    @Test
    void testConcurrentAddAndEmit() throws InterruptedException {
        int adderCount = 5;
        int emitterCount = 3;
        int iterations = 50;
        ExecutorService executor = Executors.newFixedThreadPool(adderCount + emitterCount);
        CountDownLatch latch = new CountDownLatch(adderCount + emitterCount);
        AtomicInteger errorCount = new AtomicInteger(0);

        for (int i = 0; i < adderCount; i++) {
            final int threadId = i;
            executor.submit(() -> {
                try {
                    for (int j = 0; j < iterations; j++) {
                        DataPoint data = createDataPoint(
                            System.currentTimeMillis() + threadId * 1000 + j,
                            "trace-add-" + threadId + "-" + j
                        );
                        context.addDataPoint(data);
                        Thread.sleep(1);
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        for (int i = 0; i < emitterCount; i++) {
            executor.submit(() -> {
                try {
                    for (int j = 0; j < iterations; j++) {
                        WindowedData result = context.emitAndReset();
                        assertNotNull(result);
                        Thread.sleep(2);
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(30, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        assertEquals(0, errorCount.get(), "No errors should occur");
    }

    @Test
    void testConcurrentToState() throws InterruptedException {
        int threadCount = 10;
        int iterationsPerThread = 50;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        List<WindowState> states = new ArrayList<>();
        AtomicInteger errorCount = new AtomicInteger(0);

        for (int i = 0; i < threadCount; i++) {
            final int threadId = i;
            executor.submit(() -> {
                try {
                    for (int j = 0; j < iterationsPerThread; j++) {
                        DataPoint data = createDataPoint(
                            System.currentTimeMillis() + threadId * 1000 + j,
                            "trace-state-" + threadId + "-" + j
                        );
                        context.addDataPoint(data);

                        WindowState state = context.toState();
                        if (state != null) {
                            synchronized (states) {
                                states.add(state);
                            }
                        }
                    }
                } catch (Exception e) {
                    errorCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(15, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        assertEquals(0, errorCount.get(), "No errors should occur");
        assertEquals(threadCount * iterationsPerThread, states.size());
    }

    @Test
    void testLargeNumberOfDataPoints() {
        int count = 10000;
        long start = System.currentTimeMillis();

        for (int i = 0; i < count; i++) {
            DataPoint data = createDataPoint(start + i, "trace-" + i);
            context.addDataPoint(data);
        }

        assertEquals(count, context.getDataPointCount());
        assertEquals(start + count - 1, context.getLastUpdate());

        WindowedData result = context.emitAndReset();
        assertEquals(count, result.getDataPoints().size());
    }

    @Test
    void testSequentialAddEmitCycle() {
        long now = System.currentTimeMillis();
        int cycles = 10;
        int dataPerCycle = 5;

        for (int cycle = 0; cycle < cycles; cycle++) {
            for (int i = 0; i < dataPerCycle; i++) {
                DataPoint data = createDataPoint(
                    now + cycle * 10000 + i * 1000,
                    "trace-cycle-" + cycle + "-" + i
                );
                context.addDataPoint(data);
            }

            assertEquals(dataPerCycle, context.getDataPointCount());
            WindowedData result = context.emitAndReset();
            assertEquals(dataPerCycle, result.getDataPoints().size());
            assertTrue(context.isEmpty());
        }
    }

    @Test
    void testMixedTimestampOrder() {
        long now = System.currentTimeMillis();
        DataPoint data1 = createDataPoint(now + 5000, "trace-1");
        DataPoint data2 = createDataPoint(now + 1000, "trace-2");
        DataPoint data3 = createDataPoint(now + 3000, "trace-3");
        DataPoint data4 = createDataPoint(now + 7000, "trace-4");

        context.addDataPoint(data1);
        context.addDataPoint(data2);
        context.addDataPoint(data3);
        context.addDataPoint(data4);

        assertEquals(4, context.getDataPointCount());
        assertEquals(now + 7000, context.getLastUpdate());

        List<DataPoint> points = context.getDataPoints();
        assertEquals(4, points.size());
    }

    @Test
    void testWindowContextLifecycle() {
        long now = System.currentTimeMillis();

        assertTrue(context.isEmpty());
        assertEquals(0, context.getLastUpdate());

        DataPoint data1 = createDataPoint(now, "trace-1");
        context.addDataPoint(data1);
        assertFalse(context.isEmpty());
        assertEquals(now, context.getLastUpdate());

        DataPoint data2 = createDataPoint(now + 1000, "trace-2");
        context.addDataPoint(data2);
        assertEquals(2, context.getDataPointCount());
        assertEquals(now + 1000, context.getLastUpdate());

        WindowState state = context.toState();
        assertEquals(2, state.getDataPoints().size());
        assertEquals(2, context.getDataPointCount());

        WindowedData result = context.emitAndReset();
        assertEquals(2, result.getDataPoints().size());
        assertTrue(context.isEmpty());
        assertEquals(0, context.getDataPointCount());
    }

    private DataPoint createDataPoint(long timestamp, String traceData) {
        return DataPoint.builder()
            .timestamp(timestamp)
            .traceData(traceData.getBytes())
            .attributes(Map.of("trace_id", traceData))
            .build();
    }
}
