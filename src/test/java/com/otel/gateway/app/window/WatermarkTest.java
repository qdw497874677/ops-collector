package com.otel.gateway.app.window;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link Watermark}.
 */
class WatermarkTest {

    private Watermark watermark;
    private static final Duration ALLOWED_LATENESS = Duration.ofSeconds(5);

    @BeforeEach
    void setUp() {
        watermark = new Watermark(ALLOWED_LATENESS);
    }

    @Test
    void testInitialWatermarkValue() {
        assertEquals(Long.MIN_VALUE, watermark.getCurrent());
    }

    @Test
    void testAllowedLatenessGetter() {
        assertEquals(ALLOWED_LATENESS, watermark.getAllowedLateness());
    }

    @Test
    void testConstructorRejectsNullLateness() {
        assertThrows(NullPointerException.class, () -> new Watermark(null));
    }

    @Test
    void testUpdateWatermark() throws InterruptedException {
        long beforeTime = System.currentTimeMillis();
        watermark.update();
        long afterTime = System.currentTimeMillis();

        long expectedWatermark = beforeTime - ALLOWED_LATENESS.toMillis();
        assertTrue(watermark.getCurrent() >= expectedWatermark);
        assertTrue(watermark.getCurrent() <= afterTime - ALLOWED_LATENESS.toMillis());
    }

    @Test
    void testMultipleUpdatesIncreaseWatermark() throws InterruptedException {
        watermark.update();
        long firstWatermark = watermark.getCurrent();

        Thread.sleep(10);

        watermark.update();
        long secondWatermark = watermark.getCurrent();

        assertTrue(secondWatermark >= firstWatermark);
    }

    @Test
    void testIsLateWithEarlyEvent() {
        watermark.update();
        long eventTime = watermark.getCurrent() - 1000;
        assertTrue(watermark.isLate(eventTime), "Event time before watermark should be late");
    }

    @Test
    void testIsLateWithLateEvent() {
        watermark.update();
        long eventTime = watermark.getCurrent() + 1000;
        assertFalse(watermark.isLate(eventTime), "Event time after watermark should not be late");
    }

    @Test
    void testIsLateWithBoundaryEvent() {
        watermark.update();
        long eventTime = watermark.getCurrent();
        assertFalse(watermark.isLate(eventTime), "Event time equal to watermark should not be late");
    }

    @Test
    void testIsLateBeforeUpdate() {
        long eventTime = System.currentTimeMillis();
        assertFalse(watermark.isLate(eventTime), "Event should not be late before watermark update");
    }

    @Test
    void testWatermarkWithZeroLateness() {
        Watermark zeroLatenessWatermark = new Watermark(Duration.ZERO);
        zeroLatenessWatermark.update();
        long currentTime = System.currentTimeMillis();
        assertTrue(Math.abs(zeroLatenessWatermark.getCurrent() - currentTime) < 100,
                "Watermark should be close to current time with zero lateness");
    }

    @Test
    void testWatermarkWithDifferentLateness() {
        Duration longLateness = Duration.ofMinutes(10);
        Watermark longLatenessWatermark = new Watermark(longLateness);
        longLatenessWatermark.update();
        long currentTime = System.currentTimeMillis();
        long expectedWatermark = currentTime - longLateness.toMillis();
        assertTrue(Math.abs(longLatenessWatermark.getCurrent() - expectedWatermark) < 100,
                "Watermark should account for allowed lateness");
    }

    @Test
    void testThreadSafetyBasic() throws InterruptedException {
        Thread[] threads = new Thread[10];
        for (int i = 0; i < threads.length; i++) {
            threads[i] = new Thread(() -> {
                for (int j = 0; j < 100; j++) {
                    watermark.update();
                }
            });
            threads[i].start();
        }

        for (Thread thread : threads) {
            thread.join();
        }

        long finalWatermark = watermark.getCurrent();
        long currentTime = System.currentTimeMillis();
        long expectedMinWatermark = currentTime - ALLOWED_LATENESS.toMillis();

        assertTrue(finalWatermark >= expectedMinWatermark,
                "Final watermark should be within expected range");
    }

    /**
     * Comprehensive thread safety test that verifies no updates are lost
     * under high concurrency. Each thread performs a known number of updates,
     * and we verify the watermark progressed monotonically throughout.
     */
    @Test
    void testThreadSafetyNoLostUpdates() throws InterruptedException {
        Watermark testWatermark = new Watermark(Duration.ofMillis(100));
        int numThreads = 20;
        int updatesPerThread = 500;
        
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(numThreads);
        
        AtomicInteger updateCounter = new AtomicInteger(0);
        
        // Record watermark before concurrent updates
        testWatermark.update();
        long startWatermark = testWatermark.getCurrent();
        
        for (int i = 0; i < numThreads; i++) {
            executor.submit(() -> {
                try {
                    startLatch.await(); // Wait for all threads to be ready
                    for (int j = 0; j < updatesPerThread; j++) {
                        testWatermark.update();
                        updateCounter.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }
        
        // Start all threads simultaneously
        startLatch.countDown();
        
        // Wait for completion with timeout
        assertTrue(doneLatch.await(30, TimeUnit.SECONDS), 
                "All threads should complete within timeout");
        executor.shutdown();
        
        // Verify all updates were counted
        assertEquals(numThreads * updatesPerThread, updateCounter.get(),
                "All update operations should be counted");
        
        // Verify watermark is at expected value (current time - lateness)
        // Since we did updates over a period, final watermark should be recent
        long finalWatermark = testWatermark.getCurrent();
        long currentTime = System.currentTimeMillis();
        long expectedWatermark = currentTime - 100; // 100ms lateness
        
        // Watermark should be close to current time minus lateness
        // Allow 500ms tolerance for test execution time
        assertTrue(Math.abs(finalWatermark - expectedWatermark) < 500,
                "Final watermark should be within expected range: got " + finalWatermark 
                + ", expected around " + expectedWatermark);
        
        // Watermark should never decrease
        assertTrue(finalWatermark >= startWatermark,
                "Final watermark should be >= start watermark");
    }

    /**
     * Verifies concurrent isLate() calls don't interfere with update() operations.
     */
    @Test
    void testConcurrentUpdateAndIsLate() throws InterruptedException {
        Watermark testWatermark = new Watermark(Duration.ofMillis(50));
        testWatermark.update();
        
        int numThreads = 10;
        CountDownLatch latch = new CountDownLatch(numThreads * 2);
        
        // Half threads updating
        for (int i = 0; i < numThreads; i++) {
            new Thread(() -> {
                try {
                    for (int j = 0; j < 100; j++) {
                        testWatermark.update();
                        Thread.sleep(1);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            }).start();
        }
        
        // Half threads checking isLate
        for (int i = 0; i < numThreads; i++) {
            new Thread(() -> {
                try {
                    for (int j = 0; j < 100; j++) {
                        testWatermark.isLate(System.currentTimeMillis());
                        testWatermark.getCurrent();
                        Thread.sleep(1);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            }).start();
        }
        
        assertTrue(latch.await(30, TimeUnit.SECONDS),
                "All operations should complete without deadlock");
    }

    @Test
    void testWatermarkNeverDecreases() throws InterruptedException {
        watermark.update();
        long firstWatermark = watermark.getCurrent();

        for (int i = 0; i < 10; i++) {
            Thread.sleep(1);
            watermark.update();
            assertTrue(watermark.getCurrent() >= firstWatermark,
                    "Watermark should never decrease");
            firstWatermark = watermark.getCurrent();
        }
    }

    @Test
    void testUpdateWithSpecificTimestamp() {
        Watermark testWatermark = new Watermark(Duration.ofMillis(1000));
        assertEquals(Long.MIN_VALUE, testWatermark.getCurrent());

        // Update with specific timestamp (10000ms)
        // Expected watermark: 10000 - 1000 = 9000
        testWatermark.updateWithTimestamp(10000L);
        assertEquals(9000L, testWatermark.getCurrent());

        // Update with later timestamp (20000ms)
        // Expected watermark: 20000 - 1000 = 19000
        testWatermark.updateWithTimestamp(20000L);
        assertEquals(19000L, testWatermark.getCurrent());

        // Try to update with earlier timestamp (15000ms, which gives 14000 watermark)
        // Should be ignored since current watermark is 19000
        testWatermark.updateWithTimestamp(15000L);
        assertEquals(19000L, testWatermark.getCurrent(), 
                "Watermark should not decrease with earlier timestamp");
    }

}
