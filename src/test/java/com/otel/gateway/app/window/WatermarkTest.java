package com.otel.gateway.app.window;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Watermark类的单元测试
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
    void testUpdateWatermark() throws InterruptedException {
        long beforeTime = System.currentTimeMillis();
        watermark.update(0);
        long afterTime = System.currentTimeMillis();

        long expectedWatermark = beforeTime - ALLOWED_LATENESS.toMillis();
        assertTrue(watermark.getCurrent() >= expectedWatermark);
        assertTrue(watermark.getCurrent() <= afterTime - ALLOWED_LATENESS.toMillis());
    }

    @Test
    void testMultipleUpdatesIncreaseWatermark() throws InterruptedException {
        watermark.update(0);
        long firstWatermark = watermark.getCurrent();

        Thread.sleep(10);

        watermark.update(0);
        long secondWatermark = watermark.getCurrent();

        assertTrue(secondWatermark >= firstWatermark);
    }

    @Test
    void testIsLateWithEarlyEvent() {
        watermark.update(0);
        long eventTime = watermark.getCurrent() - 1000;
        assertTrue(watermark.isLate(eventTime), "Event time before watermark should be late");
    }

    @Test
    void testIsLateWithLateEvent() {
        watermark.update(0);
        long eventTime = watermark.getCurrent() + 1000;
        assertFalse(watermark.isLate(eventTime), "Event time after watermark should not be late");
    }

    @Test
    void testIsLateWithBoundaryEvent() {
        watermark.update(0);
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
        zeroLatenessWatermark.update(0);
        long currentTime = System.currentTimeMillis();
        assertTrue(Math.abs(zeroLatenessWatermark.getCurrent() - currentTime) < 100,
                "Watermark should be close to current time with zero lateness");
    }

    @Test
    void testWatermarkWithDifferentLateness() {
        Duration longLateness = Duration.ofMinutes(10);
        Watermark longLatenessWatermark = new Watermark(longLateness);
        longLatenessWatermark.update(0);
        long currentTime = System.currentTimeMillis();
        long expectedWatermark = currentTime - longLateness.toMillis();
        assertTrue(Math.abs(longLatenessWatermark.getCurrent() - expectedWatermark) < 100,
                "Watermark should account for allowed lateness");
    }

    @Test
    void testThreadSafety() throws InterruptedException {
        Thread[] threads = new Thread[10];
        for (int i = 0; i < threads.length; i++) {
            threads[i] = new Thread(() -> {
                for (int j = 0; j < 100; j++) {
                    watermark.update(j);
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

    @Test
    void testWatermarkNeverDecreases() throws InterruptedException {
        watermark.update(0);
        long firstWatermark = watermark.getCurrent();

        for (int i = 0; i < 10; i++) {
            Thread.sleep(1);
            watermark.update(i);
            assertTrue(watermark.getCurrent() >= firstWatermark,
                    "Watermark should never decrease");
            firstWatermark = watermark.getCurrent();
        }
    }

}
