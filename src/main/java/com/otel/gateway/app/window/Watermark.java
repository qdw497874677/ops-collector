package com.otel.gateway.app.window;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Watermark mechanism for handling out-of-order data in stream processing.
 *
 * <h2>Watermark Strategy</h2>
 * This implementation uses a time-based watermark strategy where:
 * <ul>
 *   <li>Watermark = Current Time - Allowed Lateness</li>
 *   <li>Events with timestamp less than watermark are considered late</li>
 *   <li>Watermark is monotonic (never decreases)</li>
 * </ul>
 *
 * <h2>Late Data Handling</h2>
 * Late data is determined by comparing event timestamps against the watermark:
 * <ul>
 *   <li>eventTime less than watermark - Event is late</li>
 *   <li>eventTime greater than or equal watermark - Event is on-time</li>
 * </ul>
 *
 * <h2>Thread Safety</h2>
 * This class is thread-safe. All state is managed using AtomicLong which
 * provides both visibility (happens-before relationship) and atomicity for
 * compound operations like the max-update in update().
 *
 * <h2>Usage Example</h2>
 * <pre>{@code
 * // Create watermark with 5 seconds allowed lateness
 * Watermark watermark = new Watermark(Duration.ofSeconds(5));
 *
 * // Update watermark periodically (e.g., every second)
 * ExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
 * scheduler.scheduleAtFixedRate(() -> {
 *     watermark.update();
 * }, 0, 1, TimeUnit.SECONDS);
 *
 * // Check if incoming event is late
 * public void processEvent(long eventTimestamp) {
 *     if (watermark.isLate(eventTimestamp)) {
 *         // Handle late data (drop, side output, etc.)
 *         System.out.println("Late event: " + eventTimestamp);
 *     } else {
 *         // Process on-time event
 *         System.out.println("Processing: " + eventTimestamp);
 *     }
 * }
 * }</pre>
 *
 * @see java.time.Duration
 * @see java.util.concurrent.atomic.AtomicLong
 */
public final class Watermark {
    /** Allowed event lateness. */
    private final Duration allowedLateness;
    /** Current watermark value (atomic). */
    private final AtomicLong currentWatermark;

    /**
     * Constructs a Watermark instance with the specified allowed lateness.
     *
     * @param lateness the maximum allowed delay for events; must be non-null
     * @throws NullPointerException if lateness is null
     */
    public Watermark(final Duration lateness) {
        if (lateness == null) {
            throw new NullPointerException("lateness cannot be null");
        }
        this.allowedLateness = lateness;
        this.currentWatermark = new AtomicLong(Long.MIN_VALUE);
    }

    /**
     * Updates the watermark with a specific timestamp.
     *
     * <p>The watermark is calculated as: timestamp - allowedLateness.
     * This method is primarily intended for testing purposes where
     * deterministic timestamps are required.</p>
     *
     * <p>This method is thread-safe and can be called concurrently from
     * multiple threads.</p>
     *
     * @param timestamp the timestamp to use for watermark calculation
     */
    public void updateWithTimestamp(final long timestamp) {
        long watermark = timestamp - allowedLateness.toMillis();
        currentWatermark.updateAndGet(current -> Math.max(current, watermark));
    }

    /**
     * Updates the watermark to the latest time-based value.
     *
     * <p>The watermark is calculated as: currentTimeMillis - allowedLateness.
     * The update uses atomic max operation to ensure the watermark never
     * decreases even under concurrent updates from multiple threads.</p>
     *
     * <p>This method is thread-safe and can be called concurrently from
     * multiple threads.</p>
     *
     * <h3>Thread Safety</h3>
     * Uses AtomicLong.updateAndGet which guarantees atomic execution of the
     * max operation, preventing lost updates in concurrent scenarios.
     */
    public void update() {
        updateWithTimestamp(System.currentTimeMillis());
    }

    /**
     * Determines if an event with the given timestamp is late.
     *
     * <p>An event is considered late if its timestamp is less than the current
     * watermark. Late events typically represent data that arrived after the
     * window for processing them has already closed.</p>
     *
     * <p>This method is thread-safe and can be called concurrently with
     * update().</p>
     *
     * @param eventTime the timestamp of the event to check
     * @return true if the event is late (timestamp less than watermark),
     *         false otherwise
     */
    public boolean isLate(final long eventTime) {
        return eventTime < currentWatermark.get();
    }

    /**
     * Returns the current watermark value.
     *
     * <p>This method provides a consistent snapshot of the watermark at the
     * time of call. Note that in concurrent scenarios, the watermark may be
     * updated by other threads immediately after this method returns.</p>
     *
     * @return the current watermark timestamp
     */
    public long getCurrent() {
        return currentWatermark.get();
    }

    /**
     * Returns the allowed lateness duration.
     *
     * @return the allowed lateness; never null
     */
    public Duration getAllowedLateness() {
        return allowedLateness;
    }
}
