package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import java.util.Set;

/**
 * Window assigner interface.
 * COLA: App layer window assigner interface.
 *
 * @param <T> window/aggregation result type
 */
public interface IWindower<T> {
    /**
     * Assign windows for a data point.
     *
     * @param data input data point
     * @return set of assigned windows (one data point may belong to
     *         multiple windows)
     */
    Set<T> assign(DataPoint data);

    /**
     * Check if window should trigger.
     *
     * @param window window
     * @param currentWatermark current watermark
     * @return true if window should trigger
     */
    boolean shouldTrigger(T window, long currentWatermark);

    /**
     * Merge two windows.
     *
     * @param w1 first window
     * @param w2 second window
     * @return merged window
     */
    T merge(T w1, T w2);
}
