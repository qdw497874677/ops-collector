package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.domain.model.WindowType;
import com.otel.gateway.domain.model.WindowedData;

import java.util.List;
import java.util.ArrayList;

/**
 * Window context.
 * COLA: Manages window state.
 *
 * <p>WindowContext is responsible for managing the state of active windows,
 * including data point accumulation, window triggering, and state persistence.
 * It is thread-safe and supports concurrent data point addition.</p>
 *
 * <p>Main responsibilities:</p>
 * <ul>
 *   <li>Accumulate data points into windows</li>
 *   <li>Track last update time</li>
 *   <li>Trigger windows and reset state</li>
 *   <li>Convert to persistable WindowState</li>
 * </ul>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class WindowContext {

    /** Window key. */
    private final WindowKey key;
    /** Window object. */
    private final Window window;
    /** List of data points. */
    private final List<DataPoint> dataPoints;
    /** Last update time. */
    private long lastUpdate;

    /**
     * Constructs a window context.
     *
     * @param windowKey window key, identifies unique window
     * @param windowObj window object, contains window metadata
     * @throws IllegalArgumentException if windowKey or windowObj is null
     */
    public WindowContext(final WindowKey windowKey, final Window windowObj) {
        if (windowKey == null) {
            throw new IllegalArgumentException("WindowKey cannot be null");
        }
        if (windowObj == null) {
            throw new IllegalArgumentException("Window cannot be null");
        }
        this.key = windowKey;
        this.window = windowObj;
        this.dataPoints = new ArrayList<>();
        this.lastUpdate = 0;
    }

    /**
     * Adds a data point to the window.
     *
     * <p>This method is thread-safe and supports concurrent calls. Data points
     * are added to an internal list and the last update time is updated.</p>
     *
     * @param dataPoint data point to add
     * @throws IllegalArgumentException if dataPoint is null
     */
    public synchronized void addDataPoint(final DataPoint dataPoint) {
        if (dataPoint == null) {
            throw new IllegalArgumentException("DataPoint cannot be null");
        }
        dataPoints.add(dataPoint);
        long timestamp = dataPoint.getTimestamp();
        if (timestamp > lastUpdate) {
            lastUpdate = timestamp;
        }
    }

    /**
     * Gets the window key.
     *
     * @return the window key
     */
    public WindowKey getKey() {
        return key;
    }

    /**
     * Gets the window object.
     *
     * @return the window object
     */
    public Window getWindow() {
        return window;
    }

    /**
     * Gets a defensive copy of the data points list.
     *
     * <p>The returned list is a new ArrayList instance, modifications to the
     * returned list will not affect internal state.</p>
     *
     * @return a copy of the data points list
     */
    public List<DataPoint> getDataPoints() {
        return new ArrayList<>(dataPoints);
    }

    /**
     * Gets the number of data points.
     *
     * @return current data point count
     */
    public int getDataPointCount() {
        return dataPoints.size();
    }

    /**
     * Gets the last update time.
     *
     * @return last update time in milliseconds
     */
    public long getLastUpdate() {
        return lastUpdate;
    }

    /**
     * Emits window output and resets state.
     *
     * <p>This method will:</p>
     * <ol>
     *   <li>Create a defensive copy of current data points</li>
     *   <li>Clear the internal data points list</li>
     *   <li>Return a WindowedData object containing all data points</li>
     * </ol>
     *
     * <p>This method is thread-safe and ensures correct clearing and returning
     * of data in multi-threaded environments.</p>
     *
     * @return WindowedData containing all accumulated data points
     */
    public synchronized WindowedData emitAndReset() {
        List<DataPoint> result = new ArrayList<>(dataPoints);
        dataPoints.clear();
        return new WindowedData(key, result, WindowType.SESSION_MERGED);
    }

    /**
     * Converts to persistable WindowState.
     *
     * <p>This method creates a WindowState object for window state persistence
     * and recovery. The returned WindowState contains window key, data points
     * list, and last update time.</p>
     *
     * @return WindowState containing current window state
     */
    public synchronized WindowState toState() {
        WindowState state = new WindowState(key);
        for (DataPoint dp : dataPoints) {
            state.addDataPoint(dp);
        }
        return state;
    }

    /**
     * Checks if window is empty.
     *
     * @return true if window has no data points
     */
    public boolean isEmpty() {
        return dataPoints.isEmpty();
    }

    /**
     * Gets string representation of the window.
     *
     * @return string containing window key, data point count, and last
     *         update time
     */
    @Override
    public String toString() {
        return "WindowContext{"
                + "key=" + key
                + ", dataPoints=" + dataPoints.size()
                + ", lastUpdate=" + lastUpdate
                + '}';
    }
}
