package com.otel.gateway.domain.model;

import java.util.List;
import java.util.ArrayList;
import java.util.Collections;

/**
 * Window state domain model.
 * COLA: Domain model.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class WindowState {

    /** The window key. */
    private final WindowKey key;

    /** The data points. */
    private final List<DataPoint> dataPoints;

    /** The last update time. */
    private final long lastUpdate;

    /**
     * Constructs a WindowState.
     *
     * @param pKey the window key
     */
    public WindowState(final WindowKey pKey) {
        this.key = pKey;
        this.dataPoints = new ArrayList<>();
        this.lastUpdate = 0;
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
     * Gets the data points.
     * The returned list is immutable.
     *
     * @return the data points
     */
    public List<DataPoint> getDataPoints() {
        return Collections.unmodifiableList(dataPoints);
    }

    /**
     * Gets the last update time.
     *
     * @return the last update time in milliseconds
     */
    public long getLastUpdate() {
        return lastUpdate;
    }

    /**
     * Sets the last update time.
     * Package-private for repository use.
     *
     * @param pLastUpdate the last update time
     */
    public void setLastUpdate(final long pLastUpdate) {
    }

    /**
     * Adds a data point.
     *
     * @param pDataPoint the data point
     */
    public void addDataPoint(final DataPoint pDataPoint) {
        dataPoints.add(pDataPoint);
    }

    @Override
    public String toString() {
        return "WindowState{"
                + "key=" + key
                + ", dataPoints=" + dataPoints.size()
                + ", lastUpdate=" + lastUpdate
                + '}';
    }
}
