package com.otel.gateway.domain.model;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Window domain model.
 * COLA: Domain model.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class Window {

    /** The window key. */
    private final WindowKey key;

    /** The start time in milliseconds. */
    private final long startTime;

    /** The data points. */
    private final List<DataPoint> dataPoints;

    /** The window type. */
    private final WindowType windowType;

    /**
     * Constructs a Window.
     *
     * @param pKey the window key
     * @param pStartTime the start time in milliseconds
     * @param pDataPoints the data points
     */
    public Window(
            final WindowKey pKey,
            final long pStartTime,
            final List<DataPoint> pDataPoints) {
        this(pKey, pStartTime, pDataPoints, WindowType.SESSION);
    }

    /**
     * Constructs a Window.
     *
     * @param pKey the window key
     * @param pStartTime the start time in milliseconds
     * @param pDataPoints the data points
     * @param pWindowType the window type
     */
    public Window(
            final WindowKey pKey,
            final long pStartTime,
            final List<DataPoint> pDataPoints,
            final WindowType pWindowType) {
        this.key = pKey;
        this.startTime = pStartTime;
        this.dataPoints = pDataPoints != null
                ? Collections.unmodifiableList(new ArrayList<>(pDataPoints))
                : Collections.emptyList();
        this.windowType = pWindowType != null
                ? pWindowType
                : WindowType.SESSION;
    }

    /**
     * Checks if the window is expired.
     *
     * @param pCurrentTime the current time
     * @param pSessionGap the session gap
     * @return true if expired
     */
    public boolean isExpired(
            final long pCurrentTime,
            final Duration pSessionGap) {
        return dataPoints.isEmpty()
                && (pCurrentTime - getLastUpdateTime())
                > pSessionGap.toMillis() * 2;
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
     * Gets the start time.
     *
     * @return the start time in milliseconds
     */
    public long getStartTime() {
        return startTime;
    }

    /**
     * Gets the data points.
     * The returned list is immutable.
     *
     * @return the data points
     */
    public List<DataPoint> getDataPoints() {
        return dataPoints;
    }

    /**
     * Gets the last update time.
     * Returns start time if no data points.
     *
     * @return the last update time in milliseconds
     */
    public long getLastUpdateTime() {
        return dataPoints.isEmpty()
                ? startTime
                : dataPoints.get(dataPoints.size() - 1).getTimestamp();
    }

    /**
     * Gets the window type.
     *
     * @return the window type
     */
    public WindowType getWindowType() {
        return windowType;
    }

    /**
     * Creates a new window with the specified window type.
     *
     * @param pWindowType the new window type
     * @return a new Window
     */
    public Window withWindowType(final WindowType pWindowType) {
        return new Window(this.key, this.startTime,
                this.dataPoints, pWindowType);
    }

    /**
     * Creates a new window with an added data point.
     *
     * @param pDataPoint the data point to add
     * @return a new Window
     */
    public Window withAddedDataPoint(final DataPoint pDataPoint) {
        List<DataPoint> newDataPoints = new ArrayList<>(this.dataPoints);
        newDataPoints.add(pDataPoint);
        return new Window(
                this.key, this.startTime, newDataPoints, this.windowType);
    }

    @Override
    public String toString() {
        return "Window{"
                + "key=" + key
                + ", startTime=" + startTime
                + ", dataPoints=" + dataPoints.size()
                + ", lastUpdate=" + getLastUpdateTime()
                + ", windowType=" + windowType
                + '}';
    }
}
