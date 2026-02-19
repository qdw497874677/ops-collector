package com.otel.gateway.domain.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Collections;
import java.util.Objects;

/**
 * Windowed data.
 * COLA: Domain model.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class WindowedData {

    /** The window key. */
    private final WindowKey key;

    /** The data points. */
    private final List<DataPoint> dataPoints;

    /** The window type. */
    private final WindowType type;

    /**
     * Constructs a WindowedData.
     *
     * @param pKey the window key
     * @param pDataPoints the data points
     * @param pType the window type
     */
    public WindowedData(
            final WindowKey pKey,
            final List<DataPoint> pDataPoints,
            final WindowType pType) {
        this.key = pKey;
        this.dataPoints = pDataPoints != null
                ? Collections.unmodifiableList(new ArrayList<>(pDataPoints))
                : Collections.emptyList();
        this.type = pType;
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
        return dataPoints;
    }

    /**
     * Gets the window type.
     *
     * @return the window type
     */
    public WindowType getType() {
        return type;
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final WindowedData that = (WindowedData) o;
        return Objects.equals(key, that.key)
                && Objects.equals(dataPoints, that.dataPoints)
                && Objects.equals(type, that.type);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, dataPoints, type);
    }

    @Override
    public String toString() {
        return "WindowedData{"
                + "key=" + key
                + ", dataPoints=" + dataPoints.size()
                + ", type=" + type
                + '}';
    }
}
