package com.otel.gateway.domain.model;

/**
 * Window key value object.
 * COLA: Value object, immutable.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class WindowKey {

    /** The key value. */
    private final String value;

    /**
     * Constructs a WindowKey.
     *
     * @param pValue the key value
     * @throws IllegalArgumentException if value is null or empty
     */
    public WindowKey(final String pValue) {
        if (pValue == null || pValue.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "WindowKey value cannot be null or empty");
        }
        this.value = pValue;
    }

    /**
     * Gets the value.
     *
     * @return the value
     */
    public String getValue() {
        return value;
    }

    @Override
    public boolean equals(final Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof WindowKey)) {
            return false;
        }
        final WindowKey other = (WindowKey) obj;
        return value.equals(other.value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }

    @Override
    public String toString() {
        return "WindowKey(" + value + ")";
    }
}
