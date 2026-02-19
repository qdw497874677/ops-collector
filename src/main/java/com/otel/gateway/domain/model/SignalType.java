package com.otel.gateway.domain.model;

/**
 * Telemetry signal type enumeration.
 * COLA: Domain layer value object.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public enum SignalType {

    /** Traces signal type. */
    TRACES("traces"),

    /** Metrics signal type. */
    METRICS("metrics"),

    /** Logs signal type. */
    LOGS("logs");

    /** The name. */
    private final String name;

    /**
     * Constructs a SignalType.
     *
     * @param pName the name
     */
    SignalType(final String pName) {
        this.name = pName;
    }

    /**
     * Gets the name.
     *
     * @return the name
     */
    public String getName() {
        return name;
    }

    /**
     * Gets the SignalType from name.
     *
     * @param pName the name
     * @return the signal type
     * @throws IllegalArgumentException if name is null or unknown
     */
    public static SignalType fromName(final String pName) {
        if (pName == null) {
            throw new IllegalArgumentException(
                    "Signal name cannot be null");
        }
        for (final SignalType type : values()) {
            if (type.name.equalsIgnoreCase(pName)) {
                return type;
            }
        }
        throw new IllegalArgumentException(
                "Unknown signal type: " + pName);
    }
}
