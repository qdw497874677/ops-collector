package com.otel.gateway.domain.model;

/**
 * Window type enumeration.
 * COLA: Domain model enumeration.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public enum WindowType {

    /**
     * Session window - default session window type.
     */
    SESSION,

    /**
     * Session merge - A+B→C merge result.
     */
    SESSION_MERGED,

    /**
     * Session partial - output A when timeout.
     */
    SESSION_PARTIAL,

    /**
     * Tumbling window - fixed size, non-overlapping.
     */
    TUMBLING,

    /**
     * Custom window - user defined.
     */
    CUSTOM
}
