package com.otel.gateway.domain.model;

/**
 * Trigger type enumeration.
 * COLA: Domain layer value object.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public enum TriggerType {

    /** Attribute trigger (window.end). */
    ATTRIBUTE,

    /** Time trigger. */
    TIMEOUT,

    /** Manual trigger. */
    MANUAL
}
