package com.otel.gateway.domain.model;

import java.util.Map;

/**
 * Aggregated span value object.
 * COLA: Domain layer value object, immutable.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class AggregatedSpan {

    /** The aggregation key. */
    private final AggregationKey key;

    /** The merged attributes. */
    private final Map<String, String> mergedAttributes;

    /** The duration in milliseconds. */
    private final long duration;

    /** The trigger type. */
    private final TriggerType triggerType;

    /**
     * Constructs an AggregatedSpan.
     *
     * @param pKey the aggregation key
     * @param pMergedAttributes the merged attributes
     * @param pDuration the duration in milliseconds
     * @param pTriggerType the trigger type
     */
    public AggregatedSpan(
            final AggregationKey pKey,
            final Map<String, String> pMergedAttributes,
            final long pDuration,
            final TriggerType pTriggerType) {
        this.key = pKey;
        this.mergedAttributes = Map.copyOf(pMergedAttributes);
        this.duration = pDuration;
        this.triggerType = pTriggerType;
    }

    /**
     * Gets the aggregation key.
     *
     * @return the aggregation key
     */
    public AggregationKey getKey() {
        return key;
    }

    /**
     * Gets the merged attributes.
     *
     * @return the merged attributes
     */
    public Map<String, String> getMergedAttributes() {
        return mergedAttributes;
    }

    /**
     * Gets the duration.
     *
     * @return the duration in milliseconds
     */
    public long getDuration() {
        return duration;
    }

    /**
     * Gets the trigger type.
     *
     * @return the trigger type
     */
    public TriggerType getTriggerType() {
        return triggerType;
    }

    @Override
    public String toString() {
        return "AggregatedSpan{"
                + "key=" + key
                + ", mergedAttributes=" + mergedAttributes
                + ", duration=" + duration
                + ", triggerType=" + triggerType
                + '}';
    }
}
