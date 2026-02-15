package com.otel.gateway.domain.model;

import com.otel.gateway.app.aggregation.AggregationKey;

import java.util.Collections;
import java.util.Map;

public class AggregatedSpan {

    private final AggregationKey key;
    private final Map<String, String> mergedAttributes;
    private final long duration;
    private final TriggerType triggerType;

    public AggregatedSpan(
        AggregationKey key,
        Map<String, String> mergedAttributes,
        long duration,
        TriggerType triggerType
    ) {
        this.key = key;
        this.mergedAttributes = Map.copyOf(mergedAttributes);
        this.duration = duration;
        this.triggerType = triggerType;
    }

    public AggregationKey getKey() {
        return key;
    }

    public Map<String, String> getMergedAttributes() {
        return mergedAttributes;
    }

    public long getDuration() {
        return duration;
    }

    public TriggerType getTriggerType() {
        return triggerType;
    }

    @Override
    public String toString() {
        return "AggregatedSpan{" +
               "key=" + key +
               ", mergedAttributes=" + mergedAttributes +
               ", duration=" + duration +
               ", triggerType=" + triggerType +
               '}';
    }
}
