package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.AggregationKey;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.TriggerType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class AggregationState {

    private final AggregationKey key;
    private final long startTime;
    private final List<DataPoint> dataPoints;
    private final Map<String, String> mergedAttributes;
    private final AggregationConfig config;
    private final AttributeMerger attributeMerger;

    public AggregationState(AggregationKey key, long startTime, AggregationConfig config) {
        this.key = key;
        this.startTime = startTime;
        this.dataPoints = new ArrayList<>();
        this.mergedAttributes = Map.of();
        this.config = config;
        this.attributeMerger = new AttributeMerger(config.getAttributeStrategies());
    }

    private AggregationState(
        AggregationKey key,
        long startTime,
        List<DataPoint> dataPoints,
        Map<String, String> mergedAttributes,
        AggregationConfig config
    ) {
        this.key = key;
        this.startTime = startTime;
        this.dataPoints = new ArrayList<>(dataPoints);
        this.mergedAttributes = Map.copyOf(mergedAttributes);
        this.config = config;
        this.attributeMerger = new AttributeMerger(config.getAttributeStrategies());
    }

    public AggregationState addDataPoint(DataPoint dp) {
        Map<String, String> updatedAttrs = attributeMerger.merge(
            Collections.singletonList(dp),
            this.mergedAttributes
        );

        List<DataPoint> updatedPoints = new ArrayList<>(this.dataPoints);
        updatedPoints.add(dp);

        return new AggregationState(key, startTime, updatedPoints, updatedAttrs, config);
    }

    public AggregatedSpan toAggregatedSpan(TriggerType triggerType) {
        return new AggregatedSpan(
            key,
            mergedAttributes,
            calculateDuration(),
            triggerType
        );
    }

    private long calculateDuration() {
        if (dataPoints.isEmpty()) {
            return 0L;
        }
        return System.currentTimeMillis() - startTime;
    }

    public AggregationKey getKey() {
        return key;
    }

    public long getStartTime() {
        return startTime;
    }

    public List<DataPoint> getDataPoints() {
        return Collections.unmodifiableList(dataPoints);
    }

    public Map<String, String> getMergedAttributes() {
        return mergedAttributes;
    }

    public boolean hasAttribute(String attrName) {
        return mergedAttributes.containsKey(attrName) &&
               mergedAttributes.get(attrName) != null &&
               !mergedAttributes.get(attrName).isEmpty();
    }
}
