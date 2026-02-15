package com.otel.gateway.domain.model;

import com.otel.gateway.domain.model.DataPoint;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class AggregationKey {

    private final String traceId;
    private final Map<String, String> groupByValues;

    private AggregationKey(String traceId, Map<String, String> groupByValues) {
        this.traceId = traceId;
        this.groupByValues = Map.copyOf(groupByValues);
    }

    public static AggregationKey from(DataPoint dataPoint, List<String> groupByAttributes) {
        if (dataPoint == null) {
            throw new IllegalArgumentException("DataPoint cannot be null");
        }
        String traceId = dataPoint.getAttributes().get("traceId");
         
        Map<String, String> values = groupByAttributes.stream()
            .collect(Collectors.toMap(
                attr -> attr,
                attr -> {
                    String value = dataPoint.getAttributes().get(attr);
                    return value;
                }
            ));

        return new AggregationKey(traceId, values);
    }

    public String getTraceId() {
        return traceId;
    }

    public Map<String, String> getGroupByValues() {
        return groupByValues;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AggregationKey that = (AggregationKey) o;
        return Objects.equals(traceId, that.traceId) &&
               Objects.equals(groupByValues, that.groupByValues);
    }

    @Override
    public int hashCode() {
        return Objects.hash(traceId, groupByValues);
    }

    @Override
    public String toString() {
        return "AggregationKey{" +
               "traceId='" + traceId + '\'' +
               ", groupByValues=" + groupByValues +
               '}';
    }
}
