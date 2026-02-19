package com.otel.gateway.domain.model;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Aggregation key value object.
 * COLA: Domain layer value object, immutable.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class AggregationKey {

    /** The trace ID. */
    private final String traceId;

    /** The group by values. */
    private final Map<String, String> groupByValues;

    /**
     * Constructs an AggregationKey (private for factory method).
     *
     * @param pTraceId the trace ID
     * @param pGroupByValues the group by values
     */
    private AggregationKey(
            final String pTraceId,
            final Map<String, String> pGroupByValues) {
        this.traceId = pTraceId;
        this.groupByValues = Map.copyOf(pGroupByValues);
    }

    /**
     * Creates an AggregationKey from a DataPoint.
     *
     * @param pDataPoint the data point
     * @param pGroupByAttributes the group by attributes
     * @return the aggregation key
     * @throws IllegalArgumentException if dataPoint is null
     */
    public static AggregationKey from(
            final DataPoint pDataPoint,
            final List<String> pGroupByAttributes) {
        if (pDataPoint == null) {
            throw new IllegalArgumentException(
                    "DataPoint cannot be null");
        }
        String traceId = pDataPoint.getAttributes().get("traceId");

        Map<String, String> values = pGroupByAttributes.stream()
                .collect(Collectors.toMap(
                        attr -> attr,
                        attr -> pDataPoint.getAttributes().get(attr)));

        return new AggregationKey(traceId, values);
    }

    /**
     * Gets the trace ID.
     *
     * @return the trace ID
     */
    public String getTraceId() {
        return traceId;
    }

    /**
     * Gets the group by values.
     *
     * @return the group by values
     */
    public Map<String, String> getGroupByValues() {
        return groupByValues;
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final AggregationKey that = (AggregationKey) o;
        return Objects.equals(traceId, that.traceId)
                && Objects.equals(groupByValues, that.groupByValues);
    }

    @Override
    public int hashCode() {
        return Objects.hash(traceId, groupByValues);
    }

    @Override
    public String toString() {
        return "AggregationKey{"
                + "traceId='" + traceId + '\''
                + ", groupByValues=" + groupByValues
                + '}';
    }
}
