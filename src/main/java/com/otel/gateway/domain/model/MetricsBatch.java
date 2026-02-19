package com.otel.gateway.domain.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Metrics batch value object.
 * COLA: Domain layer value object, immutable.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class MetricsBatch {

    /** Empty metrics batch instance. */
    private static final MetricsBatch EMPTY =
            new MetricsBatch(Collections.emptyList());

    /** The list of metrics. */
    private final List<MetricData> metrics;

    /**
     * Constructs a MetricsBatch (private for factory methods).
     *
     * @param pMetrics the list of metrics
     */
    private MetricsBatch(final List<MetricData> pMetrics) {
        this.metrics = Collections.unmodifiableList(
                new ArrayList<>(pMetrics));
    }

    /**
     * Gets an empty batch.
     *
     * @return an empty metrics batch
     */
    public static MetricsBatch empty() {
        return EMPTY;
    }

    /**
     * Creates a batch from varargs.
     *
     * @param pMetrics the metrics
     * @return a metrics batch
     */
    public static MetricsBatch of(final MetricData... pMetrics) {
        if (pMetrics == null || pMetrics.length == 0) {
            return EMPTY;
        }
        List<MetricData> list = List.of(pMetrics);
        return new MetricsBatch(list);
    }

    /**
     * Adds a metric to the batch.
     *
     * @param pMetric the metric to add
     * @return a new batch with the added metric
     * @throws IllegalArgumentException if metric is null
     */
    public MetricsBatch add(final MetricData pMetric) {
        Objects.requireNonNull(pMetric, "metric cannot be null");
        List<MetricData> newMetrics = new ArrayList<>(this.metrics);
        newMetrics.add(pMetric);
        return new MetricsBatch(newMetrics);
    }

    /**
     * Merges another batch with this one.
     *
     * @param pOther the other batch
     * @return a new merged batch
     */
    public MetricsBatch merge(final MetricsBatch pOther) {
        if (pOther == null || pOther.isEmpty()) {
            return this;
        }
        if (this.isEmpty()) {
            return pOther;
        }
        List<MetricData> newMetrics = new ArrayList<>(this.metrics);
        newMetrics.addAll(pOther.metrics);
        return new MetricsBatch(newMetrics);
    }

    /**
     * Gets the metrics.
     *
     * @return the metrics
     */
    public List<MetricData> getMetrics() {
        return metrics;
    }

    /**
     * Gets the size.
     *
     * @return the size
     */
    public int size() {
        return metrics.size();
    }

    /**
     * Checks if empty.
     *
     * @return true if empty
     */
    public boolean isEmpty() {
        return metrics.isEmpty();
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final MetricsBatch that = (MetricsBatch) o;
        return Objects.equals(metrics, that.metrics);
    }

    @Override
    public int hashCode() {
        return Objects.hash(metrics);
    }

    @Override
    public String toString() {
        return "MetricsBatch{size=" + metrics.size() + '}';
    }
}
