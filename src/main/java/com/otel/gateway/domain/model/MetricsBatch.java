package com.otel.gateway.domain.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * 批量指标数据值对象
 * COLA: Domain层值对象，不可变
 */
public final class MetricsBatch {

    private static final MetricsBatch EMPTY = new MetricsBatch(Collections.emptyList());

    private final List<MetricData> metrics;

    private MetricsBatch(List<MetricData> metrics) {
        this.metrics = Collections.unmodifiableList(new ArrayList<>(metrics));
    }

    public static MetricsBatch empty() {
        return EMPTY;
    }

    public static MetricsBatch of(MetricData... metrics) {
        if (metrics == null || metrics.length == 0) {
            return EMPTY;
        }
        List<MetricData> list = new ArrayList<>();
        for (MetricData m : metrics) {
            list.add(m);
        }
        return new MetricsBatch(list);
    }

    public MetricsBatch add(MetricData metric) {
        Objects.requireNonNull(metric, "metric cannot be null");
        List<MetricData> newMetrics = new ArrayList<>(this.metrics);
        newMetrics.add(metric);
        return new MetricsBatch(newMetrics);
    }

    public MetricsBatch merge(MetricsBatch other) {
        if (other == null || other.isEmpty()) {
            return this;
        }
        if (this.isEmpty()) {
            return other;
        }
        List<MetricData> newMetrics = new ArrayList<>(this.metrics);
        newMetrics.addAll(other.metrics);
        return new MetricsBatch(newMetrics);
    }

    public List<MetricData> getMetrics() {
        return metrics;
    }

    public int size() {
        return metrics.size();
    }

    public boolean isEmpty() {
        return metrics.isEmpty();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        MetricsBatch that = (MetricsBatch) o;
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
