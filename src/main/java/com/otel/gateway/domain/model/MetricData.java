package com.otel.gateway.domain.model;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 指标数据值对象
 * COLA: Domain 层值对象，不可变
 */
public final class MetricData {

    public enum Type { GAUGE, COUNTER, HISTOGRAM }

    private final String name;
    private final Type type;
    private final double value;
    private final long timestamp;
    private final Map<String, String> attributes;

    private MetricData(Builder builder) {
        this.name = builder.name;
        this.type = builder.type;
        this.value = builder.value;
        this.timestamp = builder.timestamp;
        this.attributes = Collections.unmodifiableMap(new HashMap<>(builder.attributes));
    }

    public String getName() { return name; }
    public Type getType() { return type; }
    public double getValue() { return value; }
    public long getTimestamp() { return timestamp; }
    public Map<String, String> getAttributes() { return attributes; }

    public static MetricData gauge(String name, double value) {
        return builder().name(name).type(Type.GAUGE).value(value)
            .timestamp(System.currentTimeMillis()).build();
    }

    public static MetricData counter(String name, double value) {
        return builder().name(name).type(Type.COUNTER).value(value)
            .timestamp(System.currentTimeMillis()).build();
    }

    public static MetricData histogram(String name, double value) {
        return builder().name(name).type(Type.HISTOGRAM).value(value)
            .timestamp(System.currentTimeMillis()).build();
    }

    public static Builder builder() { return new Builder(); }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        MetricData that = (MetricData) o;
        return Double.compare(that.value, value) == 0 &&
               timestamp == that.timestamp &&
               Objects.equals(name, that.name) && type == that.type &&
               Objects.equals(attributes, that.attributes);
    }

    @Override
    public int hashCode() { return Objects.hash(name, type, value, timestamp, attributes); }

    @Override
    public String toString() {
        return "MetricData{name='" + name + "', type=" + type + ", value=" + value + '}';
    }

    public static class Builder {
        private String name;
        private Type type = Type.GAUGE;
        private double value;
        private long timestamp = System.currentTimeMillis();
        private Map<String, String> attributes = new HashMap<>();

        public Builder name(String name) { this.name = name; return this; }
        public Builder type(Type type) { this.type = type; return this; }
        public Builder value(double value) { this.value = value; return this; }
        public Builder timestamp(long timestamp) { this.timestamp = timestamp; return this; }
        public Builder attributes(Map<String, String> attrs) {
            this.attributes = attrs != null ? new HashMap<>(attrs) : new HashMap<>();
            return this;
        }
        public Builder addAttribute(String key, String value) {
            this.attributes.put(key, value); return this;
        }
        public MetricData build() {
            Objects.requireNonNull(name, "name cannot be null");
            return new MetricData(this);
        }
    }
}
