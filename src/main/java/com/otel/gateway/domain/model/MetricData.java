package com.otel.gateway.domain.model;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Metric data value object.
 * COLA: Domain layer value object, immutable.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class MetricData {

    /** The name. */
    private final String name;

    /** The type. */
    private final Type type;

    /** The value. */
    private final double value;

    /** The timestamp. */
    private final long timestamp;

    /** The attributes. */
    private final Map<String, String> attributes;

    /**
     * Metric type enumeration.
     */
    public enum Type {
        /** Gauge metric type. */
        GAUGE,
        /** Counter metric type. */
        COUNTER,
        /** Histogram metric type. */
        HISTOGRAM
    }

    /**
     * Constructs a MetricData (private for builder).
     *
     * @param pBuilder the builder
     */
    private MetricData(final Builder pBuilder) {
        this.name = pBuilder.name;
        this.type = pBuilder.type;
        this.value = pBuilder.value;
        this.timestamp = pBuilder.timestamp;
        this.attributes = Collections.unmodifiableMap(
                new HashMap<>(pBuilder.attributes));
    }

    /**
     * Gets the name.
     *
     * @return the name
     */
    public String getName() {
        return name;
    }

    /**
     * Gets the type.
     *
     * @return the type
     */
    public Type getType() {
        return type;
    }

    /**
     * Gets the value.
     *
     * @return the value
     */
    public double getValue() {
        return value;
    }

    /**
     * Gets the timestamp.
     *
     * @return the timestamp
     */
    public long getTimestamp() {
        return timestamp;
    }

    /**
     * Gets the attributes.
     *
     * @return the attributes
     */
    public Map<String, String> getAttributes() {
        return attributes;
    }

    /**
     * Creates a gauge metric.
     *
     * @param pName the name
     * @param pValue the value
     * @return the metric data
     */
    public static MetricData gauge(final String pName, final double pValue) {
        return builder().name(pName).type(Type.GAUGE).value(pValue)
                .timestamp(System.currentTimeMillis()).build();
    }

    /**
     * Creates a counter metric.
     *
     * @param pName the name
     * @param pValue the value
     * @return the metric data
     */
    public static MetricData counter(
            final String pName,
            final double pValue) {
        return builder().name(pName).type(Type.COUNTER).value(pValue)
                .timestamp(System.currentTimeMillis()).build();
    }

    /**
     * Creates a histogram metric.
     *
     * @param pName the name
     * @param pValue the value
     * @return the metric data
     */
    public static MetricData histogram(
            final String pName,
            final double pValue) {
        return builder().name(pName).type(Type.HISTOGRAM).value(pValue)
                .timestamp(System.currentTimeMillis()).build();
    }

    /**
     * Creates a new builder.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        final MetricData that = (MetricData) o;
        return Double.compare(that.value, value) == 0
                && timestamp == that.timestamp
                && Objects.equals(name, that.name)
                && type == that.type
                && Objects.equals(attributes, that.attributes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, type, value, timestamp, attributes);
    }

    @Override
    public String toString() {
        return "MetricData{"
                + "name='" + name + '\''
                + ", type=" + type
                + ", value=" + value
                + '}';
    }

    /**
     * Builder for MetricData.
     */
    public static final class Builder {

        /** The name. */
        private String name;

        /** The type. */
        private Type type = Type.GAUGE;

        /** The value. */
        private double value;

        /** The timestamp. */
        private long timestamp = System.currentTimeMillis();

        /** The attributes. */
        private Map<String, String> attributes = new HashMap<>();

        /**
         * Sets the name.
         *
         * @param pName the name
         * @return this builder
         */
        public Builder name(final String pName) {
            this.name = pName;
            return this;
        }

        /**
         * Sets the type.
         *
         * @param pType the type
         * @return this builder
         */
        public Builder type(final Type pType) {
            this.type = pType;
            return this;
        }

        /**
         * Sets the value.
         *
         * @param pValue the value
         * @return this builder
         */
        public Builder value(final double pValue) {
            this.value = pValue;
            return this;
        }

        /**
         * Sets the timestamp.
         *
         * @param pTimestamp the timestamp
         * @return this builder
         */
        public Builder timestamp(final long pTimestamp) {
            this.timestamp = pTimestamp;
            return this;
        }

        /**
         * Sets the attributes.
         *
         * @param pAttrs the attributes
         * @return this builder
         */
        public Builder attributes(final Map<String, String> pAttrs) {
            this.attributes = pAttrs != null
                    ? new HashMap<>(pAttrs)
                    : new HashMap<>();
            return this;
        }

        /**
         * Adds an attribute.
         *
         * @param pKey the key
         * @param pValue the value
         * @return this builder
         */
        public Builder addAttribute(
                final String pKey,
                final String pValue) {
            this.attributes.put(pKey, pValue);
            return this;
        }

        /**
         * Builds the MetricData.
         *
         * @return the MetricData
         * @throws IllegalArgumentException if name is null
         */
        public MetricData build() {
            Objects.requireNonNull(name, "name cannot be null");
            return new MetricData(this);
        }
    }
}
