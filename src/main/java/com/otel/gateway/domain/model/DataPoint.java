package com.otel.gateway.domain.model;

import java.util.Map;
import java.util.Collections;
import java.util.HashMap;
import java.util.Arrays;

/**
 * Data point value object.
 * COLA: Domain layer value object, immutable.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class DataPoint {

    /** The attributes. */
    private final Map<String, String> attributes;

    /** The timestamp in milliseconds. */
    private final long timestamp;

    /** The trace data. */
    private final byte[] traceData;

    /**
     * Constructs a DataPoint (private for builder).
     *
     * @param pBuilder the builder
     */
    private DataPoint(final Builder pBuilder) {
        this.attributes = Collections.unmodifiableMap(
                new HashMap<>(pBuilder.attributes));
        this.timestamp = pBuilder.timestamp;
        this.traceData = pBuilder.traceData != null
                ? pBuilder.traceData.clone()
                : new byte[0];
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
     * Gets the timestamp.
     *
     * @return the timestamp in milliseconds
     */
    public long getTimestamp() {
        return timestamp;
    }

    /**
     * Gets trace data.
     * Returns a defensive copy to preserve immutability.
     *
     * @return a copy of trace data
     */
    public byte[] getTraceData() {
        return Arrays.copyOf(this.traceData, this.traceData.length);
    }

    /**
     * Creates a new builder.
     *
     * @return a new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Builder for immutable DataPoint.
     * Once built, all fields are immutable.
     */
    public static final class Builder {

        /** The attributes. */
        private Map<String, String> attributes = new HashMap<>();

        /** The timestamp. */
        private long timestamp;

        /** The trace data. */
        private byte[] traceData;

        /**
         * Sets attributes.
         *
         * @param pAttributes the attributes
         * @return this builder
         */
        public Builder attributes(final Map<String, String> pAttributes) {
            this.attributes = pAttributes != null
                    ? pAttributes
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
            if (pKey != null && pValue != null) {
                this.attributes.put(pKey, pValue);
            }
            return this;
        }

        /**
         * Sets timestamp.
         *
         * @param pTimestamp the timestamp
         * @return this builder
         */
        public Builder timestamp(final long pTimestamp) {
            this.timestamp = pTimestamp;
            return this;
        }

        /**
         * Sets trace data.
         *
         * @param pTraceData the trace data
         * @return this builder
         */
        public Builder traceData(final byte[] pTraceData) {
            this.traceData = pTraceData;
            return this;
        }

        /**
         * Builds the DataPoint.
         *
         * @return the DataPoint
         */
        public DataPoint build() {
            return new DataPoint(this);
        }
    }

    @Override
    public String toString() {
        return "DataPoint{"
                + "attributes=" + attributes
                + ", timestamp=" + timestamp
                + ", traceDataLength=" + traceData.length
                + '}';
    }
}
