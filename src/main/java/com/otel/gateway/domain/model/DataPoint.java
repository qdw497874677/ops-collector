package com.otel.gateway.domain.model;

import java.util.Map;
import java.util.Collections;
import java.util.HashMap;
import java.util.Arrays;

public final class DataPoint {
    
    private final Map<String, String> attributes;
    private final long timestamp;
    private final byte[] traceData;
    
    private DataPoint(Builder builder) {
        this.attributes = Collections.unmodifiableMap(new HashMap<>(builder.attributes));
        this.timestamp = builder.timestamp;
        this.traceData = builder.traceData != null ? builder.traceData.clone() : new byte[0];
    }
    
    public Map<String, String> getAttributes() {
        return attributes;
    }
    
    public long getTimestamp() {
        return timestamp;
    }
    
    /**
     * Get trace data.
     * Returns a defensive copy to preserve immutability.
     */
    public byte[] getTraceData() {
        return Arrays.copyOf(this.traceData, this.traceData.length);
    }

    /**
     * Get a safe copy of trace data.
     * Use this when you need to modify the returned array.
     */
    public byte[] getTraceDataCopy() {
        return this.traceData.clone();
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    /**
     * Builder for immutable DataPoint.
     * Once built, all fields are immutable and traceData will never change.
     */
    public static class Builder {
        private Map<String, String> attributes = new HashMap<>();
        private long timestamp;
        private byte[] traceData;
        
        public Builder attributes(Map<String, String> attributes) {
            this.attributes = attributes != null ? attributes : new HashMap<>();
            return this;
        }
        
        public Builder addAttribute(String key, String value) {
            if (key != null && value != null) {
                this.attributes.put(key, value);
            }
            return this;
        }
        
        public Builder timestamp(long timestamp) {
            this.timestamp = timestamp;
            return this;
        }
        
        public Builder traceData(byte[] traceData) {
            this.traceData = traceData;
            return this;
        }
        
        public DataPoint build() {
            return new DataPoint(this);
        }
    }
    
    @Override
    public String toString() {
        return "DataPoint{" +
                "attributes=" + attributes +
                ", timestamp=" + timestamp +
                ", traceDataLength=" + traceData.length +
                '}';
    }
}
