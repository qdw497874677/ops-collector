package com.otel.gateway.domain.model;

/**
 * 遥测信号类型枚举
 * COLA: Domain 层值对象
 */
public enum SignalType {

    TRACES("traces"),
    METRICS("metrics"),
    LOGS("logs");

    private final String name;

    SignalType(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }

    public static SignalType fromName(String name) {
        if (name == null) {
            throw new IllegalArgumentException("Signal name cannot be null");
        }
        for (SignalType type : values()) {
            if (type.name.equalsIgnoreCase(name)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown signal type: " + name);
    }
}
