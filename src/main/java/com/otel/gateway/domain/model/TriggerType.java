package com.otel.gateway.domain.model;

public enum TriggerType {
    ATTRIBUTE,  // 属性触发（window.end）
    TIMEOUT,    // 时间触发
    MANUAL      // 手动触发
}
