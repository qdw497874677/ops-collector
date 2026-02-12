package com.otel.gateway.domain.model;

/**
 * 窗口键值对象
 * COLA: 值对象，不可变
 *
 * <p>表示窗口的唯一标识符，用于在窗口引擎中跟踪和管理窗口状态。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class WindowKey {

    private final String value;

    /**
     * 构造窗口键
     *
     * @param value 键值，不能为null或空
     * @throws IllegalArgumentException 如果value为null或空
     */
    public WindowKey(String value) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException("WindowKey value cannot be null or empty");
        }
        this.value = value;
    }

    /**
     * 获取键值
     *
     * @return 键值字符串
     */
    public String getValue() {
        return value;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof WindowKey)) {
            return false;
        }
        WindowKey other = (WindowKey) obj;
        return value.equals(other.value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }

    @Override
    public String toString() {
        return "WindowKey(" + value + ")";
    }
}
