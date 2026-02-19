package com.otel.gateway.infra.wal;

/**
 * WAL健康状态.
 *
 * <p>表示WAL的当前健康状态，包括是否健康、状态消息、已使用大小和最大容量。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class HealthStatus {
    /** 是否健康. */
    private final boolean healthy;
    /** 状态消息. */
    private final String message;
    /** 已使用大小（字节）. */
    private final long usedSize;
    /** 最大容量（字节）. */
    private final long maxSize;

    /**
     * 构造健康状态对象.
     *
     * @param healthy 是否健康
     * @param msg 状态消息
     * @param used 已使用大小（字节）
     * @param max 最大容量（字节）
     */
    public HealthStatus(
            final boolean healthy,
            final String msg,
            final long used,
            final long max) {
        this.healthy = healthy;
        this.message = msg;
        this.usedSize = used;
        this.maxSize = max;
    }

    /**
     * 检查是否健康.
     *
     * @return true表示健康，false表示不健康
     */
    public boolean isHealthy() {
        return healthy;
    }

    /**
     * 获取状态消息.
     *
     * @return 状态消息
     */
    public String getMessage() {
        return message;
    }

    /**
     * 获取已使用大小.
     *
     * @return 已使用字节数
     */
    public long getUsedSize() {
        return usedSize;
    }

    /**
     * 获取最大容量.
     *
     * @return 最大容量字节数
     */
    public long getMaxSize() {
        return maxSize;
    }

    /**
     * 获取使用率百分比.
     *
     * @return 使用率（0-100）
     */
    public double getUsagePercentage() {
        if (maxSize == 0) {
            return 0;
        }
        return (usedSize * 100.0) / maxSize;
    }
}
