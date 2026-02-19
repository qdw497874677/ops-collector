package com.otel.gateway.infra.wal;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 可靠 WAL 配置属性.
 */
@ConfigurationProperties(prefix = "gateway.wal.reliable")
public final class ReliableWALConfig {

    /** 是否启用可靠消费. */
    private boolean enabled = true;

    /** 恢复任务间隔（毫秒）. */
    private long recoveryIntervalMs = 60000;

    /** pending 超时时间（毫秒），超过此时间的消息会被恢复. */
    private long pendingTimeoutMs = 300000;

    /** 每次恢复的最大消息数. */
    private int maxRecoverPerRun = 100;

    /** WAL key 前缀. */
    private String keyPrefix = "otel:wal";

    public final boolean isEnabled() { return enabled; }
    public final void setEnabled(final boolean enabled) { this.enabled = enabled; }

    public final long getRecoveryIntervalMs() { return recoveryIntervalMs; }
    public final void setRecoveryIntervalMs(final long recoveryIntervalMs) { this.recoveryIntervalMs = recoveryIntervalMs; }

    public final long getPendingTimeoutMs() { return pendingTimeoutMs; }
    public final void setPendingTimeoutMs(final long pendingTimeoutMs) { this.pendingTimeoutMs = pendingTimeoutMs; }

    public final int getMaxRecoverPerRun() { return maxRecoverPerRun; }
    public final void setMaxRecoverPerRun(final int maxRecoverPerRun) { this.maxRecoverPerRun = maxRecoverPerRun; }

    public final String getKeyPrefix() { return keyPrefix; }
    public final void setKeyPrefix(final String keyPrefix) { this.keyPrefix = keyPrefix; }
}
