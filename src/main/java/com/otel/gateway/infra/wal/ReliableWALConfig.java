package com.otel.gateway.infra.wal;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 可靠 WAL 配置属性.
 */
@ConfigurationProperties(prefix = "gateway.wal.reliable")
public class ReliableWALConfig {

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

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public long getRecoveryIntervalMs() { return recoveryIntervalMs; }
    public void setRecoveryIntervalMs(long recoveryIntervalMs) { this.recoveryIntervalMs = recoveryIntervalMs; }

    public long getPendingTimeoutMs() { return pendingTimeoutMs; }
    public void setPendingTimeoutMs(long pendingTimeoutMs) { this.pendingTimeoutMs = pendingTimeoutMs; }

    public int getMaxRecoverPerRun() { return maxRecoverPerRun; }
    public void setMaxRecoverPerRun(int maxRecoverPerRun) { this.maxRecoverPerRun = maxRecoverPerRun; }

    public String getKeyPrefix() { return keyPrefix; }
    public void setKeyPrefix(String keyPrefix) { this.keyPrefix = keyPrefix; }
}
