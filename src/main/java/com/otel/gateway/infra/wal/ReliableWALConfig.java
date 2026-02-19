package com.otel.gateway.infra.wal;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 可靠 WAL 配置属性.
 */
@ConfigurationProperties(prefix = "gateway.wal.reliable")
public final class ReliableWALConfig {
    /** 默认恢复任务间隔（60秒）. */
    private static final long DEFAULT_RECOVERY_INTERVAL_MS = 60000;
    /** 默认pending超时（5分钟）. */
    private static final long DEFAULT_PENDING_TIMEOUT_MS = 300000;
    /** 默认每次恢复最大消息数. */
    private static final int DEFAULT_MAX_RECOVER_PER_RUN = 100;

    /** 是否启用可靠消费. */
    private boolean enabled = true;

    /** 恢复任务间隔（毫秒）. */
    private long recoveryIntervalMs = DEFAULT_RECOVERY_INTERVAL_MS;

    /** pending 超时时间（毫秒），超过此时间的消息会被恢复. */
    private long pendingTimeoutMs = DEFAULT_PENDING_TIMEOUT_MS;

    /** 每次恢复的最大消息数. */
    private int maxRecoverPerRun = DEFAULT_MAX_RECOVER_PER_RUN;

    /** WAL key 前缀. */
    private String keyPrefix = "otel:wal";

    /**
     * Gets whether reliable consumption is enabled.
     *
     * @return true if enabled
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Sets whether reliable consumption is enabled.
     *
     * @param enable whether to enable
     */
    public void setEnabled(final boolean enable) {
        this.enabled = enable;
    }

    /**
     * Gets recovery task interval in milliseconds.
     *
     * @return recovery interval in ms
     */
    public long getRecoveryIntervalMs() {
        return recoveryIntervalMs;
    }

    /**
     * Sets recovery task interval in milliseconds.
     *
     * @param interval recovery interval in ms
     */
    public void setRecoveryIntervalMs(final long interval) {
        this.recoveryIntervalMs = interval;
    }

    /**
     * Gets pending timeout in milliseconds.
     *
     * @return pending timeout in ms
     */
    public long getPendingTimeoutMs() {
        return pendingTimeoutMs;
    }

    /**
     * Sets pending timeout in milliseconds.
     *
     * @param timeout pending timeout in ms
     */
    public void setPendingTimeoutMs(final long timeout) {
        this.pendingTimeoutMs = timeout;
    }

    /**
     * Gets max messages to recover per run.
     *
     * @return max messages
     */
    public int getMaxRecoverPerRun() {
        return maxRecoverPerRun;
    }

    /**
     * Sets max messages to recover per run.
     *
     * @param max max messages
     */
    public void setMaxRecoverPerRun(final int max) {
        this.maxRecoverPerRun = max;
    }

    /**
     * Gets WAL key prefix.
     *
     * @return key prefix
     */
    public String getKeyPrefix() {
        return keyPrefix;
    }

    /**
     * Sets WAL key prefix.
     *
     * @param prefix key prefix
     */
    public void setKeyPrefix(final String prefix) {
        this.keyPrefix = prefix;
    }
}
