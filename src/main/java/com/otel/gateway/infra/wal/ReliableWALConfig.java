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
     * 获取是否启用可靠消费.
     * @return true表示启用
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * 设置是否启用可靠消费.
     * @param enabled 是否启用
     */
    public void setEnabled(final boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * 获取恢复任务间隔（毫秒）.
     * @return 恢复任务间隔毫秒数
     */
    public long getRecoveryIntervalMs() {
        return recoveryIntervalMs;
    }

    /**
     * 设置恢复任务间隔（毫秒）.
     * @param interval 恢复任务间隔毫秒数
     */
    public void setRecoveryIntervalMs(final long interval) {
        this.recoveryIntervalMs = interval;
    }

    /**
     * 获取pending超时时间（毫秒）.
     * @return pending超时毫秒数
     */
    public long getPendingTimeoutMs() {
        return pendingTimeoutMs;
    }

    /**
     * 设置pending超时时间（毫秒）.
     * @param timeout pending超时毫秒数
     */
    public void setPendingTimeoutMs(final long timeout) {
        this.pendingTimeoutMs = timeout;
    }

    /**
     * 获取每次恢复的最大消息数.
     * @return 最大消息数
     */
    public int getMaxRecoverPerRun() {
        return maxRecoverPerRun;
    }

    /**
     * 设置每次恢复的最大消息数.
     * @param max 每次恢复的最大消息数
     */
    public void setMaxRecoverPerRun(final int max) {
        this.maxRecoverPerRun = max;
    }

    /**
     * 获取WAL key前缀.
     * @return WAL key前缀
     */
    public String getKeyPrefix() {
        return keyPrefix;
    }

    /**
     * 设置WAL key前缀.
     * @param prefix WAL key前缀
     */
    public void setKeyPrefix(final String prefix) {
        this.keyPrefix = prefix;
    }
}
