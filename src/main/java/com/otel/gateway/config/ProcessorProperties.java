package com.otel.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 处理器配置属性.
 *
 * <p>定义处理器的内存限制等配置.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@ConfigurationProperties(prefix = "gateway.processor")
public final class ProcessorProperties {

    /** 默认内存限制 MiB. */
    private static final long DEFAULT_MEMORY_LIMIT_MIB = 512L;

    /** 默认软限制 MiB. */
    private static final long DEFAULT_SOFT_LIMIT_MIB = 400L;

    /** 默认检查间隔毫秒. */
    private static final long DEFAULT_CHECK_INTERVAL_MS = 100L;

    /** 内存限制器配置. */
    private MemoryLimiter memoryLimiter = new MemoryLimiter();

    /**
     * 获取内存限制器配置.
     *
     * @return 内存限制器配置
     */
    public MemoryLimiter getMemoryLimiter() {
        return memoryLimiter;
    }

    /**
     * 设置内存限制器配置.
     *
     * @param limiter 内存限制器配置
     */
    public void setMemoryLimiter(final MemoryLimiter limiter) {
        this.memoryLimiter = limiter;
    }

    /**
     * 内存限制器配置.
     */
    public static final class MemoryLimiter {

        /** 是否启用. */
        private boolean enabled = true;

        /** 内存限制 MiB. */
        private long memoryLimitMiB = DEFAULT_MEMORY_LIMIT_MIB;

        /** 软限制 MiB. */
        private long softLimitMiB = DEFAULT_SOFT_LIMIT_MIB;

        /** 检查间隔毫秒. */
        private long checkIntervalMs = DEFAULT_CHECK_INTERVAL_MS;

        /**
         * 是否启用.
         *
         * @return 是否启用
         */
        public boolean isEnabled() {
            return enabled;
        }

        /**
         * 设置是否启用.
         *
         * @param en 是否启用
         */
        public void setEnabled(final boolean en) {
            this.enabled = en;
        }

        /**
         * 获取内存限制 MiB.
         *
         * @return 内存限制 MiB
         */
        public long getMemoryLimitMiB() {
            return memoryLimitMiB;
        }

        /**
         * 设置内存限制 MiB.
         *
         * @param limitMiB 内存限制 MiB
         */
        public void setMemoryLimitMiB(final long limitMiB) {
            this.memoryLimitMiB = limitMiB;
        }

        /**
         * 获取软限制 MiB.
         *
         * @return 软限制 MiB
         */
        public long getSoftLimitMiB() {
            return softLimitMiB;
        }

        /**
         * 设置软限制 MiB.
         *
         * @param softMiB 软限制 MiB
         */
        public void setSoftLimitMiB(final long softMiB) {
            this.softLimitMiB = softMiB;
        }

        /**
         * 获取检查间隔毫秒.
         *
         * @return 检查间隔毫秒
         */
        public long getCheckIntervalMs() {
            return checkIntervalMs;
        }

        /**
         * 设置检查间隔毫秒.
         *
         * @param intervalMs 检查间隔毫秒
         */
        public void setCheckIntervalMs(final long intervalMs) {
            this.checkIntervalMs = intervalMs;
        }
    }
}
