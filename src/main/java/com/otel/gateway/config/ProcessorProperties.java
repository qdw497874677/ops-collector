package com.otel.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "gateway.processor")
public class ProcessorProperties {

    private MemoryLimiter memoryLimiter = new MemoryLimiter();

    public MemoryLimiter getMemoryLimiter() {
        return memoryLimiter;
    }

    public void setMemoryLimiter(MemoryLimiter memoryLimiter) {
        this.memoryLimiter = memoryLimiter;
    }

    public static class MemoryLimiter {
        private boolean enabled = true;
        private long memoryLimitMiB = 512;
        private long softLimitMiB = 400;
        private long checkIntervalMs = 100;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public long getMemoryLimitMiB() {
            return memoryLimitMiB;
        }

        public void setMemoryLimitMiB(long memoryLimitMiB) {
            this.memoryLimitMiB = memoryLimitMiB;
        }

        public long getSoftLimitMiB() {
            return softLimitMiB;
        }

        public void setSoftLimitMiB(long softLimitMiB) {
            this.softLimitMiB = softLimitMiB;
        }

        public long getCheckIntervalMs() {
            return checkIntervalMs;
        }

        public void setCheckIntervalMs(long checkIntervalMs) {
            this.checkIntervalMs = checkIntervalMs;
        }
    }
}
