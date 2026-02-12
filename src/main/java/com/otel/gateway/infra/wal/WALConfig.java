package com.otel.gateway.infra.wal;

import java.util.concurrent.Executor;

/**
 * WAL配置
 * COLA: 配置对象
 */
public class WALConfig {
    private final String host;
    private final int port;
    private final String keyPrefix;
    private final long maxMemoryBytes;
    private final Executor executor;
    
    private WALConfig(Builder builder) {
        this.host = builder.host;
        this.port = builder.port;
        this.keyPrefix = builder.keyPrefix;
        this.maxMemoryBytes = builder.maxMemoryBytes;
        this.executor = builder.executor;
    }
    
    public static Builder builder() {
        return new Builder();
    }
    
    public String getHost() {
        return host;
    }
    
    public int getPort() {
        return port;
    }
    
    public String getKeyPrefix() {
        return keyPrefix;
    }
    
    public long getMaxMemoryBytes() {
        return maxMemoryBytes;
    }
    
    public Executor getExecutor() {
        return executor;
    }
    
    public static class Builder {
        private String host = "localhost";
        private int port = 6379;
        private String keyPrefix = "otel:wal";
        private long maxMemoryBytes = 1024 * 1024 * 1024;
        private Executor executor;
        
        public Builder host(String host) {
            this.host = host;
            return this;
        }
        
        public Builder port(int port) {
            this.port = port;
            return this;
        }
        
        public Builder keyPrefix(String prefix) {
            this.keyPrefix = prefix;
            return this;
        }
        
        public Builder maxMemoryBytes(long bytes) {
            this.maxMemoryBytes = bytes;
            return this;
        }
        
        public Builder executor(Executor executor) {
            this.executor = executor;
            return this;
        }
        
        public WALConfig build() {
            if (maxMemoryBytes <= 0) {
                throw new IllegalArgumentException("maxMemoryBytes must be positive");
            }
            return new WALConfig(this);
        }
    }
}
