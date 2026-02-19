package com.otel.gateway.infra.wal;

import java.util.concurrent.Executor;

/**
 * WAL配置.
 * COLA: 配置对象
 */
public final class WALConfig {
    /** Redis默认端口. */
    private static final int DEFAULT_REDIS_PORT = 6379;
    /** 1MB. */
    private static final long ONE_MIB = 1024 * 1024;
    /** 1GB. */
    private static final long ONE_GIB = ONE_MIB * 1024;
    /** 默认心跳间隔（秒）. */
    private static final long DEFAULT_HEARTBEAT_INTERVAL = 5;
    /** 默认分区数. */
    private static final int DEFAULT_PARTITION_COUNT = 16;

    /** Redis主机地址. */
    private final String host;
    /** Redis端口. */
    private final int port;
    /** Redis key前缀. */
    private final String keyPrefix;
    /** 最大内存字节数. */
    private final long maxMemoryBytes;
    /** 异步执行器. */
    private final Executor executor;

    /** 是否启用自动分区模式. */
    private final boolean autoPartitioning;
    /** 实例ID（自动分区模式下使用）. */
    private final String instanceId;
    /** 实例集合Redis key. */
    private final String instanceSetKey;
    /** 心跳间隔（秒）. */
    private final long heartbeatIntervalSeconds;
    /** 分区总数. */
    private final int partitionCount;

    private WALConfig(final Builder builder) {
        this.host = builder.host;
        this.port = builder.port;
        this.keyPrefix = builder.keyPrefix;
        this.maxMemoryBytes = builder.maxMemoryBytes;
        this.executor = builder.executor;
        this.autoPartitioning = builder.autoPartitioning;
        this.instanceId = builder.instanceId;
        this.instanceSetKey = builder.instanceSetKey;
        this.heartbeatIntervalSeconds = builder.heartbeatIntervalSeconds;
        this.partitionCount = builder.partitionCount;
    }

    /**
     * 获取Builder实例.
     * @return Builder实例
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * 获取Redis主机地址.
     * @return Redis主机地址
     */
    public String getHost() {
        return host;
    }

    /**
     * 获取Redis端口.
     * @return Redis端口
     */
    public int getPort() {
        return port;
    }

    /**
     * 获取Redis key前缀.
     * @return Redis key前缀
     */
    public String getKeyPrefix() {
        return keyPrefix;
    }

    /**
     * 获取最大内存字节数.
     * @return 最大内存字节数
     */
    public long getMaxMemoryBytes() {
        return maxMemoryBytes;
    }

    /**
     * 获取异步执行器.
     * @return 异步执行器
     */
    public Executor getExecutor() {
        return executor;
    }


    /**
     * 获取是否启用自动分区模式.
     * @return true表示启用自动分区，false表示手动模式
     */
    public boolean isAutoPartitioning() {
        return autoPartitioning;
    }

    /**
     * 获取实例ID.
     * @return 实例ID字符串，null表示未设置
     */
    public String getInstanceId() {
        return instanceId;
    }

    /**
     * 获取实例集合的Redis key.
     * @return Redis key，默认为"wal:instances"
     */
    public String getInstanceSetKey() {
        return instanceSetKey;
    }

    /**
     * 获取心跳间隔（秒）.
     * @return 心跳间隔秒数，默认为5秒
     */
    public long getHeartbeatIntervalSeconds() {
        return heartbeatIntervalSeconds;
    }

    /**
     * 获取分区总数.
     * @return 分区总数，默认为16
     */
    public int getPartitionCount() {
        return partitionCount;
    }

    /**
     * Builder模式构建WALConfig.
     */
    public static class Builder {
        /** Redis主机地址. */
        private String host = "localhost";
        /** Redis端口. */
        private int port = DEFAULT_REDIS_PORT;
        /** Redis key前缀. */
        private String keyPrefix = "otel:wal";
        /** 最大内存字节数. */
        private long maxMemoryBytes = ONE_GIB;
        /** 异步执行器. */
        private Executor executor;

        /** 是否启用自动分区模式. */
        private boolean autoPartitioning = false;
        /** 实例ID（自动分区模式下使用）. */
        private String instanceId;
        /** 实例集合Redis key. */
        private String instanceSetKey = "wal:instances";
        /** 心跳间隔（秒）. */
        private long heartbeatIntervalSeconds = DEFAULT_HEARTBEAT_INTERVAL;
        /** 分区总数. */
        private int partitionCount = DEFAULT_PARTITION_COUNT;

        /**
         * 设置Redis主机地址.
         * @param host Redis主机地址
         * @return this
         */
        public Builder host(final String host) {
            this.host = host;
            return this;
        }

        /**
         * 设置Redis端口.
         * @param port Redis端口
         * @return this
         */
        public Builder port(final int port) {
            this.port = port;
            return this;
        }

        /**
         * 设置Redis key前缀.
         * @param prefix Redis key前缀
         * @return this
         */
        public Builder keyPrefix(final String prefix) {
            this.keyPrefix = prefix;
            return this;
        }

        /**
         * 设置最大内存字节数.
         * @param bytes 最大内存字节数
         * @return this
         */
        public Builder maxMemoryBytes(final long bytes) {
            this.maxMemoryBytes = bytes;
            return this;
        }

        /**
         * 设置异步执行器.
         * @param executor 异步执行器
         * @return this
         */
        public Builder executor(final Executor executor) {
            this.executor = executor;
            return this;
        }

        /**
         * 设置是否启用自动分区模式.
         * @param autoPartitioning 是否启用自动分区
         * @return this
         */
        public Builder autoPartitioning(final boolean autoPartitioning) {
            this.autoPartitioning = autoPartitioning;
            return this;
        }

        /**
         * 设置实例ID.
         * @param instanceId 实例ID字符串
         * @return this
         */
        public Builder instanceId(final String instanceId) {
            this.instanceId = instanceId;
            return this;
        }

        /**
         * 设置实例集合的Redis key.
         * @param instanceSetKey Redis key
         * @return this
         */
        public Builder instanceSetKey(final String instanceSetKey) {
            this.instanceSetKey = instanceSetKey;
            return this;
        }

        /**
         * 设置心跳间隔（秒）.
         * @param interval 心跳间隔秒数
         * @return this
         */
        public Builder heartbeatIntervalSeconds(final long interval) {
            this.heartbeatIntervalSeconds = interval;
            return this;
        }

        /**
         * 设置分区总数.
         * @param partition 分区总数
         * @return this
         */
        public Builder partitionCount(final int partition) {
            this.partitionCount = partition;
            return this;
        }

        /**
         * 构建WALConfig实例.
         * @return WALConfig实例
         */
        public WALConfig build() {
            if (maxMemoryBytes <= 0) {
                throw new IllegalArgumentException("maxMemoryBytes must be positive");
            }
            if (partitionCount <= 0) {
                throw new IllegalArgumentException("partitionCount must be positive");
            }
            return new WALConfig(this);
        }
    }
}
