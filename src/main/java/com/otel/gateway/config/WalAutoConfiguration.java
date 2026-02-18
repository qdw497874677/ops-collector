package com.otel.gateway.config;

import com.otel.gateway.app.partition.HeartbeatScheduler;
import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.infra.redis.RedisInstanceRegistry;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.RedisWAL;
import com.otel.gateway.infra.wal.WALConfig;
import com.otel.gateway.infra.wal.WALFactory;

import io.lettuce.core.RedisClient;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * WAL自动配置类.
 *
 * <p>根据配置创建WAL实现，支持memory和redis两种类型.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public final class WalAutoConfiguration {

    /** Logger. */
    private static final Logger LOGGER =
            LoggerFactory.getLogger(WalAutoConfiguration.class);

    /** 实例ID前缀. */
    private static final String INSTANCE_ID_PREFIX = "instance-";

    /** 网关属性配置. */
    private final GatewayProperties properties;

    /** Redis客户端. */
    private RedisClient redisClient;

    /** 心跳调度器. */
    private HeartbeatScheduler heartbeatScheduler;

    /**
     * 构造WAL自动配置.
     *
     * @param props 网关属性配置
     */
    public WalAutoConfiguration(final GatewayProperties props) {
        this.properties = props;
    }

    /**
     * 创建Redis客户端Bean.
     *
     * @param gwProps 网关属性
     * @return RedisClient实例
     */
    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "type",
        havingValue = "redis"
    )
    public RedisClient redisClient(final GatewayProperties gwProps) {
        GatewayProperties.WalConfig walConfig = gwProps.getWal();
        String uri = "redis://" + walConfig.getRedisHost()
                + ":" + walConfig.getRedisPort();
        LOGGER.info("Creating RedisClient: {}", uri);
        this.redisClient = RedisClient.create(uri);
        return this.redisClient;
    }

    /**
     * 获取或生成实例ID.
     *
     * @param configuredId 配置的实例ID
     * @return 实例ID
     */
    private String getOrGenerateInstanceId(final String configuredId) {
        if (configuredId != null && !configuredId.trim().isEmpty()) {
            return configuredId;
        }

        String serverPort = System.getProperty("server.port");
        if (serverPort != null) {
            return INSTANCE_ID_PREFIX + serverPort;
        }

        String podName = System.getenv("HOSTNAME");
        if (podName != null && !podName.trim().isEmpty()) {
            LOGGER.warn("Using HOSTNAME env var as instance ID: {}", podName);
            return podName;
        }

        throw new IllegalStateException(
            "Instance ID must be configured for auto-partitioning mode. "
            + "Set 'gateway.wal.instance-id' or 'server.port' property, or "
            + "HOSTNAME environment variable."
        );
    }

    /**
     * 创建Redis实例注册表Bean.
     *
     * @param client Redis客户端
     * @param gwProps 网关属性
     * @return RedisInstanceRegistry实例
     */
    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "type",
        havingValue = "redis"
    )
    public RedisInstanceRegistry redisInstanceRegistry(
        final RedisClient client,
        final GatewayProperties gwProps
    ) {
        GatewayProperties.WalConfig walConfig = gwProps.getWal();
        LOGGER.info("Creating RedisInstanceRegistry with instanceSetKey: {}",
                walConfig.getInstanceSetKey());
        return new RedisInstanceRegistry(
            client,
            walConfig.getInstanceSetKey()
        );
    }

    /**
     * 创建分区管理器Bean.
     *
     * @param registry 实例注册表
     * @param gwProps 网关属性
     * @return PartitionManager实例
     */
    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "auto-partitioning",
        havingValue = "true"
    )
    public PartitionManager partitionManager(
        final RedisInstanceRegistry registry,
        final GatewayProperties gwProps
    ) {
        GatewayProperties.WalConfig walConfig = gwProps.getWal();

        String instanceId = getOrGenerateInstanceId(walConfig.getInstanceId());

        return new PartitionManager(
            registry,
            instanceId,
            walConfig.getPartitionCount()
        );
    }

    /**
     * 创建心跳调度器Bean.
     *
     * @param registry 实例注册表
     * @param gwProps 网关属性
     * @return HeartbeatScheduler实例
     */
    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "auto-partitioning",
        havingValue = "true"
    )
    public HeartbeatScheduler heartbeatScheduler(
        final RedisInstanceRegistry registry,
        final GatewayProperties gwProps
    ) {
        GatewayProperties.WalConfig walConfig = gwProps.getWal();

        String instanceId = getOrGenerateInstanceId(walConfig.getInstanceId());

        HeartbeatScheduler scheduler = new HeartbeatScheduler(
            registry,
            instanceId,
            walConfig.getHeartbeatIntervalSeconds()
        );
        scheduler.start();

        this.heartbeatScheduler = scheduler;

        return scheduler;
    }

    /**
     * 清理资源.
     */
    @PreDestroy
    public void cleanup() {
        if (heartbeatScheduler != null) {
            LOGGER.info("Stopping HeartbeatScheduler on application shutdown");
            heartbeatScheduler.stop();
        }
        if (redisClient != null) {
            LOGGER.info("Shutting down RedisClient");
            redisClient.shutdown();
        }
    }

    /**
     * 创建Redis WAL Bean.
     *
     * @param client Redis客户端
     * @param gwProps 网关属性
     * @return RedisWAL实例
     */
    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "type",
        havingValue = "redis"
    )
    public IWAL redisWal(
        final RedisClient client,
        final GatewayProperties gwProps
    ) {
        GatewayProperties.WalConfig walConfig = gwProps.getWal();

        LOGGER.info("Initializing RedisWAL with config: type={}, "
                + "autoPartitioning={}",
                walConfig.getType(), walConfig.isAutoPartitioning());

        WALConfig config = new WALConfig.Builder()
            .host(walConfig.getRedisHost())
            .port(walConfig.getRedisPort())
            .keyPrefix(walConfig.getKeyPrefix())
            .partitionCount(walConfig.getPartitionCount())
            .autoPartitioning(walConfig.isAutoPartitioning())
            .instanceId(walConfig.getInstanceId())
            .instanceSetKey(walConfig.getInstanceSetKey())
            .heartbeatIntervalSeconds(walConfig.getHeartbeatIntervalSeconds())
            .build();

        return new RedisWAL(client, config);
    }

    /**
     * 创建默认WAL Bean.
     *
     * @return IWAL实例
     */
    @Bean
    @ConditionalOnMissingBean(IWAL.class)
    public IWAL receiveWal() {
        var type = properties.getWal().getType();
        if (type == null || type.trim().isEmpty()
                || "memory".equalsIgnoreCase(type)) {
            type = "memory";
        }

        var config = WALConfig.builder()
            .maxMemoryBytes(properties.getWal().getReceive().getBufferSize())
            .build();

        return WALFactory.create(
            parseWalType(type),
            config
        );
    }

    /**
     * 解析WAL类型.
     *
     * @param type 类型字符串
     * @return WAL类型枚举
     */
    private WALFactory.WALType parseWalType(final String type) {
        if ("memory".equalsIgnoreCase(type)) {
            return WALFactory.WALType.MEMORY;
        }
        throw new IllegalArgumentException(
            "Unknown WAL type: " + type + ". Supported types: memory");
    }
}
