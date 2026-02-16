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
 * WAL auto-configuration.
 * <p>
 * Configures WAL implementations based on application properties.
 * Supports both memory and Redis-based WAL with optional auto-partitioning.
 * </p>
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class WalAutoConfiguration {

    private static final Logger logger = LoggerFactory.getLogger(WalAutoConfiguration.class);
    private static final String INSTANCE_ID_PREFIX = "instance-";

    private final GatewayProperties properties;
    private RedisClient redisClient;

    public WalAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }

    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "type",
        havingValue = "redis"
    )
    public RedisClient redisClient(GatewayProperties properties) {
        GatewayProperties.WalConfig walConfig = properties.getWal();
        String uri = "redis://" + walConfig.getRedisHost() + ":" + walConfig.getRedisPort();
        logger.info("Creating RedisClient: {}", uri);
        this.redisClient = RedisClient.create(uri);
        return this.redisClient;
    }

    private String getOrGenerateInstanceId(String configuredId) {
        if (configuredId != null && !configuredId.trim().isEmpty()) {
            return configuredId;
        }

        String serverPort = System.getProperty("server.port");
        if (serverPort != null) {
            return INSTANCE_ID_PREFIX + serverPort;
        }

        String podName = System.getenv("HOSTNAME");
        if (podName != null && !podName.trim().isEmpty()) {
            logger.warn("Using HOSTNAME env var as instance ID: {}", podName);
            return podName;
        }

        throw new IllegalStateException(
            "Instance ID must be configured for auto-partitioning mode. " +
            "Set 'gateway.wal.instance-id' or 'server.port' property, or " +
            "HOSTNAME environment variable."
        );
    }

    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "type",
        havingValue = "redis"
    )
    public RedisInstanceRegistry redisInstanceRegistry(
        RedisClient redisClient,
        GatewayProperties properties
    ) {
        GatewayProperties.WalConfig walConfig = properties.getWal();
        logger.info("Creating RedisInstanceRegistry with instanceSetKey: {}", walConfig.getInstanceSetKey());
        return new RedisInstanceRegistry(
            redisClient,
            walConfig.getInstanceSetKey()
        );
    }

    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "auto-partitioning",
        havingValue = "true"
    )
    public PartitionManager partitionManager(
        RedisInstanceRegistry registry,
        GatewayProperties properties
    ) {
        GatewayProperties.WalConfig walConfig = properties.getWal();

        String instanceId = getOrGenerateInstanceId(walConfig.getInstanceId());

        return new PartitionManager(
            registry,
            instanceId,
            walConfig.getPartitionCount()
        );
    }

    private HeartbeatScheduler heartbeatScheduler;

    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "auto-partitioning",
        havingValue = "true"
    )
    public HeartbeatScheduler heartbeatScheduler(
        RedisInstanceRegistry registry,
        GatewayProperties properties
    ) {
        GatewayProperties.WalConfig walConfig = properties.getWal();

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

    @PreDestroy
    public void cleanup() {
        if (heartbeatScheduler != null) {
            logger.info("Stopping HeartbeatScheduler on application shutdown");
            heartbeatScheduler.stop();
        }
        if (redisClient != null) {
            logger.info("Shutting down RedisClient");
            redisClient.shutdown();
        }
    }

    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.wal",
        name = "type",
        havingValue = "redis"
    )
    public IWAL redisWal(
        RedisClient redisClient,
        GatewayProperties properties
    ) {
        GatewayProperties.WalConfig walConfig = properties.getWal();

        logger.info("Initializing RedisWAL with config: type={}, autoPartitioning={}",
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

        return new RedisWAL(redisClient, config);
    }

    @Bean
    @ConditionalOnMissingBean(IWAL.class)
    public IWAL receiveWal() {
        var type = properties.getWal().getType();
        if (type == null || type.trim().isEmpty() || "memory".equalsIgnoreCase(type)) {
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

    private WALFactory.WALType parseWalType(String type) {
        if ("memory".equalsIgnoreCase(type)) {
            return WALFactory.WALType.MEMORY;
        }
        throw new IllegalArgumentException(
            "Unknown WAL type: " + type + ". Supported types: memory");
    }
}
