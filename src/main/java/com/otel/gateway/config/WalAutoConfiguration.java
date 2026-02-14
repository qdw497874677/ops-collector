package com.otel.gateway.config;

import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.WALConfig;
import com.otel.gateway.infra.wal.WALFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * WAL（预写日志）自动配置类。
 *
 * <p>根据配置创建WAL Bean，支持内存和Redis两种实现。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class WalAutoConfiguration {

    /** 网关属性配置. */
    private final GatewayProperties properties;

    /**
     * 构造WAL自动配置。
     *
     * @param properties 网关属性配置
     */
    public WalAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }

    /**
     * 创建接收WAL Bean。
     *
     * @return WAL实例
     */
    @Bean
    @ConditionalOnMissingBean(IWAL.class)
    public IWAL receiveWal() {
        var type = properties.getWal().getReceive().getType();
        if (type == null || type.trim().isEmpty()) {
            type = "memory";
        }

        var config = buildWALConfig();

        return WALFactory.create(
            parseWalType(type),
            config
        );
    }

    /**
     * 解析WAL类型。
     *
     * @param type 类型字符串
     * @return WAL类型
     */
    private WALFactory.WALType parseWalType(String type) {
        if ("memory".equalsIgnoreCase(type)) {
            return WALFactory.WALType.MEMORY;
        } else if ("redis".equalsIgnoreCase(type)) {
            return WALFactory.WALType.REDIS;
        }
        throw new IllegalArgumentException(
            "Unknown WAL type: " + type + ". Supported types: memory, redis");
    }
    
    /**
     * 构建WAL配置。
     *
     * @return WAL配置实例
     */
    private WALConfig buildWALConfig() {
        return WALConfig.builder()
            .maxMemoryBytes(properties.getWal().getReceive().getBufferSize())
            .build();
    }
}
