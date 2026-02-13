package com.otel.gateway.config;

import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.WALConfig;
import com.otel.gateway.infra.wal.WALFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class WalAutoConfiguration {
    
    private final GatewayProperties properties;
    
    public WalAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }
    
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
    
    private WALFactory.WALType parseWalType(String type) {
        if ("memory".equalsIgnoreCase(type)) {
            return WALFactory.WALType.MEMORY;
        } else if ("redis".equalsIgnoreCase(type)) {
            return WALFactory.WALType.REDIS;
        }
        throw new IllegalArgumentException(
            "Unknown WAL type: " + type + ". Supported types: memory, redis");
    }
    
    private WALConfig buildWALConfig() {
        return WALConfig.builder()
            .maxMemoryBytes(properties.getWal().getReceive().getBufferSize())
            .build();
    }
}
