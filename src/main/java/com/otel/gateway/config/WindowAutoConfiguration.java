package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.IWALConsumerService;
import com.otel.gateway.app.aggregation.PositionService;
import com.otel.gateway.app.aggregation.WALConsumerService;
import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.app.window.Watermark;
import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.infra.memory.MemoryPositionRepository;
import com.otel.gateway.infra.wal.IWAL;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 窗口自动配置类.
 *
 * <p>创建窗口相关的通用Bean，包括Watermark和Position服务.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public final class WindowAutoConfiguration {

    /** 网关属性配置. */
    private final GatewayProperties properties;

    /** MeterRegistry（可选）. */
    private final MeterRegistry meterRegistry;

    /**
     * 构造窗口自动配置.
     *
     * @param props 网关属性配置
     * @param registry MeterRegistry（可选）
     */
    public WindowAutoConfiguration(final GatewayProperties props,
                                    @Autowired(required = false)
                                    final MeterRegistry registry) {
        this.properties = props;
        this.meterRegistry = registry;
    }

    /**
     * 创建水位线Bean.
     *
     * @return 水位线实例
     */
    @Bean
    public Watermark watermark() {
        var allowedLateness = properties.getWindow().getEngine()
                .getWatermark().getAllowedLateness();
        return new Watermark(allowedLateness);
    }

    /**
     * 创建Position仓储Bean.
     *
     * <p>根据配置选择memory或redis实现.</p>
     *
     * @return Position仓储实例
     */
    @Bean
    @ConditionalOnMissingBean
    public IPositionRepository positionRepository() {
        var persistence = properties.getPosition().getPersistence();
        if (persistence == null || persistence.trim().isEmpty()) {
            persistence = "memory";
        }

        switch (persistence.toLowerCase()) {
            case "memory":
                return new MemoryPositionRepository();
            case "redis":
                throw new IllegalArgumentException(
                    "Redis position repository requires RedisClient bean. "
                    + "Please provide a RedisClient bean or use 'memory' "
                    + "persistence.");
            default:
                throw new IllegalArgumentException(
                    "Unknown position persistence type: " + persistence
                    + ". Supported types: memory, redis");
        }
    }

    /**
     * 创建Position服务Bean.
     *
     * @param positionRepository Position仓储
     * @return Position服务实例
     */
    @Bean
    @ConditionalOnMissingBean
    public PositionService positionService(
            final IPositionRepository positionRepository) {
        return new PositionService(positionRepository, meterRegistry);
    }

    /**
     * 创建WAL消费者服务Bean.
     *
     * <p>仅在processing.mode=WAL_REPLAY时创建.</p>
     *
     * @param wal WAL实例
     * @param windowEngine 窗口引擎
     * @param positionService Position服务
     * @return WAL消费者服务实例
     */
    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(
        prefix = "gateway.window.processing",
        name = "mode",
        havingValue = "WAL_REPLAY"
    )
    public IWALConsumerService walConsumerService(
            final IWAL wal,
            final IWindowEngine windowEngine,
            final PositionService positionService) {
        return new WALConsumerService(wal, windowEngine, positionService,
                meterRegistry);
    }
}
