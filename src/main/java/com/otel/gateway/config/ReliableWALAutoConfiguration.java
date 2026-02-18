package com.otel.gateway.config;

import com.otel.gateway.app.partition.PartitionManager;
import com.otel.gateway.domain.repository.IReliableWAL;
import com.otel.gateway.infra.event.EventBus;
import com.otel.gateway.infra.event.InMemoryEventBus;
import com.otel.gateway.infra.wal.PendingRecoveryScheduler;
import com.otel.gateway.infra.wal.RedisReliableWAL;
import com.otel.gateway.infra.wal.ReliableWALConfig;
import com.otel.gateway.infra.wal.ReliableWALMetrics;
import com.otel.gateway.infra.wal.ReliableWALSubscriber;
import com.otel.gateway.infra.wal.StartupRecoveryListener;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.support.ConnectionPoolSupport;
import io.micrometer.core.instrument.MeterRegistry;

import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.nio.ByteBuffer;

/**
 * 可靠WAL自动配置类.
 *
 * <p>配置可靠WAL实现，包括Redis连接池和恢复机制.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled",
                       havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(ReliableWALConfig.class)
@EnableScheduling
public final class ReliableWALAutoConfiguration {

    /** Logger. */
    private static final Logger LOGGER =
            LoggerFactory.getLogger(ReliableWALAutoConfiguration.class);

    /** 连接池最大连接数. */
    private static final int MAX_TOTAL = 16;

    /** 连接池最大空闲连接数. */
    private static final int MAX_IDLE = 8;

    /** 连接池最小空闲连接数. */
    private static final int MIN_IDLE = 2;

    /**
     * 创建事件总线Bean.
     *
     * @return EventBus实例
     */
    @Bean
    @ConditionalOnMissingBean(EventBus.class)
    public EventBus eventBus() {
        LOGGER.info("Using InMemoryEventBus as default EventBus implementation");
        return new InMemoryEventBus();
    }

    /**
     * 创建可靠WAL连接池Bean.
     *
     * @param redisClient Redis客户端
     * @return 连接池实例
     */
    @Bean
    @ConditionalOnBean(RedisClient.class)
    @ConditionalOnMissingBean(name = "reliableWALConnectionPool")
    public GenericObjectPool<StatefulRedisConnection<String, byte[]>>
            reliableWALConnectionPool(final RedisClient redisClient) {
        RedisCodec<String, byte[]> codec = new RedisCodec<String, byte[]>() {
            private final StringCodec stringCodec = StringCodec.UTF8;
            private final ByteArrayCodec byteArrayCodec =
                    ByteArrayCodec.INSTANCE;

            @Override
            public String decodeKey(final ByteBuffer bytes) {
                return stringCodec.decodeKey(bytes);
            }

            @Override
            public byte[] decodeValue(final ByteBuffer bytes) {
                byte[] result = new byte[bytes.remaining()];
                bytes.get(result);
                return result;
            }

            @Override
            public ByteBuffer encodeKey(final String key) {
                return stringCodec.encodeKey(key);
            }

            @Override
            public ByteBuffer encodeValue(final byte[] value) {
                return ByteBuffer.wrap(value);
            }
        };

        GenericObjectPoolConfig<StatefulRedisConnection<String, byte[]>>
                poolConfig = new GenericObjectPoolConfig<>();
        poolConfig.setMaxTotal(MAX_TOTAL);
        poolConfig.setMaxIdle(MAX_IDLE);
        poolConfig.setMinIdle(MIN_IDLE);
        poolConfig.setTestOnBorrow(true);
        poolConfig.setTestWhileIdle(true);

        GenericObjectPool<StatefulRedisConnection<String, byte[]>> pool =
                ConnectionPoolSupport.createGenericObjectPool(
                        () -> redisClient.connect(codec),
                        poolConfig
                );

        LOGGER.info("ReliableWAL connection pool created: maxTotal={}, "
                + "maxIdle={}",
                poolConfig.getMaxTotal(), poolConfig.getMaxIdle());

        return pool;
    }

    /**
     * 创建可靠WAL Bean.
     *
     * @param pool 连接池
     * @param config 配置
     * @param metrics 指标
     * @return IReliableWAL实例
     */
    @Bean
    @ConditionalOnBean(RedisClient.class)
    @ConditionalOnMissingBean(IReliableWAL.class)
    public IReliableWAL reliableWAL(
            @Qualifier("reliableWALConnectionPool")
            final GenericObjectPool<StatefulRedisConnection<String, byte[]>>
                    pool,
            final ReliableWALConfig config,
            final ReliableWALMetrics metrics) {
        LOGGER.info("Initializing RedisReliableWAL with keyPrefix={}",
                config.getKeyPrefix());
        return new RedisReliableWAL(pool, config, metrics);
    }

    /**
     * 创建可靠WAL订阅者Bean.
     *
     * @param eventBus 事件总线
     * @param wal 可靠WAL
     * @return ReliableWALSubscriber实例
     */
    @Bean
    @ConditionalOnBean(IReliableWAL.class)
    @ConditionalOnMissingBean(ReliableWALSubscriber.class)
    public ReliableWALSubscriber reliableWALSubscriber(
            final EventBus eventBus,
            final IReliableWAL wal) {
        return new ReliableWALSubscriber(eventBus, wal);
    }

    /**
     * 创建可靠WAL指标Bean.
     *
     * @param meterRegistry Meter注册表
     * @return ReliableWALMetrics实例
     */
    @Bean
    @ConditionalOnMissingBean(ReliableWALMetrics.class)
    public ReliableWALMetrics reliableWALMetrics(
            final MeterRegistry meterRegistry) {
        return new ReliableWALMetrics(meterRegistry);
    }

    /**
     * 创建待恢复调度器Bean.
     *
     * @param wal 可靠WAL
     * @param config 配置
     * @param partitionManager 分区管理器
     * @return PendingRecoveryScheduler实例
     */
    @Bean
    @ConditionalOnBean(IReliableWAL.class)
    @ConditionalOnMissingBean(PendingRecoveryScheduler.class)
    public PendingRecoveryScheduler pendingRecoveryScheduler(
            final IReliableWAL wal,
            final ReliableWALConfig config,
            final PartitionManager partitionManager) {
        return new PendingRecoveryScheduler(wal, config, partitionManager);
    }

    /**
     * 创建启动恢复监听器Bean.
     *
     * @param wal 可靠WAL
     * @param config 配置
     * @param partitionManager 分区管理器
     * @return StartupRecoveryListener实例
     */
    @Bean
    @ConditionalOnBean(IReliableWAL.class)
    @ConditionalOnMissingBean(StartupRecoveryListener.class)
    public StartupRecoveryListener startupRecoveryListener(
            final IReliableWAL wal,
            final ReliableWALConfig config,
            final PartitionManager partitionManager) {
        return new StartupRecoveryListener(wal, config, partitionManager);
    }
}
