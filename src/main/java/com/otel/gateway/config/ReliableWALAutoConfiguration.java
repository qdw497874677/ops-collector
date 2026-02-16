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
 * 可靠 WAL 自动配置.
 * 位置: config/ReliableWALAutoConfiguration.java
 */
@Configuration
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled",
                       havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(ReliableWALConfig.class)
@EnableScheduling
public class ReliableWALAutoConfiguration {

    private static final Logger logger = LoggerFactory.getLogger(ReliableWALAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean(EventBus.class)
    public EventBus eventBus() {
        logger.info("Using InMemoryEventBus as default EventBus implementation");
        return new InMemoryEventBus();
    }

    @Bean
    @ConditionalOnBean(RedisClient.class)
    @ConditionalOnMissingBean(name = "reliableWALConnectionPool")
    public GenericObjectPool<StatefulRedisConnection<String, byte[]>> reliableWALConnectionPool(
            RedisClient redisClient) {
        RedisCodec<String, byte[]> codec = new RedisCodec<String, byte[]>() {
            private final StringCodec stringCodec = StringCodec.UTF8;
            private final ByteArrayCodec byteArrayCodec = ByteArrayCodec.INSTANCE;

            @Override
            public String decodeKey(ByteBuffer bytes) {
                return stringCodec.decodeKey(bytes);
            }

            @Override
            public byte[] decodeValue(ByteBuffer bytes) {
                byte[] result = new byte[bytes.remaining()];
                bytes.get(result);
                return result;
            }

            @Override
            public ByteBuffer encodeKey(String key) {
                return stringCodec.encodeKey(key);
            }

            @Override
            public ByteBuffer encodeValue(byte[] value) {
                return ByteBuffer.wrap(value);
            }
        };

        GenericObjectPoolConfig<StatefulRedisConnection<String, byte[]>> poolConfig =
                new GenericObjectPoolConfig<>();
        poolConfig.setMaxTotal(16);
        poolConfig.setMaxIdle(8);
        poolConfig.setMinIdle(2);
        poolConfig.setTestOnBorrow(true);
        poolConfig.setTestWhileIdle(true);

        GenericObjectPool<StatefulRedisConnection<String, byte[]>> pool =
                ConnectionPoolSupport.createGenericObjectPool(
                        () -> redisClient.connect(codec),
                        poolConfig
                );

        logger.info("ReliableWAL connection pool created: maxTotal={}, maxIdle={}",
                poolConfig.getMaxTotal(), poolConfig.getMaxIdle());

        return pool;
    }

    @Bean
    @ConditionalOnBean(RedisClient.class)
    @ConditionalOnMissingBean(IReliableWAL.class)
    public IReliableWAL reliableWAL(
            @Qualifier("reliableWALConnectionPool")
            GenericObjectPool<StatefulRedisConnection<String, byte[]>> pool,
            ReliableWALConfig config,
            ReliableWALMetrics metrics) {
        logger.info("Initializing RedisReliableWAL with keyPrefix={}", config.getKeyPrefix());
        return new RedisReliableWAL(pool, config, metrics);
    }

    @Bean
    @ConditionalOnBean(IReliableWAL.class)
    @ConditionalOnMissingBean(ReliableWALSubscriber.class)
    public ReliableWALSubscriber reliableWALSubscriber(EventBus eventBus, IReliableWAL wal) {
        return new ReliableWALSubscriber(eventBus, wal);
    }

    @Bean
    @ConditionalOnMissingBean(ReliableWALMetrics.class)
    public ReliableWALMetrics reliableWALMetrics(MeterRegistry meterRegistry) {
        return new ReliableWALMetrics(meterRegistry);
    }

    @Bean
    @ConditionalOnBean(IReliableWAL.class)
    @ConditionalOnMissingBean(PendingRecoveryScheduler.class)
    public PendingRecoveryScheduler pendingRecoveryScheduler(
            IReliableWAL wal,
            ReliableWALConfig config,
            PartitionManager partitionManager) {
        return new PendingRecoveryScheduler(wal, config, partitionManager);
    }

    @Bean
    @ConditionalOnBean(IReliableWAL.class)
    @ConditionalOnMissingBean(StartupRecoveryListener.class)
    public StartupRecoveryListener startupRecoveryListener(
            IReliableWAL wal,
            ReliableWALConfig config,
            PartitionManager partitionManager) {
        return new StartupRecoveryListener(wal, config, partitionManager);
    }
}
