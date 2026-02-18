package com.otel.gateway.infra.redis;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.support.ConnectionPoolSupport;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Set;

/**
 * Redis实例注册表
 * COLA: Infrastructure层
 *
 * <p>使用Redis Set + TTL实现实例注册和心跳续约。</p>
 *
 * <p>Redis数据结构：</p>
 * <ul>
 *   <li>Set: wal:instances - 存储所有活跃实例ID</li>
 *   <li>String: wal:instance:{instanceId}:heartbeat (TTL 10s) - 心跳键</li>
 * </ul>
 */
public final class RedisInstanceRegistry {

    private static final Logger LOGGER =
        LoggerFactory.getLogger(RedisInstanceRegistry.class);

    private final RedisClient redisClient;
    private final GenericObjectPool<StatefulRedisConnection<String, String>> connectionPool;
    private final GenericObjectPoolConfig<StatefulRedisConnection<String, String>> poolConfig;
    private final String instanceSetKey;
    private final String heartbeatKeyPrefix;
    private final long heartbeatTtlSeconds;

    public RedisInstanceRegistry(final RedisClient redisClient, final String instanceSetKey) {
        this(redisClient, instanceSetKey, 10L);
    }

    public RedisInstanceRegistry(final RedisClient redisClient, final String instanceSetKey, final long heartbeatTtlSeconds) {
        this.redisClient = redisClient;
        this.instanceSetKey = instanceSetKey;
        this.heartbeatTtlSeconds = heartbeatTtlSeconds;
        this.heartbeatKeyPrefix = instanceSetKey.replace(
            ":instances",
            ":instance:");

        this.poolConfig = new GenericObjectPoolConfig<>();
        this.poolConfig.setMaxTotal(8);
        this.poolConfig.setMaxIdle(4);
        this.poolConfig.setMinIdle(1);
        this.poolConfig.setTestOnBorrow(true);
        this.poolConfig.setTestWhileIdle(true);

        this.connectionPool = ConnectionPoolSupport.createGenericObjectPool(
            () -> redisClient.connect(StringCodec.UTF8),
            poolConfig
        );
    }

    /**
     * 注册实例并创建心跳
     *
     * @param instanceId 实例ID
     * @throws RegistryException 注册失败时抛出
     */
    public void register(final String instanceId) {
        try (StatefulRedisConnection<String, String> conn = connectionPool.borrowObject()) {
            conn.sync().sadd(instanceSetKey, instanceId);
            String heartbeatKey = getHeartbeatKey(instanceId);
            conn.sync(
                ).set(heartbeatKey,
                String.valueOf(System.currentTimeMillis()));
            conn.sync().expire(heartbeatKey, heartbeatTtlSeconds);
            LOGGER.info("Registered instance: {}", instanceId);
        } catch (Exception e) {
            LOGGER.error("Failed to register instance: {}", instanceId, e);
            throw new RuntimeException(
                "Failed to register instance: " + instanceId,
                e);
        }
    }

    /**
     * 续约心跳
     *
     * @param instanceId 实例ID
     */
    public void renew(final String instanceId) {
        try (StatefulRedisConnection<String, String> conn = connectionPool.borrowObject()) {
            String heartbeatKey = getHeartbeatKey(instanceId);
            conn.sync().expire(heartbeatKey, heartbeatTtlSeconds);
            LOGGER.debug("Renewed heartbeat for instance: {}", instanceId);
        } catch (Exception e) {
            LOGGER.error(
                "Failed to renew heartbeat for instance: {}",
                instanceId,
                e);
            throw new RuntimeException(
                "Failed to renew heartbeat: " + instanceId,
                e);
        }
    }

    /**
     * 清理过期实例
     */
    public void cleanupExpired() {
        try (StatefulRedisConnection<String, String> conn = connectionPool.borrowObject()) {
            Set<String> instances = conn.sync().smembers(instanceSetKey);
            for (String instanceId : instances) {
                String heartbeatKey = getHeartbeatKey(instanceId);
                Long exists = conn.sync().exists(heartbeatKey);
                if (exists == 0) {
                    conn.sync().srem(instanceSetKey, instanceId);
                    LOGGER.info("Removed expired instance: {}", instanceId);
                }
            }
        } catch (Exception e) {
            LOGGER.error("Failed to cleanup expired instances", e);
            throw new RuntimeException(
                "Failed to cleanup expired instances",
                e);
        }
    }

    /**
     * 获取所有活跃实例
     *
     * @return 实例ID集合
     */
    public Set<String> getAllInstances() {
        try (StatefulRedisConnection<String, String> conn = connectionPool.borrowObject()) {
            return conn.sync().smembers(instanceSetKey);
        } catch (Exception e) {
            LOGGER.error("Failed to get all instances", e);
            throw new RuntimeException("Failed to get all instances", e);
        }
    }

    /**
     * 获取实例总数
     *
     * @return 实例数量
     */
    public int getTotalInstances() {
        Set<String> instances = getAllInstances();
        return instances.size();
    }

    /**
     * 关闭注册表
     */
    public void close() {
        connectionPool.close();
        LOGGER.info("RedisInstanceRegistry closed");
    }

    private String getHeartbeatKey(final String instanceId) {
        return heartbeatKeyPrefix + instanceId + ":heartbeat";
    }
}
