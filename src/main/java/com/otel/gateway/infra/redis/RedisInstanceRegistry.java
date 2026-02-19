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
 * Redis instance registry.
 *
 * <p>Uses Redis Set + TTL for instance registration and heartbeat renewal.</p>
 */
public final class RedisInstanceRegistry {

    /** Logger. */
    private static final Logger LOGGER = LoggerFactory.getLogger(
        RedisInstanceRegistry.class);

    /** Redis client. */
    private final RedisClient redisClient;
    /** Connection pool. */
    private final GenericObjectPool<StatefulRedisConnection<String, String>>
        connectionPool;
    /** Pool config. */
    private final GenericObjectPoolConfig<
        StatefulRedisConnection<String, String>>
        poolConfig;
    /** Instance set key. */
    private final String instanceSetKey;
    /** Heartbeat key prefix. */
    private final String heartbeatKeyPrefix;
    /** Heartbeat TTL in seconds. */
    private final long heartbeatTtlSeconds;

    /**
     * Constructor.
     *
     * @param client Redis client
     * @param key instance set key
     */
    public RedisInstanceRegistry(final RedisClient client,
            final String key) {
        this(client, key, 10L);
    }

    /**
     * Constructor.
     *
     * @param client Redis client
     * @param key instance set key
     * @param ttlSeconds heartbeat TTL in seconds
     */
    public RedisInstanceRegistry(
            final RedisClient client,
            final String key,
            final long ttlSeconds) {
        this.redisClient = client;
        this.instanceSetKey = key;
        this.heartbeatTtlSeconds = ttlSeconds;
        this.heartbeatKeyPrefix = key.replace(
            ":instances",
            ":instance:");

        this.poolConfig = new GenericObjectPoolConfig<>();
        this.poolConfig.setMaxTotal(8);
        this.poolConfig.setMaxIdle(4);
        this.poolConfig.setMinIdle(1);
        this.poolConfig.setTestOnBorrow(true);
        this.poolConfig.setTestWhileIdle(true);

        this.connectionPool = ConnectionPoolSupport.createGenericObjectPool(
            () -> client.connect(StringCodec.UTF8),
            poolConfig
        );
    }

    /**
     * Register instance and create heartbeat.
     *
     * @param instanceId instance ID
     */
    public void register(final String instanceId) {
        try (StatefulRedisConnection<String, String> conn =
                connectionPool.borrowObject()) {
            conn.sync().sadd(instanceSetKey, instanceId);
            String heartbeatKey = getHeartbeatKey(instanceId);
            conn.sync().set(heartbeatKey,
                String.valueOf(System.currentTimeMillis()));
            conn.sync().expire(heartbeatKey, heartbeatTtlSeconds);
            LOGGER.info("Registered instance: {}", instanceId);
        } catch (Exception e) {
            LOGGER.error("Failed to register instance: {}",
                instanceId, e);
            throw new RuntimeException(
                "Failed to register instance: " + instanceId,
                e);
        }
    }

    /**
     * Renew heartbeat.
     *
     * @param instanceId instance ID
     */
    public void renew(final String instanceId) {
        try (StatefulRedisConnection<String, String> conn =
                connectionPool.borrowObject()) {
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
     * Cleanup expired instances.
     */
    public void cleanupExpired() {
        try (StatefulRedisConnection<String, String> conn =
                connectionPool.borrowObject()) {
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
     * Get all active instances.
     *
     * @return set of instance IDs
     */
    public Set<String> getAllInstances() {
        try (StatefulRedisConnection<String, String> conn =
                connectionPool.borrowObject()) {
            return conn.sync().smembers(instanceSetKey);
        } catch (Exception e) {
            LOGGER.error("Failed to get all instances", e);
            throw new RuntimeException("Failed to get all instances", e);
        }
    }

    /**
     * Get total instance count.
     *
     * @return instance count
     */
    public int getTotalInstances() {
        Set<String> instances = getAllInstances();
        return instances.size();
    }

    /**
     * Close the registry.
     */
    public void close() {
        connectionPool.close();
        LOGGER.info("RedisInstanceRegistry closed");
    }

    /**
     * Get heartbeat key.
     *
     * @param instanceId instance ID
     * @return heartbeat key
     */
    private String getHeartbeatKey(final String instanceId) {
        return heartbeatKeyPrefix + instanceId + ":heartbeat";
    }
}
