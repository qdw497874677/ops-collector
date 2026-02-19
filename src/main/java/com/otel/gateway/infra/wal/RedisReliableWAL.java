package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.repository.IReliableWAL;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;

import org.apache.commons.pool2.ObjectPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/**
 * 基于 Redis 的可靠 WAL 实现.
 *
 * <p>使用 RPOPLPUSH + pending 队列模式实现至少一次消费语义：</p>
 * <ul>
 *   <li>主队列: {keyPrefix}:{partitionId}</li>
 *   <li>pending 队列: {keyPrefix}:{partitionId}:pending</li>
 *   <li>fetchTime Hash: {keyPrefix}:{partitionId}:fetchTime</li>
 * </ul>
 *
 * <p>使用 Lua 脚本保证原子性操作。</p>
 */
public final class RedisReliableWAL implements IReliableWAL {

    /** Logger. */
    private static final Logger LOGGER =
        LoggerFactory.getLogger(RedisReliableWAL.class);

    /** Fetch script. */
    private static final String FETCH_SCRIPT = """
            local main = KEYS[1]
            local pending = KEYS[2]
            local fetchTimeKey = KEYS[3]
            local now = tonumber(ARGV[1])

            local data = redis.call('RPOPLPUSH', main, pending)
            if data then
                redis.call('HSET', fetchTimeKey, data, now)
                return {data, tostring(now)}
            end
            return nil
            """;

    /** ACK script. */
    private static final String ACK_SCRIPT = """
            local pending = KEYS[1]
            local fetchTimeKey = KEYS[2]
            local data = ARGV[1]

            local removed = redis.call('LREM', pending, 1, data)
            if removed > 0 then
                redis.call('HDEL', fetchTimeKey, data)
                return 1
            end
            return 0
            """;

    /** Recover script. */
    private static final String RECOVER_SCRIPT = """
            local pending = KEYS[1]
            local main = KEYS[2]
            local fetchTimeKey = KEYS[3]
            local threshold = tonumber(ARGV[1])
            local maxCount = tonumber(ARGV[2])

            local recovered = 0
            while recovered < maxCount do
                local data = redis.call('LINDEX', pending, -1)
                if not data then break end

                local fetchTime = redis.call('HGET', fetchTimeKey, data)
                if fetchTime and tonumber(fetchTime) < threshold then
                    redis.call('RPOP', pending)
                    redis.call('LPUSH', main, data)
                    redis.call('HDEL', fetchTimeKey, data)
                    recovered = recovered + 1
                else
                    break
                end
            end
            return recovered
            """;

    /** Redis connection pool. */
    private final ObjectPool<StatefulRedisConnection<String, byte[]>> pool;
    /** WAL config. */
    private final ReliableWALConfig config;
    /** Metrics. */
    private final ReliableWALMetrics metrics;

    /** Fetch script SHA. */
    private final String fetchScriptSha;
    /** ACK script SHA. */
    private final String ackScriptSha;
    /** Recover script SHA. */
    private final String recoverScriptSha;

    /**
     * Constructor.
     *
     * @param pool Redis connection pool
     * @param config WAL config
     * @param metrics metrics
     */
    public RedisReliableWAL(
            final ObjectPool<StatefulRedisConnection<String, byte[]>> pool,
            final ReliableWALConfig config,
            final ReliableWALMetrics metrics) {

        this.pool = pool;
        this.config = config;
        this.metrics = metrics;

        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            RedisCommands<String, byte[]> commands = conn.sync();

            this.fetchScriptSha = commands.scriptLoad(FETCH_SCRIPT);
            this.ackScriptSha = commands.scriptLoad(ACK_SCRIPT);
            this.recoverScriptSha = commands.scriptLoad(RECOVER_SCRIPT);

            LOGGER.info(
                    "RedisReliableWAL initialized, script SHAs loaded: "
                            + "fetch={}, ack={}, recover={}",
                    fetchScriptSha, ackScriptSha, recoverScriptSha);
        } catch (Exception e) {
            LOGGER.error(
                "Failed to initialize RedisReliableWAL: {}",
                e.getMessage(),
                e);
            throw new RuntimeException(
                "Failed to initialize RedisReliableWAL",
                e);
        }
    }

    @Override
    public FetchResult fetch(final int partitionId) {
        String mainKey = key(partitionId);
        String pendingKey = pendingKey(partitionId);
        String fetchTimeKey = fetchTimeKey(partitionId);
        long now = System.currentTimeMillis();

        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            RedisCommands<String, byte[]> commands = conn.sync();

            Object[] result = (Object[]) commands.evalsha(
                    fetchScriptSha,
                    ScriptOutputType.MULTI,
                    new String[]{mainKey, pendingKey, fetchTimeKey},
                    String.valueOf(now).getBytes(StandardCharsets.UTF_8));

            if (result != null && result.length >= 2) {
                byte[] data = (byte[]) result[0];
                long fetchTime = Long.parseLong((String) result[1]);

                if (metrics != null) {
                    metrics.recordFetch(partitionId);
                }

                LOGGER.debug(
                    "Fetched from partition {}: {} bytes",
                    partitionId,
                    data.length);
                return new FetchResult(data, fetchTime);
            }

            return FetchResult.empty();
        } catch (Exception e) {
            LOGGER.error(
                "Failed to fetch from partition {}: {}",
                partitionId,
                e.getMessage(),
                e);
            if (metrics != null) {
                metrics.recordFetchError(partitionId);
            }
            return FetchResult.empty();
        }
    }

    @Override
    public boolean ack(final int partitionId, final byte[] rawData) {
        String pendingKey = pendingKey(partitionId);
        String fetchTimeKey = fetchTimeKey(partitionId);

        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            RedisCommands<String, byte[]> commands = conn.sync();

            Long removed = commands.evalsha(
                    ackScriptSha,
                    ScriptOutputType.INTEGER,
                    new String[]{pendingKey, fetchTimeKey},
                    rawData);

            boolean success = removed != null && removed > 0;

            if (metrics != null) {
                if (success) {
                    metrics.recordAck(partitionId);
                } else {
                    metrics.recordAckMiss(partitionId);
                }
            }

            LOGGER.debug("Ack partition {}: success={}", partitionId, success);
            return success;
        } catch (Exception e) {
            LOGGER.error(
                "Failed to ack partition {}: {}",
                partitionId,
                e.getMessage(),
                e);
            if (metrics != null) {
                metrics.recordAckError(partitionId);
            }
            return false;
        }
    }

    @Override
    public int recoverPending(
        final int partitionId,
        final long fetchTimeThreshold) {
        String pendingKey = pendingKey(partitionId);
        String mainKey = key(partitionId);
        String fetchTimeKey = fetchTimeKey(partitionId);
        int maxCount = config.getMaxRecoverPerRun();

        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            RedisCommands<String, byte[]> commands = conn.sync();

            Long recovered = commands.evalsha(
                    recoverScriptSha,
                    ScriptOutputType.INTEGER,
                    new String[]{pendingKey, mainKey, fetchTimeKey},
                    String.valueOf(fetchTimeThreshold).getBytes(
                        StandardCharsets.UTF_8),
                    String.valueOf(maxCount).getBytes(
                        StandardCharsets.UTF_8));

            int count = recovered != null ? recovered.intValue() : 0;

            if (metrics != null && count > 0) {
                metrics.recordRecovery(partitionId, count);
            }

            LOGGER.info(
                "Recovered {} messages from partition {} pending queue",
                count,
                partitionId);
            return count;
        } catch (Exception e) {
            LOGGER.error(
                "Failed to recover pending messages from partition {}: {}",
                partitionId, e.getMessage(), e);
            if (metrics != null) {
                metrics.recordRecoveryError(partitionId);
            }
            return 0;
        }
    }

    @Override
    public long getPendingSize(final int partitionId) {
        String pendingKey = pendingKey(partitionId);

        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            RedisCommands<String, byte[]> commands = conn.sync();
            Long size = commands.llen(pendingKey);
            return size != null ? size : 0;
        } catch (Exception e) {
            LOGGER.error(
                "Failed to get pending size for partition {}: {}",
                partitionId, e.getMessage(), e);
            return 0;
        }
    }

    /**
     * Get main key for partition.
     *
     * @param partitionId partition id
     * @return main key
     */
    public String key(final int partitionId) {
        return config.getKeyPrefix() + ":" + partitionId;
    }

    /**
     * Get pending key for partition.
     *
     * @param partitionId partition id
     * @return pending key
     */
    private String pendingKey(final int partitionId) {
        return config.getKeyPrefix() + ":" + partitionId + ":pending";
    }

    /**
     * Get fetch time key for partition.
     *
     * @param partitionId partition id
     * @return fetch time key
     */
    private String fetchTimeKey(final int partitionId) {
        return config.getKeyPrefix() + ":" + partitionId + ":fetchTime";
    }
}
