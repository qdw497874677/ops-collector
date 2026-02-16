package com.otel.gateway.infra.redis;

import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.domain.model.Position;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.codec.RedisCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

/**
 * Redis Position仓储实现
 * COLA: Infrastructure层实现
 *
 * <p>基于Redis的Position存储，适用于分布式环境。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class RedisPositionRepository implements IPositionRepository {

    private static final Logger logger = LoggerFactory.getLogger(RedisPositionRepository.class);

    private static final String POSITION_KEY = "wal:consumer:position";

    private final RedisClient redisClient;

    public RedisPositionRepository(RedisClient redisClient) {
        this.redisClient = redisClient;
    }

    @Override
    public CompletableFuture<Void> save(Position position) {
        return CompletableFuture.runAsync(() -> {
            try (StatefulRedisConnection<String, String> connection = redisClient.connect(StringCodec.UTF8)) {
                
                ByteBuffer buffer = ByteBuffer.allocate(16);
                buffer.putLong(position.getSequence());
                buffer.putLong(position.getTimestamp());
                
                String encoded = java.util.Base64.getEncoder().encodeToString(buffer.array());
                connection.sync().set(POSITION_KEY, encoded);
                logger.debug("Saved position to Redis: {}", position);
            }
        });
    }

    @Override
    public CompletableFuture<Position> load() {
        return CompletableFuture.supplyAsync(() -> {
            try (StatefulRedisConnection<String, String> connection = redisClient.connect(StringCodec.UTF8)) {
                
                String encoded = connection.sync().get(POSITION_KEY);
                if (encoded == null) {
                    logger.debug("No position found in Redis");
                    return null;
                }
                
                byte[] data = java.util.Base64.getDecoder().decode(encoded);
                if (data.length != 16) {
                    logger.debug("Invalid position data in Redis");
                    return null;
                }
                
                ByteBuffer buffer = ByteBuffer.wrap(data);
                long sequence = buffer.getLong();
                long timestamp = buffer.getLong();
                Position pos = new Position(sequence, timestamp);
                
                logger.debug("Loaded position from Redis: {}", pos);
                return pos;
            }
        });
    }

    @Override
    public Position last() {
        try (StatefulRedisConnection<String, String> connection = redisClient.connect(StringCodec.UTF8)) {
            
            String encoded = connection.sync().get(POSITION_KEY);
            if (encoded == null) {
                return null;
            }
            
            byte[] data = java.util.Base64.getDecoder().decode(encoded);
            if (data.length != 16) {
                return null;
            }
            
            ByteBuffer buffer = ByteBuffer.wrap(data);
            long sequence = buffer.getLong();
            long timestamp = buffer.getLong();
            return new Position(sequence, timestamp);
        }
    }
}
