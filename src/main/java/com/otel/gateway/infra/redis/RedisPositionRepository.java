package com.otel.gateway.infra.redis;

import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.domain.model.Position;
import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;

/**
 * Redis position repository implementation.
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class RedisPositionRepository implements IPositionRepository {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        RedisPositionRepository.class);

    private static final String POSITION_KEY = "wal:consumer:position";

    private final RedisClient redisClient;

    public RedisPositionRepository(final RedisClient redisClient) {
        this.redisClient = redisClient;
    }

    @Override
    public CompletableFuture<Void> save(final Position position) {
        return CompletableFuture.runAsync(() -> {
            try (StatefulRedisConnection<String, String> connection =
                    redisClient.connect(StringCodec.UTF8)) {

                ByteBuffer buffer = ByteBuffer.allocate(16);
                buffer.putLong(position.getSequence());
                buffer.putLong(position.getTimestamp());

                String encoded = java.util.Base64.getEncoder()
                    .encodeToString(buffer.array());
                connection.sync().set(POSITION_KEY, encoded);
                LOGGER.debug("Saved position to Redis: {}", position);
            }
        });
    }

    @Override
    public CompletableFuture<Position> load() {
        return CompletableFuture.supplyAsync(() -> {
            try (StatefulRedisConnection<String, String> connection =
                    redisClient.connect(StringCodec.UTF8)) {

                String encoded = connection.sync().get(POSITION_KEY);
                if (encoded == null) {
                    LOGGER.debug("No position found in Redis");
                    return null;
                }

                byte[] data = java.util.Base64.getDecoder()
                    .decode(encoded);
                if (data.length != 16) {
                    LOGGER.debug("Invalid position data in Redis");
                    return null;
                }

                ByteBuffer buffer = ByteBuffer.wrap(data);
                long sequence = buffer.getLong();
                long timestamp = buffer.getLong();
                Position pos = new Position(sequence, timestamp);

                LOGGER.debug("Loaded position from Redis: {}", pos);
                return pos;
            }
        });
    }

    @Override
    public Position last() {
        try (StatefulRedisConnection<String, String> connection =
                redisClient.connect(StringCodec.UTF8)) {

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
