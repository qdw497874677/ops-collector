package com.otel.gateway.infra.wal;

/**
 * WAL工厂
 * COLA: 工厂模式
 */
public class WALFactory {

    public enum WALType {
        MEMORY,
        REDIS
    }

    public static IWAL create(WALType type, WALConfig config) {
        switch (type) {
            case MEMORY:
                if (config.getExecutor() != null) {
                    return new MemoryWAL(config.getMaxMemoryBytes(), config.getExecutor());
                }
                return new MemoryWAL(config.getMaxMemoryBytes());
            case REDIS:
                if (config.getExecutor() != null) {
                    return new RedisWAL(
                            config.getHost(),
                            config.getPort(),
                            config.getKeyPrefix(),
                            config.getMaxMemoryBytes(),
                            config.getExecutor());
                }
                return new RedisWAL(
                        config.getHost(),
                        config.getPort(),
                        config.getKeyPrefix(),
                        config.getMaxMemoryBytes());
            default:
                throw new IllegalArgumentException("Unknown WAL type: " + type);
        }
    }
}
