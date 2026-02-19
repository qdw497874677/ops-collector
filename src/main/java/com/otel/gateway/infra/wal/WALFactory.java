package com.otel.gateway.infra.wal;

/**
 * WAL Factory
 * COLA: Factory Pattern
 */
public final class WALFactory {

    public enum WALType {
        MEMORY
    }

    public static IWAL create(final WALType type, final WALConfig config) {
        switch (type) {
            case MEMORY:
                if (config.getExecutor() != null) {
                    return new MemoryWAL(config.getMaxMemoryBytes(), config.getExecutor());
                }
                return new MemoryWAL(config.getMaxMemoryBytes());
            default:
                throw new IllegalArgumentException("Unknown WAL type: " + type);
        }
    }
}
