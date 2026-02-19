package com.otel.gateway.infra.wal;

/**
 * WAL Factory.
 *
 * <p>COLA: Factory Pattern。</p>
 */
public final class WALFactory {

    /** WAL type. */
    public enum WALType {
        /** Memory WAL. */
        MEMORY
    }

    /**
     * Creates a WAL instance.
     *
     * @param type WAL type
     * @param config WAL config
     * @return WAL instance
     */
    public static IWAL create(final WALType type, final WALConfig config) {
        switch (type) {
            case MEMORY:
                if (config.getExecutor() != null) {
                    return new MemoryWAL(
                        config.getMaxMemoryBytes(),
                        config.getExecutor());
                }
                return new MemoryWAL(config.getMaxMemoryBytes());
            default:
                throw new IllegalArgumentException("Unknown WAL type: " + type);
        }
    }

    private WALFactory() {
    }
}
