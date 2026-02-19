package com.otel.gateway.infra.wal;

/**
 * WAL满载异常.
 *
 * <p>当尝试向已满的WAL追加数据时抛出此异常。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class WALFullException extends RuntimeException {

    /**
     * Constructor.
     *
     * @param message exception message
     */
    public WALFullException(final String message) {
        super(message);
    }

    /**
     * Constructor.
     *
     * @param message exception message
     * @param cause cause
     */
    public WALFullException(final String message, final Throwable cause) {
        super(message, cause);
    }
}
