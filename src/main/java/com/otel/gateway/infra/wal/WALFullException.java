package com.otel.gateway.infra.wal;

/**
 * WAL满载异常
 *
 * <p>当尝试向已满的WAL追加数据时抛出此异常。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class WALFullException extends RuntimeException {

    /**
     * 构造WAL满载异常
     *
     * @param message 异常消息
     */
    public WALFullException(String message) {
        super(message);
    }

    /**
     * 构造WAL满载异常
     *
     * @param message 异常消息
     * @param cause 原因
     */
    public WALFullException(String message, Throwable cause) {
        super(message, cause);
    }
}
