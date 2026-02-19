package com.otel.gateway.infra.wal;

/**
 * 位置未找到异常
 *
 * <p>当尝试读取或确认不存在的WAL位置时抛出此异常。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public final class PositionNotFoundException extends RuntimeException {

    /**
     * 构造位置未找到异常
     *
     * @param message 异常消息
     */
    public PositionNotFoundException(String message) {
        super(message);
    }

    /**
     * 构造位置未找到异常
     *
     * @param message 异常消息
     * @param cause 原因
     */
    public PositionNotFoundException(String message, Throwable cause) {
        super(message, cause);
    }
}
