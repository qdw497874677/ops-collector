package com.otel.gateway.domain.model;

/**
 * 窗口类型
 * COLA: 领域模型枚举
 *
 * <p>定义不同的窗口处理策略。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public enum WindowType {

    /**
     * 会话窗口 - 默认会话窗口类型
     *
     * <p>会话窗口的默认状态。</p>
     */
    SESSION,

    /**
     * 会话合并 - A+B→C合并结果
     *
     * <p>当在会话窗口内收到多个数据点时，合并为一个完整的输出。</p>
     */
    SESSION_MERGED,

    /**
     * 会话部分 - 超时时单独输出A
     *
     * <p>当会话超时但未收到配对数据时，输出部分结果。</p>
     */
    SESSION_PARTIAL,

    /**
     * 滚动窗口
     *
     * <p>固定大小的时间窗口，不重叠。</p>
     */
    TUMBLING,

    /**
     * 自定义窗口
     *
     * <p>用户自定义的窗口策略。</p>
     */
    CUSTOM
}
