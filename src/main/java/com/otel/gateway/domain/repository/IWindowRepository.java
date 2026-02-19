package com.otel.gateway.domain.repository;

import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.domain.model.WindowKey;

/**
 * 窗口状态仓储接口.
 * COLA: Domain层仓储接口定义
 *
 * <p>定义窗口状态的持久化操作，用于在窗口引擎中保存和恢复窗口状态。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IWindowRepository {

    /**
     * 保存窗口状态.
     *
     * @param key 窗口键
     * @param state 窗口状态
     */
    void save(WindowKey key, WindowState state);

    /**
     * 加载窗口状态.
     *
     * @param key 窗口键
     * @return 窗口状态，不存在时返回null
     */
    WindowState load(WindowKey key);

    /**
     * 删除窗口状态.
     *
     * @param key 窗口键
     */
    void delete(WindowKey key);
}
