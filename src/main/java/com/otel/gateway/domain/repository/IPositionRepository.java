package com.otel.gateway.domain.repository;

import com.otel.gateway.domain.model.Position;

import java.util.concurrent.CompletableFuture;

/**
 * Position仓储接口.
 * COLA: Domain层仓储接口定义
 *
 * <p>定义WAL消费位置的持久化操作，用于增量恢复。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IPositionRepository {

    /**
     * 保存消费位置.
     *
     * @param position 消费位置
     * @return 完成信号
     */
    CompletableFuture<Void> save(Position position);

    /**
     * 加载最后的消费位置.
     *
     * @return 最后的消费位置，不存在时返回null
     */
    CompletableFuture<Position> load();

    /**
     * 获取最后的消费位置（同步方法）.
     *
     * <p>用于启动时快速读取position。</p>
     *
     * @return 最后的消费位置，不存在时返回null
     */
    Position last();
}
