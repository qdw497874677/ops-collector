package com.otel.gateway.domain.receiver;

import com.otel.gateway.domain.model.SignalType;
import reactor.core.publisher.Flux;

/**
 * 数据接收器接口.
 * COLA: Domain 层接口，定义数据接入抽象.
 *
 * @param <T> 接收的数据类型
 */
public interface IReceiver<T> {

    /**
     * 获取信号类型.
     * @return 信号类型
     */
    SignalType signalType();

    /**
     * 获取接收器名称.
     * @return 接收器名称
     */
    default String getName() {
        return this.getClass().getSimpleName();
    }

    /**
     * 接收数据流.
     * @return 数据流
     */
    Flux<T> receive();

    /**
     * 启动接收器.
     */
    default void start() {
        // 默认空实现
    }

    /**
     * 停止接收器.
     */
    default void stop() {
        // 默认空实现
    }
}
