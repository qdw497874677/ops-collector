package com.otel.gateway.domain.receiver;

import com.otel.gateway.domain.model.SignalType;
import reactor.core.publisher.Flux;

/**
 * 数据接收器接口
 * COLA: Domain 层接口，定义数据接入抽象
 *
 * @param <T> 接收的数据类型
 */
public interface IReceiver<T> {

    SignalType signalType();

    default String getName() {
        return this.getClass().getSimpleName();
    }

    Flux<T> receive();

    default void start() {}

    default void stop() {}
}
