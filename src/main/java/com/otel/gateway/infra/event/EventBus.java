package com.otel.gateway.infra.event;

import java.util.function.Consumer;

/**
 * 事件总线接口（可替换实现）
 * 位置: infra/event/EventBus.java
 */
public interface EventBus {

    /**
     * 发布事件
     */
    void publish(Object event);

    /**
     * 订阅事件
     */
    <T> void subscribe(Class<T> eventType, Consumer<T> handler);
}
