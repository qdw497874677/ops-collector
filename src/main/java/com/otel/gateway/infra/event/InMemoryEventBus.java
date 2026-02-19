package com.otel.gateway.infra.event;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * In-memory event bus implementation.
 */
@Component
public final class InMemoryEventBus implements EventBus {

    private static final Logger LOGGER = LoggerFactory.getLogger(
        InMemoryEventBus.class);

    private final Map<Class<?>, List<Consumer<Object>>> subscribers =
        new ConcurrentHashMap<>();

    @Override
    public void publish(final Object event) {
        List<Consumer<Object>> handlers = subscribers.get(event.getClass());
        if (handlers != null) {
            handlers.forEach(h -> {
                try {
                    h.accept(event);
                } catch (Exception e) {
                    LOGGER.error("Event handler failed: {}",
                        event.getClass(), e);
                }
            });
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> void subscribe(final Class<T> eventType,
            final Consumer<T> handler) {
        subscribers.computeIfAbsent(eventType,
            k -> new CopyOnWriteArrayList<>())
                   .add((Consumer<Object>) handler);
    }
}
