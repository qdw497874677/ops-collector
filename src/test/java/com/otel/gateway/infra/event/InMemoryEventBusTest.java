package com.otel.gateway.infra.event;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class InMemoryEventBusTest {

    private InMemoryEventBus eventBus;

    @BeforeEach
    void setUp() {
        eventBus = new InMemoryEventBus();
    }

    @Test
    @DisplayName("should deliver event to subscriber")
    void testPublishAndSubscribe() {
        List<String> received = new ArrayList<>();
        eventBus.subscribe(String.class, received::add);

        eventBus.publish("hello");

        assertEquals(1, received.size());
        assertEquals("hello", received.get(0));
    }

    @Test
    @DisplayName("should deliver event to multiple subscribers")
    void testMultipleSubscribers() {
        List<String> received1 = new ArrayList<>();
        List<String> received2 = new ArrayList<>();

        eventBus.subscribe(String.class, received1::add);
        eventBus.subscribe(String.class, received2::add);

        eventBus.publish("hello");

        assertEquals(1, received1.size());
        assertEquals("hello", received1.get(0));
        assertEquals(1, received2.size());
        assertEquals("hello", received2.get(0));
    }

    @Test
    @DisplayName("should not throw when publishing with no subscribers")
    void testNoSubscriber() {
        assertDoesNotThrow(() -> eventBus.publish("hello"));
    }

    @Test
    @DisplayName("should handle exception in handler gracefully")
    void testExceptionHandler() {
        List<String> received = new ArrayList<>();

        eventBus.subscribe(String.class, s -> {
            throw new RuntimeException("boom");
        });
        eventBus.subscribe(String.class, received::add);

        eventBus.publish("hello");

        assertEquals(1, received.size());
        assertEquals("hello", received.get(0));
    }
}
