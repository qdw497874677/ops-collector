package com.otel.gateway.domain.model;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class SignalTypeTest {

    @Test
    void shouldHaveTracesSignal() {
        assertNotNull(SignalType.TRACES);
        assertEquals("traces", SignalType.TRACES.getName());
    }

    @Test
    void shouldHaveMetricsSignal() {
        assertNotNull(SignalType.METRICS);
        assertEquals("metrics", SignalType.METRICS.getName());
    }

    @Test
    void shouldHaveLogsSignal() {
        assertNotNull(SignalType.LOGS);
        assertEquals("logs", SignalType.LOGS.getName());
    }

    @Test
    void shouldParseFromString() {
        assertEquals(SignalType.TRACES, SignalType.fromName("traces"));
        assertEquals(SignalType.METRICS, SignalType.fromName("metrics"));
        assertEquals(SignalType.LOGS, SignalType.fromName("logs"));
    }

    @Test
    void shouldThrowOnInvalidName() {
        assertThrows(IllegalArgumentException.class, () -> SignalType.fromName("invalid"));
    }
}
