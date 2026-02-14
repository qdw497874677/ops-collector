package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WindowTypeTest {
    
    @Test
    void testEnumValues() {
        assertEquals(5, WindowType.values().length);
    }

    @Test
    void testEnumNames() {
        assertEquals("SESSION", WindowType.SESSION.name());
        assertEquals("SESSION_MERGED", WindowType.SESSION_MERGED.name());
        assertEquals("SESSION_PARTIAL", WindowType.SESSION_PARTIAL.name());
        assertEquals("TUMBLING", WindowType.TUMBLING.name());
        assertEquals("CUSTOM", WindowType.CUSTOM.name());
    }

    @Test
    void testEnumOrdinal() {
        assertEquals(0, WindowType.SESSION.ordinal());
        assertEquals(1, WindowType.SESSION_MERGED.ordinal());
        assertEquals(2, WindowType.SESSION_PARTIAL.ordinal());
        assertEquals(3, WindowType.TUMBLING.ordinal());
        assertEquals(4, WindowType.CUSTOM.ordinal());
    }
}
