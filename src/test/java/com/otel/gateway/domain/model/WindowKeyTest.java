package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WindowKeyTest {
    
    @Test
    void testConstructor() {
        WindowKey key = new WindowKey("test-key");
        assertEquals("test-key", key.getValue());
    }
    
    @Test
    void testConstructorWithNullThrowsException() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> new WindowKey(null));
        assertTrue(ex.getMessage().contains("cannot be null or empty"));
    }
    
    @Test
    void testConstructorWithEmptyThrowsException() {
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> new WindowKey(""));
        assertTrue(ex.getMessage().contains("cannot be null or empty"));
    }
    
    @Test
    void testEquals() {
        WindowKey key1 = new WindowKey("test");
        WindowKey key2 = new WindowKey("test");
        WindowKey key3 = new WindowKey("other");
        
        assertEquals(key1, key2);
        assertNotEquals(key1, key3);
        assertEquals(key1, key1);
    }
    
    @Test
    void testHashCode() {
        WindowKey key1 = new WindowKey("test");
        WindowKey key2 = new WindowKey("test");
        
        assertEquals(key1.hashCode(), key2.hashCode());
    }
    
    @Test
    void testToString() {
        WindowKey key = new WindowKey("my-key");
        assertEquals("WindowKey(my-key)", key.toString());
    }
}
