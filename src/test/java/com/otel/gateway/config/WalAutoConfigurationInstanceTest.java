package com.otel.gateway.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.*;

class WalAutoConfigurationInstanceTest {

    private WalAutoConfiguration config;

    @BeforeEach
    void setUp() {
        GatewayProperties props = new GatewayProperties();
        config = new WalAutoConfiguration(props);
    }

    @Nested
    @DisplayName("Instance ID Generation Tests")
    class InstanceIdGenerationTests {

        @Test
        @DisplayName("should return configured ID when provided")
        void shouldReturnConfiguredId() throws Exception {
            String result = invokeGetOrGenerateInstanceId("my-instance-123");
            assertEquals("my-instance-123", result);
        }

        @Test
        @DisplayName("should return configured ID when non-empty")
        void shouldReturnConfiguredIdNonEmpty() throws Exception {
            String result = invokeGetOrGenerateInstanceId("  valid-id  ");
            assertEquals("  valid-id  ", result);
        }

        @Test
        @DisplayName("should use server.port when ID is null")
        void shouldUseServerPortAsFallback() throws Exception {
            String originalServerPort = System.getProperty("server.port");
            
            try {
                System.setProperty("server.port", "9090");
                
                String result = invokeGetOrGenerateInstanceId(null);
                assertEquals("instance-9090", result);
            } finally {
                if (originalServerPort != null) {
                    System.setProperty("server.port", originalServerPort);
                } else {
                    System.clearProperty("server.port");
                }
            }
        }

        @Test
        @DisplayName("should prefer configured ID over server.port")
        void shouldPreferConfiguredIdOverServerPort() throws Exception {
            System.setProperty("server.port", "9090");
            
            try {
                String result = invokeGetOrGenerateInstanceId("my-configured-id");
                assertEquals("my-configured-id", result);
            } finally {
                System.clearProperty("server.port");
            }
        }

        @Test
        @DisplayName("should throw IllegalStateException with helpful message when no fallbacks")
        void shouldThrowWithHelpfulMessage() throws Exception {
            String originalServerPort = System.getProperty("server.port");
            
            try {
                System.clearProperty("server.port");
                
                try {
                    String result = invokeGetOrGenerateInstanceId(null);
                    if (System.getenv("HOSTNAME") == null) {
                        fail("Expected IllegalStateException but got: " + result);
                    }
                } catch (IllegalStateException e) {
                    String message = e.getMessage();
                    assertTrue(message.contains("Instance ID must be configured"),
                        "Message should mention auto-partitioning mode. Got: " + message);
                    assertTrue(message.contains("gateway.wal.instance-id"),
                        "Message should mention gateway.wal.instance-id. Got: " + message);
                    assertTrue(message.contains("server.port"),
                        "Message should mention server.port. Got: " + message);
                    assertTrue(message.contains("HOSTNAME"),
                        "Message should mention HOSTNAME. Got: " + message);
                }
            } finally {
                if (originalServerPort != null) {
                    System.setProperty("server.port", originalServerPort);
                }
            }
        }

        @Test
        @DisplayName("should throw for empty string when no fallbacks")
        void shouldThrowForEmptyString() throws Exception {
            String originalServerPort = System.getProperty("server.port");
            
            try {
                System.clearProperty("server.port");
                
                try {
                    String result = invokeGetOrGenerateInstanceId("");
                    if (System.getenv("HOSTNAME") == null) {
                        fail("Expected IllegalStateException but got: " + result);
                    }
                } catch (IllegalStateException e) {
                    assertTrue(e.getMessage().contains("Instance ID must be configured"));
                }
            } finally {
                if (originalServerPort != null) {
                    System.setProperty("server.port", originalServerPort);
                }
            }
        }

        @Test
        @DisplayName("should throw for whitespace when no fallbacks")
        void shouldThrowForWhitespace() throws Exception {
            String originalServerPort = System.getProperty("server.port");
            
            try {
                System.clearProperty("server.port");
                
                try {
                    String result = invokeGetOrGenerateInstanceId("   ");
                    if (System.getenv("HOSTNAME") == null) {
                        fail("Expected IllegalStateException but got: " + result);
                    }
                } catch (IllegalStateException e) {
                    assertTrue(e.getMessage().contains("Instance ID must be configured"));
                }
            } finally {
                if (originalServerPort != null) {
                    System.setProperty("server.port", originalServerPort);
                }
            }
        }

        private String invokeGetOrGenerateInstanceId(String configuredId) throws Exception {
            Method method = WalAutoConfiguration.class.getDeclaredMethod(
                "getOrGenerateInstanceId", String.class);
            method.setAccessible(true);
            return (String) method.invoke(config, configuredId);
        }
    }
}
