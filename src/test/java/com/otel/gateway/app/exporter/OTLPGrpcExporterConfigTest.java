package com.otel.gateway.app.exporter;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for OTLPGrpcExporterConfig
 */
class OTLPGrpcExporterConfigTest {

    @Test
    void testBuilder_withDefaults() {
        OTLPGrpcExporterConfig config = OTLPGrpcExporterConfig.builder().build();

        assertEquals("localhost", config.getHost());
        assertEquals(4317, config.getPort());
        assertEquals(30, config.getTimeout());
        assertEquals("SECONDS", config.getUnit());
    }

    @Test
    void testBuilder_withCustomValues() {
        OTLPGrpcExporterConfig config = OTLPGrpcExporterConfig.builder()
                .host("otel-collector")
                .port(4318)
                .timeout(60)
                .unit("MILLISECONDS")
                .build();

        assertEquals("otel-collector", config.getHost());
        assertEquals(4318, config.getPort());
        assertEquals(60, config.getTimeout());
        assertEquals("MILLISECONDS", config.getUnit());
    }

    @Test
    void testBuilder_nullHost_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().host(null).build()
        );
        assertEquals("host cannot be null or empty", ex.getMessage());
    }

    @Test
    void testBuilder_emptyHost_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().host("").build()
        );
        assertEquals("host cannot be null or empty", ex.getMessage());
    }

    @Test
    void testBuilder_invalidPortZero_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().port(0).build()
        );
        assertEquals("port must be between 1 and 65535", ex.getMessage());
    }

    @Test
    void testBuilder_invalidPortNegative_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().port(-1).build()
        );
        assertEquals("port must be between 1 and 65535", ex.getMessage());
    }

    @Test
    void testBuilder_invalidPortTooHigh_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().port(65536).build()
        );
        assertEquals("port must be between 1 and 65535", ex.getMessage());
    }

    @Test
    void testBuilder_invalidTimeoutZero_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().timeout(0).build()
        );
        assertEquals("timeout must be positive", ex.getMessage());
    }

    @Test
    void testBuilder_invalidTimeoutNegative_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().timeout(-1).build()
        );
        assertEquals("timeout must be positive", ex.getMessage());
    }

    @Test
    void testBuilder_nullUnit_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().unit(null).build()
        );
        assertEquals("unit cannot be null or empty", ex.getMessage());
    }

    @Test
    void testBuilder_emptyUnit_throwsException() {
        IllegalArgumentException ex = assertThrows(
                IllegalArgumentException.class,
                () -> OTLPGrpcExporterConfig.builder().unit("").build()
        );
        assertEquals("unit cannot be null or empty", ex.getMessage());
    }

    @Test
    void testEquals_sameObject() {
        OTLPGrpcExporterConfig config = OTLPGrpcExporterConfig.builder()
                .host("localhost")
                .port(4317)
                .build();
        assertEquals(config, config);
    }

    @Test
    void testEquals_equalObjects() {
        OTLPGrpcExporterConfig config1 = OTLPGrpcExporterConfig.builder()
                .host("localhost")
                .port(4317)
                .timeout(30)
                .unit("SECONDS")
                .build();

        OTLPGrpcExporterConfig config2 = OTLPGrpcExporterConfig.builder()
                .host("localhost")
                .port(4317)
                .timeout(30)
                .unit("SECONDS")
                .build();

        assertEquals(config1, config2);
        assertEquals(config1.hashCode(), config2.hashCode());
    }

    @Test
    void testEquals_differentHost() {
        OTLPGrpcExporterConfig config1 = OTLPGrpcExporterConfig.builder()
                .host("localhost").build();
        OTLPGrpcExporterConfig config2 = OTLPGrpcExporterConfig.builder()
                .host("remote").build();
        assertNotEquals(config1, config2);
    }

    @Test
    void testEquals_differentPort() {
        OTLPGrpcExporterConfig config1 = OTLPGrpcExporterConfig.builder()
                .port(4317).build();
        OTLPGrpcExporterConfig config2 = OTLPGrpcExporterConfig.builder()
                .port(4318).build();
        assertNotEquals(config1, config2);
    }

    @Test
    void testEquals_differentTimeout() {
        OTLPGrpcExporterConfig config1 = OTLPGrpcExporterConfig.builder()
                .timeout(30).build();
        OTLPGrpcExporterConfig config2 = OTLPGrpcExporterConfig.builder()
                .timeout(60).build();
        assertNotEquals(config1, config2);
    }

    @Test
    void testEquals_differentUnit() {
        OTLPGrpcExporterConfig config1 = OTLPGrpcExporterConfig.builder()
                .unit("SECONDS").build();
        OTLPGrpcExporterConfig config2 = OTLPGrpcExporterConfig.builder()
                .unit("MILLISECONDS").build();
        assertNotEquals(config1, config2);
    }

    @Test
    void testEquals_nullObject() {
        OTLPGrpcExporterConfig config = OTLPGrpcExporterConfig.builder().build();
        assertNotEquals(config, null);
    }

    @Test
    void testEquals_differentClass() {
        OTLPGrpcExporterConfig config = OTLPGrpcExporterConfig.builder().build();
        assertNotEquals(config, "not a config object");
    }

    @Test
    void testHashCode_consistent() {
        OTLPGrpcExporterConfig config = OTLPGrpcExporterConfig.builder().build();
        int hashCode1 = config.hashCode();
        int hashCode2 = config.hashCode();
        assertEquals(hashCode1, hashCode2);
    }

    @Test
    void testToString_format() {
        OTLPGrpcExporterConfig config = OTLPGrpcExporterConfig.builder()
                .host("localhost")
                .port(4317)
                .timeout(30)
                .unit("SECONDS")
                .build();

        String str = config.toString();
        assertTrue(str.contains("host='localhost'"));
        assertTrue(str.contains("port=4317"));
        assertTrue(str.contains("timeout=30"));
        assertTrue(str.contains("unit='SECONDS'"));
    }

    @Test
    void testBuilder_fluentInterface() {
        OTLPGrpcExporterConfig config = OTLPGrpcExporterConfig.builder()
                .host("test-host")
                .port(9999)
                .timeout(120)
                .unit("MINUTES")
                .build();

        assertEquals("test-host", config.getHost());
        assertEquals(9999, config.getPort());
        assertEquals(120, config.getTimeout());
        assertEquals("MINUTES", config.getUnit());
    }
}
