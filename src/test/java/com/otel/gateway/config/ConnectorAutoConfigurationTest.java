package com.otel.gateway.config;

import com.otel.gateway.app.connector.ConnectorFactory;
import com.otel.gateway.app.connector.SpanToMetricConnector;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.*;

class ConnectorAutoConfigurationTest {

    @Nested
    @SpringBootTest
    @TestPropertySource(properties = "gateway.connector.enabled=true")
    @DisplayName("When connector enabled")
    class WhenEnabled {

        @Autowired(required = false)
        private SpanToMetricConnector spanToMetricConnector;

        @Autowired(required = false)
        private ConnectorFactory connectorFactory;

        @Autowired
        private ApplicationContext context;

        @Test
        @DisplayName("SpanToMetricConnector bean should be created")
        void spanToMetricConnectorBeanCreated() {
            assertNotNull(spanToMetricConnector, "SpanToMetricConnector bean should be created");
        }

        @Test
        @DisplayName("ConnectorFactory bean should be created")
        void connectorFactoryBeanCreated() {
            assertNotNull(connectorFactory, "ConnectorFactory bean should be created");
        }

        @Test
        @DisplayName("ConnectorAutoConfiguration bean should be created")
        void autoConfigurationBeanCreated() {
            assertNotNull(context.getBean(ConnectorAutoConfiguration.class),
                    "ConnectorAutoConfiguration bean should be created");
        }
    }

    @Nested
    @SpringBootTest
    @TestPropertySource(properties = "gateway.connector.enabled=false")
    @DisplayName("When connector disabled")
    class WhenDisabled {

        @Autowired(required = false)
        private SpanToMetricConnector spanToMetricConnector;

        @Autowired(required = false)
        private ConnectorFactory connectorFactory;

        @Test
        @DisplayName("SpanToMetricConnector bean should not be created")
        void spanToMetricConnectorBeanNotCreated() {
            assertNull(spanToMetricConnector, "SpanToMetricConnector bean should not be created when disabled");
        }

        @Test
        @DisplayName("ConnectorFactory may still exist due to @Component")
        void connectorFactoryMayExist() {
        }
    }

    @Nested
    @SpringBootTest
    @DisplayName("When connector enabled by default")
    class WhenDefault {

        @Autowired(required = false)
        private SpanToMetricConnector spanToMetricConnector;

        @Autowired(required = false)
        private ConnectorFactory connectorFactory;

        @Test
        @DisplayName("SpanToMetricConnector bean should be created by default")
        void spanToMetricConnectorBeanCreatedByDefault() {
            assertNotNull(spanToMetricConnector, "SpanToMetricConnector bean should be created by default");
        }

        @Test
        @DisplayName("ConnectorFactory bean should be created by default")
        void connectorFactoryBeanCreated() {
            assertNotNull(connectorFactory, "ConnectorFactory bean should be created by default");
        }
    }
}
