package com.otel.gateway.app.connector;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.Mockito.lenient;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import com.otel.gateway.domain.connector.IConnector;
import com.otel.gateway.domain.model.SignalType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class ConnectorFactoryTest {

    @Mock
    private IConnector<?, ?> tracesToMetricsConnector;

    @Mock
    private IConnector<?, ?> tracesToLogsConnector;

    @Mock
    private IConnector<?, ?> metricsToLogsConnector;

    private ConnectorFactory factory;

    @BeforeEach
    void setUp() {
        when(tracesToMetricsConnector.inputType()).thenReturn(SignalType.TRACES);
        when(tracesToMetricsConnector.outputType()).thenReturn(SignalType.METRICS);

        when(tracesToLogsConnector.inputType()).thenReturn(SignalType.TRACES);
        when(tracesToLogsConnector.outputType()).thenReturn(SignalType.LOGS);

        when(metricsToLogsConnector.inputType()).thenReturn(SignalType.METRICS);
        when(metricsToLogsConnector.outputType()).thenReturn(SignalType.LOGS);

        List<IConnector<?, ?>> connectors = Arrays.asList(
            tracesToMetricsConnector,
            tracesToLogsConnector,
            metricsToLogsConnector
        );
        factory = new ConnectorFactory(connectors);
    }

    @Nested
    @DisplayName("find() method")
    class FindMethod {

        @Test
        @DisplayName("should return matching connector")
        void shouldReturnMatchingConnector() {
            Optional<? extends IConnector<?, ?>> result = factory.findWildcard(SignalType.TRACES, SignalType.METRICS);

            assertTrue(result.isPresent());
            assertEquals(tracesToMetricsConnector, result.get());
        }

        @Test
        @DisplayName("should return empty when no match")
        void shouldReturnEmptyWhenNoMatch() {
            Optional<? extends IConnector<?, ?>> result = factory.findWildcard(SignalType.LOGS, SignalType.TRACES);

            assertFalse(result.isPresent());
        }

        @Test
        @DisplayName("should return correct connector for different types")
        void shouldReturnCorrectConnectorForDifferentTypes() {
            Optional<? extends IConnector<?, ?>> result1 = factory.findWildcard(SignalType.TRACES, SignalType.LOGS);
            Optional<? extends IConnector<?, ?>> result2 = factory.findWildcard(SignalType.METRICS, SignalType.LOGS);

            assertTrue(result1.isPresent());
            assertTrue(result2.isPresent());
            assertEquals(tracesToLogsConnector, result1.get());
            assertEquals(metricsToLogsConnector, result2.get());
        }
    }

    @Nested
    @DisplayName("findByInputType() method")
    class FindByInputTypeMethod {

        @Test
        @DisplayName("should return connectors with matching input type")
        void shouldReturnConnectorsWithMatchingInputType() {
            List<IConnector<?, ?>> result = factory.findByInputType(SignalType.TRACES);

            assertEquals(2, result.size());
            assertTrue(result.contains(tracesToMetricsConnector));
            assertTrue(result.contains(tracesToLogsConnector));
        }

        @Test
        @DisplayName("should return single connector")
        void shouldReturnSingleConnector() {
            List<IConnector<?, ?>> result = factory.findByInputType(SignalType.METRICS);

            assertEquals(1, result.size());
            assertEquals(metricsToLogsConnector, result.get(0));
        }

        @Test
        @DisplayName("should return empty list when no match")
        void shouldReturnEmptyListWhenNoMatch() {
            List<IConnector<?, ?>> result = factory.findByInputType(SignalType.LOGS);

            assertTrue(result.isEmpty());
        }
    }

    @Nested
    @DisplayName("findByOutputType() method")
    class FindByOutputTypeMethod {

        @Test
        @DisplayName("should return connectors with matching output type")
        void shouldReturnConnectorsWithMatchingOutputType() {
            List<IConnector<?, ?>> result = factory.findByOutputType(SignalType.LOGS);

            assertEquals(2, result.size());
            assertTrue(result.contains(tracesToLogsConnector));
            assertTrue(result.contains(metricsToLogsConnector));
        }

        @Test
        @DisplayName("should return single connector")
        void shouldReturnSingleConnector() {
            List<IConnector<?, ?>> result = factory.findByOutputType(SignalType.METRICS);

            assertEquals(1, result.size());
            assertEquals(tracesToMetricsConnector, result.get(0));
        }

        @Test
        @DisplayName("should return empty list when no match")
        void shouldReturnEmptyListWhenNoMatch() {
            List<IConnector<?, ?>> result = factory.findByOutputType(SignalType.TRACES);

            assertTrue(result.isEmpty());
        }
    }

    @Nested
    @DisplayName("getAll() method")
    class GetAllMethod {

        @Test
        @DisplayName("should return all connectors")
        void shouldReturnAllConnectors() {
            List<IConnector<?, ?>> result = factory.getAll();

            assertEquals(3, result.size());
            assertTrue(result.contains(tracesToMetricsConnector));
            assertTrue(result.contains(tracesToLogsConnector));
            assertTrue(result.contains(metricsToLogsConnector));
        }

        @Test
        @DisplayName("should return immutable list")
        void shouldReturnImmutableList() {
            List<IConnector<?, ?>> result = factory.getAll();

            assertThrows(UnsupportedOperationException.class, () -> result.add(tracesToMetricsConnector));
        }

        @Test
        @DisplayName("should return empty list when no connectors")
        void shouldReturnEmptyListWhenNoConnectors() {
            ConnectorFactory emptyFactory = new ConnectorFactory(Collections.emptyList());
            List<IConnector<?, ?>> result = emptyFactory.getAll();

            assertTrue(result.isEmpty());
        }
    }

    @Nested
    @DisplayName("find() generic method")
    class FindGenericMethod {

        @Test
        @DisplayName("should return matching connector with generic types")
        void shouldReturnMatchingConnectorWithGenericTypes() {
            Optional<IConnector<Object, Object>> result = factory.find(SignalType.TRACES, SignalType.METRICS);

            assertTrue(result.isPresent());
            assertEquals(tracesToMetricsConnector, result.get());
        }

        @Test
        @DisplayName("should return empty for non-existent combination")
        void shouldReturnEmptyForNonExistentCombination() {
            Optional<IConnector<Object, Object>> result = factory.find(SignalType.LOGS, SignalType.TRACES);

            assertFalse(result.isPresent());
        }
    }
}
