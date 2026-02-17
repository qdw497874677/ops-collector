package com.otel.gateway.domain.connector;

import static org.junit.jupiter.api.Assertions.*;

import com.otel.gateway.domain.model.SignalType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class IConnectorTest {

    @Test
    @DisplayName("inputType() should return input signal type")
    void inputTypeShouldReturnInputSignalType() {
        IConnector<String, Integer> connector = new TestConnector();
        assertEquals(SignalType.TRACES, connector.inputType());
    }

    @Test
    @DisplayName("outputType() should return output signal type")
    void outputTypeShouldReturnOutputSignalType() {
        IConnector<String, Integer> connector = new TestConnector();
        assertEquals(SignalType.METRICS, connector.outputType());
    }

    @Test
    @DisplayName("connect() should transform input to output")
    void connectShouldTransformInputToOutput() {
        IConnector<String, Integer> connector = new TestConnector();
        Integer result = connector.connect("test");
        assertEquals(4, result);
    }

    @Test
    @DisplayName("getName() should return simple class name by default")
    void getNameShouldReturnSimpleClassNameByDefault() {
        IConnector<String, Integer> connector = new TestConnector();
        assertEquals("TestConnector", connector.getName());
    }

    @Test
    @DisplayName("getDescription() should return input to output description")
    void getDescriptionShouldReturnInputToOutputDescription() {
        IConnector<String, Integer> connector = new TestConnector();
        assertEquals("traces → metrics", connector.getDescription());
    }

    @Test
    @DisplayName("connect() should handle null input gracefully")
    void connectShouldHandleNullInputGracefully() {
        IConnector<String, Integer> connector = new NullHandlingConnector();
        Integer result = connector.connect(null);
        assertEquals(0, result);
    }

    private static class TestConnector implements IConnector<String, Integer> {
        @Override
        public SignalType inputType() {
            return SignalType.TRACES;
        }

        @Override
        public SignalType outputType() {
            return SignalType.METRICS;
        }

        @Override
        public Integer connect(String input) {
            return input.length();
        }
    }

    private static class NullHandlingConnector implements IConnector<String, Integer> {
        @Override
        public SignalType inputType() {
            return SignalType.TRACES;
        }

        @Override
        public SignalType outputType() {
            return SignalType.METRICS;
        }

        @Override
        public Integer connect(String input) {
            if (input == null) {
                return 0;
            }
            return input.length();
        }
    }
}
