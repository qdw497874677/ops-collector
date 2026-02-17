package com.otel.gateway.domain.connector;

import static org.junit.jupiter.api.Assertions.*;

import com.otel.gateway.domain.model.SignalType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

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
    @DisplayName("connect() should return Mono with transformed output")
    void connectShouldReturnMonoWithTransformedOutput() {
        IConnector<String, Integer> connector = new TestConnector();
        Mono<Integer> result = connector.connect("test");

        StepVerifier.create(result)
                .expectNext("test".length())
                .verifyComplete();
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
        Mono<Integer> result = connector.connect(null);

        StepVerifier.create(result)
                .expectNext(0)
                .verifyComplete();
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
        public Mono<Integer> connect(String input) {
            return Mono.just(input.length());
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
        public Mono<Integer> connect(String input) {
            if (input == null) {
                return Mono.just(0);
            }
            return Mono.just(input.length());
        }
    }
}
