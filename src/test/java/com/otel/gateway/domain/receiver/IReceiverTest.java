package com.otel.gateway.domain.receiver;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.SignalType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.*;

class IReceiverTest {

    @Test
    @DisplayName("should define receiver with signal type")
    void shouldDefineReceiverWithSignalType() {
        IReceiver<DataPoint> receiver = new TestReceiver(SignalType.TRACES);
        assertEquals(SignalType.TRACES, receiver.signalType());
    }

    @Test
    @DisplayName("should define receiver with name")
    void shouldDefineReceiverWithName() {
        IReceiver<DataPoint> receiver = new TestReceiver(SignalType.TRACES);
        assertEquals("test-receiver", receiver.getName());
    }

    @Test
    @DisplayName("should emit data points via receive method")
    void shouldEmitDataPointsViaReceive() {
        IReceiver<DataPoint> receiver = new TestReceiver(SignalType.TRACES);

        StepVerifier.create(receiver.receive().take(1))
            .expectNextMatches(dp -> dp.getTraceData().length > 0)
            .verifyComplete();
    }

    @Test
    @DisplayName("should support start and stop lifecycle")
    void shouldSupportLifecycle() {
        IReceiver<DataPoint> receiver = new TestReceiver(SignalType.TRACES);
        assertDoesNotThrow(() -> receiver.start());
        assertDoesNotThrow(() -> receiver.stop());
    }

    private static class TestReceiver implements IReceiver<DataPoint> {
        private final SignalType signalType;

        TestReceiver(SignalType signalType) {
            this.signalType = signalType;
        }

        @Override
        public SignalType signalType() {
            return signalType;
        }

        @Override
        public String getName() {
            return "test-receiver";
        }

        @Override
        public Flux<DataPoint> receive() {
            DataPoint dp = DataPoint.builder()
                .traceData("trace-123".getBytes())
                .timestamp(System.currentTimeMillis())
                .build();
            return Flux.just(dp);
        }

        @Override
        public void start() {}

        @Override
        public void stop() {}
    }
}
