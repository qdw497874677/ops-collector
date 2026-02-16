package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.Record;
import com.otel.gateway.domain.model.Position;
import com.otel.gateway.app.service.IWindowEngine;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class WALConsumerServiceTest {

    @Mock
    private IWAL wal;

    @Mock
    private IWindowEngine windowEngine;

    @Mock
    private PositionService positionService;

    private MeterRegistry meterRegistry;
    private WALConsumerService service;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        service = new WALConsumerService(wal, windowEngine, positionService, meterRegistry);
    }

    @Test
    @DisplayName("startConsumption() should consume from WAL and process")
    void startConsumptionShouldProcessFromWAL() {
        DataPoint dataPoint = DataPoint.builder()
            .attributes(Map.of("service.name", "test-service"))
            .timestamp(System.currentTimeMillis())
            .traceData(new byte[]{1, 2, 3})
            .build();

        Record record = new Record(new Position(1, System.currentTimeMillis()), serializeDataPoint(dataPoint));

        when(wal.readAll()).thenReturn(Flux.just(record));
        when(windowEngine.process(any())).thenReturn(Flux.empty());

        StepVerifier.create(service.startConsumption())
            .verifyComplete();

        verify(windowEngine).process(any(Flux.class));
    }

    @Test
    @DisplayName("startConsumption() should handle deserialization error")
    void startConsumptionShouldHandleDeserializationError() {
        Record invalidRecord = new Record(new Position(1, System.currentTimeMillis()), new byte[]{1, 2, 3});

        when(wal.readAll()).thenReturn(Flux.just(invalidRecord));

        StepVerifier.create(service.startConsumption())
            .expectErrorMatches(throwable -> throwable instanceof RuntimeException)
            .verify();
    }

    @Test
    @DisplayName("startConsumption() should handle empty WAL")
    void startConsumptionShouldHandleEmptyWAL() {
        when(wal.readAll()).thenReturn(Flux.empty());

        StepVerifier.create(service.startConsumption())
            .verifyComplete();
    }

    @Test
    @DisplayName("startConsumption() should support incremental recovery from last position")
    void startConsumptionShouldSupportIncrementalRecovery() {
        DataPoint dataPoint1 = DataPoint.builder()
            .attributes(Map.of("service.name", "test-service"))
            .timestamp(System.currentTimeMillis())
            .traceData(new byte[]{1, 2, 3})
            .build();

        DataPoint dataPoint2 = DataPoint.builder()
            .attributes(Map.of("service.name", "test-service"))
            .timestamp(System.currentTimeMillis())
            .traceData(new byte[]{4, 5, 6})
            .build();

        Position lastPos = new Position(1, System.currentTimeMillis());
        Position newPos = new Position(2, System.currentTimeMillis());

        Record record1 = new Record(lastPos, serializeDataPoint(dataPoint1));
        Record record2 = new Record(newPos, serializeDataPoint(dataPoint2));

        when(positionService.loadLastPosition()).thenReturn(lastPos);
        when(wal.readAll()).thenReturn(Flux.just(record1, record2));
        when(windowEngine.process(any())).thenReturn(Flux.empty());

        StepVerifier.create(service.startConsumption())
            .verifyComplete();

        verify(positionService).loadLastPosition();
        verify(positionService, times(1)).update(any(Position.class));
        verify(windowEngine, times(1)).process(any(Flux.class));
    }

    @Test
    @DisplayName("startConsumption() should consume all records when no last position")
    void startConsumptionShouldConsumeAllWhenNoLastPosition() {
        DataPoint dataPoint1 = DataPoint.builder()
            .attributes(Map.of("service.name", "test-service"))
            .timestamp(System.currentTimeMillis())
            .traceData(new byte[]{1, 2, 3})
            .build();

        Position pos = new Position(1, System.currentTimeMillis());
        Record record = new Record(pos, serializeDataPoint(dataPoint1));

        when(positionService.loadLastPosition()).thenReturn(null);
        when(wal.readAll()).thenReturn(Flux.just(record));
        when(windowEngine.process(any())).thenReturn(Flux.empty());

        StepVerifier.create(service.startConsumption())
            .verifyComplete();

        verify(positionService).loadLastPosition();
        verify(positionService).update(pos);
        verify(windowEngine).process(any(Flux.class));
    }

    private byte[] serializeDataPoint(DataPoint dataPoint) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream dos = new DataOutputStream(baos)) {
            
            Map<String, String> attributes = dataPoint.getAttributes();
            dos.writeInt(attributes.size());
            for (Map.Entry<String, String> entry : attributes.entrySet()) {
                dos.writeUTF(entry.getKey());
                dos.writeUTF(entry.getValue());
            }
            
            dos.writeLong(dataPoint.getTimestamp());
            byte[] traceData = dataPoint.getTraceData();
            dos.writeInt(traceData.length);
            dos.write(traceData);
            
            return baos.toByteArray();
            
        } catch (IOException e) {
            throw new RuntimeException("Failed to serialize data point", e);
        }
    }
}
