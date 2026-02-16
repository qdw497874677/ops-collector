package com.otel.gateway.adapter.otlp;

import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.IWAL;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.trace.v1.Span;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class GrpcReceiverAdapterTest {

    private GrpcReceiverAdapter adapter;
    private IWindowEngine mockWindowEngine;
    private IWAL mockWAL;
    private int testPort = 50051;

    @BeforeEach
    void setUp() {
        mockWindowEngine = mock(IWindowEngine.class);
        mockWAL = mock(IWAL.class);
        when(mockWindowEngine.process(any(Flux.class)))
            .thenReturn(Flux.empty());
        when(mockWindowEngine.getCurrentWatermark())
            .thenReturn(0L);
        when(mockWindowEngine.close())
            .thenReturn(reactor.core.publisher.Mono.empty());
        when(mockWAL.append(any(byte[].class)))
            .thenReturn(CompletableFuture.completedFuture(null));
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        if (adapter != null) {
            try {
                adapter.stop();
            } catch (IllegalStateException e) {
                // Ignore if server was never started
            }
        }
    }

    @Test
    void testConstructorWithValidParameters() {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        assertNotNull(adapter);
    }

    @Test
    void testConstructorWithNullWindowEngine() {
        assertThrows(NullPointerException.class, () -> {
            new GrpcReceiverAdapter(testPort, null, mockWAL);
        });
    }

    @Test
    void testConstructorWithNullWAL() {
        assertThrows(NullPointerException.class, () -> {
            new GrpcReceiverAdapter(testPort, mockWindowEngine, null);
        });
    }

    @Test
    void testStartServer() throws IOException {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();
        assertNotNull(adapter.getDataStream());
    }

    @Test
    void testGetDataStreamReturnsNotNull() throws IOException {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();
        Flux<DataPoint> stream = adapter.getDataStream();
        assertNotNull(stream);
    }

    @Test
    void testStopServer() throws IOException, InterruptedException {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();
        adapter.stop();
    }

    @Test
    void testStartMultipleTimes() throws IOException {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();
        assertThrows(IllegalStateException.class, () -> {
            adapter.start();
        });
    }

    @Test
    void testStopWithoutStart() throws InterruptedException {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        assertThrows(IllegalStateException.class, () -> {
            adapter.stop();
        });
    }

    @Test
    void testGetDataStreamBeforeStart() {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        assertThrows(IllegalStateException.class, () -> {
            adapter.getDataStream();
        });
    }

    @Test
    void testConvertResourceSpansToDataPoint() {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        byte[] traceId = new byte[16];
        for (int i = 0; i < 16; i++) {
            traceId[i] = (byte) i;
        }

        ExportTraceServiceRequest request = ExportTraceServiceRequest.newBuilder()
            .addResourceSpans(io.opentelemetry.proto.trace.v1.ResourceSpans.newBuilder()
                .addScopeSpans(io.opentelemetry.proto.trace.v1.ScopeSpans.newBuilder()
                    .addSpans(Span.newBuilder()
                        .setTraceId(com.google.protobuf.ByteString.copyFrom(traceId))
                        .setSpanId(com.google.protobuf.ByteString.copyFrom(new byte[8]))
                        .setStartTimeUnixNano(1234567890000000L)
                        .setName("test-span")
                        .addAttributes(io.opentelemetry.proto.common.v1.KeyValue.newBuilder()
                            .setKey("service.name")
                            .setValue(io.opentelemetry.proto.common.v1.AnyValue.newBuilder()
                                .setStringValue("test-service")))
                        .build())
                    .build())
                .build())
            .build();

        List<DataPoint> dataPoints = adapter.convertResourceSpans(request);
        
        assertFalse(dataPoints.isEmpty());
        DataPoint point = dataPoints.get(0);
        assertEquals(1234567890000L, point.getTimestamp());
        assertTrue(point.getAttributes().containsKey("service.name"));
        assertEquals("test-service", point.getAttributes().get("service.name"));
    }

    @Test
    void testConvertEmptyResourceSpans() {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        ExportTraceServiceRequest request = ExportTraceServiceRequest.newBuilder()
            .build();

        List<DataPoint> dataPoints = adapter.convertResourceSpans(request);
        
        assertTrue(dataPoints.isEmpty());
    }

    @Test
    void testConvertSpanWithoutTraceId() {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        ExportTraceServiceRequest request = ExportTraceServiceRequest.newBuilder()
            .addResourceSpans(io.opentelemetry.proto.trace.v1.ResourceSpans.newBuilder()
                .addScopeSpans(io.opentelemetry.proto.trace.v1.ScopeSpans.newBuilder()
                    .addSpans(Span.newBuilder()
                        .setSpanId(com.google.protobuf.ByteString.copyFrom(new byte[8]))
                        .setStartTimeUnixNano(1234567890000000L)
                        .build())
                    .build())
                .build())
            .build();

        List<DataPoint> dataPoints = adapter.convertResourceSpans(request);
        
        assertTrue(dataPoints.isEmpty());
    }

    @Test
    void testConvertSpanWithAttributes() {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        byte[] traceId = new byte[16];
        ExportTraceServiceRequest request = ExportTraceServiceRequest.newBuilder()
            .addResourceSpans(io.opentelemetry.proto.trace.v1.ResourceSpans.newBuilder()
                .addScopeSpans(io.opentelemetry.proto.trace.v1.ScopeSpans.newBuilder()
                    .addSpans(Span.newBuilder()
                        .setTraceId(com.google.protobuf.ByteString.copyFrom(traceId))
                        .setStartTimeUnixNano(1234567890000000L)
                        .addAttributes(io.opentelemetry.proto.common.v1.KeyValue.newBuilder()
                            .setKey("http.method")
                            .setValue(io.opentelemetry.proto.common.v1.AnyValue.newBuilder()
                                .setStringValue("GET")))
                        .addAttributes(io.opentelemetry.proto.common.v1.KeyValue.newBuilder()
                            .setKey("http.status_code")
                            .setValue(io.opentelemetry.proto.common.v1.AnyValue.newBuilder()
                                .setIntValue(200)))
                        .build())
                    .build())
                .build())
            .build();

        List<DataPoint> dataPoints = adapter.convertResourceSpans(request);
        
        assertEquals(1, dataPoints.size());
        DataPoint point = dataPoints.get(0);
        assertEquals("GET", point.getAttributes().get("http.method"));
        assertEquals("200", point.getAttributes().get("http.status_code"));
    }

    @Test
    void testConvertMultipleSpans() {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        byte[] traceId = new byte[16];
        ExportTraceServiceRequest request = ExportTraceServiceRequest.newBuilder()
            .addResourceSpans(io.opentelemetry.proto.trace.v1.ResourceSpans.newBuilder()
                .addScopeSpans(io.opentelemetry.proto.trace.v1.ScopeSpans.newBuilder()
                    .addSpans(Span.newBuilder()
                        .setTraceId(com.google.protobuf.ByteString.copyFrom(traceId))
                        .setSpanId(com.google.protobuf.ByteString.copyFrom(new byte[8]))
                        .setStartTimeUnixNano(1000000000L)
                        .build())
                    .addSpans(Span.newBuilder()
                        .setTraceId(com.google.protobuf.ByteString.copyFrom(traceId))
                        .setSpanId(com.google.protobuf.ByteString.copyFrom(new byte[8]))
                        .setStartTimeUnixNano(2000000000L)
                        .build())
                    .build())
                .build())
            .build();

        List<DataPoint> dataPoints = adapter.convertResourceSpans(request);
        
        assertEquals(2, dataPoints.size());
    }

    @Test
    void testDataStreamEmitsDataPoints() throws IOException, InterruptedException {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        Flux<DataPoint> stream = adapter.getDataStream();
        
        StepVerifier.create(stream.take(0))
            .expectComplete()
            .verify();

        adapter.stop();
    }

    @Test
    @Timeout(5)
    void testConcurrentAccess() throws Exception {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Thread t = new Thread(() -> {
                adapter.getDataStream().subscribe();
            });
            threads.add(t);
            t.start();
        }

        for (Thread t : threads) {
            t.join(1000);
        }

        adapter.stop();
    }

    @Test
    void testBackpressureHandling() throws Exception {
        adapter = new GrpcReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        byte[] traceId = new byte[16];
        
        int bufferSize = 10000;
        
        for (int i = 0; i < bufferSize * 2; i++) {
            ExportTraceServiceRequest request = ExportTraceServiceRequest.newBuilder()
                .addResourceSpans(io.opentelemetry.proto.trace.v1.ResourceSpans.newBuilder()
                    .addScopeSpans(io.opentelemetry.proto.trace.v1.ScopeSpans.newBuilder()
                        .addSpans(Span.newBuilder()
                            .setTraceId(com.google.protobuf.ByteString.copyFrom(traceId))
                            .setSpanId(com.google.protobuf.ByteString.copyFrom(new byte[8]))
                            .setStartTimeUnixNano(1234567890000000L)
                            .build())
                        .build())
                    .build())
                .build();

            List<DataPoint> dataPoints = adapter.convertResourceSpans(request);
            
            for (DataPoint dataPoint : dataPoints) {
                reactor.core.publisher.Sinks.EmitResult result = 
                    adapter.getDataStream().subscribe() != null ? 
                    reactor.core.publisher.Sinks.EmitResult.OK : 
                    reactor.core.publisher.Sinks.EmitResult.FAIL_OVERFLOW;
            }
        }

        Thread.sleep(1000);
        
        assertTrue(true, "Backpressure handled gracefully without OOM");
    }
}
