package com.otel.gateway.adapter.otlp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.IWAL;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse;
import io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class GrpcReceiverAdapter {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(GrpcReceiverAdapter.class);
    private static final int DEFAULT_BUFFER_SIZE = 10000;
    private static final int SHUTDOWN_TIMEOUT_SECONDS = 5;
    private static final int NANOS_PER_MILLI = 1000;
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final int port;
    private final IWindowEngine windowEngine;
    private final IWAL receiveWal;
    private Server server;
    private final Sinks.Many<DataPoint> dataSink;
    private volatile boolean started = false;
    private Disposable processingDisposable;

    public GrpcReceiverAdapter(
            final int aPort,
            final IWindowEngine aWindowEngine,
            final IWAL aReceiveWal) {
        if (aWindowEngine == null) {
            throw new NullPointerException("windowEngine cannot be null");
        }
        if (aReceiveWal == null) {
            throw new NullPointerException("receiveWal cannot be null");
        }
        this.port = aPort;
        this.windowEngine = aWindowEngine;
        this.receiveWal = aReceiveWal;
        this.dataSink =
                Sinks.many().multicast().onBackpressureBuffer(DEFAULT_BUFFER_SIZE);
    }

    public void start() throws IOException {
        if (started) {
            throw new IllegalStateException("Server already started");
        }

        server = ServerBuilder.forPort(port)
                .addService(new TraceServiceImpl())
                .build()
                .start();

        started = true;
        LOGGER.info("gRPC server started on port {}", port);

        processingDisposable = dataSink.asFlux()
                .flatMap(dataPoint -> {
                    try {
                        byte[] serialized =
                                OBJECT_MAPPER.writeValueAsBytes(dataPoint);
                        return Mono.fromFuture(receiveWal.append(serialized))
                                .thenReturn(dataPoint)
                                .onErrorResume(e -> {
                                    LOGGER.error("Failed to write to WAL: {}",
                                            e.getMessage());
                                    return Mono.empty();
                                });
                    } catch (Exception e) {
                        LOGGER.error("Failed to serialize DataPoint: {}",
                                e.getMessage());
                        return Mono.empty();
                    }
                })
                .transform(windowEngine::process)
                .subscribe(
                        data -> LOGGER.debug("Processed: {}", data),
                        error -> LOGGER.error("Error in processing pipeline", error),
                        () -> LOGGER.info("Window engine processing complete")
                );

        LOGGER.info("Connected to window engine");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (started) {
                LOGGER.info("Shutting down gRPC server due to JVM shutdown");
                try {
                    stop();
                } catch (InterruptedException e) {
                    LOGGER.error("Error during shutdown", e);
                    Thread.currentThread().interrupt();
                }
            }
        }));
    }

    public Flux<DataPoint> getDataStream() {
        if (!started) {
            throw new IllegalStateException(
                    "Server not started. Call start() first.");
        }
        return dataSink.asFlux();
    }

    public void stop() throws InterruptedException {
        if (!started) {
            throw new IllegalStateException("Server not started");
        }

        if (processingDisposable != null) {
            processingDisposable.dispose();
            LOGGER.debug("Disconnected from window engine");
        }

        if (server != null) {
            server.shutdown();
            if (!server.awaitTermination(SHUTDOWN_TIMEOUT_SECONDS,
                    java.util.concurrent.TimeUnit.SECONDS)) {
                LOGGER.warn("Server did not terminate, forcing shutdown");
                server.shutdownNow();
            }
        }

        dataSink.tryEmitComplete();
        started = false;
        LOGGER.info("gRPC server stopped");
    }

    List<DataPoint> convertResourceSpans(
            final ExportTraceServiceRequest request) {
        List<DataPoint> dataPoints = new ArrayList<>();

        for (io.opentelemetry.proto.trace.v1.ResourceSpans rs :
                request.getResourceSpansList()) {
            for (io.opentelemetry.proto.trace.v1.ScopeSpans scopeSpans :
                    rs.getScopeSpansList()) {
                for (io.opentelemetry.proto.trace.v1.Span span :
                        scopeSpans.getSpansList()) {
                    if (span.getTraceId().isEmpty()) {
                        LOGGER.warn("Skipping span without trace_id");
                        continue;
                    }

                    Map<String, String> attributes = new ConcurrentHashMap<>();

                    if (rs.hasResource()) {
                        for (io.opentelemetry.proto.common.v1.KeyValue kv :
                                rs.getResource().getAttributesList()) {
                            addAttribute(attributes, kv);
                        }
                    }

                    for (io.opentelemetry.proto.common.v1.KeyValue kv :
                            span.getAttributesList()) {
                        addAttribute(attributes, kv);
                    }

                    DataPoint dataPoint = DataPoint.builder()
                            .attributes(attributes)
                            .timestamp(span.getStartTimeUnixNano() / NANOS_PER_MILLI)
                            .traceData(span.getTraceId().toByteArray())
                            .build();

                    dataPoints.add(dataPoint);
                }
            }
        }

        return dataPoints;
    }

    private void addAttribute(final Map<String, String> attributes,
            final io.opentelemetry.proto.common.v1.KeyValue kv) {
        String key = kv.getKey();
        switch (kv.getValue().getValueCase()) {
            case STRING_VALUE:
                attributes.put(key, kv.getValue().getStringValue());
                break;
            case INT_VALUE:
                attributes.put(key,
                        String.valueOf(kv.getValue().getIntValue()));
                break;
            case DOUBLE_VALUE:
                attributes.put(key,
                        String.valueOf(kv.getValue().getDoubleValue()));
                break;
            case BOOL_VALUE:
                attributes.put(key,
                        String.valueOf(kv.getValue().getBoolValue()));
                break;
            case ARRAY_VALUE:
                attributes.put(key, kv.getValue().getArrayValue().toString());
                break;
            case KVLIST_VALUE:
                attributes.put(key, kv.getValue().getKvlistValue().toString());
                break;
            case BYTES_VALUE:
                attributes.put(key, kv.getValue().getBytesValue().toString());
                break;
            default:
                break;
        }
    }

    private final class TraceServiceImpl
            extends TraceServiceGrpc.TraceServiceImplBase {

        @Override
        public void export(final ExportTraceServiceRequest request,
                final StreamObserver<ExportTraceServiceResponse> observer) {
            try {
                LOGGER.debug(
                        "Received OTLP export request with {} resource spans",
                        request.getResourceSpansCount());

                List<DataPoint> dataPoints = convertResourceSpans(request);

                for (DataPoint dataPoint : dataPoints) {
                    Sinks.EmitResult result = dataSink.tryEmitNext(dataPoint);
                    if (result == Sinks.EmitResult.FAIL_OVERFLOW) {
                        LOGGER.warn("Sink buffer overflow, dropping data");
                    } else if (result == Sinks.EmitResult.FAIL_CANCELLED) {
                        LOGGER.warn("Sink cancelled, unable to emit data");
                    }
                }

                ExportTraceServiceResponse response =
                        ExportTraceServiceResponse.newBuilder().build();

                observer.onNext(response);
                observer.onCompleted();

                LOGGER.debug("Processed {} data points", dataPoints.size());

            } catch (Exception e) {
                LOGGER.error("Error processing OTLP export request", e);
                observer.onError(io.grpc.Status.INTERNAL
                        .withDescription(
                                "Failed to process: " + e.getMessage())
                        .asRuntimeException());
            }
        }
    }
}
