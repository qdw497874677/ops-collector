package com.otel.gateway.adapter.otlp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.IWAL;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.Disposable;
import reactor.netty.http.server.HttpServer;
import reactor.netty.http.server.HttpServerRequest;
import reactor.netty.http.server.HttpServerResponse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * HTTP adapter for receiving OpenTelemetry traces via OTLP JSON format.
 * 
 * <p>This adapter implements an HTTP server that accepts OTLP trace data in JSON format
 * and automatically connects to the window engine for processing.</p>
 * 
 * <h2>Usage Example</h2>
 * <pre>{@code
 * IWindowEngine windowEngine = new WindowEngineApp(...);
 * IWAL receiveWal = new SQLiteWAL("path/to/wal.db");
 * HttpReceiverAdapter receiver = new HttpReceiverAdapter(4318, windowEngine, receiveWal);
 * receiver.start();  // Automatically connects to window engine
 * 
 * // Data is automatically persisted to WAL and processed through windowEngine
 * 
 * // On shutdown
 * receiver.stop();
 * }</pre>
 * 
 * <h2>Thread Safety</h2>
 * <p>This implementation is thread-safe and can handle concurrent HTTP requests.</p>
 * 
 * <h2>Reactive Streams</h2>
 * <p>This adapter uses Project Reactor for non-blocking I/O and automatically
 * subscribes to window engine for processing.</p>
 */
public final class HttpReceiverAdapter {

    private static final Logger logger = LoggerFactory.getLogger(HttpReceiverAdapter.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();
    /** 默认缓冲区大小. */
    private static final int DEFAULT_BUFFER_SIZE = 10000;

    /** HTTP成功状态码. */
    private static final int HTTP_OK = 200;

    /** HTTP错误请求状态码. */
    private static final int HTTP_BAD_REQUEST = 400;

    private final int port;
    private final IWindowEngine windowEngine;
    private final IWAL receiveWal;
    private Disposable server;
    private final Sinks.Many<DataPoint> dataSink;
    private volatile boolean started = false;
    private Disposable processingDisposable;

    /**
     * Creates a new HTTP receiver adapter.
     * 
     * @param port the port number to listen on (e.g., 4318 for OTLP HTTP)
     * @param windowEngine the window engine for processing data points, must not be null
     * @param receiveWal the write-ahead log for persisting received data, must not be null
     * @throws NullPointerException if windowEngine or receiveWal is null
     */
    public HttpReceiverAdapter(int port, IWindowEngine windowEngine, IWAL receiveWal) {
        if (windowEngine == null) {
            throw new NullPointerException("windowEngine cannot be null");
        }
        if (receiveWal == null) {
            throw new NullPointerException("receiveWal cannot be null");
        }
        this.port = port;
        this.windowEngine = windowEngine;
        this.receiveWal = receiveWal;
        this.dataSink = Sinks.many().multicast().onBackpressureBuffer(DEFAULT_BUFFER_SIZE);
    }

    /**
     * Starts the HTTP server.
     * 
     * <p>This method starts the server and begins accepting HTTP POST requests on the
     * configured port. The server will listen on /v1/traces endpoint.</p>
     * 
     * @throws IOException if the server fails to start
     * @throws IllegalStateException if the server is already started
     */
    public void start() throws IOException {
        if (started) {
            throw new IllegalStateException("Server already started");
        }

        server = HttpServer.create()
            .port(port)
            .route(routes -> routes
                .post("/v1/traces", this::handleTraces)
                .post("/v1/traces/", this::handleTraces)
            )
            .bindNow();

        started = true;
        logger.info("HTTP server started on port {}", port);

        processingDisposable = dataSink.asFlux()
            .flatMap(dataPoint -> {
                try {
                    byte[] serialized = objectMapper.writeValueAsBytes(dataPoint);
                    return Mono.fromFuture(receiveWal.append(serialized))
                        .thenReturn(dataPoint)
                        .onErrorResume(e -> {
                            logger.error("Failed to write to WAL: {}", e.getMessage());
                            return Mono.empty();
                        });
                } catch (Exception e) {
                    logger.error("Failed to serialize DataPoint: {}", e.getMessage());
                    return Mono.empty();
                }
            })
            .transform(windowEngine::process)
            .subscribe(
                data -> logger.debug("Processed data point: {}", data),
                error -> logger.error("Error in window engine processing", error),
                () -> logger.info("Window engine processing complete")
            );

        logger.info("Connected to window engine");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (started) {
                logger.info("Shutting down HTTP server due to JVM shutdown");
                try {
                    stop();
                } catch (InterruptedException e) {
                    logger.error("Error during shutdown", e);
                    Thread.currentThread().interrupt();
                }
            }
        }));
    }

    /**
     * Gets the reactive stream of data points received from HTTP requests.
     * 
     * <p>This method returns a Flux that emits DataPoint objects as they are received
     * from OTLP HTTP requests. Multiple subscribers can connect to this stream.</p>
     * 
     * @return a Flux emitting DataPoint objects
     * @throws IllegalStateException if the server has not been started
     */
    public Flux<DataPoint> getDataStream() {
        if (!started) {
            throw new IllegalStateException("Server not started. Call start() first.");
        }
        return dataSink.asFlux();
    }

    /**
     * Stops the HTTP server.
     * 
     * <p>This method gracefully shuts down the server, completing the data stream
     * and releasing all resources.</p>
     * 
     * @throws InterruptedException if interrupted while waiting for shutdown
     * @throws IllegalStateException if the server is not running
     */
    public void stop() throws InterruptedException {
        if (!started) {
            throw new IllegalStateException("Server not started");
        }

        if (processingDisposable != null) {
            processingDisposable.dispose();
            logger.debug("Disconnected from window engine");
        }

        if (server != null) {
            server.dispose();
        }

        dataSink.tryEmitComplete();
        started = false;
        logger.info("HTTP server stopped");
    }

    private Publisher<Void> handleTraces(HttpServerRequest request, HttpServerResponse response) {
        return request.receive()
            .aggregate()
            .asString(StandardCharsets.UTF_8)
            .flatMap(body -> {
                try {
                    logger.debug("Received OTLP HTTP request with {} bytes", body.length());

                    List<DataPoint> dataPoints = convertJsonToDataPoints(body);

                    for (DataPoint dataPoint : dataPoints) {
                        Sinks.EmitResult result = dataSink.tryEmitNext(dataPoint);
                        if (result == Sinks.EmitResult.FAIL_OVERFLOW) {
                            logger.warn("Sink buffer overflow, dropping data point");
                        } else if (result == Sinks.EmitResult.FAIL_CANCELLED) {
                            logger.warn("Sink cancelled, unable to emit data point");
                        }
                    }

                    logger.debug("Processed {} data points", dataPoints.size());

                    String responseBody = "{\"partialSuccess\":{}}";
                    return response.status(HTTP_OK)
                        .header("Content-Type", "application/json")
                        .sendString(Mono.just(responseBody))
                        .then();

                } catch (Exception e) {
                    logger.error("Error processing OTLP HTTP request", e);
                    return response.status(HTTP_BAD_REQUEST)
                        .header("Content-Type", "application/json")
                        .sendString(Mono.just("{\"error\":\"" + e.getMessage() + "\"}"))
                        .then();
                }
            });
    }

    List<DataPoint> convertJsonToDataPoints(String jsonBody) throws IOException {
        List<DataPoint> dataPoints = new ArrayList<>();

        JsonNode root = objectMapper.readTree(jsonBody);
        JsonNode resourceSpansArray = root.get("resourceSpans");

        if (resourceSpansArray == null || !resourceSpansArray.isArray()) {
            return dataPoints;
        }

        for (JsonNode resourceSpans : resourceSpansArray) {
            Map<String, String> resourceAttrs = new ConcurrentHashMap<>();

            JsonNode resource = resourceSpans.get("resource");
            if (resource != null) {
                JsonNode attributes = resource.get("attributes");
                if (attributes != null && attributes.isArray()) {
                    for (JsonNode attr : attributes) {
                        addAttributeFromJson(resourceAttrs, attr);
                    }
                }
            }

            JsonNode scopeSpansArray = resourceSpans.get("scopeSpans");
            if (scopeSpansArray == null || !scopeSpansArray.isArray()) {
                continue;
            }

            for (JsonNode scopeSpans : scopeSpansArray) {
                JsonNode spansArray = scopeSpans.get("spans");
                if (spansArray == null || !spansArray.isArray()) {
                    continue;
                }

                for (JsonNode span : spansArray) {
                    JsonNode traceIdNode = span.get("traceId");
                    if (traceIdNode == null || traceIdNode.asText().isEmpty()) {
                        logger.warn("Skipping span without trace_id");
                        continue;
                    }

                    Map<String, String> attributes = new ConcurrentHashMap<>(resourceAttrs);

                    JsonNode spanAttrs = span.get("attributes");
                    if (spanAttrs != null && spanAttrs.isArray()) {
                        for (JsonNode attr : spanAttrs) {
                            addAttributeFromJson(attributes, attr);
                        }
                    }

                    long timestamp = 0;
                    JsonNode startTimeNode = span.get("startTimeUnixNano");
                    if (startTimeNode != null) {
                        timestamp = startTimeNode.asLong() / 1000;
                    }

                    byte[] traceData;
                    try {
                        traceData = Base64.getDecoder().decode(traceIdNode.asText());
                    } catch (IllegalArgumentException e) {
                        logger.warn("Invalid traceId format, using raw bytes");
                        traceData = traceIdNode.asText().getBytes(StandardCharsets.UTF_8);
                    }

                    DataPoint dataPoint = DataPoint.builder()
                        .attributes(attributes)
                        .timestamp(timestamp)
                        .traceData(traceData)
                        .build();

                    dataPoints.add(dataPoint);
                }
            }
        }

        return dataPoints;
    }

    private void addAttributeFromJson(Map<String, String> attributes, JsonNode attr) {
        JsonNode keyNode = attr.get("key");
        if (keyNode == null) {
            return;
        }

        String key = keyNode.asText();
        JsonNode valueNode = attr.get("value");
        if (valueNode == null) {
            return;
        }

        if (valueNode.has("stringValue")) {
            attributes.put(key, valueNode.get("stringValue").asText());
        } else if (valueNode.has("intValue")) {
            attributes.put(key, valueNode.get("intValue").asText());
        } else if (valueNode.has("doubleValue")) {
            attributes.put(key, valueNode.get("doubleValue").asText());
        } else if (valueNode.has("boolValue")) {
            attributes.put(key, String.valueOf(valueNode.get("boolValue").asBoolean()));
        } else if (valueNode.has("arrayValue")) {
            attributes.put(key, valueNode.get("arrayValue").toString());
        } else if (valueNode.has("kvlistValue")) {
            attributes.put(key, valueNode.get("kvlistValue").toString());
        } else if (valueNode.has("bytesValue")) {
            attributes.put(key, valueNode.get("bytesValue").asText());
        }
    }
}
