package com.otel.gateway.adapter.otlp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.IWAL;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.reactivestreams.Publisher;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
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

public final class HttpReceiverAdapter {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(HttpReceiverAdapter.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int DEFAULT_BUFFER_SIZE = 10000;
    private static final int HTTP_OK = 200;
    private static final int HTTP_BAD_REQUEST = 400;
    private static final int NANOS_PER_MILLI = 1000;

    private final int port;
    private final IWindowEngine windowEngine;
    private final IWAL receiveWal;
    private Disposable server;
    private final Sinks.Many<DataPoint> dataSink;
    private volatile boolean started = false;
    private Disposable processingDisposable;

    public HttpReceiverAdapter(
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

        server = HttpServer.create()
                .port(port)
                .route(routes -> routes
                        .post("/v1/traces", this::handleTraces)
                        .post("/v1/traces/", this::handleTraces)
                )
                .bindNow();

        started = true;
        LOGGER.info("HTTP server started on port {}", port);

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
                        error -> LOGGER.error(
                                "Error in window engine processing", error),
                        () -> LOGGER.info("Window engine processing complete")
                );

        LOGGER.info("Connected to window engine");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            if (started) {
                LOGGER.info("Shutting down HTTP server due to JVM shutdown");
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
            server.dispose();
        }

        dataSink.tryEmitComplete();
        started = false;
        LOGGER.info("HTTP server stopped");
    }

    private Publisher<Void> handleTraces(
            final HttpServerRequest request,
            final HttpServerResponse response) {
        return request.receive()
                .aggregate()
                .asString(StandardCharsets.UTF_8)
                .flatMap(body -> {
                    try {
                        LOGGER.debug(
                                "Received OTLP HTTP request with {} bytes",
                                body.length());

                        List<DataPoint> dataPoints =
                                convertJsonToDataPoints(body);

                        for (DataPoint dataPoint : dataPoints) {
                            Sinks.EmitResult result =
                                    dataSink.tryEmitNext(dataPoint);
                            if (result == Sinks.EmitResult.FAIL_OVERFLOW) {
                                LOGGER.warn(
                                        "Sink buffer overflow, dropping data");
                            } else if (result == Sinks.EmitResult.FAIL_CANCELLED) {
                                LOGGER.warn("Sink cancelled, unable to emit");
                            }
                        }

                        LOGGER.debug(
                                "Processed {} data points", dataPoints.size());

                        String respBody = "{\"partialSuccess\":{}}";
                        return response.status(HTTP_OK)
                                .header("Content-Type", "application/json")
                                .sendString(Mono.just(respBody))
                                .then();

                    } catch (Exception e) {
                        LOGGER.error(
                                "Error processing OTLP HTTP request", e);
                        return response.status(HTTP_BAD_REQUEST)
                                .header("Content-Type", "application/json")
                                .sendString(Mono.just(
                                        "{\"error\":\"" + e.getMessage() + "\"}"))
                                .then();
                    }
                });
    }

    List<DataPoint> convertJsonToDataPoints(final String jsonBody)
            throws IOException {
        List<DataPoint> dataPoints = new ArrayList<>();

        JsonNode root = OBJECT_MAPPER.readTree(jsonBody);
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
                        LOGGER.warn("Skipping span without trace_id");
                        continue;
                    }

                    Map<String, String> attributes =
                            new ConcurrentHashMap<>(resourceAttrs);

                    JsonNode spanAttrs = span.get("attributes");
                    if (spanAttrs != null && spanAttrs.isArray()) {
                        for (JsonNode attr : spanAttrs) {
                            addAttributeFromJson(attributes, attr);
                        }
                    }

                    long timestamp = 0;
                    JsonNode startTimeNode = span.get("startTimeUnixNano");
                    if (startTimeNode != null) {
                        timestamp = startTimeNode.asLong() / NANOS_PER_MILLI;
                    }

                    byte[] traceData;
                    try {
                        traceData = Base64.getDecoder()
                                .decode(traceIdNode.asText());
                    } catch (IllegalArgumentException e) {
                        LOGGER.warn("Invalid traceId format, using raw bytes");
                        traceData = traceIdNode.asText()
                                .getBytes(StandardCharsets.UTF_8);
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

    private void addAttributeFromJson(
            final Map<String, String> attributes,
            final JsonNode attr) {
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
            attributes.put(key,
                    String.valueOf(valueNode.get("boolValue").asBoolean()));
        } else if (valueNode.has("arrayValue")) {
            attributes.put(key, valueNode.get("arrayValue").toString());
        } else if (valueNode.has("kvlistValue")) {
            attributes.put(key, valueNode.get("kvlistValue").toString());
        } else if (valueNode.has("bytesValue")) {
            attributes.put(key, valueNode.get("bytesValue").asText());
        }
    }
}
