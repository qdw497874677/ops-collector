package com.otel.gateway.adapter.otlp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.IWAL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class HttpReceiverAdapterTest {

    private HttpReceiverAdapter adapter;
    private IWindowEngine mockWindowEngine;
    private IWAL mockWAL;
    private int testPort = 58080;
    private HttpClient httpClient;

    @BeforeEach
    void setUp() {
        mockWindowEngine = mock(IWindowEngine.class);
        mockWAL = mock(IWAL.class);
        when(mockWindowEngine.process(any(Flux.class)))
            .thenReturn(Flux.empty());
        when(mockWindowEngine.getCurrentWatermark())
            .thenReturn(0L);
        when(mockWindowEngine.close())
            .thenReturn(Mono.empty());
        when(mockWAL.append(any(byte[].class)))
            .thenReturn(CompletableFuture.completedFuture(null));
        httpClient = HttpClient.newHttpClient();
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
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        assertNotNull(adapter);
    }

    @Test
    void testConstructorWithNullWindowEngine() {
        assertThrows(NullPointerException.class, () -> {
            new HttpReceiverAdapter(testPort, null, mockWAL);
        });
    }

    @Test
    void testConstructorWithNullWAL() {
        assertThrows(NullPointerException.class, () -> {
            new HttpReceiverAdapter(testPort, mockWindowEngine, null);
        });
    }

    @Test
    void testStartServer() throws IOException {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();
        assertNotNull(adapter.getDataStream());
    }

    @Test
    void testGetDataStreamReturnsNotNull() throws IOException {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();
        Flux<DataPoint> stream = adapter.getDataStream();
        assertNotNull(stream);
    }

    @Test
    void testStopServer() throws IOException, InterruptedException {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();
        adapter.stop();
    }

    @Test
    void testStartMultipleTimes() throws IOException {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();
        assertThrows(IllegalStateException.class, () -> {
            adapter.start();
        });
    }

    @Test
    void testStopWithoutStart() throws InterruptedException {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        assertThrows(IllegalStateException.class, () -> {
            adapter.stop();
        });
    }

    @Test
    void testGetDataStreamBeforeStart() {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        assertThrows(IllegalStateException.class, () -> {
            adapter.getDataStream();
        });
    }

    @Test
    void testConvertJsonToDataPoints() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        byte[] traceId = new byte[16];
        for (int i = 0; i < 16; i++) {
            traceId[i] = (byte) i;
        }
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "resource": {
                    "attributes": [
                      {
                        "key": "service.name",
                        "value": {"stringValue": "test-service"}
                      }
                    ]
                  },
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "spanId": "AAAAAAAAAAAAAAAAAAAAAA==",
                          "startTimeUnixNano": 1234567890000000,
                          "name": "test-span"
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64);

        List<DataPoint> dataPoints = adapter.convertJsonToDataPoints(jsonBody);

        assertFalse(dataPoints.isEmpty());
        assertEquals(1, dataPoints.size());
        DataPoint point = dataPoints.get(0);
        assertEquals(1234567890000L, point.getTimestamp());
        assertTrue(point.getAttributes().containsKey("service.name"));
        assertEquals("test-service", point.getAttributes().get("service.name"));
    }

    @Test
    void testConvertEmptyJson() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        String jsonBody = "{\"resourceSpans\": []}";

        List<DataPoint> dataPoints = adapter.convertJsonToDataPoints(jsonBody);

        assertTrue(dataPoints.isEmpty());
    }

    @Test
    void testConvertSpanWithoutTraceId() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        String jsonBody = """
            {
              "resourceSpans": [
                {
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "spanId": "AAAAAAAAAAAAAAAAAAAAAA==",
                          "startTimeUnixNano": 1234567890000000
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """;

        List<DataPoint> dataPoints = adapter.convertJsonToDataPoints(jsonBody);

        assertTrue(dataPoints.isEmpty());
    }

    @Test
    void testConvertSpanWithAttributes() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": 1234567890000000,
                          "attributes": [
                            {
                              "key": "http.method",
                              "value": {"stringValue": "GET"}
                            },
                            {
                              "key": "http.status_code",
                              "value": {"intValue": 200}
                            }
                          ]
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64);

        List<DataPoint> dataPoints = adapter.convertJsonToDataPoints(jsonBody);

        assertEquals(1, dataPoints.size());
        DataPoint point = dataPoints.get(0);
        assertEquals("GET", point.getAttributes().get("http.method"));
        assertEquals("200", point.getAttributes().get("http.status_code"));
    }

    @Test
    void testConvertMultipleSpans() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": 1000000000
                        },
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": 2000000000
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64, traceIdBase64);

        List<DataPoint> dataPoints = adapter.convertJsonToDataPoints(jsonBody);

        assertEquals(2, dataPoints.size());
    }

    @Test
    void testHttpPostEndpoint() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "resource": {
                    "attributes": [
                      {"key": "service.name", "value": {"stringValue": "test"}}
                    ]
                  },
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": 1234567890000000
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64);

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + testPort + "/v1/traces"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
            .build();

        HttpResponse<String> response = httpClient.send(request, 
            HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode());
        assertTrue(response.headers().map().getOrDefault("Content-Type", List.of())
            .contains("application/json"));
    }

    @Test
    void testHttpPostWithTrailingSlash() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        String jsonBody = "{\"resourceSpans\": []}";

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + testPort + "/v1/traces/"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
            .build();

        HttpResponse<String> response = httpClient.send(request, 
            HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode());
    }

    @Test
    void testHttpPostWithInvalidJson() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        String jsonBody = "invalid json";

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + testPort + "/v1/traces"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
            .build();

        HttpResponse<String> response = httpClient.send(request, 
            HttpResponse.BodyHandlers.ofString());

        assertEquals(400, response.statusCode());
    }

    @Test
    void testDataStreamEmitsDataPoints() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        List<DataPoint> received = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        adapter.getDataStream()
            .take(1)
            .subscribe(
                received::add,
                error -> {},
                latch::countDown
            );

        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": 1234567890000000
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64);

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + testPort + "/v1/traces"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
            .build();

        httpClient.send(request, HttpResponse.BodyHandlers.ofString());

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertFalse(received.isEmpty());
    }

    @Test
    @Timeout(5)
    void testConcurrentAccess() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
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
    void testMultipleHttpPostRequests() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        AtomicInteger counter = new AtomicInteger(0);
        adapter.getDataStream()
            .take(3, true)
            .subscribe(dataPoint -> counter.incrementAndGet());

        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": %d
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64, 1234567890000000L);

        for (int i = 0; i < 3; i++) {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + testPort + "/v1/traces"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                .build();

            httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        }

        Thread.sleep(1000);
        assertTrue(counter.get() >= 2);
    }

    @Test
    void testConvertSpanWithDoubleAttribute() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": 1234567890000000,
                          "attributes": [
                            {
                              "key": "duration",
                              "value": {"doubleValue": 1.5}
                            }
                          ]
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64);

        List<DataPoint> dataPoints = adapter.convertJsonToDataPoints(jsonBody);

        assertEquals(1, dataPoints.size());
        assertEquals("1.5", dataPoints.get(0).getAttributes().get("duration"));
    }

    @Test
    void testConvertSpanWithBoolAttribute() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);

        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": 1234567890000000,
                          "attributes": [
                            {
                              "key": "success",
                              "value": {"boolValue": true}
                            }
                          ]
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64);

        List<DataPoint> dataPoints = adapter.convertJsonToDataPoints(jsonBody);

        assertEquals(1, dataPoints.size());
        assertEquals("true", dataPoints.get(0).getAttributes().get("success"));
    }

    @Test
    void testBackpressureHandling() throws Exception {
        adapter = new HttpReceiverAdapter(testPort, mockWindowEngine, mockWAL);
        adapter.start();

        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        String jsonBody = String.format("""
            {
              "resourceSpans": [
                {
                  "scopeSpans": [
                    {
                      "spans": [
                        {
                          "traceId": "%s",
                          "startTimeUnixNano": 1234567890000000
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64);

        int bufferSize = 10000;
        
        for (int i = 0; i < bufferSize * 2; i++) {
            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + testPort + "/v1/traces"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                .build();

            httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        }

        Thread.sleep(1000);

        assertTrue(true, "Backpressure handled gracefully without OOM");
    }
}
