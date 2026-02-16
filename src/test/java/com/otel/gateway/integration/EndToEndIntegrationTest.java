package com.otel.gateway.integration;

import com.otel.gateway.adapter.otlp.HttpReceiverAdapter;
import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.app.window.Watermark;
import com.otel.gateway.app.window.WindowEngineApp;
import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.repository.IWindowRepository;
import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.MemoryWAL;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class EndToEndIntegrationTest {

    private HttpReceiverAdapter adapter;
    private WindowEngineApp windowEngine;
    private IWindowRepository windowRepository;
    private TestWindower windower;
    private IWAL receiveWal;
    private int testPort = 59080;
    private HttpClient httpClient;

    @BeforeEach
    void setUp() throws Exception {
        windowRepository = new InMemoryWindowRepository();
        windower = new TestWindower();
        Watermark watermark = new Watermark(Duration.ofSeconds(5));
        receiveWal = new MemoryWAL(1024 * 1024);

        windowEngine = new WindowEngineApp(windower, watermark, windowRepository, null, null);
        adapter = new HttpReceiverAdapter(testPort, windowEngine, receiveWal);
        httpClient = HttpClient.newHttpClient();

        adapter.start();
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        if (adapter != null) {
            adapter.stop();
        }
    }

    @Test
    void testEndToEndFlow() throws Exception {
        byte[] traceId = new byte[16];
        for (int i = 0; i < 16; i++) {
            traceId[i] = (byte) i;
        }
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        long currentNanoTime = System.currentTimeMillis() * 1_000_000;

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
                          "startTimeUnixNano": %d,
                          "name": "test-span"
                        }
                      ]
                    }
                  ]
                }
              ]
            }
            """, traceIdBase64, currentNanoTime);

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + testPort + "/v1/traces"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
            .build();

        HttpResponse<String> response = httpClient.send(request, 
            HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode());

        Thread.sleep(2000);

        assertTrue(windower.getDataPointCount() > 0, "Data should flow through the pipeline - got count: " + windower.getDataPointCount());
    }

    @Test
    void testMultipleTracesFlow() throws Exception {
        byte[] traceId = new byte[16];
        String traceIdBase64 = Base64.getEncoder().encodeToString(traceId);

        long currentNanoTime = System.currentTimeMillis() * 1_000_000;

        for (int i = 0; i < 3; i++) {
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
                """, traceIdBase64, currentNanoTime + (i * 1_000_000));

            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + testPort + "/v1/traces"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                .build();

            HttpResponse<String> response = httpClient.send(request, 
                HttpResponse.BodyHandlers.ofString());

            assertEquals(200, response.statusCode());
        }

        Thread.sleep(2000);

        assertTrue(windower.getDataPointCount() >= 3, "All data points should flow through - got: " + windower.getDataPointCount());
    }

    @Test
    void testInvalidJsonReturnsError() throws Exception {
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

    private static class TestWindower implements IWindower<Window> {
        private final AtomicInteger dataPointCount = new AtomicInteger(0);
        private final ConcurrentHashMap<String, Window> windows = new ConcurrentHashMap<>();

        @Override
        public Set<Window> assign(DataPoint data) {
            dataPointCount.incrementAndGet();
            String windowId = "test-window-" + data.getAttributes().getOrDefault("service.name", "default");
            WindowKey key = new WindowKey(windowId);
            long startTime = System.currentTimeMillis();
            Window window = windows.computeIfAbsent(windowId, 
                k -> new Window(key, startTime, null));
            return Set.of(window);
        }

        @Override
        public boolean shouldTrigger(Window window, long currentWatermark) {
            return false;
        }

        @Override
        public Window merge(Window w1, Window w2) {
            return w1;
        }

        public int getDataPointCount() {
            return dataPointCount.get();
        }
    }

    private static class InMemoryWindowRepository implements IWindowRepository {
        private final ConcurrentHashMap<WindowKey, WindowState> store = new ConcurrentHashMap<>();

        @Override
        public void save(WindowKey key, WindowState state) {
            store.put(key, state);
        }

        @Override
        public WindowState load(WindowKey key) {
            return store.get(key);
        }

        @Override
        public void delete(WindowKey key) {
            store.remove(key);
        }
    }
}
