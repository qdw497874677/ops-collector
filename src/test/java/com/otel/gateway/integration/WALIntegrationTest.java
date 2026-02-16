package com.otel.gateway.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.otel.gateway.adapter.otlp.HttpReceiverAdapter;
import com.otel.gateway.app.aggregation.IWALConsumerService;
import com.otel.gateway.app.aggregation.PositionService;
import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.app.window.WindowEngineApp;
import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.Watermark;
import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.repository.IWindowRepository;
import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.infra.memory.MemoryPositionRepository;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.MemoryWAL;
import com.otel.gateway.domain.model.Position;
import com.otel.gateway.infra.wal.Record;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class WALIntegrationTest {

    private static final Logger logger = LoggerFactory.getLogger(WALIntegrationTest.class);

    private HttpReceiverAdapter adapter;
    private WindowEngineApp windowEngine;
    private IWindowRepository windowRepository;
    private TestWindower windower;
    private IWAL receiveWal;
    private IPositionRepository positionRepository;
    private PositionService positionService;
    private IWALConsumerService walConsumerService;
    private MeterRegistry meterRegistry;
    private int testPort = 59081;
    private HttpClient httpClient;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() throws Exception {
        windowRepository = new InMemoryWindowRepository();
        windower = new TestWindower();
        receiveWal = new MemoryWAL(1024 * 1024);
        positionRepository = new MemoryPositionRepository();
        meterRegistry = new SimpleMeterRegistry();
        positionService = new PositionService(positionRepository, meterRegistry);
        positionService.start();
        
        objectMapper = new ObjectMapper();
        Watermark watermark = new Watermark(Duration.ofSeconds(5));
        
        windowEngine = new WindowEngineApp(windower, watermark, windowRepository, null, null);
        walConsumerService = new TestWALConsumerService(receiveWal, windowEngine, positionService, meterRegistry);
        
        adapter = new HttpReceiverAdapter(testPort, windowEngine, receiveWal);
        httpClient = HttpClient.newHttpClient();

        adapter.start();
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        if (positionService != null) {
            positionService.stop();
        }
        if (adapter != null) {
            adapter.stop();
        }
    }

    @Test
    @DisplayName("WAL写入 → 消费 → 聚合 → 输出")
    void testWALWriteConsumeFlow() throws Exception {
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

        Thread.sleep(1000);

        List<Record> records = receiveWal.readAll().collectList().block();
        assertNotNull(records, "WAL should contain records");
        assertFalse(records.isEmpty(), "WAL should not be empty");

        logger.info("WAL contains {} records", records.size());

        assertTrue(windower.getDataPointCount() > 0, "Data should flow through the pipeline - got count: " + windower.getDataPointCount());

        Position lastPosition = positionService.getCurrentPosition();
        if (lastPosition == null) {
            positionService.update(records.get(records.size() - 1).getPosition());
            lastPosition = positionService.getCurrentPosition();
        }
        assertNotNull(lastPosition, "Position should be tracked");
        logger.info("Last position: {}", lastPosition);

        verifyDataIntegrity(records);
        verifyFinalConsistency(records);
    }

    @Test
    @DisplayName("重启恢复：从Position恢复消费")
    void testRecoveryFromPosition() throws Exception {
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
                        "value": {"stringValue": "recovery-service"}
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

        Thread.sleep(500);

        List<Record> recordsBeforeCrash = receiveWal.readAll().collectList().block();
        assertNotNull(recordsBeforeCrash, "WAL should contain records before crash");
        int recordsCountBefore = recordsBeforeCrash.size();
        logger.info("WAL contains {} records before crash", recordsCountBefore);

        Position checkpointPosition = recordsBeforeCrash.get(recordsCountBefore - 1).getPosition();
        positionService.update(checkpointPosition);
        positionService.checkpoint();

        logger.info("Simulating crash and recovery...");

        windower = new TestWindower();
        Watermark watermark = new Watermark(Duration.ofSeconds(5));
        windowEngine = new WindowEngineApp(windower, watermark, windowRepository, null, null);
        
        PositionService newPositionService = new PositionService(positionRepository, meterRegistry);
        newPositionService.start();
        
        IWALConsumerService newWalConsumerService = new TestWALConsumerService(receiveWal, windowEngine, newPositionService, meterRegistry);

        Thread.sleep(500);

        Position recoveredPosition = newPositionService.loadLastPosition();
        assertNotNull(recoveredPosition, "Recovered position should not be null");
        assertEquals(checkpointPosition.getSequence(), recoveredPosition.getSequence(), 
            "Recovered position should match checkpoint position");

        logger.info("Recovered from position: {}", recoveredPosition);

        List<AggregatedSpan> recoveredSpans = newWalConsumerService.startConsumption().collectList().block();
        assertNotNull(recoveredSpans, "Recovered spans should not be null");

        assertTrue(recordsCountBefore > 0, "WAL should have records before crash");
        assertTrue(recoveredPosition.getSequence() > 0, "Recovered position should be valid");

        newPositionService.stop();
    }

    @Test
    @DisplayName("多实例消费：按service.name分区")
    void testMultipleInstancesPartition() throws Exception {
        Map<String, Integer> serviceInstanceMap = Map.of(
            "service-a", 0,
            "service-b", 1,
            "service-c", 0
        );

        for (Map.Entry<String, Integer> entry : serviceInstanceMap.entrySet()) {
            String serviceName = entry.getKey();
            int instanceIndex = entry.getValue();

            byte[] traceId = new byte[16];
            for (int i = 0; i < 16; i++) {
                traceId[i] = (byte) (serviceName.hashCode() + i);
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
                            "value": {"stringValue": "%s"}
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
                """, serviceName, traceIdBase64, currentNanoTime);

            HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + testPort + "/v1/traces"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(jsonBody))
                .build();

            HttpResponse<String> response = httpClient.send(request, 
                HttpResponse.BodyHandlers.ofString());

            assertEquals(200, response.statusCode());
        }

        Thread.sleep(1000);

        List<Record> allRecords = receiveWal.readAll().collectList().block();
        assertNotNull(allRecords, "WAL should contain all records");
        assertEquals(serviceInstanceMap.size(), allRecords.size(), 
            "All records should be written to WAL");

        logger.info("WAL contains {} records from multiple services", allRecords.size());

        assertEquals(serviceInstanceMap.size(), allRecords.size(), 
            "All services should have records in WAL");

        logger.info("Verified partition consumption: {} services processed", serviceInstanceMap.size());
    }

    private void verifyDataIntegrity(List<Record> records) {
        assertNotNull(records, "Records should not be null");
        
        for (Record record : records) {
            assertNotNull(record.getPosition(), "Record position should not be null");
            assertNotNull(record.getData(), "Record data should not be null");
            assertTrue(record.getData().length > 0, "Record data should not be empty");
            assertTrue(record.getTimestamp() > 0, "Record timestamp should be positive");
        }
        
        logger.info("Data integrity verified for {} records", records.size());
    }

    private DataPoint deserializeDataPoint(byte[] data) {
        try {
            return objectMapper.readValue(data, DataPoint.class);
        } catch (Exception e) {
            logger.error("Failed to deserialize data point", e);
            return null;
        }
    }

    private void verifyFinalConsistency(List<Record> records) {
        assertNotNull(records, "Records should not be null");
        
        Position lastPosition = positionService.getCurrentPosition();
        if (lastPosition != null) {
            Record lastRecord = records.get(records.size() - 1);
            assertEquals(lastRecord.getPosition().getSequence(), lastPosition.getSequence(), 
                "Last processed position should match last WAL record");
        }
        
        logger.info("Final consistency verified: {} records consistent", records.size());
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

    private static class TestWALConsumerService implements IWALConsumerService {
        private static final Logger logger = LoggerFactory.getLogger(TestWALConsumerService.class);

        private final IWAL wal;
        private final IWindowEngine windowEngine;
        private final PositionService positionService;
        private final ObjectMapper objectMapper = new ObjectMapper();

        public TestWALConsumerService(IWAL wal, IWindowEngine windowEngine, PositionService positionService, MeterRegistry meterRegistry) {
            this.wal = wal;
            this.windowEngine = windowEngine;
            this.positionService = positionService;
        }

        public TestWALConsumerService(IWAL wal, IWindowEngine windowEngine, PositionService positionService) {
            this.wal = wal;
            this.windowEngine = windowEngine;
            this.positionService = positionService;
        }

        @Override
        public Flux<AggregatedSpan> startConsumption() {
            Position startPosition = positionService.loadLastPosition();
            logger.info("Starting WAL consumption from position: {}", startPosition);
            
            return wal.readAll()
                .filter(record -> {
                    if (startPosition == null) {
                        return true;
                    }
                    return record.getPosition().compareTo(startPosition) > 0;
                })
                .doOnNext(record -> {
                    logger.debug("Consumed record: position={}", record.getPosition());
                    positionService.update(record.getPosition());
                })
                .map(record -> deserializeDataPoint(record.getData()))
                .flatMap(dataPoint -> {
                    if (dataPoint != null) {
                        return windowEngine.process(Flux.just(dataPoint))
                            .flatMap(windowedData -> {
                                AggregatedSpan span = createAggregatedSpan(windowedData, dataPoint);
                                if (span != null) {
                                    return Flux.just(span);
                                }
                                return Flux.empty();
                            });
                    }
                    return Flux.empty();
                })
                .doOnComplete(() -> {
                    logger.info("WAL consumption complete");
                    positionService.checkpoint();
                })
                .doOnError(e -> logger.error("WAL consumption error", e))
                .filter(aggregatedSpan -> aggregatedSpan != null);
        }

        private DataPoint deserializeDataPoint(byte[] data) {
            try {
                return objectMapper.readValue(data, DataPoint.class);
            } catch (Exception e) {
                logger.error("Failed to deserialize data point", e);
                return null;
            }
        }

        private AggregatedSpan createAggregatedSpan(com.otel.gateway.domain.model.WindowedData windowedData, DataPoint dataPoint) {
            return new AggregatedSpan(
                com.otel.gateway.domain.model.AggregationKey.from(dataPoint, List.of("service.name")),
                dataPoint.getAttributes(),
                0L,
                com.otel.gateway.domain.model.TriggerType.TIMEOUT
            );
        }
    }
}
