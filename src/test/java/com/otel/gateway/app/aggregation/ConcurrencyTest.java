package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class ConcurrencyTest {

    @Test
    @DisplayName("should handle concurrent assign calls")
    void shouldHandleConcurrentAssign() throws InterruptedException {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofMillis(100),
            null,
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        SpanAggregationEngine engine = new SpanAggregationEngine(config);

        int threadCount = 10;
        int spansPerThread = 100;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    for (int i = 0; i < spansPerThread; i++) {
                        DataPoint dp = createDataPoint(
                            "trace-concurrent",
                            "api-gateway",
                            String.valueOf(1)
                        );
                        engine.assign(dp);
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        Thread.sleep(150);

        Set<AggregatedSpan> result = engine.checkTimeouts();

        assertTrue(result.size() >= 1, "Should have at least one aggregated span");
    }

    @Test
    @DisplayName("should handle concurrent updates to same key")
    void shouldHandleConcurrentSameKey() throws InterruptedException {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofMillis(100),
            null,
            Map.of("counter", AggregationConfig.MergeStrategy.SUM)
        );

        SpanAggregationEngine engine = new SpanAggregationEngine(config);

        int threadCount = 20;
        int updatesPerThread = 50;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);

        for (int t = 0; t < threadCount; t++) {
            executor.submit(() -> {
                try {
                    for (int i = 0; i < updatesPerThread; i++) {
                        DataPoint dp = createDataPoint(
                            "trace-same-key",
                            "same-service",
                            String.valueOf(1)
                        );
                        engine.assign(dp);
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        Thread.sleep(150);

        Set<AggregatedSpan> result = engine.checkTimeouts();

        assertEquals(1, result.size(), "Should have exactly one aggregated span");
        AggregatedSpan span = result.iterator().next();
        assertTrue(span.getMergedAttributes().containsKey("counter"));
    }

    @Test
    @DisplayName("should handle concurrent different keys")
    void shouldHandleConcurrentDifferentKeys() throws InterruptedException {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofMillis(100),
            null,
            Map.of()
        );

        SpanAggregationEngine engine = new SpanAggregationEngine(config);

        int keyCount = 5;
        int threadsPerKey = 4;
        int updatesPerThread = 25;
        ExecutorService executor = Executors.newFixedThreadPool(keyCount * threadsPerKey);
        CountDownLatch latch = new CountDownLatch(keyCount * threadsPerKey);

        for (int k = 0; k < keyCount; k++) {
            final String key = "key-" + k;
            for (int t = 0; t < threadsPerKey; t++) {
                executor.submit(() -> {
                    try {
                        for (int i = 0; i < updatesPerThread; i++) {
                            DataPoint dp = createDataPoint(
                                "trace-concurrent",
                                key,
                                String.valueOf(1)
                            );
                            engine.assign(dp);
                        }
                    } finally {
                        latch.countDown();
                    }
                });
            }
        }

        latch.await(15, TimeUnit.SECONDS);
        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        Thread.sleep(150);

        Set<AggregatedSpan> result = engine.checkTimeouts();

        assertTrue(result.size() >= keyCount, "Should have at least " + keyCount + " aggregated spans");
    }

    private DataPoint createDataPoint(String traceId, String serviceName, String value) {
        return DataPoint.builder()
            .attributes(Map.of(
                "traceId", traceId,
                "service.name", serviceName,
                "counter", value
            ))
            .timestamp(System.currentTimeMillis())
            .build();
    }
}
