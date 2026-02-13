package com.otel.gateway.app.processor;

import com.otel.gateway.config.GatewayProperties;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class BatchProcessorAppTest {

    @Test
    @DisplayName("Constructor should accept valid parameters")
    void testConstructorWithValidParameters() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofMillis(100), 10);
        
        assertNotNull(processor);
    }

    @Test
    @DisplayName("Constructor should throw IllegalArgumentException for null maxWait")
    void testConstructorWithNullMaxWait() {
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(null, 10);
        });
    }

    @Test
    @DisplayName("Constructor should throw IllegalArgumentException for zero maxWait")
    void testConstructorWithZeroMaxWait() {
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(Duration.ZERO, 10);
        });
    }

    @Test
    @DisplayName("Constructor should throw IllegalArgumentException for negative maxWait")
    void testConstructorWithNegativeMaxWait() {
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(Duration.ofMillis(-100), 10);
        });
    }

    @Test
    @DisplayName("Constructor should throw IllegalArgumentException for zero maxBatchSize")
    void testConstructorWithZeroMaxBatchSize() {
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(Duration.ofMillis(100), 0);
        });
    }

    @Test
    @DisplayName("Constructor should throw IllegalArgumentException for negative maxBatchSize")
    void testConstructorWithNegativeMaxBatchSize() {
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(Duration.ofMillis(100), -1);
        });
    }

    @Test
    @DisplayName("Constructor with ProcessorConfig should use default values when config is empty")
    void testConstructorWithProcessorConfigDefaults() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("batch");
        config.setName("batch");
        config.setConfig(new HashMap<>());
        
        BatchProcessorApp processor = new BatchProcessorApp(config);
        
        assertNotNull(processor);
        assertEquals("batch", processor.getConfig().getType());
        assertEquals("batch", processor.getConfig().getName());
    }

    @Test
    @DisplayName("Constructor with ProcessorConfig should use provided max_wait and max_batch_size")
    void testConstructorWithProcessorConfigCustomValues() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("batch");
        config.setName("batch");
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("max_wait", 10);
        configMap.put("max_batch_size", 500);
        config.setConfig(configMap);
        
        BatchProcessorApp processor = new BatchProcessorApp(config);
        
        assertNotNull(processor);
        assertEquals(500, processor.getConfig().getConfig().get("max_batch_size"));
        assertEquals(10L, processor.getConfig().getConfig().get("max_wait"));
    }

    @Test
    @DisplayName("Constructor with ProcessorConfig should throw IllegalArgumentException for null config")
    void testConstructorWithNullProcessorConfig() {
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(null);
        });
    }

    @Test
    @DisplayName("Constructor with ProcessorConfig should throw IllegalArgumentException for zero max_batch_size")
    void testConstructorWithProcessorConfigZeroBatchSize() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("batch");
        config.setName("batch");
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("max_wait", 5);
        configMap.put("max_batch_size", 0);
        config.setConfig(configMap);
        
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(config);
        });
    }

    @Test
    @DisplayName("Constructor with ProcessorConfig should throw IllegalArgumentException for negative max_batch_size")
    void testConstructorWithProcessorConfigNegativeBatchSize() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("batch");
        config.setName("batch");
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("max_wait", 5);
        configMap.put("max_batch_size", -1);
        config.setConfig(configMap);
        
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(config);
        });
    }

    @Test
    @DisplayName("Constructor with ProcessorConfig should throw IllegalArgumentException for zero max_wait")
    void testConstructorWithProcessorConfigZeroMaxWait() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("batch");
        config.setName("batch");
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("max_wait", 0);
        configMap.put("max_batch_size", 100);
        config.setConfig(configMap);
        
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(config);
        });
    }

    @Test
    @DisplayName("Constructor with ProcessorConfig should throw IllegalArgumentException for negative max_wait")
    void testConstructorWithProcessorConfigNegativeMaxWait() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("batch");
        config.setName("batch");
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("max_wait", -1);
        configMap.put("max_batch_size", 100);
        config.setConfig(configMap);
        
        assertThrows(IllegalArgumentException.class, () -> {
            new BatchProcessorApp(config);
        });
    }

    @Test
    @DisplayName("Process with ProcessorConfig should work correctly")
    void testProcessWithProcessorConfig() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("batch");
        config.setName("batch");
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("max_wait", 1);
        configMap.put("max_batch_size", 3);
        config.setConfig(configMap);
        
        BatchProcessorApp processor = new BatchProcessorApp(config);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3),
            createDataPoint(4)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(4)
            .verifyComplete();
    }

    @Test
    @DisplayName("Process should throw IllegalArgumentException for null input")
    void testProcessWithNullInput() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofMillis(100), 10);
        
        assertThrows(IllegalArgumentException.class, () -> {
            processor.process(null);
        });
    }

    @Test
    @DisplayName("Should batch items when batch size is reached")
    void testBatchingBehavior() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofSeconds(1), 3);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3),
            createDataPoint(4)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(4)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should emit items in the same order")
    void testOrderingPreserved() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofSeconds(1), 3);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3),
            createDataPoint(4),
            createDataPoint(5)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(1, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(2, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(3, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(4, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(5, dp.getTimestamp()))
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle empty flux")
    void testEmptyFlux() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofMillis(100), 10);
        
        Flux<DataPoint> result = processor.process(Flux.empty());
        
        StepVerifier.create(result)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle single item")
    void testSingleItem() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofMillis(100), 10);
        
        DataPoint dataPoint = createDataPoint(1);
        Flux<DataPoint> result = processor.process(Flux.just(dataPoint));
        
        StepVerifier.create(result)
            .expectNext(dataPoint)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle items less than batch size without timeout")
    void testItemsLessThanBatchSize() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofSeconds(10), 10);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(3)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should emit batch on timeout even if not full")
    void testTimeoutScenario() throws InterruptedException {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofMillis(200), 10);
        
        List<Long> timestamps = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);
        
        Flux<DataPoint> source = Flux.interval(Duration.ofMillis(50))
            .take(3)
            .map(i -> createDataPoint(i.longValue()));
        
        Flux<DataPoint> result = processor.process(source);
        
        result.subscribe(
            dp -> timestamps.add(dp.getTimestamp()),
            error -> latch.countDown(),
            latch::countDown
        );
        
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Timeout waiting for completion");
        assertEquals(3, timestamps.size());
    }

    @Test
    @DisplayName("Should handle multiple batches")
    void testMultipleBatches() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofSeconds(1), 2);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3),
            createDataPoint(4),
            createDataPoint(5)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(5)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle error in input flux")
    void testErrorInInputFlux() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofSeconds(1), 2);
        
        Flux<DataPoint> source = Flux.concat(
            Flux.just(createDataPoint(1), createDataPoint(2)),
            Mono.error(new RuntimeException("Test error"))
        );
        
        Flux<DataPoint> result = processor.process(source);
        
        StepVerifier.create(result)
            .expectNextCount(2)
            .verifyError(RuntimeException.class);
    }

    @Test
    @DisplayName("Should handle backpressure")
    void testBackpressure() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofSeconds(1), 10);
        
        Flux<DataPoint> source = Flux.range(1, 100)
            .map(i -> createDataPoint((long) i));
        
        Flux<DataPoint> result = processor.process(source);
        
        StepVerifier.create(result, 10)
            .expectNextCount(10)
            .thenCancel()
            .verify();
    }

    @Test
    @DisplayName("Should handle rapid succession of items")
    void testRapidSuccession() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofMillis(100), 5);
        
        List<DataPoint> dataPoints = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            dataPoints.add(createDataPoint(i));
        }
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(20)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle items arriving after timeout")
    void testItemsAfterTimeout() throws InterruptedException {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofMillis(300), 5);
        
        List<Long> timestamps = new ArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);
        
        Flux<DataPoint> source = Flux.concat(
            Flux.just(createDataPoint(1), createDataPoint(2)),
            Flux.just(createDataPoint(3)).delayElements(Duration.ofMillis(500))
        );
        
        Flux<DataPoint> result = processor.process(source);
        
        result.subscribe(
            dp -> timestamps.add(dp.getTimestamp()),
            error -> latch.countDown(),
            latch::countDown
        );
        
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Timeout waiting for completion");
        assertEquals(3, timestamps.size());
    }

    @Test
    @DisplayName("Should handle very short timeout")
    void testVeryShortTimeout() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofMillis(10), 100);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(3)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should maintain data integrity through batching")
    void testDataIntegrity() {
        BatchProcessorApp processor = new BatchProcessorApp(Duration.ofSeconds(1), 5);
        
        List<DataPoint> dataPoints = List.of(
            createDataPointWithAttributes(1, "key1", "value1"),
            createDataPointWithAttributes(2, "key2", "value2"),
            createDataPointWithAttributes(3, "key3", "value3")
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> {
                assertEquals(1, dp.getTimestamp());
                assertEquals("value1", dp.getAttributes().get("key1"));
            })
            .assertNext(dp -> {
                assertEquals(2, dp.getTimestamp());
                assertEquals("value2", dp.getAttributes().get("key2"));
            })
            .assertNext(dp -> {
                assertEquals(3, dp.getTimestamp());
                assertEquals("value3", dp.getAttributes().get("key3"));
            })
            .verifyComplete();
    }

    private DataPoint createDataPoint(long timestamp) {
        return DataPoint.builder()
            .timestamp(timestamp)
            .traceData(new byte[0])
            .build();
    }

    private DataPoint createDataPointWithAttributes(long timestamp, String key, String value) {
        return DataPoint.builder()
            .timestamp(timestamp)
            .addAttribute(key, value)
            .traceData(new byte[0])
            .build();
    }
}
