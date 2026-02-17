package com.otel.gateway.app.processor;

import com.otel.gateway.config.GatewayProperties;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.*;

class FilterProcessorAppTest {

    @Test
    @DisplayName("Constructor should accept valid predicate")
    void testConstructorWithValidPredicate() {
        Predicate<DataPoint> predicate = dp -> dp.getTimestamp() > 0;
        FilterProcessorApp processor = new FilterProcessorApp(predicate);
        
        assertNotNull(processor);
    }

    @Test
    @DisplayName("Constructor should throw NullPointerException for null predicate")
    void constructorShouldThrowNullPointerExceptionForNullPredicate() {
        assertThrows(NullPointerException.class, () -> {
            new FilterProcessorApp((Predicate<DataPoint>) null);
        });
    }

    @Test
    @DisplayName("Process should throw IllegalArgumentException for null input")
    void testProcessWithNullInput() {
        Predicate<DataPoint> predicate = dp -> true;
        FilterProcessorApp processor = new FilterProcessorApp(predicate);
        
        assertThrows(IllegalArgumentException.class, () -> {
            processor.process(null);
        });
    }

    @Test
    @DisplayName("Should filter data points based on timestamp predicate")
    void testFilterByTimestamp() {
        Predicate<DataPoint> greaterThanZero = dp -> dp.getTimestamp() > 0;
        FilterProcessorApp processor = new FilterProcessorApp(greaterThanZero);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(-1),
            createDataPoint(0),
            createDataPoint(1),
            createDataPoint(2)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(1, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(2, dp.getTimestamp()))
            .verifyComplete();
    }

    @Test
    @DisplayName("Should filter data points based on attribute predicate")
    void testFilterByAttribute() {
        Predicate<DataPoint> hasServiceName = dp -> dp.getAttributes().containsKey("service.name");
        FilterProcessorApp processor = new FilterProcessorApp(hasServiceName);
        
        List<DataPoint> dataPoints = List.of(
            createDataPointWithAttribute("service.name", "service-a"),
            createDataPointWithAttribute("other.key", "value"),
            createDataPointWithAttribute("service.name", "service-b")
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals("service-a", dp.getAttributes().get("service.name")))
            .assertNext(dp -> assertEquals("service-b", dp.getAttributes().get("service.name")))
            .verifyComplete();
    }

    @Test
    @DisplayName("Should pass all data points when predicate always returns true")
    void testPredicateAlwaysTrue() {
        Predicate<DataPoint> alwaysTrue = dp -> true;
        FilterProcessorApp processor = new FilterProcessorApp(alwaysTrue);
        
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
    @DisplayName("Should filter out all data points when predicate always returns false")
    void testPredicateAlwaysFalse() {
        Predicate<DataPoint> alwaysFalse = dp -> false;
        FilterProcessorApp processor = new FilterProcessorApp(alwaysFalse);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle empty flux")
    void testEmptyFlux() {
        Predicate<DataPoint> predicate = dp -> true;
        FilterProcessorApp processor = new FilterProcessorApp(predicate);
        
        Flux<DataPoint> result = processor.process(Flux.empty());
        
        StepVerifier.create(result)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle single item that passes filter")
    void testSingleItemPasses() {
        Predicate<DataPoint> greaterThanZero = dp -> dp.getTimestamp() > 0;
        FilterProcessorApp processor = new FilterProcessorApp(greaterThanZero);
        
        DataPoint dataPoint = createDataPoint(1);
        Flux<DataPoint> result = processor.process(Flux.just(dataPoint));
        
        StepVerifier.create(result)
            .expectNext(dataPoint)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle single item that fails filter")
    void testSingleItemFails() {
        Predicate<DataPoint> greaterThanZero = dp -> dp.getTimestamp() > 0;
        FilterProcessorApp processor = new FilterProcessorApp(greaterThanZero);
        
        DataPoint dataPoint = createDataPoint(-1);
        Flux<DataPoint> result = processor.process(Flux.just(dataPoint));
        
        StepVerifier.create(result)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should maintain order of filtered items")
    void testOrderingPreserved() {
        Predicate<DataPoint> evenTimestamp = dp -> dp.getTimestamp() % 2 == 0;
        FilterProcessorApp processor = new FilterProcessorApp(evenTimestamp);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3),
            createDataPoint(4),
            createDataPoint(5),
            createDataPoint(6)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(2, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(4, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(6, dp.getTimestamp()))
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle complex predicate with multiple conditions")
    void testComplexPredicate() {
        Predicate<DataPoint> complex = dp -> 
            dp.getTimestamp() > 0 && 
            dp.getTimestamp() < 100 && 
            dp.getAttributes().containsKey("service.name");
        FilterProcessorApp processor = new FilterProcessorApp(complex);
        
        List<DataPoint> dataPoints = List.of(
            createDataPointWithAttributeAndTimestamp("service.name", "a", -1),
            createDataPointWithAttributeAndTimestamp("service.name", "b", 50),
            createDataPointWithAttributeAndTimestamp("other.key", "c", 10),
            createDataPointWithAttributeAndTimestamp("service.name", "d", 150),
            createDataPointWithAttributeAndTimestamp("service.name", "e", 75)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(50, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(75, dp.getTimestamp()))
            .verifyComplete();
    }

    @Test
    @DisplayName("Should propagate error from input flux")
    void testErrorInInputFlux() {
        Predicate<DataPoint> predicate = dp -> true;
        FilterProcessorApp processor = new FilterProcessorApp(predicate);
        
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
        Predicate<DataPoint> predicate = dp -> true;
        FilterProcessorApp processor = new FilterProcessorApp(predicate);
        
        Flux<DataPoint> source = Flux.range(1, 100)
            .map(i -> createDataPoint((long) i));
        
        Flux<DataPoint> result = processor.process(source);
        
        StepVerifier.create(result, 10)
            .expectNextCount(10)
            .thenCancel()
            .verify();
    }

    @Test
    @DisplayName("Should handle backpressure with filtering")
    void testBackpressureWithFiltering() {
        Predicate<DataPoint> evenNumbers = dp -> dp.getTimestamp() % 2 == 0;
        FilterProcessorApp processor = new FilterProcessorApp(evenNumbers);
        
        Flux<DataPoint> source = Flux.range(1, 100)
            .map(i -> createDataPoint((long) i));
        
        Flux<DataPoint> result = processor.process(source);
        
        StepVerifier.create(result, 5)
            .expectNextCount(5)
            .thenCancel()
            .verify();
    }

    @Test
    @DisplayName("Should maintain data integrity through filtering")
    void testDataIntegrity() {
        Predicate<DataPoint> predicate = dp -> dp.getTimestamp() > 0;
        FilterProcessorApp processor = new FilterProcessorApp(predicate);
        
        Map<String, String> attrs1 = new HashMap<>();
        attrs1.put("key1", "value1");
        attrs1.put("key2", "value2");
        
        Map<String, String> attrs2 = new HashMap<>();
        attrs2.put("key3", "value3");
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(-1),
            DataPoint.builder().timestamp(1).attributes(attrs1).traceData(new byte[]{1, 2, 3}).build(),
            DataPoint.builder().timestamp(2).attributes(attrs2).traceData(new byte[]{4, 5, 6}).build()
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> {
                assertEquals(1, dp.getTimestamp());
                assertEquals("value1", dp.getAttributes().get("key1"));
                assertEquals("value2", dp.getAttributes().get("key2"));
                assertArrayEquals(new byte[]{1, 2, 3}, dp.getTraceData());
            })
            .assertNext(dp -> {
                assertEquals(2, dp.getTimestamp());
                assertEquals("value3", dp.getAttributes().get("key3"));
                assertArrayEquals(new byte[]{4, 5, 6}, dp.getTraceData());
            })
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle predicate that throws exception")
    void testPredicateThrowsException() {
        Predicate<DataPoint> throwingPredicate = dp -> {
            if (dp.getTimestamp() == 2) {
                throw new RuntimeException("Predicate error");
            }
            return dp.getTimestamp() > 0;
        };
        FilterProcessorApp processor = new FilterProcessorApp(throwingPredicate);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3)
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(1, dp.getTimestamp()))
            .verifyError(RuntimeException.class);
    }

    @Test
    @DisplayName("Should filter based on trace data presence")
    void testFilterByTraceData() {
        Predicate<DataPoint> hasTraceData = dp -> dp.getTraceData() != null && dp.getTraceData().length > 0;
        FilterProcessorApp processor = new FilterProcessorApp(hasTraceData);
        
        List<DataPoint> dataPoints = List.of(
            DataPoint.builder().timestamp(1).traceData(new byte[]{1}).build(),
            DataPoint.builder().timestamp(2).traceData(new byte[]{}).build(),
            DataPoint.builder().timestamp(3).traceData(new byte[]{1, 2, 3}).build()
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(1, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(3, dp.getTimestamp()))
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle large data sets")
    void testLargeDataSet() {
        Predicate<DataPoint> predicate = dp -> dp.getTimestamp() % 10 == 0;
        FilterProcessorApp processor = new FilterProcessorApp(predicate);
        
        List<DataPoint> dataPoints = new java.util.ArrayList<>();
        for (int i = 1; i <= 1000; i++) {
            dataPoints.add(createDataPoint(i));
        }
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(100)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle null attributes in data point")
    void testNullAttributes() {
        Predicate<DataPoint> hasKey = dp -> dp.getAttributes() != null && dp.getAttributes().containsKey("key");
        FilterProcessorApp processor = new FilterProcessorApp(hasKey);
        
        List<DataPoint> dataPoints = List.of(
            createDataPointWithAttribute("key", "value"),
            DataPoint.builder().timestamp(2).build(),
            createDataPointWithAttribute("key", "value2")
        );
        
        Flux<DataPoint> result = processor.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(2)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should support chaining multiple processors")
    void testChainingProcessors() {
        Predicate<DataPoint> positive = dp -> dp.getTimestamp() > 0;
        FilterProcessorApp processor1 = new FilterProcessorApp(positive);
        
        Predicate<DataPoint> even = dp -> dp.getTimestamp() % 2 == 0;
        FilterProcessorApp processor2 = new FilterProcessorApp(even);
        
        List<DataPoint> dataPoints = List.of(
            createDataPoint(-2),
            createDataPoint(-1),
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3),
            createDataPoint(4)
        );
        
        Flux<DataPoint> result = processor2.process(processor1.process(Flux.fromIterable(dataPoints)));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(2, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(4, dp.getTimestamp()))
            .verifyComplete();
    }

    private DataPoint createDataPoint(long timestamp) {
        return DataPoint.builder()
            .timestamp(timestamp)
            .traceData(new byte[0])
            .build();
    }

    private DataPoint createDataPointWithAttribute(String key, String value) {
        Map<String, String> attrs = new HashMap<>();
        attrs.put(key, value);
        return DataPoint.builder()
            .timestamp(1)
            .attributes(attrs)
            .traceData(new byte[0])
            .build();
    }

    private DataPoint createDataPointWithAttributeAndTimestamp(String key, String value, long timestamp) {
        Map<String, String> attrs = new HashMap<>();
        attrs.put(key, value);
        return DataPoint.builder()
            .timestamp(timestamp)
            .attributes(attrs)
            .traceData(new byte[0])
            .build();
    }

    @Test
    @DisplayName("Constructor should accept valid ProcessorConfig")
    void testConstructorWithValidProcessorConfig() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("attribute-filter");
        config.setName("filter");
        config.setConfig(Map.of("expression", "true"));
        
        FilterProcessorApp processor = new FilterProcessorApp(config);
        
        assertNotNull(processor);
        assertEquals("filter", processor.getConfig().getName());
        assertEquals("attribute-filter", processor.getConfig().getType());
        assertEquals("true", processor.getConfig().getConfig().get("expression"));
    }

    @Test
    @DisplayName("Constructor should throw IllegalArgumentException for null ProcessorConfig")
    void testConstructorWithNullProcessorConfig() {
        assertThrows(IllegalArgumentException.class, () -> {
            new FilterProcessorApp((GatewayProperties.ProcessorConfig) null);
        });
    }

    @Test
    @DisplayName("Constructor should use default expression when not specified")
    void testConstructorWithDefaultExpression() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("attribute-filter");
        config.setName("filter");
        config.setConfig(null);
        
        FilterProcessorApp processor = new FilterProcessorApp(config);
        
        assertNotNull(processor);
        assertEquals("true", processor.getConfig().getConfig().get("expression"));
    }

    @Test
    @DisplayName("Constructor should use custom expression when specified")
    void testConstructorWithCustomExpression() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("attribute-filter");
        config.setName("filter");
        config.setConfig(Map.of("expression", "attributes['env'] == 'production'"));
        
        FilterProcessorApp processor = new FilterProcessorApp(config);
        
        assertNotNull(processor);
        assertEquals("attributes['env'] == 'production'", processor.getConfig().getConfig().get("expression"));
    }

    @Test
    @DisplayName("Process should pass all data points with default expression")
    void testProcessWithDefaultExpression() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("attribute-filter");
        config.setName("filter");
        
        FilterProcessorApp processor = new FilterProcessorApp(config);
        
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
    @DisplayName("Should filter data points based on expression evaluation")
    void testFilterExpressionEvaluation() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setType("filter");
        config.setConfig(Map.of("expression", "attributes['env'] == 'production'"));

        FilterProcessorApp filter = new FilterProcessorApp(config);

        Map<String, String> prodAttrs = new HashMap<>();
        prodAttrs.put("env", "production");
        DataPoint productionDp = DataPoint.builder()
            .attributes(prodAttrs)
            .timestamp(1000L)
            .build();

        Map<String, String> devAttrs = new HashMap<>();
        devAttrs.put("env", "dev");
        DataPoint devDp = DataPoint.builder()
            .attributes(devAttrs)
            .timestamp(2000L)
            .build();

        List<DataPoint> dataPoints = List.of(productionDp, devDp);
        Flux<DataPoint> result = filter.process(Flux.fromIterable(dataPoints));

        StepVerifier.create(result)
            .assertNext(dp -> {
                assertEquals("production", dp.getAttributes().get("env"));
                assertEquals(1000L, dp.getTimestamp());
            })
            .verifyComplete();
    }

    @Test
    @DisplayName("should support greater than operator")
    void testGreaterThanOperator() {
        Map<String, Object> config = Map.of("expression", "attributes['count'] > '5'");
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("count", "10");
        DataPoint dp = DataPoint.builder()
            .timestamp(1000L)
            .attributes(attrs)
            .build();

        boolean result = filter.getPredicate().test(dp);

        assertTrue(result);
    }

    @Test
    @DisplayName("should support less than operator")
    void testLessThanOperator() {
        Map<String, Object> config = Map.of("expression", "attributes['count'] < '5'");
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("count", "3");
        DataPoint dp = DataPoint.builder()
            .timestamp(2000L)
            .attributes(attrs)
            .build();

        assertTrue(filter.getPredicate().test(dp));
    }

    @Test
    @DisplayName("should support greater than or equal operator")
    void testGreaterThanOrEqualOperator() {
        Map<String, Object> config = Map.of("expression", "attributes['status'] >= '400'");
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("status", "400");
        DataPoint dp = DataPoint.builder()
            .timestamp(3000L)
            .attributes(attrs)
            .build();

        assertTrue(filter.getPredicate().test(dp));
    }

    @Test
    @DisplayName("should support less than or equal operator")
    void testLessThanOrEqualOperator() {
        Map<String, Object> config = Map.of("expression", "attributes['status'] <= '200'");
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("status", "200");
        DataPoint dp = DataPoint.builder()
            .timestamp(4000L)
            .attributes(attrs)
            .build();

        assertTrue(filter.getPredicate().test(dp));
    }

    @Test
    @DisplayName("should support not equal operator")
    void testNotEqualOperator() {
        Map<String, Object> config = Map.of("expression", "attributes['env'] != 'dev'");
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("env", "prod");
        DataPoint dp = DataPoint.builder()
            .timestamp(5000L)
            .attributes(attrs)
            .build();

        assertTrue(filter.getPredicate().test(dp));
    }

    @Test
    @DisplayName("should support compound expression with AND")
    void testCompoundExpressionWithAND() {
        Map<String, Object> config = Map.of(
            "expression",
            "attributes['service.name'] == 'api' && attributes['env'] == 'prod'"
        );
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("service.name", "api");
        attrs.put("env", "prod");
        DataPoint dp = DataPoint.builder()
            .timestamp(6000L)
            .attributes(attrs)
            .build();

        assertTrue(filter.getPredicate().test(dp));
    }

    @Test
    @DisplayName("should support compound expression with OR")
    void testCompoundExpressionWithOR() {
        Map<String, Object> config = Map.of(
            "expression",
            "attributes['env'] == 'dev' || attributes['env'] == 'staging'"
        );
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("env", "staging");
        DataPoint dp = DataPoint.builder()
            .timestamp(7000L)
            .attributes(attrs)
            .build();

        assertTrue(filter.getPredicate().test(dp));
    }

    @Test
    @DisplayName("should fail compound expression when one condition is false (AND)")
    void testCompoundExpressionWithANDFail() {
        Map<String, Object> config = Map.of(
            "expression",
            "attributes['service.name'] == 'api' && attributes['env'] == 'prod'"
        );
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("service.name", "api");
        attrs.put("env", "dev");
        DataPoint dp = DataPoint.builder()
            .timestamp(8000L)
            .attributes(attrs)
            .build();

        assertFalse(filter.getPredicate().test(dp));
    }

    @Test
    @DisplayName("should pass compound expression when one condition is true (OR)")
    void testCompoundExpressionWithORPass() {
        Map<String, Object> config = Map.of(
            "expression",
            "attributes['env'] == 'prod' || attributes['env'] == 'staging'"
        );
        GatewayProperties.ProcessorConfig processorConfig = new GatewayProperties.ProcessorConfig();
        processorConfig.setConfig(config);

        FilterProcessorApp filter = new FilterProcessorApp(processorConfig);

        Map<String, String> attrs = new HashMap<>();
        attrs.put("env", "prod");
        DataPoint dp = DataPoint.builder()
            .timestamp(9000L)
            .attributes(attrs)
            .build();

        assertTrue(filter.getPredicate().test(dp));
    }
}
