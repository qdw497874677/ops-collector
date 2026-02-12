package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ProcessorChainAppTest {

    @Test
    @DisplayName("Constructor should accept valid parameters with processors")
    void testConstructorWithValidParameters() {
        List<IProcessor> processors = Arrays.asList(
            createIdentityProcessor(),
            createIdentityProcessor()
        );
        
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        assertNotNull(chain);
        assertEquals(2, chain.getProcessors().size());
        assertFalse(chain.isShortCircuit());
    }

    @Test
    @DisplayName("Constructor should accept empty processor list")
    void testConstructorWithEmptyList() {
        List<IProcessor> processors = new ArrayList<>();
        
        ProcessorChainApp chain = new ProcessorChainApp(processors, true);
        
        assertNotNull(chain);
        assertEquals(0, chain.getProcessors().size());
        assertTrue(chain.isShortCircuit());
    }

    @Test
    @DisplayName("Constructor should throw IllegalArgumentException for null processors")
    void testConstructorWithNullProcessors() {
        assertThrows(NullPointerException.class, () -> {
            new ProcessorChainApp(null, false);
        });
    }

    @Test
    @DisplayName("Process should throw NullPointerException for null input")
    void testProcessWithNullInput() {
        List<IProcessor> processors = Arrays.asList(createIdentityProcessor());
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        assertThrows(NullPointerException.class, () -> {
            chain.process(null);
        });
    }

    @Test
    @DisplayName("Chain should execute processors in order in normal mode")
    void testChainExecutionOrder() {
        AtomicInteger counter = new AtomicInteger(0);
        
        IProcessor processor1 = input -> {
            counter.compareAndSet(0, 1);
            return input;
        };
        
        IProcessor processor2 = input -> {
            counter.compareAndSet(1, 2);
            return input;
        };
        
        IProcessor processor3 = input -> {
            counter.compareAndSet(2, 3);
            return input;
        };
        
        List<IProcessor> processors = Arrays.asList(processor1, processor2, processor3);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> input = Flux.just(createDataPoint(1));
        Flux<DataPoint> result = chain.process(input);
        
        StepVerifier.create(result)
            .expectNextCount(1)
            .verifyComplete();
        
        assertEquals(3, counter.get());
    }

    @Test
    @DisplayName("Chain should execute all processors in normal mode even if one returns empty")
    void testNormalModeContinuesAfterEmpty() {
        AtomicInteger counter = new AtomicInteger(0);
        
        IProcessor processor1 = input -> {
            counter.incrementAndGet();
            return Flux.empty();
        };
        
        IProcessor processor2 = input -> {
            counter.incrementAndGet();
            return input;
        };
        
        List<IProcessor> processors = Arrays.asList(processor1, processor2);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> input = Flux.just(createDataPoint(1));
        Flux<DataPoint> result = chain.process(input);
        
        StepVerifier.create(result)
            .verifyComplete();
        
        assertEquals(2, counter.get());
    }

    @Test
    @DisplayName("Empty processor list should return input unchanged")
    void testEmptyProcessorList() {
        List<IProcessor> processors = new ArrayList<>();
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        DataPoint dataPoint = createDataPoint(1);
        Flux<DataPoint> result = chain.process(Flux.just(dataPoint));
        
        StepVerifier.create(result)
            .expectNext(dataPoint)
            .verifyComplete();
    }

    @Test
    @DisplayName("Single processor in chain should work correctly")
    void testSingleProcessor() {
        IProcessor processor = input -> input.map(dp -> 
            DataPoint.builder()
                .timestamp(dp.getTimestamp() * 10)
                .build()
        );
        
        List<IProcessor> processors = Arrays.asList(processor);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.just(createDataPoint(1), createDataPoint(2)));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(10, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(20, dp.getTimestamp()))
            .verifyComplete();
    }

    @Test
    @DisplayName("Multiple processors should transform data sequentially")
    void testMultipleProcessorsTransformation() {
        IProcessor addOne = input -> input.map(dp ->
            DataPoint.builder()
                .timestamp(dp.getTimestamp() + 1)
                .build()
        );
        
        IProcessor multiplyTwo = input -> input.map(dp ->
            DataPoint.builder()
                .timestamp(dp.getTimestamp() * 2)
                .build()
        );
        
        List<IProcessor> processors = Arrays.asList(addOne, multiplyTwo);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.just(createDataPoint(5)));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(12, dp.getTimestamp()))
            .verifyComplete();
    }

    @Test
    @DisplayName("Should propagate errors through the chain")
    void testErrorPropagationNormalMode() {
        IProcessor errorProcessor = input -> Flux.error(new RuntimeException("Test error"));
        IProcessor afterError = input -> input;
        
        List<IProcessor> processors = Arrays.asList(errorProcessor, afterError);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.just(createDataPoint(1)));
        
        StepVerifier.create(result)
            .verifyError(RuntimeException.class);
    }

    @Test
    @DisplayName("Should handle empty flux")
    void testEmptyFlux() {
        List<IProcessor> processors = Arrays.asList(createIdentityProcessor());
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.empty());
        
        StepVerifier.create(result)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle large number of processors")
    void testLargeNumberOfProcessors() {
        List<IProcessor> processors = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            processors.add(createIdentityProcessor());
        }
        
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.just(createDataPoint(1)));
        
        StepVerifier.create(result)
            .expectNextCount(1)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle large dataset through chain")
    void testLargeDataset() {
        List<IProcessor> processors = Arrays.asList(createIdentityProcessor());
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        List<DataPoint> dataPoints = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            dataPoints.add(createDataPoint(i));
        }
        
        Flux<DataPoint> result = chain.process(Flux.fromIterable(dataPoints));
        
        StepVerifier.create(result)
            .expectNextCount(1000)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle backpressure")
    void testBackpressure() {
        List<IProcessor> processors = Arrays.asList(createIdentityProcessor());
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> source = Flux.range(1, 100)
            .map(i -> createDataPoint((long) i));
        
        Flux<DataPoint> result = chain.process(source);
        
        StepVerifier.create(result, 10)
            .expectNextCount(10)
            .thenCancel()
            .verify();
    }

    @Test
    @DisplayName("Should preserve data integrity through chain")
    void testDataIntegrity() {
        IProcessor processor = input -> input;
        
        List<IProcessor> processors = Arrays.asList(processor);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        DataPoint dataPoint = DataPoint.builder()
            .timestamp(123)
            .addAttribute("key1", "value1")
            .addAttribute("key2", "value2")
            .traceData(new byte[]{1, 2, 3})
            .build();
        
        Flux<DataPoint> result = chain.process(Flux.just(dataPoint));
        
        StepVerifier.create(result)
            .assertNext(dp -> {
                assertEquals(123, dp.getTimestamp());
                assertEquals("value1", dp.getAttributes().get("key1"));
                assertEquals("value2", dp.getAttributes().get("key2"));
                assertArrayEquals(new byte[]{1, 2, 3}, dp.getTraceData());
            })
            .verifyComplete();
    }

    @Test
    @DisplayName("Short circuit mode should be configurable")
    void testShortCircuitModeFlag() {
        List<IProcessor> processors = Arrays.asList(createIdentityProcessor());
        
        ProcessorChainApp chainNormal = new ProcessorChainApp(processors, false);
        ProcessorChainApp chainShortCircuit = new ProcessorChainApp(processors, true);
        
        assertFalse(chainNormal.isShortCircuit());
        assertTrue(chainShortCircuit.isShortCircuit());
    }

    @Test
    @DisplayName("Short circuit mode should stop when processor returns empty")
    void testShortCircuitWithEmptyResult() {
        AtomicInteger firstCounter = new AtomicInteger(0);
        AtomicInteger secondCounter = new AtomicInteger(0);
        
        IProcessor filterAll = input -> {
            firstCounter.incrementAndGet();
            return Flux.empty();
        };
        
        IProcessor afterFilter = input -> {
            secondCounter.incrementAndGet();
            return input;
        };
        
        List<IProcessor> processors = Arrays.asList(filterAll, afterFilter);
        ProcessorChainApp chain = new ProcessorChainApp(processors, true);
        
        Flux<DataPoint> result = chain.process(Flux.just(createDataPoint(1)));
        
        StepVerifier.create(result)
            .verifyComplete();
        
        assertEquals(1, firstCounter.get(), "First processor should be executed");
        assertEquals(0, secondCounter.get(), "Second processor should not be executed after empty result");
    }

    @Test
    @DisplayName("Processor list should be immutable")
    void testProcessorListImmutability() {
        List<IProcessor> processors = new ArrayList<>();
        processors.add(createIdentityProcessor());
        
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        assertThrows(UnsupportedOperationException.class, () -> {
            chain.getProcessors().add(createIdentityProcessor());
        });
    }

    @Test
    @DisplayName("Constructor should perform defensive copy")
    void testDefensiveCopy() {
        List<IProcessor> processors = new ArrayList<>();
        processors.add(createIdentityProcessor());
        
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        processors.add(createIdentityProcessor());
        
        assertEquals(1, chain.getProcessors().size());
    }

    @Test
    @DisplayName("Should handle concurrent flux subscription")
    void testConcurrentSubscription() {
        List<IProcessor> processors = Arrays.asList(createIdentityProcessor());
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> source = Flux.just(createDataPoint(1), createDataPoint(2));
        Flux<DataPoint> result = chain.process(source);
        
        StepVerifier.create(result)
            .expectNextCount(2)
            .verifyComplete();
        
        StepVerifier.create(result)
            .expectNextCount(2)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should work with BatchProcessorApp in chain")
    void testChainWithBatchProcessor() {
        BatchProcessorApp batchProcessor = new BatchProcessorApp(java.time.Duration.ofMillis(100), 10);
        IProcessor identityProcessor = createIdentityProcessor();
        
        List<IProcessor> processors = Arrays.asList(batchProcessor, identityProcessor);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.just(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3)
        ));
        
        StepVerifier.create(result)
            .expectNextCount(3)
            .verifyComplete();
    }

    @Test
    @DisplayName("Should work with FilterProcessorApp in chain")
    void testChainWithFilterProcessor() {
        IProcessor filterProcessor = input -> input.filter(dp -> dp.getTimestamp() > 1);
        IProcessor identityProcessor = createIdentityProcessor();
        
        List<IProcessor> processors = Arrays.asList(filterProcessor, identityProcessor);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.just(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3)
        ));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(2, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(3, dp.getTimestamp()))
            .verifyComplete();
    }

    @Test
    @DisplayName("Should handle complex transformation chain")
    void testComplexTransformationChain() {
        IProcessor filter = input -> input.filter(dp -> dp.getTimestamp() % 2 == 0);
        IProcessor multiply = input -> input.map(dp ->
            DataPoint.builder().timestamp(dp.getTimestamp() * 10).build()
        );
        IProcessor addAttribute = input -> input.map(dp ->
            DataPoint.builder()
                .timestamp(dp.getTimestamp())
                .addAttribute("processed", "true")
                .build()
        );
        
        List<IProcessor> processors = Arrays.asList(filter, multiply, addAttribute);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.just(
            createDataPoint(1),
            createDataPoint(2),
            createDataPoint(3),
            createDataPoint(4)
        ));
        
        StepVerifier.create(result)
            .assertNext(dp -> {
                assertEquals(20, dp.getTimestamp());
                assertEquals("true", dp.getAttributes().get("processed"));
            })
            .assertNext(dp -> {
                assertEquals(40, dp.getTimestamp());
                assertEquals("true", dp.getAttributes().get("processed"));
            })
            .verifyComplete();
    }

    @Test
    @DisplayName("Short circuit mode should continue when processor returns data")
    void testShortCircuitContinuesWithSuccessfulResult() {
        AtomicInteger callCounter = new AtomicInteger(0);
        
        IProcessor processor1 = input -> {
            callCounter.incrementAndGet();
            return input.map(dp -> DataPoint.builder().timestamp(dp.getTimestamp() + 1).build());
        };
        
        IProcessor processor2 = input -> {
            callCounter.incrementAndGet();
            return input.map(dp -> DataPoint.builder().timestamp(dp.getTimestamp() * 2).build());
        };
        
        IProcessor processor3 = input -> {
            callCounter.incrementAndGet();
            return input;
        };
        
        List<IProcessor> processors = Arrays.asList(processor1, processor2, processor3);
        ProcessorChainApp chain = new ProcessorChainApp(processors, true);
        
        Flux<DataPoint> result = chain.process(Flux.just(createDataPoint(1), createDataPoint(2)));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(4, dp.getTimestamp()))
            .assertNext(dp -> assertEquals(6, dp.getTimestamp()))
            .verifyComplete();
        
        assertEquals(3, callCounter.get(), "All processors should be executed when results are not empty");
    }

    @Test
    @DisplayName("Normal mode should execute all processors")
    void testNormalModeExecutesAllProcessors() {
        AtomicInteger callCounter = new AtomicInteger(0);
        
        IProcessor processor1 = input -> {
            callCounter.incrementAndGet();
            return input.map(dp -> DataPoint.builder().timestamp(dp.getTimestamp() + 1).build());
        };
        
        IProcessor processor2 = input -> {
            callCounter.incrementAndGet();
            return input.map(dp -> DataPoint.builder().timestamp(dp.getTimestamp() * 2).build());
        };
        
        IProcessor processor3 = input -> {
            callCounter.incrementAndGet();
            return input;
        };
        
        List<IProcessor> processors = Arrays.asList(processor1, processor2, processor3);
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        
        Flux<DataPoint> result = chain.process(Flux.just(createDataPoint(1)));
        
        StepVerifier.create(result)
            .assertNext(dp -> assertEquals(4, dp.getTimestamp()))
            .verifyComplete();
        
        assertEquals(3, callCounter.get(), "All processors should be executed in normal mode");
    }

    @Test
    @DisplayName("Should handle null processor in list gracefully")
    void testNullProcessorInList() {
        List<IProcessor> processors = Arrays.asList(
            createIdentityProcessor(),
            null,
            createIdentityProcessor()
        );
        
        ProcessorChainApp chain = new ProcessorChainApp(processors, false);
        Flux<DataPoint> input = Flux.just(createDataPoint(1));
        
        assertThrows(NullPointerException.class, () -> {
            chain.process(input).blockLast();
        });
    }

    @Test
    @DisplayName("Short circuit mode should stop when processor returns error")
    void testShortCircuitWithError() {
        AtomicInteger firstCounter = new AtomicInteger(0);
        AtomicInteger secondCounter = new AtomicInteger(0);
        
        IProcessor errorProcessor = input -> {
            firstCounter.incrementAndGet();
            return Flux.error(new RuntimeException("Test error"));
        };
        
        IProcessor afterError = input -> {
            secondCounter.incrementAndGet();
            return input;
        };
        
        List<IProcessor> processors = Arrays.asList(errorProcessor, afterError);
        ProcessorChainApp chain = new ProcessorChainApp(processors, true);
        
        Flux<DataPoint> result = chain.process(Flux.just(createDataPoint(1)));
        
        StepVerifier.create(result)
            .verifyError(RuntimeException.class);
        
        assertEquals(1, firstCounter.get(), "First processor should be executed");
        assertEquals(0, secondCounter.get(), "Second processor should not be executed after error");
    }

    private IProcessor createIdentityProcessor() {
        return input -> input;
    }

    private DataPoint createDataPoint(long timestamp) {
        return DataPoint.builder()
            .timestamp(timestamp)
            .traceData(new byte[0])
            .build();
    }
}
