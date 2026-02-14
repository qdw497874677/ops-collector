package com.otel.gateway.app.window;

import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.app.processor.SessionWindowProcessor;
import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.domain.model.WindowType;
import com.otel.gateway.domain.model.WindowedData;
import com.otel.gateway.domain.repository.IWindowRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/**
 * Unit tests for {@link WindowEngineApp}.
 */
@ExtendWith(MockitoExtension.class)
class WindowEngineAppTest {

    @Mock
    private IWindower mockWindower;
    
    @Mock
    private Watermark mockWatermark;
    
    @Mock
    private IWindowRepository mockRepository;
    
    @Mock
    private IExporter mockExporter;
    
    @Mock
    private com.otel.gateway.app.service.IProcessor mockProcessor;
    
    private WindowEngineApp engine;
    private static final Duration SESSION_GAP = Duration.ofSeconds(60);
    private static final Duration ALLOWED_LATENESS = Duration.ofSeconds(5);

    @BeforeEach
    void setUp() {
        lenient().when(mockWatermark.getCurrent()).thenReturn(0L);
        lenient().when(mockWatermark.isLate(anyLong())).thenReturn(false);
        lenient().when(mockExporter.export(any())).thenReturn(Mono.just(true));
        lenient().when(mockExporter.getName()).thenReturn("test-exporter");
        
        engine = new WindowEngineApp(mockWindower, mockWatermark, mockRepository, null, null);
    }

    @Test
    void testConstructorWithValidParameters() {
        assertDoesNotThrow(() -> new WindowEngineApp(mockWindower, mockWatermark, mockRepository, null, null));
        assertDoesNotThrow(() -> new WindowEngineApp(mockWindower, mockWatermark, mockRepository, mockExporter, null));
        assertDoesNotThrow(() -> new WindowEngineApp(mockWindower, mockWatermark, mockRepository, mockExporter, mockProcessor));
    }

    @Test
    void testConstructorRejectsNullWindower() {
        assertThrows(IllegalArgumentException.class, 
            () -> new WindowEngineApp(null, mockWatermark, mockRepository, null, null));
    }

    @Test
    void testConstructorRejectsNullWatermark() {
        assertThrows(IllegalArgumentException.class, 
            () -> new WindowEngineApp(mockWindower, null, mockRepository, null, null));
    }

    @Test
    void testConstructorRejectsNullRepository() {
        assertThrows(IllegalArgumentException.class, 
            () -> new WindowEngineApp(mockWindower, mockWatermark, null, null, null));
    }

    @Test
    void testProcessWithNullStream() {
        assertThrows(IllegalArgumentException.class, () -> engine.process((Flux<DataPoint>) null));
    }

    @Test
    void testProcessWithEmptyStream() {
        Flux<DataPoint> emptyStream = Flux.empty();
        
        StepVerifier.create(engine.process(emptyStream))
            .verifyComplete();
    }

    @Test
    void testProcessWithSingleDataPoint() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-1", Map.of("trace_id", "trace-1"));
        WindowKey key = new WindowKey("session:trace-1");
        Window window = new Window(key, now, null);
        window = window.withAddedDataPoint(data);

        when(mockWatermark.getCurrent()).thenReturn(now);
        when(mockWindower.assign(data)).thenReturn(Set.of(window));
        when(mockWindower.shouldTrigger(eq(window), anyLong())).thenReturn(false);
        
        StepVerifier.create(engine.process(Flux.just(data)))
            .verifyComplete();
        
        assertEquals(1, engine.getActiveWindowCount());
        verify(mockWindower).assign(data);
        verify(mockWindower).shouldTrigger(eq(window), anyLong());
    }

    @Test
    void testProcessTriggersWindow() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-trigger", Map.of("trace_id", "trace-trigger"));
        WindowKey key = new WindowKey("session:trace-trigger");
        Window window = new Window(key, now, null);
        window = window.withAddedDataPoint(data);

        when(mockWatermark.getCurrent()).thenReturn(now + SESSION_GAP.toMillis() + 1000);
        when(mockWindower.assign(data)).thenReturn(Set.of(window));
        when(mockWindower.shouldTrigger(eq(window), anyLong())).thenReturn(true);
        
        StepVerifier.create(engine.process(Flux.just(data)))
            .assertNext(windowedData -> {
                assertEquals(key, windowedData.getKey());
                assertEquals(1, windowedData.getDataPoints().size());
            })
            .verifyComplete();
        
        verify(mockRepository).delete(eq(key));
    }

    @Test
    void testProcessLateDataDropped() {
        long now = System.currentTimeMillis();
        DataPoint lateData = createDataPoint(now - 10000, "trace-late", Map.of("trace_id", "trace-late"));
        
        when(mockWatermark.isLate(now - 10000)).thenReturn(true);
        
        StepVerifier.create(engine.process(Flux.just(lateData)))
            .verifyComplete();
        
        verify(mockWindower, never()).assign(any());
    }

    @Test
    void testProcessRestoresStateFromRepository() {
        long now = System.currentTimeMillis();
        DataPoint savedData = createDataPoint(now - 5000, "trace-restored", Map.of("trace_id", "trace-restored"));
        DataPoint newData = createDataPoint(now, "trace-restored", Map.of("trace_id", "trace-restored"));
        WindowKey key = new WindowKey("session:trace-restored");
        
        WindowState savedState = new WindowState(key);
        savedState.addDataPoint(savedData);
        
        when(mockRepository.load(key)).thenReturn(savedState);
        when(mockWatermark.getCurrent()).thenReturn(now);
        when(mockWindower.assign(newData)).thenAnswer(invocation -> {
            Window window = new Window(key, now - 5000, null);
            window = window.withAddedDataPoint(newData);
            return Set.of(window);
        });
        when(mockWindower.shouldTrigger(any(Window.class), anyLong())).thenReturn(false);
        
        engine = new WindowEngineApp(mockWindower, mockWatermark, mockRepository, null, null);
        
        StepVerifier.create(engine.process(Flux.just(newData)))
            .verifyComplete();
        
        assertEquals(1, engine.getActiveWindowCount());
        verify(mockRepository).load(key);
    }

    @Test
    void testGetCurrentWatermark() {
        long expectedWatermark = System.currentTimeMillis();
        when(mockWatermark.getCurrent()).thenReturn(expectedWatermark);
        
        long actualWatermark = engine.getCurrentWatermark();
        
        assertEquals(expectedWatermark, actualWatermark);
    }

    @Test
    void testClosePersistsStates() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-close", Map.of("trace_id", "trace-close"));
        WindowKey key = new WindowKey("session:trace-close");
        Window window = new Window(key, now, null);
        window = window.withAddedDataPoint(data);

        when(mockWindower.assign(data)).thenReturn(Set.of(window));
        when(mockWindower.shouldTrigger(any(Window.class), anyLong())).thenReturn(false);
        
        engine.process(Flux.just(data)).blockLast();
        
        StepVerifier.create(engine.close())
            .verifyComplete();
        
        assertTrue(engine.isShutdown());
        verify(mockRepository, atLeastOnce()).save(eq(key), any());
    }

    @Test
    void testCloseClearsAllWindows() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-clear", Map.of("trace_id", "trace-clear"));
        WindowKey key = new WindowKey("session:trace-clear");
        Window window = new Window(key, now, null);
        window = window.withAddedDataPoint(data);

        when(mockWindower.assign(data)).thenReturn(Set.of(window));
        when(mockWindower.shouldTrigger(any(Window.class), anyLong())).thenReturn(false);
        
        engine.process(Flux.just(data)).blockLast();
        assertEquals(1, engine.getActiveWindowCount());
        
        StepVerifier.create(engine.close())
            .verifyComplete();
        
        assertEquals(0, engine.getActiveWindowCount());
    }

    @Test
    void testProcessWithExporterCallsExport() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-export", Map.of("trace_id", "trace-export"));
        WindowKey key = new WindowKey("session:trace-export");
        Window window = new Window(key, now, null);
        window = window.withAddedDataPoint(data);

        when(mockExporter.getName()).thenReturn("test-exporter");
        when(mockExporter.export(any())).thenReturn(Mono.just(true));
        when(mockWatermark.getCurrent()).thenReturn(now + SESSION_GAP.toMillis() + 1000);
        when(mockWindower.assign(data)).thenReturn(Set.of(window));
        when(mockWindower.shouldTrigger(eq(window), anyLong())).thenReturn(true);
        
        WindowEngineApp engineWithExporter = new WindowEngineApp(mockWindower, mockWatermark, mockRepository, mockExporter, null);
        
        StepVerifier.create(engineWithExporter.process(Flux.just(data)))
            .assertNext(windowedData -> {
                assertEquals(key, windowedData.getKey());
                assertEquals(1, windowedData.getDataPoints().size());
            })
            .verifyComplete();
        
        verify(mockExporter).export(any(WindowedData.class));
        verify(mockRepository).delete(eq(key));
    }

    @Test
    void testProcessWithoutExporterSkipsExport() {
        long now = System.currentTimeMillis();
        DataPoint data = createDataPoint(now, "trace-no-export", Map.of("trace_id", "trace-no-export"));
        WindowKey key = new WindowKey("session:trace-no-export");
        Window window = new Window(key, now, null);
        window = window.withAddedDataPoint(data);

        when(mockWatermark.getCurrent()).thenReturn(now + SESSION_GAP.toMillis() + 1000);
        when(mockWindower.assign(data)).thenReturn(Set.of(window));
        when(mockWindower.shouldTrigger(eq(window), anyLong())).thenReturn(true);
        
        StepVerifier.create(engine.process(Flux.just(data)))
            .assertNext(windowedData -> {
                assertEquals(key, windowedData.getKey());
                assertEquals(1, windowedData.getDataPoints().size());
            })
            .verifyComplete();
        
        verify(mockExporter, never()).export(any());
        verify(mockRepository).delete(eq(key));
    }

    private DataPoint createDataPoint(long timestamp, String traceData, Map<String, String> attributes) {
        return DataPoint.builder()
            .timestamp(timestamp)
            .traceData(traceData.getBytes())
            .attributes(attributes)
            .build();
    }

    @Test
    void shouldAcceptProcessorChain() {
        IWindower mockWindower = mock(IWindower.class);
        lenient().when(mockWindower.assign(any()))
            .thenReturn(Collections.emptySet());
        
        IProcessor<DataPoint> chain = new ProcessorChain<>(
            List.of(new SessionWindowProcessor(mockWindower))
        );
        
        WindowEngineApp app = new WindowEngineApp(chain);
        
        assertNotNull(app, "WindowEngineApp should be created");
    }

    @Test
    void processShouldDelegateToProcessorChain() {
        IProcessor<DataPoint> mockProcessor = mock(IProcessor.class);
        DataPoint testData = createTestDataPoint();
        
        when(mockProcessor.process(any()))
            .thenReturn(Mono.empty());
        
        WindowEngineApp app = new WindowEngineApp(mockProcessor);
        
        Mono<Void> result = app.process(testData);
        
        assertNotNull(result, "Process should return Mono");
        result.block();
        
        verify(mockProcessor, times(1)).process(eq(testData));
    }

    @Test
    void processWithProcessorChainShouldWork() {
        IWindower mockWindower = mock(IWindower.class);
        DataPoint testData = createTestDataPoint();
        WindowKey key = new WindowKey("session:test-trace-123");
        Window window = new Window(key, testData.getTimestamp(), null);
        
        when(mockWindower.assign(any()))
            .thenReturn(Set.of(window));
        
        IProcessor<DataPoint> chain = new ProcessorChain<>(
            List.of(new SessionWindowProcessor(mockWindower))
        );
        
        WindowEngineApp app = new WindowEngineApp(chain);
        
        Mono<Void> result = app.process(testData);
        
        assertNotNull(result, "Process should return Mono");
        assertDoesNotThrow(() -> result.block());
        
        verify(mockWindower, times(1)).assign(eq(testData));
    }

    @Test
    void constructorShouldRejectNullProcessor() {
        assertThrows(IllegalArgumentException.class, () -> new WindowEngineApp(null));
    }

    private DataPoint createTestDataPoint() {
        Map<String, String> attrs = new HashMap<>();
        attrs.put("trace_id", "test-trace-123");
        return DataPoint.builder()
            .timestamp(Instant.now().toEpochMilli())
            .attributes(attrs)
            .traceData("test-trace-123".getBytes())
            .build();
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void testStaleWindowCleanup() throws InterruptedException {
        // Create windows with old timestamps (simulate stale windows)
        long oldTimestamp = System.currentTimeMillis() - TimeUnit.MINUTES.toMillis(10);
        
        for (int i = 0; i < 10; i++) {
            DataPoint dp = DataPoint.builder()
                .attributes(Map.of("test", "stale"))
                .timestamp(oldTimestamp)
                .traceData(("trace-stale-" + i).getBytes())
                .build();
            
            WindowKey key = new WindowKey("session:stale-" + i);
            Window window = new Window(key, oldTimestamp, null);
            
            when(mockWindower.assign(dp)).thenReturn(Set.of(window));
            when(mockWindower.shouldTrigger(eq(window), anyLong())).thenReturn(false);
            
            engine.process(Flux.just(dp)).blockLast();
        }

        assertEquals(10, engine.getActiveWindowCount(), "Should have 10 windows initially");

        // Manually trigger cleanup
        engine.cleanupStaleWindowsNow();

        // All stale windows should be cleaned up (they have old timestamps)
        assertTrue(engine.getActiveWindowCount() < 10,
            "Stale windows should be cleaned up. Active count: " + engine.getActiveWindowCount());
    }
}
