package com.otel.gateway.app.processor;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@DisplayName("SessionWindowProcessor tests")
class SessionWindowProcessorTest {
    
    @Test
    @DisplayName("process() should delegate to windower.assign()")
    void processShouldDelegateToWindower() {
        IWindower mockWindower = mock(IWindower.class);
        
        Map<String, String> attrs = new HashMap<>();
        attrs.put("trace_id", "test-trace-123");
        DataPoint inputData = DataPoint.builder()
            .attributes(attrs)
            .timestamp(Instant.now().toEpochMilli())
            .traceData(new byte[0])
            .build();
        
        Window mockWindow = mock(Window.class);
        Set<Window> windows = new HashSet<>();
        windows.add(mockWindow);
        
        when(mockWindower.assign(eq(inputData)))
            .thenReturn(windows);
        
        SessionWindowProcessor processor = new SessionWindowProcessor(mockWindower);
        
        DataPoint result = processor.process(inputData).block();
        
        assertNotNull(result, "Result should not be null");
        assertEquals(inputData, result, "Should return same DataPoint");
        verify(mockWindower, times(1)).assign(eq(inputData));
    }
    
    @Test
    @DisplayName("process() should propagate error from windower")
    void processShouldPropagateError() {
        IWindower mockWindower = mock(IWindower.class);
        DataPoint inputData = createTestDataPoint();
        
        when(mockWindower.assign(any()))
            .thenThrow(new RuntimeException("Window assignment failed"));
        
        SessionWindowProcessor processor = new SessionWindowProcessor(mockWindower);
        
        assertThrows(RuntimeException.class, () -> processor.process(inputData).block(),
            "Should propagate error from windower");
    }
    
    @Test
    @DisplayName("getCapabilities() should not mutate data")
    void capabilitiesShouldNotMutateData() {
        IWindower mockWindower = mock(IWindower.class);
        SessionWindowProcessor processor = new SessionWindowProcessor(mockWindower);
        
        IProcessor.Capabilities caps = processor.getCapabilities();
        
        assertFalse(caps.mutatesData(), "SessionWindowProcessor should not mutate input data");
    }
    
    @Test
    @DisplayName("constructor should reject null windower")
    void constructorShouldRejectNullWindower() {
        assertThrows(IllegalArgumentException.class, () -> new SessionWindowProcessor(null),
            "Should throw IllegalArgumentException for null windower");
    }
    
    @Test
    @DisplayName("process() should handle empty window set")
    void processShouldHandleEmptyWindowSet() {
        IWindower mockWindower = mock(IWindower.class);
        DataPoint inputData = createTestDataPoint();
        
        when(mockWindower.assign(any()))
            .thenReturn(Collections.emptySet());
        
        SessionWindowProcessor processor = new SessionWindowProcessor(mockWindower);
        
        DataPoint result = processor.process(inputData).block();
        
        assertNotNull(result, "Result should not be null");
        assertEquals(inputData, result, "Should return same DataPoint even with no windows");
        verify(mockWindower, times(1)).assign(eq(inputData));
    }
    
    private DataPoint createTestDataPoint() {
        Map<String, String> attrs = new HashMap<>();
        attrs.put("trace_id", "test-trace-123");
        return DataPoint.builder()
            .attributes(attrs)
            .timestamp(Instant.now().toEpochMilli())
            .traceData(new byte[0])
            .build();
    }
}
