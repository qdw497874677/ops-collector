package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.domain.model.Position;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * PositionService测试
 * COLA: Application层测试
 */
@DisplayName("PositionService Test")
class PositionServiceTest {

    private IPositionRepository repository;
    private MeterRegistry meterRegistry;
    private PositionService positionService;

    @BeforeEach
    void setUp() {
        repository = mock(IPositionRepository.class);
        meterRegistry = new SimpleMeterRegistry();
        positionService = new PositionService(repository, meterRegistry);
    }

    @AfterEach
    void tearDown() {
        positionService.stop();
    }

    @Test
    @DisplayName("update() should set current position")
    void updateShouldSetCurrentPosition() {
        Position pos = new Position(100, System.currentTimeMillis());
        
        positionService.update(pos);
        
        assertEquals(pos, positionService.getCurrentPosition());
    }

    @Test
    @DisplayName("checkpoint() should save current position")
    void checkpointShouldSaveCurrentPosition() {
        Position pos = new Position(100, System.currentTimeMillis());
        when(repository.save(any())).thenReturn(CompletableFuture.completedFuture(null));
        
        positionService.update(pos);
        positionService.checkpoint();
        
        verify(repository).save(pos);
    }

    @Test
    @DisplayName("checkpoint() should do nothing when no position")
    void checkpointShouldDoNothingWhenNoPosition() {
        positionService.checkpoint();
        
        verify(repository, never()).save(any());
    }

    @Test
    @DisplayName("loadLastPosition() should return last position from repository")
    void loadLastPositionShouldReturnLastPosition() {
        Position pos = new Position(100, System.currentTimeMillis());
        when(repository.last()).thenReturn(pos);
        
        Position loaded = positionService.loadLastPosition();
        
        assertEquals(pos, loaded);
        verify(repository).last();
    }

    @Test
    @DisplayName("start() should schedule periodic checkpoint")
    void startShouldSchedulePeriodicCheckpoint() throws InterruptedException {
        Position pos = new Position(100, System.currentTimeMillis());
        when(repository.save(any())).thenReturn(CompletableFuture.completedFuture(null));
        
        positionService.update(pos);
        positionService.start();
        
        TimeUnit.SECONDS.sleep(6);
        
        verify(repository, atLeastOnce()).save(any());
    }

    @Test
    @DisplayName("getCurrentPosition() should return null initially")
    void getCurrentPositionShouldReturnNullInitially() {
        Position current = positionService.getCurrentPosition();
        
        assertNull(current);
    }
}
