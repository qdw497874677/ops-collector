package com.otel.gateway.infra.memory;

import com.otel.gateway.domain.model.Position;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

/**
 * MemoryPositionRepository测试
 * COLA: Infrastructure层测试
 */
@DisplayName("MemoryPositionRepository Test")
class MemoryPositionRepositoryTest {

    private MemoryPositionRepository repository;

    @BeforeEach
    void setUp() {
        repository = new MemoryPositionRepository();
    }

    @Test
    @DisplayName("save() should store position")
    void saveShouldStorePosition() throws ExecutionException, InterruptedException {
        Position pos = new Position(100, System.currentTimeMillis());
        
        repository.save(pos).get();
        
        Position loaded = repository.last();
        assertNotNull(loaded);
        assertEquals(100, loaded.getSequence());
    }

    @Test
    @DisplayName("load() should return saved position")
    void loadShouldReturnSavedPosition() throws ExecutionException, InterruptedException {
        Position pos = new Position(200, System.currentTimeMillis());
        
        repository.save(pos).get();
        Position loaded = repository.load().get();
        
        assertEquals(pos.getSequence(), loaded.getSequence());
        assertEquals(pos.getTimestamp(), loaded.getTimestamp());
    }

    @Test
    @DisplayName("last() should return null when empty")
    void lastShouldReturnNullWhenEmpty() {
        Position last = repository.last();
        
        assertNull(last);
    }

    @Test
    @DisplayName("multiple saves should update position")
    void multipleSavesShouldUpdatePosition() throws ExecutionException, InterruptedException {
        Position pos1 = new Position(100, System.currentTimeMillis());
        Position pos2 = new Position(200, System.currentTimeMillis());
        
        repository.save(pos1).get();
        repository.save(pos2).get();
        
        Position last = repository.last();
        assertEquals(200, last.getSequence());
    }
}
