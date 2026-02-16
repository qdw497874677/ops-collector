package com.otel.gateway.domain.repository;

import com.otel.gateway.domain.model.Position;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Position仓储接口测试
 * COLA: Domain层测试
 */
@DisplayName("IPositionRepository Interface Test")
class IPositionRepositoryTest {

    @Test
    @DisplayName("save() should complete successfully")
    void saveShouldComplete() {
        IPositionRepository repo = new TestPositionRepository();
        Position pos = new Position(100, System.currentTimeMillis());
        
        CompletableFuture<Void> future = repo.save(pos);
        
        assertDoesNotThrow(() -> future.get());
    }

    @Test
    @DisplayName("load() should return saved position")
    void loadShouldReturnSavedPosition() throws ExecutionException, InterruptedException {
        IPositionRepository repo = new TestPositionRepository();
        Position pos = new Position(100, System.currentTimeMillis());
        
        repo.save(pos).get();
        Position loaded = repo.load().get();
        
        assertEquals(pos.getSequence(), loaded.getSequence());
        assertEquals(pos.getTimestamp(), loaded.getTimestamp());
    }

    @Test
    @DisplayName("last() should return null when no position saved")
    void lastShouldReturnNullWhenNoPosition() {
        IPositionRepository repo = new TestPositionRepository();
        
        Position last = repo.last();
        
        assertNull(last);
    }

    private static class TestPositionRepository implements IPositionRepository {
        private Position position;

        @Override
        public CompletableFuture<Void> save(Position position) {
            this.position = position;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Position> load() {
            return CompletableFuture.completedFuture(position);
        }

        @Override
        public Position last() {
            return position;
        }
    }
}
