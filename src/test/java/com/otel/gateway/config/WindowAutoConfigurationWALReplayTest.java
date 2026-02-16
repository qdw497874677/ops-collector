package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.IWALConsumerService;
import com.otel.gateway.app.aggregation.PositionService;
import com.otel.gateway.domain.repository.IPositionRepository;
import com.otel.gateway.infra.memory.MemoryPositionRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@TestPropertySource(properties = {
    "gateway.window.processing.mode=WAL_REPLAY",
    "gateway.position.persistence=memory"
})
class WindowAutoConfigurationWALReplayTest {

    @Autowired(required = false)
    private IWALConsumerService walConsumerService;

    @Autowired(required = false)
    private IPositionRepository positionRepository;

    @Autowired(required = false)
    private PositionService positionService;

    @Test
    void testWalConsumerServiceCreated() {
        assertNotNull(walConsumerService, "IWALConsumerService bean should be created when mode is WAL_REPLAY");
    }

    @Test
    void testPositionRepositoryCreated() {
        assertNotNull(positionRepository, "IPositionRepository bean should be created");
        assertTrue(positionRepository instanceof MemoryPositionRepository, 
            "IPositionRepository should be MemoryPositionRepository when persistence is memory");
    }

    @Test
    void testPositionServiceCreated() {
        assertNotNull(positionService, "PositionService bean should be created");
    }
}
