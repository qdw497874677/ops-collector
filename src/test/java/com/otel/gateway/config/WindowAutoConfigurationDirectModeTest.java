package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.IWALConsumerService;
import com.otel.gateway.app.aggregation.PositionService;
import com.otel.gateway.domain.repository.IPositionRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@TestPropertySource(properties = {
    "gateway.window.processing.mode=DIRECT",
    "gateway.position.persistence=memory"
})
class WindowAutoConfigurationDirectModeTest {

    @Autowired(required = false)
    private IWALConsumerService walConsumerService;

    @Autowired(required = false)
    private IPositionRepository positionRepository;

    @Autowired(required = false)
    private PositionService positionService;

    @Test
    void testWalConsumerServiceNotCreated() {
        assertNull(walConsumerService, "IWALConsumerService bean should NOT be created when mode is DIRECT");
    }

    @Test
    void testPositionRepositoryStillCreated() {
        assertNotNull(positionRepository, "IPositionRepository bean should still be created in DIRECT mode");
    }

    @Test
    void testPositionServiceStillCreated() {
        assertNotNull(positionService, "PositionService bean should still be created in DIRECT mode");
    }
}
