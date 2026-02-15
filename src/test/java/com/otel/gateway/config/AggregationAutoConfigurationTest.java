package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.AggregationConfig;
import com.otel.gateway.app.aggregation.SpanAggregationEngine;
import com.otel.gateway.app.window.IWindower;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@TestPropertySource(properties = {
    "gateway.window.engine.type=aggregation",
    "gateway.aggregation.group-by-attributes=service.name,endpoint",
    "gateway.aggregation.max-window-duration=30s",
    "gateway.aggregation.end-window-attribute=window.end",
    "gateway.aggregation.attribute-strategies.duration=SUM",
    "gateway.aggregation.attribute-strategies.http.status_code=KEEP_LAST"
})
class AggregationAutoConfigurationTest {

    @Autowired(required = false)
    private SpanAggregationEngine spanAggregationEngine;

    @Autowired
    private ApplicationContext context;

    @Autowired
    private GatewayProperties gatewayProperties;

    @Test
    @DisplayName("should load GatewayProperties with aggregation config")
    void shouldLoadGatewayProperties() {
        assertNotNull(gatewayProperties);
        assertNotNull(gatewayProperties.getAggregation());
        assertNotNull(gatewayProperties.getAggregation().getGroupByAttributes());
        assertEquals(2, gatewayProperties.getAggregation().getGroupByAttributes().size());
        assertTrue(gatewayProperties.getAggregation().getGroupByAttributes().contains("service.name"));
        assertTrue(gatewayProperties.getAggregation().getGroupByAttributes().contains("endpoint"));
    }

    @Test
    @DisplayName("should load SpanAggregationEngine bean")
    void shouldLoadSpanAggregationEngine() {
        assertNotNull(spanAggregationEngine, "SpanAggregationEngine bean should be created");
    }

    @Test
    @DisplayName("should create AggregationConfig with correct values")
    void shouldCreateAggregationConfig() {
        AggregationConfig config = context.getBean(AggregationConfig.class);
        assertNotNull(config);
        
        assertEquals(2, config.getGroupByAttributes().size());
        assertEquals(Duration.ofSeconds(30), config.getMaxWindowDuration());
        assertEquals("window.end", config.getEndWindowAttribute());
    }

    @Test
    @DisplayName("should register IWindower bean")
    void shouldRegisterIWindowerBean() {
        SpanAggregationEngine engine = context.getBean(SpanAggregationEngine.class);
        assertNotNull(engine);
        assertTrue(engine instanceof IWindower);
    }
}

@SpringBootTest
class AggregationAutoConfigurationDefaultTest {

    @Autowired(required = false)
    private SpanAggregationEngine spanAggregationEngine;

    @Test
    @DisplayName("should not create SpanAggregationEngine when disabled")
    void shouldNotCreateWhenDisabled() {
        assertNull(spanAggregationEngine, "SpanAggregationEngine should not be created when disabled");
    }
}
