package com.otel.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import static org.junit.jupiter.api.Assertions.*;

class GatewayApplicationTest {
    
    @Test
    void testApplicationStarts() {
        // Verify application can start (no exception)
        assertDoesNotThrow(() -> {
            var context = new SpringApplicationBuilder(GatewayApplication.class)
                .properties("spring.main.web-application-type=none")
                .run();
            context.close();
        });
    }
}