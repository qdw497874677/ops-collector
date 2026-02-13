package com.otel.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

@SpringBootApplication
public class GatewayApplication {
    
    private static ConfigurableApplicationContext context;
    
    public static void main(String[] args) {
        context = SpringApplication.run(GatewayApplication.class, args);
    }
    
    public static void stop() {
        if (context != null) {
            SpringApplication.exit(context, () -> 0);
        }
    }
}