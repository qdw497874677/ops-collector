package com.otel.gateway.config;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.SessionWindower;
import com.otel.gateway.app.window.Watermark;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class WindowAutoConfiguration {
    
    private final GatewayProperties properties;
    
    public WindowAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }
    
    @Bean
    public Watermark watermark() {
        var allowedLateness = properties.getWindow().getEngine().getWatermark().getAllowedLateness();
        return new Watermark(allowedLateness);
    }
    
    @Bean
    public IWindower sessionWindower(Watermark watermark) {
        var sessionConfig = properties.getWindow().getEngine().getSession();
        var gap = sessionConfig.getGap();
        
        return new SessionWindower(gap, watermark);
    }
}
