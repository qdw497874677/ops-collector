package com.otel.gateway.config;

import com.otel.gateway.app.connector.ConnectorFactory;
import com.otel.gateway.app.connector.SpanToMetricConnector;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(ConnectorProperties.class)
@ConditionalOnProperty(prefix = "gateway.connector", name = "enabled", havingValue = "true", matchIfMissing = true)
public class ConnectorAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public SpanToMetricConnector spanToMetricConnector() {
        return new SpanToMetricConnector();
    }

    @Bean
    @ConditionalOnMissingBean
    public ConnectorFactory connectorFactory() {
        return new ConnectorFactory(java.util.Collections.emptyList());
    }
}
