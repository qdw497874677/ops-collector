package com.otel.gateway.config;

import com.otel.gateway.app.connector.ConnectorFactory;
import com.otel.gateway.app.connector.SpanToMetricConnector;
import com.otel.gateway.domain.connector.IConnector;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * 连接器自动配置类.
 *
 * <p>根据配置创建Span到Metric的连接器.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(ConnectorProperties.class)
@ConditionalOnProperty(prefix = "gateway.connector", name = "enabled",
        havingValue = "true", matchIfMissing = true)
public final class ConnectorAutoConfiguration {

    /**
     * 创建Span到Metric连接器Bean.
     *
     * @return SpanToMetricConnector实例
     */
    @Bean
    @ConditionalOnMissingBean
    public SpanToMetricConnector spanToMetricConnector() {
        return new SpanToMetricConnector();
    }

    /**
     * 创建连接器工厂Bean.
     *
     * @param connectors 连接器列表
     * @return ConnectorFactory实例
     */
    @Bean
    @ConditionalOnMissingBean
    public ConnectorFactory connectorFactory(
            final List<IConnector<?, ?>> connectors) {
        return new ConnectorFactory(connectors);
    }
}
