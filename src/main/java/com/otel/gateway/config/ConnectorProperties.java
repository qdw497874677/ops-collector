package com.otel.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 连接器配置属性.
 *
 * <p>定义连接器组件的配置选项.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@ConfigurationProperties(prefix = "gateway.connector")
public final class ConnectorProperties {

    /** 是否启用连接器. */
    private boolean enabled = true;

    /**
     * 检查连接器是否启用.
     *
     * @return 是否启用
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * 设置连接器是否启用.
     *
     * @param en 是否启用
     */
    public void setEnabled(final boolean en) {
        this.enabled = en;
    }
}
