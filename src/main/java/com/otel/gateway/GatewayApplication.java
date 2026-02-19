package com.otel.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * OpenTelemetry网关应用程序入口。
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@SpringBootApplication
public final class GatewayApplication {

    /** Spring应用上下文. */
    private static ConfigurableApplicationContext context;

    /** 私有构造函数，防止实例化. */
    private GatewayApplication() { }

    /**
     * 应用程序入口点。
     *
     * @param args 命令行参数
     */
    public static void main(String[] args) {
        context = SpringApplication.run(GatewayApplication.class, args);
    }

    /**
     * 停止应用程序。
     */
    public static void stop() {
        if (context != null) {
            SpringApplication.exit(context, () -> 0);
        }
    }
}
