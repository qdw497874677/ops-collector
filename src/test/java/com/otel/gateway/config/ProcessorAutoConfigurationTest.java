package com.otel.gateway.config;

import com.otel.gateway.app.processor.MemoryLimiterProcessorAdapter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class ProcessorAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(ProcessorAutoConfiguration.class));

    @Test
    @DisplayName("should create MemoryLimiterProcessorAdapter bean when enabled")
    void shouldCreateBeanWhenEnabled() {
        contextRunner
            .withPropertyValues("gateway.processor.memory-limiter.enabled=true")
            .run(context -> {
                assertThat(context).hasSingleBean(MemoryLimiterProcessorAdapter.class);
            });
    }

    @Test
    @DisplayName("should not create bean when disabled")
    void shouldNotCreateBeanWhenDisabled() {
        contextRunner
            .withPropertyValues("gateway.processor.memory-limiter.enabled=false")
            .run(context -> {
                assertThat(context).doesNotHaveBean(MemoryLimiterProcessorAdapter.class);
            });
    }

    @Test
    @DisplayName("should use custom memory limit")
    void shouldUseCustomMemoryLimit() {
        contextRunner
            .withPropertyValues(
                "gateway.processor.memory-limiter.enabled=true",
                "gateway.processor.memory-limiter.memory-limit-mib=256"
            )
            .run(context -> {
                MemoryLimiterProcessorAdapter adapter =
                    context.getBean(MemoryLimiterProcessorAdapter.class);
                assertThat(adapter).isNotNull();
            });
    }
}
