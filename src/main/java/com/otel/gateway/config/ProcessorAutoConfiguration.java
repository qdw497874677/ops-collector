package com.otel.gateway.config;

import com.otel.gateway.app.processor.BatchProcessorApp;
import com.otel.gateway.app.processor.FilterProcessorApp;
import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.MemoryLimiterProcessorAdapter;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.app.processor.ProcessorChainApp;
import com.otel.gateway.app.window.WindowEngineApp;
import com.otel.gateway.domain.model.DataPoint;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 处理器自动配置.
 *
 * <p>创建处理器链和相关组件.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties({
        GatewayProperties.class, ProcessorProperties.class})
public final class ProcessorAutoConfiguration {

    /** 网关配置. */
    private final GatewayProperties gatewayProperties;

    /** 处理器配置. */
    private final ProcessorProperties processorProps;

    /**
     * 构造配置.
     *
     * @param gwProps 网关配置
     * @param props 处理器配置
     */
    public ProcessorAutoConfiguration(final GatewayProperties gwProps,
            final ProcessorProperties props) {
        this.gatewayProperties = gwProps;
        this.processorProps = props;
    }

    /**
     * 创建内存限制处理器适配器.
     *
     * @return 适配器
     */
    @Bean
    @ConditionalOnProperty(
            prefix = "gateway.processor.memory-limiter",
            name = "enabled",
            havingValue = "true",
            matchIfMissing = true)
    public MemoryLimiterProcessorAdapter memoryLimiterProcessorAdapter() {
        ProcessorProperties.MemoryLimiter config =
                processorProps.getMemoryLimiter();
        return new MemoryLimiterProcessorAdapter(
                config.getMemoryLimitMiB(),
                config.getSoftLimitMiB(),
                config.getCheckIntervalMs());
    }

    /**
     * 创建处理器.
     *
     * @return 处理器
     */
    @Bean
    @ConditionalOnMissingBean
    public com.otel.gateway.app.service.IProcessor processor() {
        List<GatewayProperties.ProcessorConfig> processors =
                gatewayProperties.getProcessors();

        if (processors == null || processors.isEmpty()) {
            return new ProcessorChainApp(Collections.emptyList(), false);
        }

        GatewayProperties.ProcessorConfig firstConfig = processors.get(0);
        String firstType = firstConfig.getType();

        if ("chain".equalsIgnoreCase(firstType)) {
            return createProcessorChain(firstConfig);
        } else {
            com.otel.gateway.app.service.IProcessor proc =
                    createProcessor(firstConfig);
            if (proc == null) {
                throw new IllegalArgumentException(
                        "Processor type cannot be null or empty");
            }
            return proc;
        }
    }

    /**
     * 创建处理器.
     *
     * @param config 配置
     * @return 处理器
     */
    private com.otel.gateway.app.service.IProcessor createProcessor(
            final GatewayProperties.ProcessorConfig config) {
        String type = config.getType();

        if (type == null || type.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "Processor type cannot be null or empty");
        }

        switch (type.toLowerCase()) {
            case "batch":
                return new BatchProcessorApp(config);
            case "filter":
            case "attribute-filter":
                return new FilterProcessorApp(config);
            default:
                throw new IllegalArgumentException(
                        "Unknown processor type: " + type);
        }
    }

    /**
     * 创建处理器链.
     *
     * @param chainConfig 链配置
     * @return 处理器链
     */
    @SuppressWarnings("unchecked")
    private com.otel.gateway.app.service.IProcessor createProcessorChain(
            final GatewayProperties.ProcessorConfig chainConfig) {
        if (chainConfig.getConfig() == null
                || !chainConfig.getConfig().containsKey("processors")) {
            return new ProcessorChainApp(List.of(), false);
        }

        boolean shortCircuit =
                chainConfig.getConfig() != null
                        && chainConfig.getConfig().containsKey(
                                "short_circuit")
                        ? Boolean.parseBoolean(
                                chainConfig.getConfig()
                                        .get("short_circuit").toString())
                        : false;

        List<com.otel.gateway.app.service.IProcessor> processors =
                new ArrayList<>();

        Object processorsObj = chainConfig.getConfig().get("processors");

        if (processorsObj instanceof List) {
            List<Map<String, String>> processorRefs =
                    (List<Map<String, String>>) processorsObj;

            for (Map<String, String> ref : processorRefs) {
                String type = ref.get("type");
                if (type != null) {
                    GatewayProperties.ProcessorConfig subConfig =
                            new GatewayProperties.ProcessorConfig();
                    subConfig.setType(type);
                    subConfig.setName(ref.get("ref"));
                    subConfig.setConfig(new HashMap<>());
                    processors.add(createProcessor(subConfig));
                }
            }
        } else if (processorsObj instanceof Map) {
            Map<String, Map<String, String>> processorMap =
                    (Map<String, Map<String, String>>) processorsObj;

            for (Map.Entry<String, Map<String, String>> entry
                    : processorMap.entrySet()) {
                Map<String, String> ref = entry.getValue();
                String type = ref.get("type");
                if (type != null) {
                    GatewayProperties.ProcessorConfig subConfig =
                            new GatewayProperties.ProcessorConfig();
                    subConfig.setType(type);
                    subConfig.setName(ref.get("ref"));
                    subConfig.setConfig(new HashMap<>());
                    processors.add(createProcessor(subConfig));
                }
            }
        }

        return new ProcessorChainApp(processors, shortCircuit);
    }

    /**
     * 创建处理器链.
     *
     * @param processors 处理器列表
     * @return 处理器链
     */
    @Bean
    @ConditionalOnMissingBean(name = "processorChain")
    public IProcessor<DataPoint> processorChain(
            final List<IProcessor<DataPoint>> processors) {
        return new ProcessorChain<>(processors);
    }

    /**
     * 创建窗口引擎.
     *
     * @param procChain 处理器链
     * @return 窗口引擎
     */
    @Bean
    @ConditionalOnMissingBean
    public WindowEngineApp windowEngineApp(
            @Qualifier("processorChain")
            final IProcessor<DataPoint> procChain) {
        return new WindowEngineApp(procChain);
    }
}
