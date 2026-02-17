package com.otel.gateway.config;

import com.otel.gateway.app.processor.BatchProcessorApp;
import com.otel.gateway.app.processor.FilterProcessorApp;
import com.otel.gateway.app.processor.MemoryLimiterProcessorAdapter;
import com.otel.gateway.app.processor.ProcessorChainApp;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.app.window.IWindower;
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

@Configuration
@EnableConfigurationProperties({GatewayProperties.class, ProcessorProperties.class})
public class ProcessorAutoConfiguration {

    private final GatewayProperties properties;
    private final ProcessorProperties processorProperties;

    public ProcessorAutoConfiguration(GatewayProperties properties, ProcessorProperties processorProperties) {
        this.properties = properties;
        this.processorProperties = processorProperties;
    }

    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.processor.memory-limiter",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true
    )
    public MemoryLimiterProcessorAdapter memoryLimiterProcessorAdapter() {
        ProcessorProperties.MemoryLimiter config = processorProperties.getMemoryLimiter();
        return new MemoryLimiterProcessorAdapter(
            config.getMemoryLimitMiB(),
            config.getSoftLimitMiB(),
            config.getCheckIntervalMs()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    public IProcessor processor() {
        List<GatewayProperties.ProcessorConfig> processors = properties.getProcessors();

        if (processors == null || processors.isEmpty()) {
            return new ProcessorChainApp(Collections.emptyList(), false);
        }

        GatewayProperties.ProcessorConfig firstConfig = processors.get(0);
        String firstType = firstConfig.getType();

        if ("chain".equalsIgnoreCase(firstType)) {
            return createProcessorChain(firstConfig);
        } else {
            IProcessor processor = createProcessor(firstConfig);
            if (processor == null) {
                throw new IllegalArgumentException("Processor type cannot be null or empty");
            }
            return processor;
        }
    }
    
    private IProcessor createProcessor(GatewayProperties.ProcessorConfig config) {
        String type = config.getType();

        if (type == null || type.trim().isEmpty()) {
            throw new IllegalArgumentException("Processor type cannot be null or empty");
        }

        switch (type.toLowerCase()) {
            case "batch":
                return new BatchProcessorApp(config);
            case "filter":
            case "attribute-filter":
                return new FilterProcessorApp(config);
            default:
                throw new IllegalArgumentException("Unknown processor type: " + type);
        }
    }
    
    private IProcessor createProcessorChain(GatewayProperties.ProcessorConfig chainConfig) {
        if (chainConfig.getConfig() == null || !chainConfig.getConfig().containsKey("processors")) {
            return new ProcessorChainApp(List.of(), false);
        }

        boolean shortCircuit = chainConfig.getConfig() != null && chainConfig.getConfig().containsKey("short_circuit")
            ? Boolean.parseBoolean(chainConfig.getConfig().get("short_circuit").toString())
            : false;
        
        List<IProcessor> processors = new ArrayList<>();
        
        Object processorsObj = chainConfig.getConfig().get("processors");
        
        if (processorsObj instanceof List) {
            @SuppressWarnings("unchecked")
            List<Map<String, String>> processorRefs = (List<Map<String, String>>) processorsObj;
            
            for (Map<String, String> ref : processorRefs) {
                String type = ref.get("type");
                if (type != null) {
                    GatewayProperties.ProcessorConfig subConfig = new GatewayProperties.ProcessorConfig();
                    subConfig.setType(type);
                    subConfig.setName(ref.get("ref"));
                    subConfig.setConfig(new HashMap<>());
                    processors.add(createProcessor(subConfig));
                }
            }
        } else if (processorsObj instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Map<String, String>> processorMap = (Map<String, Map<String, String>>) processorsObj;
            
            for (Map.Entry<String, Map<String, String>> entry : processorMap.entrySet()) {
                Map<String, String> ref = entry.getValue();
                String type = ref.get("type");
                if (type != null) {
                    GatewayProperties.ProcessorConfig subConfig = new GatewayProperties.ProcessorConfig();
                    subConfig.setType(type);
                    subConfig.setName(ref.get("ref"));
                    subConfig.setConfig(new HashMap<>());
                    processors.add(createProcessor(subConfig));
                }
            }
        }
        
        return new ProcessorChainApp(processors, shortCircuit);
    }

    @Bean
    @ConditionalOnMissingBean(name = "processorChain")
    public com.otel.gateway.app.processor.IProcessor<DataPoint> processorChain(
            List<com.otel.gateway.app.processor.IProcessor<DataPoint>> processors) {
        return new ProcessorChain<>(processors);
    }

    @Bean
    @ConditionalOnMissingBean
    public WindowEngineApp windowEngineApp(@Qualifier("processorChain") com.otel.gateway.app.processor.IProcessor<DataPoint> processorChain) {
        return new WindowEngineApp(processorChain);
    }
}
