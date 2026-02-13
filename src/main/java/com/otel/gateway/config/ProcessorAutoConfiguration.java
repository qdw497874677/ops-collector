package com.otel.gateway.config;

import com.otel.gateway.app.processor.BatchProcessorApp;
import com.otel.gateway.app.processor.FilterProcessorApp;
import com.otel.gateway.app.processor.ProcessorChainApp;
import com.otel.gateway.app.service.IProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.Map;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class ProcessorAutoConfiguration {
    
    private final GatewayProperties properties;
    
    public ProcessorAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }
    
    @Bean
    @ConditionalOnMissingBean
    public IProcessor processor() {
        List<GatewayProperties.ProcessorConfig> processors = properties.getProcessors();
        
        if (processors == null || processors.isEmpty()) {
            return null;
        }
        
        GatewayProperties.ProcessorConfig firstConfig = processors.get(0);
        String firstType = firstConfig.getType();
        
        if ("chain".equalsIgnoreCase(firstType)) {
            return createProcessorChain(firstConfig);
        } else {
            return createProcessor(firstConfig);
        }
    }
    
    private IProcessor createProcessor(GatewayProperties.ProcessorConfig config) {
        String type = config.getType();
        
        if (type == null || type.trim().isEmpty()) {
            return null;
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
        
        @SuppressWarnings("unchecked")
        List<Map<String, String>> processorRefs = (List<Map<String, String>>) chainConfig.getConfig().get("processors");
        
        if (processorRefs == null || processorRefs.isEmpty()) {
            return new ProcessorChainApp(List.of(), false);
        }
        
        boolean shortCircuit = chainConfig.getConfig().containsKey("short_circuit") 
            ? Boolean.parseBoolean(chainConfig.getConfig().get("short_circuit").toString())
            : false;
        
        List<IProcessor> processors = List.of();
        
        return new ProcessorChainApp(processors, shortCircuit);
    }
}
