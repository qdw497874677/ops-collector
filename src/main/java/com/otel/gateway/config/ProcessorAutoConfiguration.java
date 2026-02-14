package com.otel.gateway.config;

import com.otel.gateway.app.processor.BatchProcessorApp;
import com.otel.gateway.app.processor.FilterProcessorApp;
import com.otel.gateway.app.processor.ProcessorChainApp;
import com.otel.gateway.app.service.IProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 处理器自动配置类。
 *
 * <p>根据配置创建相应的处理器Bean，支持链式处理器。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@Configuration
@EnableConfigurationProperties(GatewayProperties.class
)
public class ProcessorAutoConfiguration {

    private final GatewayProperties properties;

    /**
     * 构造处理器自动配置。
     *
     * @param properties 网关属性配置
     */
    public ProcessorAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }

    /**
     * 创建处理器Bean。
     *
     * <p>根据配置类型创建相应的处理器：
     * <ul>
     *   <li>chain: 创建处理器链</li>
     *   <li>batch: 创建批处理器</li>
     *   <li>filter/attribute-filter: 创建过滤处理器</li>
     * </ul>
     *
     * @return 处理器实例
     */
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
            return createProcessor(firstConfig);
        }
    }
    
    /**
     * 创建单个处理器。
     *
     * @param config 处理器配置
     * @return 处理器实例
     */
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
    
    /**
     * 创建处理器链。
     *
     * @param chainConfig 链配置
     * @return 处理器链实例
     */
    private IProcessor createProcessorChain(GatewayProperties.ProcessorConfig chainConfig) {
        if (chainConfig.getConfig() == null || !chainConfig.getConfig().containsKey("processors")) {
            return new ProcessorChainApp(List.of(), false);
        }
        
        boolean shortCircuit = chainConfig.getConfig().containsKey("short_circuit") 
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
}
