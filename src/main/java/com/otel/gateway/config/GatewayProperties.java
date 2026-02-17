package com.otel.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Gateway configuration properties.
 * <p>
 * Configuration properties for the OpenTelemetry Gateway, including WAL 
 * settings.
 * </p>
 */
@ConfigurationProperties(prefix = "gateway")
@Validated
public class GatewayProperties {
    
    private ReceiversConfig receivers = new ReceiversConfig();
    private WindowConfig window = new WindowConfig();
    private WalConfig wal = new WalConfig();
    private List<ProcessorConfig> processors = new ArrayList<>();
    private List<ExporterConfig> exporters = new ArrayList<>();
    private AggregationPropertiesConfig aggregation = 
        new AggregationPropertiesConfig();
    private PositionConfig position = new PositionConfig();
    
    public ReceiversConfig getReceivers() { return receivers; }
    public void setReceivers(final ReceiversConfig receivers) { 
        this.receivers = receivers; 
    }
    
    public WindowConfig getWindow() { return window; }
    public void setWindow(final WindowConfig window) { 
        this.window = window; 
    }
    
    public WalConfig getWal() { return wal; }
    public void setWal(final WalConfig wal) { this.wal = wal; }
    
    public List<ProcessorConfig> getProcessors() { return processors; }
    public void setProcessors(final List<ProcessorConfig> processors) { 
        this.processors = processors; 
    }
    
    public List<ExporterConfig> getExporters() { return exporters; }
    public void setExporters(final List<ExporterConfig> exporters) { 
        this.exporters = exporters; 
    }
    
    public AggregationPropertiesConfig getAggregation() { return aggregation; }
    public void setAggregation(final AggregationPropertiesConfig aggregation) { 
        this.aggregation = aggregation; 
    }
    
    public PositionConfig getPosition() { return position; }
    public void setPosition(final PositionConfig position) { 
        this.position = position; 
    }
    
    public static class ReceiversConfig {
        private OtlpConfig otlp = new OtlpConfig();
        public OtlpConfig getOtlp() { return otlp; }
        public void setOtlp(final OtlpConfig otlp) { this.otlp = otlp; }
    }
    
    public static class OtlpConfig {
        private GrpcConfig grpc = new GrpcConfig();
        private HttpConfig http = new HttpConfig();
        public GrpcConfig getGrpc() { return grpc; }
        public void setGrpc(final GrpcConfig grpc) { this.grpc = grpc; }
        public HttpConfig getHttp() { return http; }
        public void setHttp(final HttpConfig http) { this.http = http; }
    }
    
    public static class GrpcConfig {
        @Min(1)
        @Max(65535)
        private int port = 4317;
        public int getPort() { return port; }
        public void setPort(final int port) { this.port = port; }
    }
    
    public static class HttpConfig {
        @Min(1)
        @Max(65535)
        private int port = 4318;
        public int getPort() { return port; }
        public void setPort(final int port) { this.port = port; }
    }
    
    public static class WindowConfig {
        private WindowEngineConfig engine = new WindowEngineConfig();
        public WindowEngineConfig getEngine() { return engine; }
        public void setEngine(final WindowEngineConfig engine) { 
            this.engine = engine; 
        }
    }
    
    public static class WindowEngineConfig {
        private String type = "session";
        private SessionConfig session = new SessionConfig();
        private WatermarkConfig watermark = new WatermarkConfig();
        private ProcessingConfig processing = new ProcessingConfig();
        public String getType() { return type; }
        public void setType(final String type) { this.type = type; }
        public SessionConfig getSession() { return session; }
        public void setSession(final SessionConfig session) { 
            this.session = session; 
        }
        public WatermarkConfig getWatermark() { return watermark; }
        public void setWatermark(final WatermarkConfig watermark) { 
            this.watermark = watermark; 
        }
        public ProcessingConfig getProcessing() { return processing; }
        public void setProcessing(final ProcessingConfig processing) { 
            this.processing = processing; 
        }
    }
    
    public static class SessionConfig {
        private Duration gap = Duration.ofSeconds(60);
        private Duration maxDuration = Duration.ofHours(1);
        public Duration getGap() { return gap; }
        public void setGap(final Duration gap) { this.gap = gap; }
        public Duration getMaxDuration() { return maxDuration; }
        public void setMaxDuration(final Duration maxDuration) { 
            this.maxDuration = maxDuration; 
        }
    }
    
    public static class WatermarkConfig {
        private Duration allowedLateness = Duration.ofSeconds(60);
        public Duration getAllowedLateness() { return allowedLateness; }
        public void setAllowedLateness(final Duration allowedLateness) { 
            this.allowedLateness = allowedLateness; 
        }
    }
    
    public static class ProcessingConfig {
        private String mode = "DIRECT";
        public String getMode() { return mode; }
        public void setMode(final String mode) { this.mode = mode; }
    }
    
    public static class WalConfig {
        private ReceiveConfig receive = new ReceiveConfig();
        
        private String type = "memory";
        private String redisHost = "localhost";
        private int redisPort = 6379;
        private String keyPrefix = "wal";
        private int partitionCount = 16;
        
        private boolean autoPartitioning = false;
        private String instanceId;
        private String instanceSetKey = "wal:instances";
        private long heartbeatIntervalSeconds = 5;
        
        public ReceiveConfig getReceive() { return receive; }
        public void setReceive(final ReceiveConfig receive) { 
            this.receive = receive; 
        }
        
        public String getType() { return type; }
        public void setType(final String type) { this.type = type; }
        
        public String getRedisHost() { return redisHost; }
        public void setRedisHost(final String redisHost) { 
            this.redisHost = redisHost; 
        }
        
        public int getRedisPort() { return redisPort; }
        public void setRedisPort(final int redisPort) { 
            this.redisPort = redisPort; 
        }
        
        public String getKeyPrefix() { return keyPrefix; }
        public void setKeyPrefix(final String keyPrefix) { 
            this.keyPrefix = keyPrefix; 
        }
        
        public int getPartitionCount() { return partitionCount; }
        public void setPartitionCount(final int partitionCount) { 
            this.partitionCount = partitionCount; 
        }
        
        public boolean isAutoPartitioning() { return autoPartitioning; }
        public void setAutoPartitioning(final boolean autoPartitioning) {
            this.autoPartitioning = autoPartitioning;
        }
        
        public String getInstanceId() { return instanceId; }
        public void setInstanceId(final String instanceId) {
            this.instanceId = instanceId;
        }
        
        public String getInstanceSetKey() { return instanceSetKey; }
        public void setInstanceSetKey(final String instanceSetKey) {
            this.instanceSetKey = instanceSetKey;
        }
        
        public long getHeartbeatIntervalSeconds() { 
            return heartbeatIntervalSeconds; 
        }
        public void setHeartbeatIntervalSeconds(
                final long heartbeatIntervalSeconds) {
            this.heartbeatIntervalSeconds = heartbeatIntervalSeconds;
        }
    }
    
    public static class ReceiveConfig {
        private String type = "memory";
        private int bufferSize = 100000;
        public String getType() { return type; }
        public void setType(final String type) { this.type = type; }
        public int getBufferSize() { return bufferSize; }
        public void setBufferSize(final int bufferSize) { 
            this.bufferSize = bufferSize; 
        }
    }
    
    public static class ProcessorConfig {
        private String type;
        private String name;
        private Map<String, Object> config;
        public String getType() { return type; }
        public void setType(final String type) { this.type = type; }
        public String getName() { return name; }
        public void setName(final String name) { this.name = name; }
        public Map<String, Object> getConfig() { return config; }
        public void setConfig(final Map<String, Object> config) { 
            this.config = config; 
        }
    }
    
    public static class ExporterConfig {
        private String type;
        private String name;
        private Map<String, Object> config;
        
        private String endpoint;
        private String timeout;
        
        public String getType() { return type; }
        public void setType(final String type) { this.type = type; }
        
        public String getName() { return name; }
        public void setName(final String name) { this.name = name; }
        
        public Map<String, Object> getConfig() { return config; }
        public void setConfig(final Map<String, Object> config) { 
            this.config = config; 
        }
        
        public String getEndpoint() { return endpoint; }
        public void setEndpoint(final String endpoint) { 
            this.endpoint = endpoint; 
        }
        
        public String getTimeout() { return timeout; }
        public void setTimeout(final String timeout) { this.timeout = timeout; }
    }
    
    public static class AggregationPropertiesConfig {
        private List<String> groupByAttributes = new ArrayList<>();
        private Duration maxWindowDuration = Duration.ofSeconds(60);
        private String endWindowAttribute;
        private Map<String, String> attributeStrategies = new HashMap<>();
        
        public List<String> getGroupByAttributes() { 
            return groupByAttributes; 
        }
        public void setGroupByAttributes(
                final List<String> groupByAttributes) { 
            this.groupByAttributes = groupByAttributes; 
        }
        
        public Duration getMaxWindowDuration() { return maxWindowDuration; }
        public void setMaxWindowDuration(final Duration maxWindowDuration) { 
            this.maxWindowDuration = maxWindowDuration; 
        }
        
        public String getEndWindowAttribute() { return endWindowAttribute; }
        public void setEndWindowAttribute(final String endWindowAttribute) { 
            this.endWindowAttribute = endWindowAttribute; 
        }
        
        public Map<String, String> getAttributeStrategies() { 
            return attributeStrategies; 
        }
        public void setAttributeStrategies(
                final Map<String, String> attributeStrategies) { 
            this.attributeStrategies = attributeStrategies; 
        }
    }
    
    public static class PositionConfig {
        private String persistence = "memory";
        public String getPersistence() { return persistence; }
        public void setPersistence(final String persistence) { 
            this.persistence = persistence; 
        }
    }
}
