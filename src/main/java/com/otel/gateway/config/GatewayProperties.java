package com.otel.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 网关配置属性.
 *
 * <p>定义OpenTelemetry Gateway的配置选项.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
@ConfigurationProperties(prefix = "gateway")
@Validated
public final class GatewayProperties {


    /** 最大端口号. */
    private static final int MAX_PORT = 65535;

    /** 默认gRPC端口. */
    private static final int DEFAULT_GRPC_PORT = 4317;

    /** 默认HTTP端口. */
    private static final int DEFAULT_HTTP_PORT = 4318;

    /** 默认超时秒数. */
    private static final int DEFAULT_TIMEOUT_SECONDS = 60;

    /** 默认Redis端口. */
    private static final int DEFAULT_REDIS_PORT = 6379;

    /** 默认分区数量. */
    private static final int DEFAULT_PARTITION_COUNT = 16;

    /** 默认心跳间隔秒数. */
    private static final int DEFAULT_HEARTBEAT_INTERVAL_SECONDS = 5;

    /** 默认缓冲区大小. */
    private static final int DEFAULT_BUFFER_SIZE = 100000;

    /** 接收器配置. */
    private ReceiversConfig receivers = new ReceiversConfig();

    /** 窗口配置. */
    private WindowConfig window = new WindowConfig();

    /** WAL配置. */
    private WalConfig wal = new WalConfig();

    /** 处理器配置列表. */
    private List<ProcessorConfig> processors = new ArrayList<>();

    /** 导出器配置列表. */
    private List<ExporterConfig> exporters = new ArrayList<>();

    /** 聚合配置. */
    private AggregationPropertiesConfig aggregation =
        new AggregationPropertiesConfig();

    /** Position配置. */
    private PositionConfig position = new PositionConfig();

    /**
     * 获取接收器配置.
     *
     * @return 接收器配置
     */
    public ReceiversConfig getReceivers() {
        return receivers;
    }

    /**
     * 设置接收器配置.
     *
     * @param val 接收器配置
     */
    public void setReceivers(final ReceiversConfig val) {
        this.receivers = val;
    }

    /**
     * 获取窗口配置.
     *
     * @return 窗口配置
     */
    public WindowConfig getWindow() {
        return window;
    }

    /**
     * 设置窗口配置.
     *
     * @param val 窗口配置
     */
    public void setWindow(final WindowConfig val) {
        this.window = val;
    }

    /**
     * 获取WAL配置.
     *
     * @return WAL配置
     */
    public WalConfig getWal() {
        return wal;
    }

    /**
     * 设置WAL配置.
     *
     * @param val WAL配置
     */
    public void setWal(final WalConfig val) {
        this.wal = val;
    }

    /**
     * 获取处理器配置列表.
     *
     * @return 处理器配置列表
     */
    public List<ProcessorConfig> getProcessors() {
        return processors;
    }

    /**
     * 设置处理器配置列表.
     *
     * @param val 处理器配置列表
     */
    public void setProcessors(final List<ProcessorConfig> val) {
        this.processors = val;
    }

    /**
     * 获取导出器配置列表.
     *
     * @return 导出器配置列表
     */
    public List<ExporterConfig> getExporters() {
        return exporters;
    }

    /**
     * 设置导出器配置列表.
     *
     * @param val 导出器配置列表
     */
    public void setExporters(final List<ExporterConfig> val) {
        this.exporters = val;
    }

    /**
     * 获取聚合配置.
     *
     * @return 聚合配置
     */
    public AggregationPropertiesConfig getAggregation() {
        return aggregation;
    }

    /**
     * 设置聚合配置.
     *
     * @param val 聚合配置
     */
    public void setAggregation(final AggregationPropertiesConfig val) {
        this.aggregation = val;
    }

    /**
     * 获取Position配置.
     *
     * @return Position配置
     */
    public PositionConfig getPosition() {
        return position;
    }

    /**
     * 设置Position配置.
     *
     * @param val Position配置
     */
    public void setPosition(final PositionConfig val) {
        this.position = val;
    }

    /**
     * 接收器配置.
     */
    public static final class ReceiversConfig {

        /** OTLP配置. */
        private OtlpConfig otlp = new OtlpConfig();

        /**
         * 获取OTLP配置.
         *
         * @return OTLP配置
         */
        public OtlpConfig getOtlp() {
            return otlp;
        }

        /**
         * 设置OTLP配置.
         *
         * @param val OTLP配置
         */
        public void setOtlp(final OtlpConfig val) {
            this.otlp = val;
        }
    }

    /**
     * OTLP配置.
     */
    public static final class OtlpConfig {

        /** gRPC配置. */
        private GrpcConfig grpc = new GrpcConfig();

        /** HTTP配置. */
        private HttpConfig http = new HttpConfig();

        /**
         * 获取gRPC配置.
         *
         * @return gRPC配置
         */
        public GrpcConfig getGrpc() {
            return grpc;
        }

        /**
         * 设置gRPC配置.
         *
         * @param val gRPC配置
         */
        public void setGrpc(final GrpcConfig val) {
            this.grpc = val;
        }

        /**
         * 获取HTTP配置.
         *
         * @return HTTP配置
         */
        public HttpConfig getHttp() {
            return http;
        }

        /**
         * 设置HTTP配置.
         *
         * @param val HTTP配置
         */
        public void setHttp(final HttpConfig val) {
            this.http = val;
        }
    }

    /**
     * gRPC配置.
     */
    public static final class GrpcConfig {

        /** 端口号. */
        @Min(1)
        @Max(MAX_PORT)
        private int port = DEFAULT_GRPC_PORT;

        /**
         * 获取端口号.
         *
         * @return 端口号
         */
        public int getPort() {
            return port;
        }

        /**
         * 设置端口号.
         *
         * @param val 端口号
         */
        public void setPort(final int val) {
            this.port = val;
        }
    }

    /**
     * HTTP配置.
     */
    public static final class HttpConfig {

        /** 端口号. */
        @Min(1)
        @Max(MAX_PORT)
        private int port = DEFAULT_HTTP_PORT;

        /**
         * 获取端口号.
         *
         * @return 端口号
         */
        public int getPort() {
            return port;
        }

        /**
         * 设置端口号.
         *
         * @param val 端口号
         */
        public void setPort(final int val) {
            this.port = val;
        }
    }

    /**
     * 窗口配置.
     */
    public static final class WindowConfig {

        /** 窗口引擎配置. */
        private WindowEngineConfig engine = new WindowEngineConfig();

        /**
         * 获取窗口引擎配置.
         *
         * @return 窗口引擎配置
         */
        public WindowEngineConfig getEngine() {
            return engine;
        }

        /**
         * 设置窗口引擎配置.
         *
         * @param val 窗口引擎配置
         */
        public void setEngine(final WindowEngineConfig val) {
            this.engine = val;
        }
    }

    /**
     * 窗口引擎配置.
     */
    public static final class WindowEngineConfig {

        /** 引擎类型. */
        private String type = "session";

        /** Session窗口配置. */
        private SessionConfig session = new SessionConfig();

        /** 水位线配置. */
        private WatermarkConfig watermark = new WatermarkConfig();

        /** 处理配置. */
        private ProcessingConfig processing = new ProcessingConfig();

        /**
         * 获取引擎类型.
         *
         * @return 引擎类型
         */
        public String getType() {
            return type;
        }

        /**
         * 设置引擎类型.
         *
         * @param val 引擎类型
         */
        public void setType(final String val) {
            this.type = val;
        }

        /**
         * 获取Session窗口配置.
         *
         * @return Session窗口配置
         */
        public SessionConfig getSession() {
            return session;
        }

        /**
         * 设置Session窗口配置.
         *
         * @param val Session窗口配置
         */
        public void setSession(final SessionConfig val) {
            this.session = val;
        }

        /**
         * 获取水位线配置.
         *
         * @return 水位线配置
         */
        public WatermarkConfig getWatermark() {
            return watermark;
        }

        /**
         * 设置水位线配置.
         *
         * @param val 水位线配置
         */
        public void setWatermark(final WatermarkConfig val) {
            this.watermark = val;
        }

        /**
         * 获取处理配置.
         *
         * @return 处理配置
         */
        public ProcessingConfig getProcessing() {
            return processing;
        }

        /**
         * 设置处理配置.
         *
         * @param val 处理配置
         */
        public void setProcessing(final ProcessingConfig val) {
            this.processing = val;
        }
    }

    /**
     * Session窗口配置.
     */
    public static final class SessionConfig {

        /** 会话间隔. */
        private Duration gap = Duration.ofSeconds(DEFAULT_TIMEOUT_SECONDS);

        /** 最大窗口持续时间. */
        private Duration maxDuration = Duration.ofHours(1);

        /**
         * 获取会话间隔.
         *
         * @return 会话间隔
         */
        public Duration getGap() {
            return gap;
        }

        /**
         * 设置会话间隔.
         *
         * @param val 会话间隔
         */
        public void setGap(final Duration val) {
            this.gap = val;
        }

        /**
         * 获取最大窗口持续时间.
         *
         * @return 最大窗口持续时间
         */
        public Duration getMaxDuration() {
            return maxDuration;
        }

        /**
         * 设置最大窗口持续时间.
         *
         * @param val 最大窗口持续时间
         */
        public void setMaxDuration(final Duration val) {
            this.maxDuration = val;
        }
    }

    /**
     * 水位线配置.
     */
    public static final class WatermarkConfig {

        /** 允许延迟时间. */
        private Duration allowedLateness =
            Duration.ofSeconds(DEFAULT_TIMEOUT_SECONDS);

        /**
         * 获取允许延迟时间.
         *
         * @return 允许延迟时间
         */
        public Duration getAllowedLateness() {
            return allowedLateness;
        }

        /**
         * 设置允许延迟时间.
         *
         * @param val 允许延迟时间
         */
        public void setAllowedLateness(final Duration val) {
            this.allowedLateness = val;
        }
    }

    /**
     * 处理配置.
     */
    public static final class ProcessingConfig {

        /** 处理模式. */
        private String mode = "DIRECT";

        /**
         * 获取处理模式.
         *
         * @return 处理模式
         */
        public String getMode() {
            return mode;
        }

        /**
         * 设置处理模式.
         *
         * @param val 处理模式
         */
        public void setMode(final String val) {
            this.mode = val;
        }
    }

    /**
     * WAL配置.
     */
    public static final class WalConfig {

        /** 接收配置. */
        private ReceiveConfig receive = new ReceiveConfig();

        /** WAL类型. */
        private String type = "memory";

        /** Redis主机. */
        private String redisHost = "localhost";

        /** Redis端口. */
        private int redisPort = DEFAULT_REDIS_PORT;

        /** 键前缀. */
        private String keyPrefix = "wal";

        /** 分区数量. */
        private int partitionCount = DEFAULT_PARTITION_COUNT;

        /** 是否自动分区. */
        private boolean autoPartitioning = false;

        /** 实例ID. */
        private String instanceId;

        /** 实例集合键. */
        private String instanceSetKey = "wal:instances";

        /** 心跳间隔秒数. */
        private long heartbeatIntervalSeconds =
            DEFAULT_HEARTBEAT_INTERVAL_SECONDS;

        /**
         * 获取接收配置.
         *
         * @return 接收配置
         */
        public ReceiveConfig getReceive() {
            return receive;
        }

        /**
         * 设置接收配置.
         *
         * @param val 接收配置
         */
        public void setReceive(final ReceiveConfig val) {
            this.receive = val;
        }

        /**
         * 获取WAL类型.
         *
         * @return WAL类型
         */
        public String getType() {
            return type;
        }

        /**
         * 设置WAL类型.
         *
         * @param val WAL类型
         */
        public void setType(final String val) {
            this.type = val;
        }

        /**
         * 获取Redis主机.
         *
         * @return Redis主机
         */
        public String getRedisHost() {
            return redisHost;
        }

        /**
         * 设置Redis主机.
         *
         * @param val Redis主机
         */
        public void setRedisHost(final String val) {
            this.redisHost = val;
        }

        /**
         * 获取Redis端口.
         *
         * @return Redis端口
         */
        public int getRedisPort() {
            return redisPort;
        }

        /**
         * 设置Redis端口.
         *
         * @param val Redis端口
         */
        public void setRedisPort(final int val) {
            this.redisPort = val;
        }

        /**
         * 获取键前缀.
         *
         * @return 键前缀
         */
        public String getKeyPrefix() {
            return keyPrefix;
        }

        /**
         * 设置键前缀.
         *
         * @param val 键前缀
         */
        public void setKeyPrefix(final String val) {
            this.keyPrefix = val;
        }

        /**
         * 获取分区数量.
         *
         * @return 分区数量
         */
        public int getPartitionCount() {
            return partitionCount;
        }

        /**
         * 设置分区数量.
         *
         * @param val 分区数量
         */
        public void setPartitionCount(final int val) {
            this.partitionCount = val;
        }

        /**
         * 检查是否自动分区.
         *
         * @return 是否自动分区
         */
        public boolean isAutoPartitioning() {
            return autoPartitioning;
        }

        /**
         * 设置是否自动分区.
         *
         * @param val 是否自动分区
         */
        public void setAutoPartitioning(final boolean val) {
            this.autoPartitioning = val;
        }

        /**
         * 获取实例ID.
         *
         * @return 实例ID
         */
        public String getInstanceId() {
            return instanceId;
        }

        /**
         * 设置实例ID.
         *
         * @param val 实例ID
         */
        public void setInstanceId(final String val) {
            this.instanceId = val;
        }

        /**
         * 获取实例集合键.
         *
         * @return 实例集合键
         */
        public String getInstanceSetKey() {
            return instanceSetKey;
        }

        /**
         * 设置实例集合键.
         *
         * @param val 实例集合键
         */
        public void setInstanceSetKey(final String val) {
            this.instanceSetKey = val;
        }

        /**
         * 获取心跳间隔秒数.
         *
         * @return 心跳间隔秒数
         */
        public long getHeartbeatIntervalSeconds() {
            return heartbeatIntervalSeconds;
        }

        /**
         * 设置心跳间隔秒数.
         *
         * @param val 心跳间隔秒数
         */
        public void setHeartbeatIntervalSeconds(final long val) {
            this.heartbeatIntervalSeconds = val;
        }
    }

    /**
     * 接收配置.
     */
    public static final class ReceiveConfig {

        /** 接收类型. */
        private String type = "memory";

        /** 缓冲区大小. */
        private int bufferSize = DEFAULT_BUFFER_SIZE;

        /**
         * 获取接收类型.
         *
         * @return 接收类型
         */
        public String getType() {
            return type;
        }

        /**
         * 设置接收类型.
         *
         * @param val 接收类型
         */
        public void setType(final String val) {
            this.type = val;
        }

        /**
         * 获取缓冲区大小.
         *
         * @return 缓冲区大小
         */
        public int getBufferSize() {
            return bufferSize;
        }

        /**
         * 设置缓冲区大小.
         *
         * @param val 缓冲区大小
         */
        public void setBufferSize(final int val) {
            this.bufferSize = val;
        }
    }

    /**
     * 处理器配置.
     */
    public static final class ProcessorConfig {

        /** 处理器类型. */
        private String type;

        /** 处理器名称. */
        private String name;

        /** 处理器配置. */
        private Map<String, Object> config;

        /**
         * 获取处理器类型.
         *
         * @return 处理器类型
         */
        public String getType() {
            return type;
        }

        /**
         * 设置处理器类型.
         *
         * @param val 处理器类型
         */
        public void setType(final String val) {
            this.type = val;
        }

        /**
         * 获取处理器名称.
         *
         * @return 处理器名称
         */
        public String getName() {
            return name;
        }

        /**
         * 设置处理器名称.
         *
         * @param val 处理器名称
         */
        public void setName(final String val) {
            this.name = val;
        }

        /**
         * 获取处理器配置.
         *
         * @return 处理器配置
         */
        public Map<String, Object> getConfig() {
            return config;
        }

        /**
         * 设置处理器配置.
         *
         * @param val 处理器配置
         */
        public void setConfig(final Map<String, Object> val) {
            this.config = val;
        }
    }

    /**
     * 导出器配置.
     */
    public static final class ExporterConfig {

        /** 导出器类型. */
        private String type;

        /** 导出器名称. */
        private String name;

        /** 导出器配置. */
        private Map<String, Object> config;

        /** 端点地址. */
        private String endpoint;

        /** 超时时间. */
        private String timeout;

        /**
         * 获取导出器类型.
         *
         * @return 导出器类型
         */
        public String getType() {
            return type;
        }

        /**
         * 设置导出器类型.
         *
         * @param val 导出器类型
         */
        public void setType(final String val) {
            this.type = val;
        }

        /**
         * 获取导出器名称.
         *
         * @return 导出器名称
         */
        public String getName() {
            return name;
        }

        /**
         * 设置导出器名称.
         *
         * @param val 导出器名称
         */
        public void setName(final String val) {
            this.name = val;
        }

        /**
         * 获取导出器配置.
         *
         * @return 导出器配置
         */
        public Map<String, Object> getConfig() {
            return config;
        }

        /**
         * 设置导出器配置.
         *
         * @param val 导出器配置
         */
        public void setConfig(final Map<String, Object> val) {
            this.config = val;
        }

        /**
         * 获取端点地址.
         *
         * @return 端点地址
         */
        public String getEndpoint() {
            return endpoint;
        }

        /**
         * 设置端点地址.
         *
         * @param val 端点地址
         */
        public void setEndpoint(final String val) {
            this.endpoint = val;
        }

        /**
         * 获取超时时间.
         *
         * @return 超时时间
         */
        public String getTimeout() {
            return timeout;
        }

        /**
         * 设置超时时间.
         *
         * @param val 超时时间
         */
        public void setTimeout(final String val) {
            this.timeout = val;
        }
    }

    /**
     * 聚合属性配置.
     */
    public static final class AggregationPropertiesConfig {

        /** 分组属性列表. */
        private List<String> groupByAttributes = new ArrayList<>();

        /** 最大窗口持续时间. */
        private Duration maxWindowDuration =
            Duration.ofSeconds(DEFAULT_TIMEOUT_SECONDS);

        /** 结束窗口属性. */
        private String endWindowAttribute;

        /** 属性策略映射. */
        private Map<String, String> attributeStrategies = new HashMap<>();

        /**
         * 获取分组属性列表.
         *
         * @return 分组属性列表
         */
        public List<String> getGroupByAttributes() {
            return groupByAttributes;
        }

        /**
         * 设置分组属性列表.
         *
         * @param val 分组属性列表
         */
        public void setGroupByAttributes(final List<String> val) {
            this.groupByAttributes = val;
        }

        /**
         * 获取最大窗口持续时间.
         *
         * @return 最大窗口持续时间
         */
        public Duration getMaxWindowDuration() {
            return maxWindowDuration;
        }

        /**
         * 设置最大窗口持续时间.
         *
         * @param val 最大窗口持续时间
         */
        public void setMaxWindowDuration(final Duration val) {
            this.maxWindowDuration = val;
        }

        /**
         * 获取结束窗口属性.
         *
         * @return 结束窗口属性
         */
        public String getEndWindowAttribute() {
            return endWindowAttribute;
        }

        /**
         * 设置结束窗口属性.
         *
         * @param val 结束窗口属性
         */
        public void setEndWindowAttribute(final String val) {
            this.endWindowAttribute = val;
        }

        /**
         * 获取属性策略映射.
         *
         * @return 属性策略映射
         */
        public Map<String, String> getAttributeStrategies() {
            return attributeStrategies;
        }

        /**
         * 设置属性策略映射.
         *
         * @param val 属性策略映射
         */
        public void setAttributeStrategies(final Map<String, String> val) {
            this.attributeStrategies = val;
        }
    }

    /**
     * Position配置.
     */
    public static final class PositionConfig {

        /** 持久化类型. */
        private String persistence = "memory";

        /**
         * 获取持久化类型.
         *
         * @return 持久化类型
         */
        public String getPersistence() {
            return persistence;
        }

        /**
         * 设置持久化类型.
         *
         * @param val 持久化类型
         */
        public void setPersistence(final String val) {
            this.persistence = val;
        }
    }
}
