package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.config.GatewayProperties;
import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * 批处理处理器.
 * COLA: App层实现类.
 *
 * <p>该处理器通过将数据点批量处理来提高吞吐量.
 * 它会累积数据点直到达到批次大小或超时.</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 * @see IProcessor
 */
public final class BatchProcessorApp implements IProcessor {

    /** 默认等待秒数. */
    private static final int DEFAULT_WAIT_SECONDS = 5;

    /** 默认批次大小. */
    private static final int DEFAULT_BATCH_SIZE = 1000;

    /** 毫秒转秒除数. */
    private static final int MS_PER_SECOND = 1000;

    private final Duration maxWait;
    private final int maxBatchSize;

    /**
     * 构造批处理处理器（通过配置）.
     *
     * @param config 处理器配置
     * @throws IllegalArgumentException 如果 config 为 null
     */
    public BatchProcessorApp(final GatewayProperties.ProcessorConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        if (config.getConfig() == null) {
            throw new IllegalArgumentException("config config cannot be null");
        }

        Map<String, Object> configMap = config.getConfig();

        int maxWaitSeconds = configMap.containsKey("max_wait")
            ? parseDurationSeconds(configMap.get("max_wait").toString())
            : DEFAULT_WAIT_SECONDS;

        this.maxBatchSize = configMap.containsKey("max_batch_size")
            ? Integer.parseInt(configMap.get("max_batch_size").toString())
            : DEFAULT_BATCH_SIZE;

        this.maxWait = Duration.ofSeconds(maxWaitSeconds);

        if (maxBatchSize <= 0) {
            throw new IllegalArgumentException("maxBatchSize must be positive");
        }
        if (maxWait.isNegative() || maxWait.isZero()) {
            throw new IllegalArgumentException("maxWait must be positive");
        }
    }

    /**
     * 构造批处理处理器.
     *
     * @param maxWait 最大等待时间
     * @param maxBatchSize 最大批次大小
     * @throws IllegalArgumentException 如果 maxBatchSize 小于等于 0
     * @throws IllegalArgumentException 如果 maxWait 为 null 或负数
     */
    public BatchProcessorApp(final Duration maxWait, final int maxBatchSize) {
        try {
            this.maxWait = Objects.requireNonNull(maxWait,
                    "maxWait cannot be null");
        } catch (NullPointerException e) {
            throw new IllegalArgumentException("maxWait cannot be null", e);
        }
        if (maxBatchSize <= 0) {
            throw new IllegalArgumentException("maxBatchSize must be positive");
        }
        if (maxWait.isNegative() || maxWait.isZero()) {
            throw new IllegalArgumentException("maxWait must be positive");
        }
        this.maxBatchSize = maxBatchSize;
    }

    /**
     * 获取处理器配置.
     *
     * @return 处理器配置
     */
    public GatewayProperties.ProcessorConfig getConfig() {
        GatewayProperties.ProcessorConfig cfg =
                new GatewayProperties.ProcessorConfig();
        cfg.setName("batch");
        cfg.setType("batch");
        cfg.setConfig(Map.of(
            "max_wait", maxWait.getSeconds(),
            "max_batch_size", maxBatchSize
        ));
        return cfg;
    }

    /**
     * 处理数据流，应用批处理逻辑.
     *
     * @param input 输入数据流
     * @return 批处理后的数据流
     * @throws IllegalArgumentException 如果 input 为 null
     */
    @Override
    public Flux<DataPoint> process(final Flux<DataPoint> input) {
        try {
            Objects.requireNonNull(input, "input flux cannot be null");
        } catch (NullPointerException e) {
            throw new IllegalArgumentException(
                    "input flux cannot be null", e);
        }

        return input
                .bufferTimeout(maxBatchSize, maxWait)
                .flatMap(Flux::fromIterable);
    }

    private int parseDurationSeconds(final String value) {
        if (value == null || value.isEmpty()) {
            return DEFAULT_WAIT_SECONDS;
        }

        String trimmed = value.trim().toLowerCase();

        try {
            if (trimmed.endsWith("s")) {
                return Integer.parseInt(
                        trimmed.substring(0, trimmed.length() - 1));
            } else if (trimmed.endsWith("ms")) {
                return Integer.parseInt(
                        trimmed.substring(0, trimmed.length() - 2))
                        / MS_PER_SECOND;
            } else {
                return Integer.parseInt(trimmed);
            }
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Invalid duration format: " + trimmed
                    + ". Expected format: 5s, 5000ms, or 5", e);
        }
    }
}
