package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;
import java.time.Duration;
import java.util.Objects;

/**
 * 批处理处理器
 * COLA: App层实现类
 * 
 * <p>该处理器通过将数据点批量处理来提高吞吐量。它会累积数据点直到达到批次大小或超时。</p>
 * 
 * <h2>批处理策略</h2>
 * <ul>
 *   <li>当累积的数据点数量达到 {@code maxBatchSize} 时，立即触发批次处理</li>
 *   <li>当等待时间达到 {@code maxWait} 时，触发批次处理（即使未达到批次大小）</li>
 *   <li>使用 Project Reactor 的 {@code bufferTimeout} 操作符实现</li>
 * </ul>
 * 
 * <h2>使用场景</h2>
 * <ul>
 *   <li>高吞吐量数据处理：批量减少处理开销</li>
 *   <li>需要平衡延迟和吞吐量的场景</li>
 *   <li>下游系统支持批量写入的场景</li>
 * </ul>
 * 
 * <h2>注意事项</h2>
 * <ul>
 *   <li>批处理会增加延迟，适用于对延迟不敏感但对吞吐量要求高的场景</li>
 *   <li>批次大小和超时需要根据具体场景调优</li>
 * </ul>
 * 
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 * @see IProcessor
 */
public class BatchProcessorApp implements IProcessor {
    private final Duration maxWait;
    private final int maxBatchSize;

    /**
     * 构造批处理处理器
     * 
     * @param maxWait 最大等待时间，超时后即使未达到批次大小也会触发处理
     * @param maxBatchSize 最大批次大小，达到此数量后立即触发处理
     * @throws IllegalArgumentException 如果 maxBatchSize 小于等于 0
     * @throws IllegalArgumentException 如果 maxWait 为 null 或负数
     */
    public BatchProcessorApp(Duration maxWait, int maxBatchSize) {
        try {
            this.maxWait = Objects.requireNonNull(maxWait, "maxWait cannot be null");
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
     * 处理数据流，应用批处理逻辑
     * 
     * <p>该方法使用 {@code bufferTimeout} 操作符来累积数据点：
     * <ul>
     *   <li>当收集到 {@code maxBatchSize} 个数据点时，立即发出批次</li>
     *   <li>当等待时间达到 {@code maxWait} 时，发出当前批次（即使未满）</li>
     *   <li>然后使用 {@code flatMap(Flux::fromIterable)} 将批次的 List<DataPoint> 转换回 Flux<DataPoint></li>
     * </ul>
     * 
     * @param input 输入数据流
     * @return 批处理后的数据流
     * @throws IllegalArgumentException 如果 input 为 null
     */
    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        try {
            Objects.requireNonNull(input, "input flux cannot be null");
        } catch (NullPointerException e) {
            throw new IllegalArgumentException("input flux cannot be null", e);
        }
        
        return input
                .bufferTimeout(maxBatchSize, maxWait)
                .flatMap(Flux::fromIterable);
    }
}
