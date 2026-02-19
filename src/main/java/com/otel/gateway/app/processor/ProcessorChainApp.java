package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * 处理器链路.
 * COLA: App层实现类.
 *
 * <p>该类实现了处理器链模式，将多个处理器按顺序串联执行.
 * 每个处理器的输出将作为下一个处理器的输入.</p>
 *
 * <h2>执行模式</h2>
 * <ul>
 *   <li><b>正常模式</b>: 所有处理器都会按顺序执行</li>
 *   <li><b>短路模式</b>: 当某个处理器返回空流或发生错误时，
 *       停止后续处理器的执行</li>
 * </ul>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 * @see IProcessor
 */
public final class ProcessorChainApp implements IProcessor {

    private final List<IProcessor> processors;
    private final boolean shortCircuit;

    /**
     * 构造处理器链.
     *
     * @param processors 处理器列表，按执行顺序排列
     * @param shortCircuit 是否启用短路模式
     * @throws IllegalArgumentException 如果 processors 为 null
     */
    public ProcessorChainApp(final List<IProcessor> processors,
            final boolean shortCircuit) {
        Objects.requireNonNull(processors, "processors cannot be null");
        this.processors = Collections.unmodifiableList(
                new ArrayList<>(processors));
        this.shortCircuit = shortCircuit;
    }

    /**
     * 处理数据流，按顺序应用处理器链.
     *
     * @param input 输入数据流
     * @return 经过处理器链处理后的数据流
     * @throws IllegalArgumentException 如果 input 为 null
     */
    @Override
    public Flux<DataPoint> process(final Flux<DataPoint> input) {
        Objects.requireNonNull(input, "input flux cannot be null");

        if (!shortCircuit) {
            Flux<DataPoint> current = input;
            for (IProcessor processor : processors) {
                current = processor.process(current);
            }
            return current;
        }

        return processWithShortCircuit(input);
    }

    private Flux<DataPoint> processWithShortCircuit(
            final Flux<DataPoint> input) {
        return processWithShortCircuitRecursive(input, 0);
    }

    private Flux<DataPoint> processWithShortCircuitRecursive(
            final Flux<DataPoint> input, final int index) {
        if (index >= processors.size()) {
            return input;
        }

        IProcessor processor = processors.get(index);
        return processor.process(input)
            .collectList()
            .flatMapMany(list -> {
                if (list.isEmpty()) {
                    return Flux.empty();
                }
                if (index + 1 >= processors.size()) {
                    return Flux.fromIterable(list);
                }
                return processWithShortCircuitRecursive(
                        Flux.fromIterable(list), index + 1);
            });
    }

    /**
     * 获取处理器列表.
     *
     * @return 不可修改的处理器列表副本
     */
    public List<IProcessor> getProcessors() {
        return processors;
    }

    /**
     * 是否启用短路模式.
     *
     * @return true 表示启用短路模式，false 表示正常模式
     */
    public boolean isShortCircuit() {
        return shortCircuit;
    }
}
