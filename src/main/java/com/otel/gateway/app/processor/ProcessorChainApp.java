package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 处理器链路
 * COLA: App层实现类
 * 
 * <p>该类实现了处理器链模式，将多个处理器按顺序串联执行。每个处理器的输出将作为下一个处理器的输入，
 * 形成一个处理管道。</p>
 * 
 * <h2>执行模式</h2>
 * <ul>
 *   <li><b>正常模式</b> (shortCircuit=false): 所有处理器都会按顺序执行，无论前面处理器的结果如何</li>
 *   <li><b>短路模式</b> (shortCircuit=true): 当某个处理器返回空流或发生错误时，停止后续处理器的执行</li>
 * </ul>
 * 
 * <h2>使用场景</h2>
 * <ul>
 *   <li>数据处理管道编排</li>
 *   <li>多阶段数据转换</li>
 *   <li>条件性处理链</li>
 *   <li>动态配置处理器列表</li>
 * </ul>
 * 
 * <h2>线程安全性</h2>
 * <p>该类是线程安全的。处理器列表在构造时被防御性复制，确保不可变性。</p>
 * 
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 * @see IProcessor
 */
public class ProcessorChainApp implements IProcessor {
    private final List<IProcessor> processors;
    private final boolean shortCircuit;

    /**
     * 构造处理器链
     * 
     * @param processors 处理器列表，按执行顺序排列。不能为null，可以为空列表
     * @param shortCircuit 是否启用短路模式
     * @throws IllegalArgumentException 如果 processors 为 null
     */
    public ProcessorChainApp(List<IProcessor> processors, boolean shortCircuit) {
        Objects.requireNonNull(processors, "processors cannot be null");
        this.processors = Collections.unmodifiableList(new ArrayList<>(processors));
        this.shortCircuit = shortCircuit;
    }

    /**
     * 处理数据流，按顺序应用处理器链
     * 
     * <h3>正常模式</h3>
     * <p>当 {@code shortCircuit=false} 时，所有处理器都会按顺序执行：
     * <pre>
     * input -> processor1 -> processor2 -> ... -> processorN -> output
     * </pre>
     * 
     * <h3>短路模式</h3>
     * <p>当 {@code shortCircuit=true} 时，如果某个处理器返回空流或抛出异常，
     * 则停止执行后续处理器，直接返回当前结果：</p>
     * <pre>
     * input -> processor1 -> (empty/error) -> stop
     * </pre>
     * 
     * @param input 输入数据流，不能为 null
     * @return 经过处理器链处理后的数据流
     * @throws IllegalArgumentException 如果 input 为 null
     */
    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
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
    
    private Flux<DataPoint> processWithShortCircuit(Flux<DataPoint> input) {
        Flux<DataPoint> current = input;
        
        for (IProcessor processor : processors) {
            Flux<DataPoint> next = processor.process(current);
            
            final Flux<DataPoint> previous = current;
            final AtomicReference<Boolean> shouldStop = new AtomicReference<>(false);
            final AtomicReference<Boolean> hasError = new AtomicReference<>(false);
            
            List<DataPoint> dataPoints = next
                .collectList()
                .doOnNext(list -> {
                    if (list.isEmpty()) {
                        shouldStop.set(true);
                    }
                })
                .onErrorResume(e -> {
                    hasError.set(true);
                    return Mono.empty();
                })
                .block();
            
            if (hasError.get() || shouldStop.get()) {
                return next;
            }
            
            current = Flux.fromIterable(dataPoints);
        }
        
        return current;
    }

    /**
     * 获取处理器列表
     * 
     * @return 不可修改的处理器列表副本
     */
    public List<IProcessor> getProcessors() {
        return processors;
    }

    /**
     * 是否启用短路模式
     * 
     * @return true 表示启用短路模式，false 表示正常模式
     */
    public boolean isShortCircuit() {
        return shortCircuit;
    }
}
