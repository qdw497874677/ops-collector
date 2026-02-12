package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;
import java.util.function.Predicate;

/**
 * 过滤处理器
 * COLA: App层实现类
 *
 * <p>该处理器基于给定的断言(Predicate)过滤数据流中的数据点。只有满足断言条件的数据点才会被传递到下游。</p>
 *
 * <h2>功能特性</h2>
 * <ul>
 *   <li>支持任意自定义过滤条件</li>
 *   <li>基于Predicate函数式接口实现灵活过滤</li>
 *   <li>保持响应式流的非阻塞特性</li>
 *   <li>支持背压处理</li>
 * </ul>
 *
 * <h2>使用示例</h2>
 * <pre>{@code
 * // 创建过滤处理器：只保留包含特定属性的数据点
 * Predicate<DataPoint> hasServiceName = dp -> dp.getAttributes().containsKey("service.name");
 * IProcessor filter = new FilterProcessorApp(hasServiceName);
 *
 * // 应用过滤
 * Flux<DataPoint> filtered = filter.process(dataStream);
 *
 * // 创建更复杂的过滤条件
 * Predicate<DataPoint> highValue = dp -> dp.getTimestamp() > 1000;
 * IProcessor timeFilter = new FilterProcessorApp(highValue);
 * }</pre>
 *
 * <h2>线程安全性</h2>
 * <p>该类是线程安全的。Predicate对象应该在构造时正确处理并发访问。</p>
 *
 * <h2>COLA架构定位</h2>
 * <p>位于App层，负责实现具体的处理逻辑，作为领域模型和外部接口之间的适配器。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 * @see IProcessor
 * @see Predicate
 * @see DataPoint
 */
public class FilterProcessorApp implements IProcessor {
    
    private final Predicate<DataPoint> predicate;

    /**
     * 构造一个过滤处理器
     *
     * <p>使用指定的断言来过滤数据流。只有满足断言测试的数据点才会被传递。</p>
     *
     * @param predicate 用于测试每个数据点的断言，不能为 null
     * @throws IllegalArgumentException 如果 predicate 为 null
     */
    public FilterProcessorApp(Predicate<DataPoint> predicate) {
        if (predicate == null) {
            throw new IllegalArgumentException("Predicate cannot be null");
        }
        this.predicate = predicate;
    }

    /**
     * 处理输入数据流，过滤出满足条件的数据点
     *
     * <p>该方法对输入流中的每个数据点应用构造时提供的断言。
     * 只有断言返回true的数据点才会被传递到输出流。</p>
     *
     * <h3>处理特性</h3>
     * <ul>
     *   <li>非阻塞操作：使用Project Reactor的Flux.filter实现</li>
     *   <li>背压支持：遵循响应式流规范</li>
     *   <li>惰性求值：只有在订阅时才会开始过滤</li>
     * </ul>
     *
     * @param input 输入数据流，不能为 null
     * @return 过滤后的数据流，永远不会返回 null
     * @throws IllegalArgumentException 如果 input 为 null
     */
    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        if (input == null) {
            throw new IllegalArgumentException("Input flux cannot be null");
        }
        return input.filter(predicate);
    }
}
