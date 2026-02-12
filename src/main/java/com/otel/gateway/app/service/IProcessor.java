package com.otel.gateway.app.service;

import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;

/**
 * 处理器接口
 * COLA: App层接口定义
 *
 * <p>该接口定义了数据流处理的核心操作，用于对流式数据进行转换和处理。</p>
 *
 * <h2>职责</h2>
 * <ul>
 *   <li>接收并处理连续的数据点流</li>
 *   <li>对数据进行转换、过滤或聚合</li>
 *   <li>返回处理后的数据流</li>
 * </ul>
 *
 * <h2>使用示例</h2>
 * <pre>{@code
 * IProcessor processor = serviceProvider.getProcessor();
 * Flux<DataPoint> processed = processor.process(dataStream);
 * processed.subscribe(data -> System.out.println("Processed: " + data));
 * }</pre>
 *
 * <h2>线程安全性</h2>
 * <p>该接口的实现应该是线程安全的。支持多次并发调用 process() 方法。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IProcessor {
    /**
     * 处理数据流
     *
     * <p>该方法接收一个数据点流，根据具体处理逻辑对数据进行转换、过滤或聚合，
     * 并返回处理后的数据流。</p>
     *
     * <h3>参数验证</h3>
     * <ul>
     *   <li>input 不能为 null，否则抛出 {@link IllegalArgumentException}</li>
     * </ul>
     *
     * <h3>行为特性</h3>
     * <ul>
     *   <li>支持背压（backpressure）- 具体背压策略由实现类决定</li>
     *   <li>保持流式处理的非阻塞特性</li>
     *   <li>支持响应式编程模型</li>
     * </ul>
     *
     * @param input 输入数据流，不能为 null
     * @return 处理后的数据流，永远不会返回 null
     * @throws IllegalArgumentException 如果 input 为 null
     */
    Flux<DataPoint> process(Flux<DataPoint> input);
}
