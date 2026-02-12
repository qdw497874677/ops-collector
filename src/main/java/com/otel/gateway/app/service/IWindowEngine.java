package com.otel.gateway.app.service;

import com.otel.gateway.domain.model.WindowedData;
import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;

/**
 * 窗口引擎接口
 * COLA: App层接口定义
 *
 * <p>该接口定义了流式窗口处理的核心操作，用于对数据流进行窗口化处理。</p>
 *
 * <h2>职责</h2>
 * <ul>
 *   <li>处理连续的数据流并生成窗口化结果</li>
 *   <li>维护水印位置以支持延迟数据处理</li>
 *   <li>提供优雅关闭机制</li>
 * </ul>
 *
 * <h2>使用示例</h2>
 * <pre>{@code
 * IWindowEngine engine = new WindowEngineImpl(config);
 * Flux<WindowedData> windowed = engine.process(dataStream);
 * windowed.subscribe(data -> System.out.println("Window: " + data));
 * }</pre>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IWindowEngine {
    /**
     * 处理数据流，返回窗口化后的数据
     *
     * <p>该方法接收一个数据点流，根据配置的窗口策略进行窗口化处理，
     * 并返回窗口化后的数据流。</p>
     *
     * <h3>参数验证</h3>
     * <ul>
     *   <li>stream 不能为 null，否则抛出 {@link IllegalArgumentException}</li>
     * </ul>
     *
     * <h3>行为特性</h3>
     * <ul>
     *   <li>支持背压（backpressure）</li>
     *   <li>按时间或数量触发窗口</li>
     *   <li>处理乱序数据（基于水印机制）</li>
     * </ul>
     *
     * @param stream 输入的数据流，不能为 null
     * @return 窗口化后的数据流，永远不会返回 null
     * @throws IllegalArgumentException 如果 stream 为 null
     */
    Flux<WindowedData> process(Flux<DataPoint> stream);

    /**
     * 获取当前水印位置
     *
     * <p>水印表示系统认为已完全处理的时间点。
     * 早于水印的数据被认为是迟到的，可能会被丢弃或做特殊处理。</p>
     *
     * <h3>返回值</h3>
     * <ul>
     *   <li>返回当前水印的时间戳（毫秒）</li>
     *   <li>如果引擎尚未启动，可能返回 0 或负数</li>
     * </ul>
     *
     * @return 当前水印位置的时间戳（毫秒）
     */
    long getCurrentWatermark();

    /**
     * 关闭窗口引擎
     *
     * <p>优雅地关闭窗口引擎，执行以下操作：</p>
     * <ul>
     *   <li>停止接收新数据</li>
     *   <li>触发所有活动窗口完成</li>
     *   <li>释放相关资源</li>
     * </ul>
     *
     * <h3>关闭保证</h3>
     * <ul>
     *   <li>已接收的数据会完成处理</li>
     *   <li>不会丢弃已触发的窗口</li>
     *   <li>幂等操作，多次调用安全</li>
     * </ul>
     *
     * @return 完成信号，永远不会返回 null
     */
    reactor.core.publisher.Mono<Void> close();
}
