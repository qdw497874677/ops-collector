package com.otel.gateway.app.service;

import com.otel.gateway.domain.model.WindowedData;
import reactor.core.publisher.Mono;

/**
 * 导出器接口
 * 将窗口化数据导出到外部系统（SQLite、文件、Kafka等）
 * 
 * <h2>职责</h2>
 * <ul>
 *   <li>接收WindowedData并导出到外部系统</li>
 *   <li>异步处理，不阻塞主流程</li>
 *   <li>错误处理：导出失败不影响主流程</li>
 * </ul>
 * 
 * <h2>实现示例</h2>
 * <ul>
 *   <li>SQLiteExporter - 导出到SQLite数据库</li>
 *   <li>FileExporter - 导出到文件</li>
 *   <li>KafkaExporter - 导出到Kafka</li>
 *   <li>HttpExporter - 通过HTTP发送</li>
 * </ul>
 */
public interface IExporter {
    /**
     * 获取导出器名称
     * @return 导出器名称（如 "logging", "sqlite"）
     */
    String getName();
    
    /**
     * 导出窗口化数据
     * @param windowed 窗口化数据
     * @return 导出成功
     */
    Mono<Boolean> export(WindowedData windowed);
}
