package com.otel.gateway.domain.repository;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Trace存储接口.
 * 用于持久化trace数据（测试、调试）
 */
public interface ITraceStorage {
    /**
     * 保存trace数据.
     *
     * @param traceId 追踪ID
     * @param spanData span数据
     * @return 保存成功
     */
    Mono<Boolean> save(String traceId, byte[] spanData);

    /**
     * 查询trace.
     *
     * @param traceId 追踪ID
     * @return span数据
     */
    Mono<byte[]> get(String traceId);

    /**
     * 列出所有trace IDs.
     *
     * @return trace ID列表
     */
    Flux<String> listTraces();

    /**
     * 删除trace.
     *
     * @param traceId 追踪ID
     * @return 删除成功
     */
    Mono<Boolean> delete(String traceId);
}
