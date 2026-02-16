package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.model.Position;
import reactor.core.publisher.Flux;

import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * WAL (Write-Ahead Log) 接口
 * COLA: Infrastructure层接口定义
 *
 * <p>提供异步的写前日志功能，用于数据持久化和恢复。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IWAL {

    /**
     * 追加数据到WAL
     *
     * @param data 要追加的数据
     * @return 追加后的位置信息
     * @throws WALFullException 当WAL已满时抛出
     */
    CompletableFuture<Position> append(byte[] data);

    /**
     * 从指定位置读取WAL记录
     *
     * @param position 起始位置
     * @param limit 最大读取数量
     * @return 读取到的记录列表
     * @throws PositionNotFoundException 当指定位置不存在时抛出
     */
    CompletableFuture<List<Record>> read(Position position, int limit);

    /**
     * 确认已处理到指定位置
     *
     * <p>确认后，该位置之前的记录可以被清理。</p>
     *
     * @param position 确认的位置
     * @return 确认后的位置
     */
    CompletableFuture<Position> ack(Position position);

    /**
     * 保存状态到WAL
     *
     * @param key 状态键
     * @param state 状态数据
     * @return 完成信号
     */
    CompletableFuture<Void> saveState(String key, byte[] state);

    /**
     * 从WAL加载状态
     *
     * @param key 状态键
     * @return 状态数据，不存在时返回null
     */
    CompletableFuture<byte[]> loadState(String key);

    /**
     * 获取WAL已使用大小
     *
     * @return 已使用字节数
     */
    CompletableFuture<Long> getUsedSize();

    /**
     * 获取WAL最大容量
     *
     * @return 最大容量字节数
     */
    CompletableFuture<Long> getMaxSize();

    /**
     * 关闭WAL
     *
     * <p>关闭后无法再进行读写操作。</p>
     *
     * @return 完成信号
     */
    CompletableFuture<Void> close();

    /**
     * 获取WAL健康状态
     *
     * @return 健康状态信息
     */
    CompletableFuture<HealthStatus> health();

    /**
     * 读取所有WAL记录
     *
     * <p>从位置0开始读取所有记录，返回响应式流。</p>
     *
     * @return 所有记录的响应式流
     */
    Flux<Record> readAll();
}
