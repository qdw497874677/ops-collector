package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.app.window.WindowedDataSerializer;
import com.otel.gateway.domain.model.WindowedData;
import com.otel.gateway.domain.repository.ITraceStorage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * SQLite导出器
 * 将WindowedData序列化后导出到SQLite数据库
 *
 * <h2>职责</h2>
 * <ul>
 *   <li>序列化WindowedData为byte[]</li>
 *   <li>调用ITraceStorage持久化</li>
 *   <li>错误处理：失败不阻塞主流程</li>
 * </ul>
 *
 * <h2>使用场景</h2>
 * <ul>
 *   <li>测试环境：持久化窗口数据用于验证</li>
 *   <li>离线分析：导出后进行trace分析</li>
 *   <li>数据归档：长期存储历史窗口数据</li>
 * </ul>
 */
public class SQLiteExporter implements IExporter {
    private static final Logger log = LoggerFactory.getLogger(SQLiteExporter.class);

    private final ITraceStorage storage;

    public SQLiteExporter(ITraceStorage storage) {
        if (storage == null) {
            throw new IllegalArgumentException("storage cannot be null");
        }
        this.storage = storage;
    }

    @Override
    public String getName() {
        return "sqlite";
    }

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        if (windowed == null) {
            return Mono.just(false);
        }

        return Mono.fromCallable(() -> WindowedDataSerializer.serialize(windowed))
            .onErrorResume(e -> {
                log.warn("Failed to serialize windowed {}, skipping export: {}",
                    windowed.getKey(), e.getMessage());
                return Mono.just((byte[]) null);
            })
            .flatMap(serialized -> {
                if (serialized == null) {
                    return Mono.just(false);
                }
                return storage.save(windowed.getKey().getValue(), serialized)
                    .onErrorResume(e -> {
                        log.warn("Failed to save windowed {} to SQLite: {}",
                                windowed.getKey(), e.getMessage());
                        return Mono.just(false);
                    });
            })
            .subscribeOn(Schedulers.boundedElastic());
    }
}
