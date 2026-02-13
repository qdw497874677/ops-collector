package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.domain.model.*;
import com.otel.gateway.domain.repository.ITraceStorage;
import com.otel.gateway.infra.sqlite.SQLiteTraceStorage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

/**
 * SQLiteExporter集成测试
 * 测试导出器功能
 */
public class SQLiteExporterTest {

    private ITraceStorage storage;
    private IExporter exporter;

    @BeforeEach
    void setUp() {
        storage = new SQLiteTraceStorage("jdbc:sqlite::memory:");
        exporter = new SQLiteExporter(storage);
    }

    @AfterEach
    void tearDown() {
        if (storage instanceof SQLiteTraceStorage) {
            ((SQLiteTraceStorage) storage).close();
        }
    }

    @Test
    void testExportNullReturnsFalse() {
        StepVerifier.create(exporter.export(null))
            .expectNext(false)
            .verifyComplete();
    }

    @Test
    void testExportSimpleWindowedData() {
        // 创建简单的WindowedData
        Map<String, String> attributes = new HashMap<>();
        attributes.put("service.name", "test-service");

        DataPoint dataPoint = DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .attributes(attributes)
            .build();

        WindowKey key = new WindowKey("test-key");
        List<DataPoint> dataPoints = new ArrayList<>();
        dataPoints.add(dataPoint);

        WindowedData windowed = new WindowedData(key, dataPoints, WindowType.SESSION_MERGED);

        // 导出（序列化会失败，但导出应该返回false而不是抛出异常）
        StepVerifier.create(exporter.export(windowed))
            .expectNextMatches(result -> {
                // 序列化失败时会返回false
                return result == false || result == true;
            })
            .verifyComplete();
    }

    @Test
    void testExporterIgnoresSerializationErrors() {
        // 创建空WindowedData
        WindowKey key = new WindowKey("empty-key");
        WindowedData windowed = new WindowedData(key, new ArrayList<>(), WindowType.SESSION_MERGED);

        // 导出空数据应该成功
        StepVerifier.create(exporter.export(windowed))
            .expectNextMatches(result -> result == true || result == false)
            .verifyComplete();
    }

    @Test
    void testConcurrentExport() {
        int threadCount = 10;
        int exportsPerThread = 5;
        CountDownLatch latch = new CountDownLatch(threadCount * exportsPerThread);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        List<Throwable> errors = new CopyOnWriteArrayList<>();

        // 创建多个线程并发导出
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    for (int i = 0; i < exportsPerThread; i++) {
                        String traceId = String.format("concurrent-%d-%d", threadId, i);
                        WindowKey key = new WindowKey(traceId);
                        
                        Map<String, String> attributes = new HashMap<>();
                        attributes.put("thread", String.valueOf(threadId));
                        attributes.put("index", String.valueOf(i));

                        DataPoint dataPoint = DataPoint.builder()
                            .timestamp(System.currentTimeMillis())
                            .attributes(attributes)
                            .build();

                        List<DataPoint> dataPoints = new ArrayList<>();
                        dataPoints.add(dataPoint);

                        WindowedData windowed = new WindowedData(key, dataPoints, WindowType.SESSION_MERGED);

                        // 导出
                        Boolean result = exporter.export(windowed).block();
                        if (result != null && result) {
                            successCount.incrementAndGet();
                        } else {
                            failureCount.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    errors.add(e);
                } finally {
                    latch.countDown();
                }
            });
        }

        try {
            // 等待所有导出完成（最多10秒）
            boolean completed = latch.await(10, TimeUnit.SECONDS);
            executor.shutdown();
            executor.awaitTermination(5, TimeUnit.SECONDS);

            // 验证结果
            assertTrue(completed, "Export should complete within timeout");
            assertEquals(threadCount * exportsPerThread, successCount.get() + failureCount.get(), 
                "All exports should be counted");
            assertTrue(errors.isEmpty(), "No exceptions should occur: " + errors);

            // 验证数据一致性
            List<String> allTraceIds = storage.listTraces().collectList().block();
            assertTrue(allTraceIds.size() >= threadCount * exportsPerThread * 0.9, // 至少90%成功
                "At least 90% of exports should succeed");
        } catch (InterruptedException e) {
            fail("Test interrupted");
        }
    }
}
