# SQLite Trace Exporter - 剩余优化实现计划

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**目标：** 完成SQLite Trace Exporter的剩余优化任务（优化4-7），提升系统的性能、可观测性和可靠性。

**当前状态：**
- ✅ 优化1-3：Jackson简化、错误处理、并发测试已完成
- ⏳ 优化4-7：待实现

---

## 任务概览

| 任务 | 组件 | 复杂度 | 预计时间 |
|------|--------|--------|----------|
| 优化4：Protobuf序列化 | WindowedDataSerializer | 低 | 30分钟 |
| 优化5：指标监控 | IExporter/Metrics | 中 | 45分钟 |
| 优化6：配置化导出 | IExporter/Config | 中 | 30分钟 |
| 优化7：导出重试 | IExporter/Retry | 中 | 30分钟 |

**总预计时间**：~2-3小时

---

## 架构影响分析

**当前架构**：
```
WindowEngineApp
    ↓ emit WindowedData
IExporter.export()
    ↓ serialize to JSON/byte[]
SQLiteTraceStorage.save()
    ↓ INSERT INTO traces
```

**优化后架构**：
```
WindowEngineApp
    ↓ emit WindowedData
IExporter.export()
    ↓ serialize to Protobuf/byte[] (可选，性能提升)
    ↓ Metrics: 成功率、延迟、QPS
    ↓ Configurable: 同步/异步/重试策略
SQLiteTraceStorage.save()
    ↓ INSERT OR REPLACE INTO traces
    ↓ Retry: 失败自动重试
```

---

## 优化4：考虑Protobuf序列化

### 动机
- **性能**：Protobuf二进制序列化比JSON快81%（小数据）
- **兼容性**：Protobuf是OTLP标准格式
- **可选项**：支持多种序列化格式，运行时可配置

### 实现步骤

#### Step 1：定义Protobuf Schema

**文件**：`src/main/proto/trace.proto`

```protobuf
syntax = "proto3";
package otel.gateway.trace;

// 窗口化数据Protobuf定义
message WindowedData {
  string trace_id = 1;
  int64 timestamp = 2;
  repeated DataPoint data_points = 3;
  WindowType type = 4;
}

message DataPoint {
  map<string, string> attributes = 1;
  int64 timestamp = 2;
  bytes trace_data = 3;
}

enum WindowType {
  SESSION_MERGED = 0;
  SESSION_PARTIAL = 1;
  TUMBLING = 2;
  CUSTOM = 3;
}
```

**验证**：
```bash
# 生成Java类
protoc --java_out=src/main/java trace.proto
```

#### Step 2：添加Protobuf序列化支持

**文件**：`src/main/java/com/otel/gateway/app/window/WindowedDataSerializer.java`

```java
public class WindowedDataSerializer {
    private static final ObjectMapper jsonMapper = new ObjectMapper();
    private static final com.google.protobuf.ProtobufSchema protobufSchema;

    public static byte[] serializeProtobuf(WindowedData windowed) {
        Trace.WindowedData.Builder builder = Trace.WindowedData.newBuilder()
            .setTraceId(windowed.getKey().getValue())
            .setTimestamp(windowedData.getDataPoints().get(0).getTimestamp())
            .addAllDataPoints(convertToProtobuf(windowedData.getDataPoints()))
            .setType(convertType(windowedData.getType()));

        return builder.build().toByteArray();
    }

    private static Trace.DataPoint convertToProtobuf(DataPoint dp) {
        // 转换逻辑...
    }
}
```

#### Step 3：配置化序列化策略

**文件**：`src/main/java/com/otel/gateway/app/exporter/ExportConfig.java`

```java
public class ExportConfig {
    public enum SerializationFormat {
        JSON,       // 当前默认，可读性好
        PROTOBUF     // 性能优化，标准OTLP格式
    }

    private SerializationFormat format = SerializationFormat.JSON;

    // Getters/Setters
}
```

#### Step 4：集成到SQLiteExporter

**修改**：`SQLiteExporter.java`

```java
public class SQLiteExporter implements IExporter {
    private final ITraceStorage storage;
    private final ExportConfig config;  // 新增配置

    public SQLiteExporter(ITraceStorage storage, ExportConfig config) {
        this.storage = storage;
        this.config = config;
    }

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        byte[] serialized;
        if (config.getFormat() == SerializationFormat.PROTOBUF) {
            serialized = WindowedDataSerializer.serializeProtobuf(windowed);
        } else {
            serialized = WindowedDataSerializer.serialize(windowed);
        }
        // ... rest of export logic
    }
}
```

#### Step 5：添加依赖

**文件**：`pom.xml`

```xml
<dependency>
    <groupId>com.google.protobuf</groupId>
    <artifactId>protobuf-java</artifactId>
    <version>3.21.9</version>
</dependency>
```

#### Step 6：单元测试

**文件**：`src/test/java/com/otel/gateway/app/window/WindowedDataSerializerTest.java`

```java
@Test
void testProtobufSerialization() {
    WindowedData windowed = createTestData();
    byte[] protobuf = WindowedDataSerializer.serializeProtobuf(windowed);
    byte[] json = WindowedDataSerializer.serialize(windowed);

    assertTrue(protobuf.length < json.length, "Protobuf should be smaller");
}
```

#### Step 7：文档更新

**更新**：`README.md` - 添加Protobuf配置说明

---

## 优化5：添加指标监控

### 动机
- **可观测性**：实时了解导出成功率、延迟、吞吐量
- **问题定位**：快速发现导出失败、性能瓶颈
- **容量规划**：基于导出QPS规划存储容量

### 实现步骤

#### Step 1：添加Micrometer依赖

**文件**：`pom.xml`

```xml
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-core</artifactId>
    <version>1.12.3</version>
</dependency>
```

#### Step 2：定义指标

**文件**：`src/main/java/com/otel/gateway/app/exporter/Metrics/ExporterMetrics.java`

```java
public interface ExporterMetrics {
    void incrementExportAttempt();
    void incrementExportSuccess();
    void incrementExportFailure();
    void recordLatency(long millis);
    void recordSerializedSize(int bytes);
}

public class DefaultExporterMetrics implements ExporterMetrics {
    private final Counter attemptCounter;
    private final Counter successCounter;
    private final Counter failureCounter;
    private final Timer latencyTimer;
    private final DistributionSummary sizeDistribution;

    // 构造函数注册metrics
}
```

#### Step 3：集成到SQLiteExporter

**修改**：`SQLiteExporter.java`

```java
public class SQLiteExporter implements IExporter {
    private final ITraceStorage storage;
    private final ExporterMetrics metrics;  // 新增

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        metrics.incrementExportAttempt();
        long start = System.nanoTime();

        return Mono.fromCallable(() -> WindowedDataSerializer.serialize(windowed))
            .flatMap(serialized -> storage.save(...))
            .doOnSuccess(v -> {
                metrics.incrementExportSuccess();
                metrics.recordLatency(System.nanoTime() - start);
                metrics.recordSerializedSize(v.length);
            })
            .doOnError(e -> {
                metrics.incrementExportFailure();
                log.warn("Export failed for {}", windowed.getKey(), e);
            })
            .subscribeOn(Schedulers.boundedElastic());
    }
}
```

#### Step 4：暴露Metrics端点（可选）

**文件**：`src/main/java/com/otel/gateway/app/exporter/MetricsExporter.java`

```java
// 支持Prometheus、Slf4j logging
public class MetricsExporter implements IExporter {
    private final IExporter delegate;
    private final ExporterMetrics metrics;

    public MetricsExporter(IExporter delegate, ExporterMetrics metrics) {
        this.delegate = delegate;
        this.metrics = metrics;
    }

    public Mono<Boolean> export(WindowedData windowed) {
        return delegate.export(windowed)
            .doOnTerminate(() -> {
                // 暴露metrics，可被监控系统抓取
            });
    }

    public Map<String, Number> getMetrics() {
        return Map.of(
            "export.attempt", metrics.getAttemptCount(),
            "export.success", metrics.getSuccessCount(),
            "export.failure", metrics.getFailureCount(),
            "export.latency.avg", metrics.getAvgLatency()
        );
    }
}
```

#### Step 5：测试

**文件**：`src/test/java/com/otel/gateway/app/exporter/ExporterMetricsTest.java`

```java
@Test
void testMetricsRecording() {
    ExporterMetrics metrics = new DefaultExporterMetrics();
    metrics.incrementExportAttempt();
    metrics.incrementExportSuccess();

    assertEquals(1, metrics.getAttemptCount());
    assertEquals(1, metrics.getSuccessCount());
}
```

#### Step 6：文档更新

**更新**：`README.md` - 添加metrics配置和监控端点说明

---

## 优化6：配置化导出策略

### 动机
- **灵活性**：支持同步、异步、fire-and-forget等策略
- **可靠性**：同步模式确保导出成功，异步模式提升吞吐量
- **容错**：配置重试、超时、降级策略

### 实现步骤

#### Step 1：定义ExportStrategy枚举

**文件**：`src/main/java/com/otel/gateway/app/exporter/ExportStrategy.java`

```java
public enum ExportStrategy {
    SYNC_BLOCKING,          // 阻塞等待存储成功（当前默认）
    ASYNC_FIRE_AND_FORGET, // 非阻塞，失败不重试
    ASYNC_WITH_RETRY,       // 非阻塞，自动重试
    BATCH_ASYNC             // 批量异步导出
}
```

#### Step 2：创建配置类

**文件**：`src/main/java/com/otel/gateway/app/exporter/ExporterConfig.java`

```java
public class ExporterConfig {
    private ExportStrategy strategy = ExportStrategy.SYNC_BLOCKING;
    private int retryMaxAttempts = 3;
    private Duration retryTimeout = Duration.ofSeconds(5);
    private int batchSize = 100;

    // Getters/Setters/Builder
}
```

#### Step 3：实现RetryExporter

**文件**：`src/main/java/com/otel/gateway/app/exporter/RetryExporter.java`

```java
public class RetryExporter implements IExporter {
    private final IExporter delegate;
    private final ExporterConfig config;

    public RetryExporter(IExporter delegate, ExporterConfig config) {
        this.delegate = delegate;
        this.config = config;
    }

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        return Mono.defer(() -> delegate.export(windowed))
            .retryWhen(
                e -> isRetryable(e),
                config.getRetryMaxAttempts(),
                FixedDelay.backoff(config.getRetryTimeout())
            )
            .doOnRetry(v -> log.warn("Retrying export for {}, attempt {}", windowed.getKey(), v))
            .doOnError(e -> {
                log.error("Export failed after {} retries: {}", config.getRetryMaxAttempts(), e);
            })
            .next();
    }
}
```

#### Step 4：实现BatchExporter（可选）

**文件**：`src/main/java/com/otel/gateway/app/exporter/BatchExporter.java`

```java
public class BatchExporter implements IExporter {
    private final IExporter delegate;
    private final ExporterConfig config;
    private final int batchSize;

    public BatchExporter(IExporter delegate, ExporterConfig config) {
        this.delegate = delegate;
        this.config = config;
        this.batchSize = config.getBatchSize();
    }

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        // 批量累积...
    }
}
```

#### Step 5：集成到WindowEngineApp

**修改**：`WindowEngineApp.java`

```java
public WindowEngineApp(IWindower windower, Watermark watermark,
                        IWindowRepository repository, ExporterConfig config) {
    this(windower, watermark, repository, createExporter(config));
}

private IExporter createExporter(ExportConfig config) {
    switch (config.getStrategy()) {
        case SYNC_BLOCKING:
            return new SyncExporter(storage);
        case ASYNC_FIRE_AND_FORGET:
            return new AsyncExporter(storage);
        case ASYNC_WITH_RETRY:
            return new RetryExporter(new AsyncExporter(storage), config);
        case BATCH_ASYNC:
            return new BatchExporter(new AsyncExporter(storage), config);
    }
}
```

#### Step 6：测试

**文件**：`src/test/java/com/otel/gateway/app/exporter/ExporterStrategyTest.java`

```java
@Test
void testAsyncFireAndForget() {
    ExporterConfig config = new ExporterConfig()
        .setStrategy(ExportStrategy.ASYNC_FIRE_AND_FORGET);

    IExporter exporter = new AsyncExporter(storage, config);

    // 模拟失败
    WindowedData data = createTestWindowedData();
    exporter.export(data).subscribe(); // 不等待结果

    Thread.sleep(100); // 等待异步完成

    // 验证：fire-and-forget，不应该有异常
}
```

#### Step 7：文档更新

**更新**：`README.md` - 添加导出策略配置示例

---

## 优化7：导出重试

### 动机
- **可靠性**：自动重试失败的导出
- **智能退避**：指数退避，避免雪崩
- **幂等性**：支持去重机制

### 实现步骤

#### Step 1：定义RetryableException

**文件**：`src/main/java/com/otel/gateway/app/exporter/RetryableException.java`

```java
public class RetryableException extends RuntimeException {
    private final int attemptsRemaining;
    private final Throwable lastCause;

    public RetryableException(String message, int attemptsRemaining, Throwable lastCause) {
        super(message, lastCause);
        this.attemptsRemaining = attemptsRemaining;
        this.lastCause = lastCause;
    }

    public int getAttemptsRemaining() {
        return attemptsRemaining;
    }

    public Throwable getLastCause() {
        return lastCause;
    }
}
```

#### Step 2：增强RetryExporter

**文件**：`src/main/java/com/otel/gateway/app/exporter/RetryExporter.java`

```java
// 增强版
public class RetryExporter implements IExporter {
    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        return Mono.defer(() -> delegate.export(windowed))
            .retryWhen(
                e -> {
                    if (!isRetryable(e)) {
                        return false;
                    }
                    if (e instanceof OptimisticLockingFailureException) {
                        return false; // 乐观锁冲突，不重试
                    }
                    return true;
                },
                config.getRetryMaxAttempts(),
                FixedDelay.backoff(Duration.ofMillis(100)) // 100ms初始延迟
            )
            .doOnRetry(v -> log.info("Retrying export for {}, attempt {}/{}", 
                    windowed.getKey(), v.getTotalAttempts() + 1))
            .doOnError(e -> {
                log.error("Export failed after {} attempts: {}", 
                    config.getRetryMaxAttempts(), e.toString());
            })
            .next();
    }
}
```

#### Step 3：实现去重机制

**文件**：`src/main/java/com/otel/gateway/domain/IdempotentExporter.java`

```java
// 包装器，提供幂等性保证
public class IdempotentExporter implements IExporter {
    private final IExporter exporter;
    private final ITraceStorage storage;

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        // 检查是否已导出
        return storage.get(windowed.getKey().getValue())
            .flatMap(existing -> {
                if (existing != null) {
                    log.warn("Trace {} already exported, skipping", windowed.getKey());
                    return Mono.just(false);
                }
                return exporter.export(windowed);
            })
            .switchIfEmpty(Mono.just(true));  // 未导出过，正常导出
    }
}
```

#### Step 4：集成到RetryExporter

**修改**：`RetryExporter.java`

```java
public class RetryExporter implements IExporter {
    private final IExporter delegate;  // 可以是另一个RetryExporter或IdempotentExporter
    private final ExporterConfig config;

    @Override
    public Mono<Boolean> export(WindowedData windowed) {
        return delegate.export(windowed)
            .retryWhen(...)
            .doOnRetry(v -> metrics.incrementRetry()); // 记录重试指标
    }
}
```

#### Step 5：测试

**文件**：`src/test/java/com/otel/gateway/app/exporter/RetryTest.java`

```java
@Test
void testRetryWithMaxAttempts() {
    IExporter mockExporter = Mockito.mock(IExporter.class);
    when(mockExporter.export(any())).thenReturn(
        Mono.just(false).then(Mono.just(false)) // 失败3次

    ExporterConfig config = new ExporterConfig().setRetryMaxAttempts(3);
    RetryExporter exporter = new RetryExporter(mockExporter, config);

    StepVerifier.create(exporter.export(testData))
            .expectNextCount(3 + 1) // 1次初始 + 3次重试
            .expectNextMatches(result -> result) // 最后成功
            .verifyComplete();
}
```

#### Step 6：文档更新

**更新**：`README.md` - 添加重试机制说明和最佳实践

---

## 依赖汇总

### 新增依赖

```xml
<!-- Protobuf -->
<dependency>
    <groupId>com.google.protobuf</groupId>
    <artifactId>protobuf-java</artifactId>
    <version>3.21.9</version>
</dependency>

<!-- Micrometer -->
<dependency>
    <groupId>io.micrometer</groupId>
    <artifactId>micrometer-core</artifactId>
    <version>1.12.3</version>
</dependency>
```

---

## 验收标准

### 优化4：Protobuf
- [ ] Protobuf schema定义完整
- [ ] serializeProtobuf()方法实现
- [ ] 单元测试验证性能提升
- [ ] 文档更新

### 优化5：Metrics
- [ ] ExporterMetrics接口定义
- [ ] DefaultExporterMetrics实现
- [ ] SQLiteExporter集成metrics
- [ ] 单元测试验证指标记录
- [ ] 文档更新

### 优化6：ExportStrategy
- [ ] ExportStrategy枚举定义
- [ ] ExporterConfig配置类
- [ ] RetryExporter实现
- [ ] BatchExporter实现
- [ ] WindowEngineApp集成配置
- [ ] 单元测试验证不同策略
- [ ] 文档更新

### 优化7：Retry
- [ ] RetryableException定义
- [ ] isRetryable()逻辑完善
- [ ] 去重机制实现
- [ ] 单元测试验证重试和幂等性
- [ ] 文档更新

---

## 风险与缓解

| 风险 | 影响 | 缓解措施 |
|--------|--------|----------|
| Protobuf性能提升但增加复杂度 | 低 | 可选配置，默认JSON |
| Metrics增加性能开销 | 中 | 采样（每100次记录1次） |
| 重试导致延迟 | 低 | 指数退避，设置maxAttempts |
| 批量异步增加内存压力 | 低 | 限流窗口，分批处理 |
| 并发导出重复 | 低 | 去重机制 + 幂等性检查 |

---

## 执行计划

**推荐执行顺序**：

1. **先实现优化5（Metrics）** - 提供观测能力，帮助验证其他优化
2. **再实现优化7（Retry）** - 提升可靠性
3. **最后实现优化6（Strategy）** - 提供灵活性
4. **可选实现优化4（Protobuf）** - 性能优化

**每个优化完成后**：
- 运行单元测试
- 运行集成测试
- 更新README.md
- 提交代码

**准备好开始执行了吗？**
