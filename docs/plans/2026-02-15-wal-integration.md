# [WAL先行集成架构] 实施计划

> **For Claude:** REQUIRED SUB-SKILL: 使用superpowers:executing-plans执行此计划任务。

**目标:** 将当前窗口持久化架构改为WAL先行架构，实现分布式聚合能力和最终一致性保证。

**架构:** [COLA分层] Domain定义接口契约 → Infrastructure实现 → Application使用Domain接口 → 保持扩展性

---

## 任务结构

### Task 1: 创建WAL消费者服务（Application层）

**文件:**
- 创建: `src/main/java/com/otel/gateway/app/aggregation/WALConsumerService.java`

**目标:** 从WAL消费数据点并调用窗口引擎聚合

**步骤:**

#### Step 1.1: 定义服务接口
```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;

/**
 * WAL消费者服务接口。
 * <p>从WAL消费数据点并转发到窗口引擎。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public interface IWALConsumerService {

    /**
     * 开始消费WAL数据。
     *
     * @return 聚合后的span流
     */
    Flux<com.otel.gateway.domain.model.AggregatedSpan> startConsumption();
}
```

#### Step 1.2: 实现服务
```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.app.window.IWindowEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class WALConsumerService implements IWALConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(WALConsumerService.class);

    private final IWAL wal;
    private final IWindowEngine windowEngine;

    public WALConsumerService(IWAL wal, IWindowEngine windowEngine) {
        this.wal = wal;
        this.windowEngine = windowEngine;
    }

    @Override
    public Flux<AggregatedSpan> startConsumption() {
        logger.info("Starting WAL consumption");

        return wal.readAll()
            .doOnNext(record -> logger.debug("Consumed record: position={}", record.getPosition()))
            .map(record -> deserializeDataPoint(record.getData()))
            .flatMap(dataPoint -> {
                // 核心逻辑：聚合
                windowEngine.process(Flux.just(dataPoint));

                // 检查超时窗口
                return Flux.fromIterable(windowEngine.checkTimeouts());
            })
            .doOnComplete(() -> logger.info("WAL consumption complete"))
            .doOnError(e -> logger.error("WAL consumption error", e));
    }

    private DataPoint deserializeDataPoint(byte[] data) {
        // TODO: 实现反序列化
        return null;
    }
}
```

**测试:**
- 创建: `src/test/java/com/otel/gateway/app/aggregation/WALConsumerServiceTest.java`
- 验证从WAL读取并调用windowEngine

---

### Task 2: 修改Receiver集成WAL写前置

**文件:**
- 修改: `src/main/java/com/otel/gateway/adapter/otlp/GrpcReceiverAdapter.java`
- 修改: `src/main/java/com/otel/gateway/adapter/otlp/HttpReceiverAdapter.java`

**目标:** 接收器先写WAL，再发送到WindowEngine

**步骤:**

#### Step 2.1: 修改GrpcReceiverAdapter
```java
public class GrpcReceiverAdapter {
    private final IWAL receiveWal;  // 新增：WAL依赖

    public GrpcReceiverAdapter(int port, IWindowEngine windowEngine, IWAL receiveWal) {
        if (windowEngine == null) {
            throw new NullPointerException("windowEngine cannot be null");
        }
        if (receiveWal == null) {
            throw new NullPointerException("receiveWal cannot be null");  // 新增
        }

        this.port = port;
        this.windowEngine = windowEngine;
        this.receiveWal = receiveWal;  // 新增
        this.dataSink = Sinks.many().multicast().onBackpressureBuffer(DEFAULT_BUFFER_SIZE);
    }

    private Flux<ResourceSpans> handleTraces() {
        // 将ResourceSpans转换为DataPoints
        Flux<DataPoint> dataPoints = convertToDataPoints(resourceSpans);

        // 先写WAL（持久化）
        return dataPoints.flatMap(dataPoint -> {
            logger.debug("Appending to WAL: traceId={}", dataPoint.getTraceId());
            return receiveWal.append(dataPoint.getData());  // 新增：写WAL
        })
        .doOnNext(n -> logger.debug("Appended to WAL, sending to window engine"))
        .flatMap(dataPoint -> {
            // 再发送到WindowEngine（可能在内存聚合）
            dataSink.next(dataPoint);
            return Mono.empty();
        })
        .doOnError(e -> logger.error("Error in OTLP gRPC processing", e));
    }
}
```

#### Step 2.2: 修改HttpReceiverAdapter
```java
// 同样的修改：添加IWAL参数并先写WAL
```

**测试:**
- 验证数据先写WAL再发送
- 模拟WAL写失败，确认数据不丢失

---

### Task 3: 添加Position持久化（可选checkpoint机制）

**文件:**
- 创建: `src/main/java/com/otel/gateway/domain/repository/PositionRepository.java`
- 创建: `src/main/java/com/otel/gateway/infra/redis/RedisPositionRepository.java`
- 创建: `src/main/java/com/otel/gateway/infra/memory/MemoryPositionRepository.java`

**目标:** 支持增量恢复（减少WAL重放时间）

**步骤:**

#### Step 3.1: 定义接口
```java
package com.otel.gateway.domain.repository;

import com.otel.gateway.infra.wal.Position;
import reactor.core.publisher.Mono;

public interface PositionRepository {
    Mono<Position> save(String instanceId, Position position);
    Mono<Position> load(String instanceId);
    Mono<Position> loadLast(String instanceId);
}
```

#### Step 3.2: 实现Redis
```java
public class RedisPositionRepository implements PositionRepository {
    // 实现：使用Redis存储position
}
```

#### Step 3.3: 实现Memory
```java
public class MemoryPositionRepository implements PositionRepository {
    // 实现：内存存储
}
```

**测试:**
- 验证保存和加载position
- 验证重启后从last position恢复

---

### Task 4: 修改WindowEngineApp支持WAL消费

**文件:**
- 修改: `src/main/java/com/otel/gateway/app/window/WindowEngineApp.java`

**目标:** 支持从WAL重放数据

**步骤:**

#### Step 4.1: 添加WAL消费模式
```java
public class WindowEngineApp implements IWindowEngine {
    public enum ProcessingMode {
        DIRECT,    // 直接处理（当前）
        WAL_REPLAY  // WAL重放（新增）
    }

    private final ProcessingMode processingMode;
    private final IWALConsumerService walConsumerService;  // 新增
    private final PositionRepository positionRepository;  // 新增（可选）

    public WindowEngineApp(IWindower<?> windower, Watermark watermark,
                          IWindowRepository repository, IExporter exporter,
                          IProcessor<DataPoint> processor,
                          ProcessingMode processingMode,
                          IWALConsumerService walConsumerService,
                          PositionRepository positionRepository) {
        // 现有逻辑...
        this.processingMode = processingMode;
        this.walConsumerService = walConsumerService;
        this.positionRepository = positionRepository;

        // 根据模式启动
        if (processingMode == ProcessingMode.WAL_REPLAY) {
            logger.info("Starting in WAL_REPLAY mode");
            walConsumerService.startConsumption()
                .subscribe(
                    aggregatedSpan -> exportData(aggregatedSpan),
                    error -> logger.error("WAL consumption error", error)
                );
        }
    }
}
```

**测试:**
- 创建WAL_REPLAY模式集成测试
- 验证从WAL重放数据正确

---

### Task 5: 更新配置类

**文件:**
- 修改: `src/main/java/com/otel/gateway/config/WindowAutoConfiguration.java`
- 修改: `src/main/java/com/otel/gateway/config/GatewayProperties.java`

**目标:** 支持processing mode配置

**步骤:**

#### Step 5.1: 添加ProcessingMode枚举
```java
public class GatewayProperties {
    public static class ProcessingMode {
        private String mode = "DIRECT";  // DIRECT | WAL_REPLAY

        public String getMode() { return mode; }
        public void setMode(String mode) { this.mode = mode; }
    }
}
```

#### Step 5.2: 更新配置类
```java
@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class WindowAutoConfiguration {

    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.window.processing",
        name = "mode",
        havingValue = "WAL_REPLAY"
    )
    public IWALConsumerService walConsumerService(
            IWAL wal,
            IWindowEngine windowEngine) {
        return new WALConsumerService(wal, windowEngine);
    }

    @Bean
    @ConditionalOnMissingBean
    public PositionRepository positionRepository(GatewayProperties properties) {
        String type = properties.getPositionPersistence();
        return PositionRepositoryFactory.create(type);
    }
}
```

**配置示例:**
```yaml
gateway:
  window:
    processing:
      mode: "WAL_REPLAY"  # 或 "DIRECT"
  position:
      persistence: "redis"  # 或 "memory"
```

**测试:**
- 测试WAL_REPLAY模式启动
- 验证配置正确加载

---

### Task 6: 集成测试

**文件:**
- 创建: `src/test/java/com/otel/gateway/integration/WALIntegrationTest.java`

**目标:** 端到端验证WAL先行架构

**步骤:**

#### Step 6.1: 测试WAL写→消费流程
```java
@SpringBootTest
@TestPropertySource(properties = {
    "gateway.window.processing.mode": "WAL_REPLAY"
})
class WALIntegrationTest {

    @Test
    @DisplayName("WAL写入 → 消费 → 聚合")
    void testWALWriteConsumeFlow() {
        // 1. Receiver写WAL
        DataPoint dp = createTestDataPoint();
        wal.append(dp.getData());

        // 2. WALConsumer消费
        StepVerifier.create(up.toMillis())
            .thenAwait(Duration.ofSeconds(5))
            .assertNext(aggregatedSpan -> {
                assertEquals(dp.getAttributes(), aggregatedSpan.getKey().getAttributes());
            });
    }

    @Test
    @DisplayName("重启恢复：从Position恢复消费")
    void testRecoveryFromPosition() {
        // 1. 写入position
        Position pos1 = wal.append(createDP1());

        // 2. 崩溃模拟
        // 3. 从position恢复
        Position lastPos = positionRepository.load("instance-1").block();

        // 4. 验证从lastPos恢复
        wal.readFrom(lastPos)
            .count()
            .as(StepVerifier::assertNext)
            .verifyComplete();
    }
}
```

#### Step 6.2: 测试分布式场景
```java
@Test
@DisplayName("多实例消费：分区验证")
void testMultipleInstancesConsume() {
    // Instance1: service=A, Instance2: service=B
    // 验证分区正确，各自独立聚合
}
```

---

### Task 7: 文档和监控

**文件:**
- 更新: `docs/span-aggregation-guide.md`
- 创建: `docs/wal-replay-architecture.md`

**目标:** 完善文档和添加监控指标

**步骤:**

#### Step 7.1: 更新用户指南
```markdown
## WAL先行架构

### 架构说明
1. Receiver → WAL（持久化原始数据）
2. WAL → WindowEngine（无状态聚合）
3. 重启后：从Position恢复WAL消费

### 配置示例
```yaml
gateway:
  window:
    processing:
      mode: "WAL_REPLAY"
    wal:
      type: "redis"  # 分区支持
```

### 监控指标
- `wal_consumer_lag`: WAL未消费数量
- `recovery_time_ms`: 恢复耗时
- `aggregation_memory_bytes`: 聚合状态内存
```

#### Step 7.2: 添加Metrics
```java
// 在WALConsumerService中添加
private final MeterRegistry meterRegistry;

public Flux<AggregatedSpan> startConsumption() {
    Gauge.builder("wal_consumer_lag", meterRegistry)
        .register(() -> wal.getUnackedCount());

    Timer.Sample.builder("recovery_time", meterRegistry)
        .register(() -> {
            long start = System.currentTimeMillis();
            return recoveryFromPosition().block();
            return System.currentTimeMillis() - start;
        });
}
```

---

## 执行检查清单

每个任务完成后验证：

- [ ] Task 1: WALConsumerService编译通过
- [ ] Task 1: 测试通过（5/5测试）
- [ ] Task 2: GrpcReceiverAdapter集成WAL成功
- [ ] Task 2: HttpReceiverAdapter集成WAL成功
- [ ] Task 3: PositionRepository实现完成
- [ ] Task 4: WindowEngineApp支持WAL_REPLAY模式
- [ ] Task 5: 配置更新完成
- [ ] Task 6: 集成测试全部通过
- [ ] Task 7: 文档更新完成
- [ ] 所有测试通过：`mvn test`
- [ ] 代码格式化：`mvn spotless:apply`

---

## 技术栈

- **Java 17** - 语言版本
- **Spring Boot 3.3.2** - 框架
- **Reactor 3.6.7** - 响应式库
- **Lettuce** - Redis客户端（已使用）
- **Micrometer** - 监控（Spring Boot集成）

---

## 关键设计原则

### COLA分层
- **Domain层**: 定义接口（IWAL已在infra/wal，应移至domain/repository）
- **Infrastructure层**: 实现接口（RedisWAL, MemoryWAL已在infra/wal）
- **Application层**: 使用Domain接口（不依赖Infra实现）

### 依赖倒置
- App层依赖Domain接口（IWALConsumerService依赖IWAL）
- App层不直接依赖Infra实现（RedisWAL）

### 扩展性
- 通过IWAL接口可替换实现（Redis ↔ Memory）
- 通过ProcessingMode配置可切换模式
- 通过PositionRepository可替换持久化（Redis ↔ Memory）

---

## 预期结果

✅ **分布式聚合能力**: 通过WAL分区（service.name）实现  
✅ **最终一致性**: WAL AOF + WAL重放保证  
✅ **水平扩展**: 独立实例消费独立WAL分区  
✅ **故障隔离**: 实例崩溃不影响其他实例消费  
⚠️ **恢复时间**: 需要checkpoint优化（Task 3解决）

---

## 风险评估

| 风险 | 影响 | 缓解措施 |
|-------|-------|----------|
| WAL消费延迟 | 聚合延迟 | 监控lag指标 |
| 内存占用 | 大聚合状态 | 添加过期策略 |
| 恢复时间慢 | 长时间不可用 | 实现checkpoint（Task 3）|
| 序列化开销 | 每DP序列化 | 优化二进制格式 |

---

## 执行顺序

1. **Week 1**: Task 1-3 (基础WAL集成)
2. **Week 2**: Task 4-5 (WindowEngine适配)
3. **Week 3**: Task 6-7 (测试和文档)

---

## 参考文档

- [COLA架构](https://cola-java.github.io/)
- [Reactor Pattern](https://projectreactor.io/)
- [Redis Streams](https://redis.io/topics/streams/)
- [当前代码](/root/workspace/ops/src/main/java/com/otel/gateway)

---

**计划状态**: 📝 待审核
**最后更新**: 2026-02-15
**估计工时**: 3周
