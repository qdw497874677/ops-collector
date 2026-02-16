# COLA分层原则：WAL先行架构设计

## 当前问题分析

### ❌ 违反分层原则
```
domain/service/IDataPersistence.java
    ↓ (新接口，与IWAL重复）
infra/aggregation/RedisAggregationRepository.java
    ↓ (实现新接口）
```

### ❌ 依赖倒置
```
应用层（App）直接依赖基础设施层（Infra）
app/aggregation/RedisAggregationRepository
    ↓ 使用具体实现
com.otel.gateway.infra.wal.RedisWAL
    ↓ 而不是Domain接口
```

---

## 正确的COLA分层

### 重新设计：遵循依赖倒置原则

```
┌─────────────────────────────────────────────────┐
│ Adapter层 (适配外部系统)                   │
│ - GrpcReceiverAdapter                      │
│ - HttpReceiverAdapter                       │
└──────────┬──────────────────────────────────────┘
           ↓
┌─────────────────────────────────────────────────┐
│ App层 (业务逻辑)                         │
│ - WindowEngineApp                            │
│ - SpanAggregationEngine                       │
│ - ProcessorChain                            │
└──────────┬──────────────────────────────────────┘
           ↓ 依赖 Domain 接口
┌─────────────────────────────────────────────────┐
│ Domain层（领域抽象）                      │
│ - IWindowEngine                             │
│ - IWindower<Window>                        │
│ - IWindower<AggregatedSpan>                │
│ - IWindowRepository                         │
│ - IWAL                                   │
└──────────┬──────────────────────────────────────┘
           ↓ 被实现
┌─────────────────────────────────────────────────┐
│ Infra层（基础设施实现）                   │
│ - WindowEngineApp 实现IWindowEngine        │
│ - SessionWindower 实现IWindower            │
│ - SpanAggregationEngine 实现IWindower       │
│ - MemoryWAL 实现IWAL                      │
│ - RedisWAL 实现IWAL                       │
└─────────────────────────────────────────────────┘
```

---

## WAL先行架构：正确实现

### Layer 1: Domain抽象（领域契约）

**原则**：Domain层只定义接口，不依赖具体技术

```java
// domain/repository/IWAL.java (已存在）
package com.otel.gateway.domain.repository;

/**
 * Write-Ahead Log interface.
 */
public interface IWAL {
    CompletableFuture<Position> append(byte[] data);
    CompletableFuture<List<Record>> read(Position position, int limit);
    CompletableFuture<Position> ack(Position position);
    // ... (已存在，保持不变）
}
```

### Layer 2: Infrastructure实现（技术实现）

**原则**：Infra层实现Domain接口，可以依赖具体技术

```java
// infra/wal/RedisWAL.java (已存在，实现IWAL）
package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.repository.IWAL;

public class RedisWAL implements IWAL {
    private final RedisClient client;

    @Override
    public CompletableFuture<Position> append(byte[] data) {
        // Redis实现细节...
    }
    // ... (已存在，保持不变）
}
```

### Layer 3: Application组装（业务逻辑）

**原则**：App层使用Domain接口，组装业务逻辑

```java
// app/aggregation/WALBasedAggregation.java (修改后）
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.repository.IWAL;  // ← Domain接口
import com.otel.gateway.domain.model.DataPoint;

public class WALBasedAggregation {
    private final IWAL wal;  // ← 依赖抽象
    private final SpanAggregationEngine engine;

    public Flux<AggregatedSpan> startConsumption() {
        return wal.readAll(null, 1000)  // ← 使用接口
            .flatMap(record -> deserialize(record))
            .flatMap(dataPoint -> {
                engine.assign(dataPoint);
                return Flux.fromIterable(engine.checkTimeouts());
            });
    }
}
```

---

## 依赖方向对比

### ❌ 错误方式（我之前做的）

```
App层
    ↓
Infra层具体类
```

**问题**：
- 违反依赖倒置原则
- 无法替换实现（Redis ↔ Memory）
- 测试困难（需要Mock具体类）

### ✅ 正确方式（COLA方式）

```
App层
    ↓
Domain接口
    ↓
Infra层
```

**优势**：
- ✅ 符合COLA分层原则
- ✅ 依赖倒置：Infra不依赖App
- ✅ 可替换：RedisWAL ↔ MemoryWAL
- ✅ 易测试：Mock IWAL接口

---

## 实施步骤

### Step 1: 清理重复定义

```bash
# 删除重复接口
rm src/main/java/com/otel/gateway/domain/service/IDataPersistence.java
rm src/main/java/com/otel/gateway/infra/aggregation/RedisAggregationRepository.java
rm src/main/java/com/otel/gateway/infra/aggregation/MemoryAggregationRepository.java
rm src/main/java/com/otel/gateway/infra/aggregation/AggregationRepositoryFactory.java
rm src/main/java/com/otel/gateway/app/aggregation/WALBasedAggregation.java
rm src/main/java/com/otel/gateway/domain/repository/IAggregationRepository.java
```

### Step 2: 使用现有IWAL接口

**Domain层**：
- ✅ `domain/repository/IWAL.java` (已存在）
- ✅ 定义清晰的持久化契约

**Infrastructure层**：
- ✅ `infra/wal/RedisWAL.java` (已存在，实现IWAL）
- ✅ `infra/wal/MemoryWAL.java` (已存在，实现IWAL）

**Application层**：
- 创建 `app/aggregation/WALConsumerService.java`
- 使用 `IWAL` 接口（不依赖具体实现）

### Step 3: 新增WAL消费者

```java
// app/aggregation/WALConsumerService.java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.repository.IWAL;  // Domain接口
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.AggregatedSpan;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;

/**
 * Service for consuming from WAL and aggregating.
 *
 * <p>Key Design:</p>
 * <ul>
 *   <li>Uses only Domain interfaces (IWAL)</li>
 *   <li>No dependency on concrete Infra implementations</li>
 *   <li>Aggregation state is local (in-memory)</li>
 *   <li>On restart, re-plays from WAL</li>
 * </ul>
 */
public class WALConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(WALConsumerService.class);

    private final IWAL wal;  // ← 依赖抽象，不是RedisWAL
    private final SpanAggregationEngine engine;

    public WALConsumerService(IWAL wal, SpanAggregationEngine engine) {
        this.wal = wal;
        this.engine = engine;
    }

    /**
     * Starts consuming from WAL and aggregating.
     *
     * <p>Consumes all records from WAL, re-plays aggregation.
     * Guarantees eventual consistency by replaying all data.</p>
     */
    public Flux<AggregatedSpan> startConsumption() {
        logger.info("Starting WAL consumption");

        return wal.readAll()
            .doOnNext(record -> logger.debug("Consumed record: position={}", record.getPosition()))
            .map(record -> deserializeDataPoint(record.getData()))
            .flatMap(dataPoint -> {
                // Aggregate locally (in-memory state)
                engine.assign(dataPoint);
                return Flux.fromIterable(engine.checkTimeouts());
            })
            .doOnComplete(() -> logger.info("WAL consumption complete"))
            .doOnError(e -> logger.error("WAL consumption error", e));
    }

    private DataPoint deserializeDataPoint(byte[] data) {
        // 反序列化逻辑...
        return null;  // Placeholder
    }
}
```

---

## 关键原则总结

### ✅ COLA分层核心原则

1. **依赖倒置**：
   - 上层依赖下层（App → Domain → Infra）
   - 下层不知道上层（Infra不知道App）

2. **接口隔离**：
   - Domain定义接口
   - Infra实现接口
   - App使用接口

3. **可替换性**：
   - RedisWAL ↔ MemoryWAL（通过IWAL接口）
   - 不需要修改App层代码

4. **测试友好**：
   - Mock IWAL接口，不需要Mock RedisClient

---

## 验证清单

### ✅ 架构检查

- [ ] Domain层只有接口和模型（没有具体实现）
- [ ] Infra层实现Domain接口
- [ ] App层只依赖Domain接口
- [ ] 没有跨层直接依赖（App → Infra）

### ❌ 当前问题

- [x] `domain/service/IDataPersistence.java` - 应该删除（重复IWAL）
- [x] `infra/aggregation/*` - 应该删除（重复实现）
- [x] `app/aggregation/*` 依赖具体类 - 应该使用IWAL接口

---

## 结论

**WAL先行策略是正确的**，但实现需要遵循COLA分层原则：

1. **删除重复定义**：使用现有的 `IWAL` 接口
2. **严格分层**：App → Domain(IWAL) → Infra(RedisWAL)
3. **保持扩展性**：通过接口隔离支持替换
