# 分布式窗口聚合架构对比分析

## 架构方案对比

### 方案A：当前架构（状态持久化）

```
┌─────────────────────────────────────────────────────────────┐
│  Instance 1                                                │
│  ┌──────────┐     ┌──────────────┐     ┌────────────────┐ │
│  │Receiver  │───→  │WindowEngine  │───→  │IWindowRepository│
│  └──────────┘     └──────────────┘     └────────────────┘ │
│                            ↓                              │
│                      ConcurrentHashMap                    │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│  Instance 2                                                │
│  ┌──────────┐     ┌──────────────┐     ┌────────────────┐ │
│  │Receiver  │───→  │WindowEngine  │───→  │IWindowRepository│
│  └──────────┘     └──────────────┘     └────────────────┘ │
│                            ↓                              │
│                      ConcurrentHashMap                    │
└─────────────────────────────────────────────────────────────┘
          ↓                           ↓
    共享Repository (Redis/SQLite)
```

**特点**：
- 窗口状态持久化到共享存储
- 多实例需要协调同一个窗口状态
- 并发控制：乐观锁/悲观锁

---

### 方案B：WAL先行架构（数据持久化）

```
┌───────────────────────────────────────────────────────────────┐
│  分布式层：共享 WAL (Redis)                                     │
│  ┌─────────────────────────────────────────────────────────┐  │
│  │  WAL: [DP1, DP2, DP3, DP4, DP5, ...]                    │  │
│  │  Position: ────→                                          │  │
│  └─────────────────────────────────────────────────────────┘  │
│        ↑                        ↑                              │
└────────│────────────────────────│──────────────────────────────┘
         │                        │
    ┌────┴──────┐          ┌─────┴───────┐
    │ Instance1 │          │ Instance2   │
    │ Consumer1 │          │ Consumer2   │
    └─────┬─────┘          └──────┬──────┘
          │                        │
    ┌─────┴──────┐          ┌──────┴──────┐
    │WindowEngine│          │WindowEngine │
    │(无状态)     │          │(无状态)      │
    └─────┬──────┘          └──────┬──────┘
          │                        │
    ┌─────┴──────┐          ┌──────┴──────┐
    │Aggregated  │          │Aggregated    │
    │Span A      │          │Span B        │
    └────────────┘          └──────────────┘
```

**特点**：
- 原始数据持久化到WAL
- 每个实例独立维护窗口状态（内存）
- 消费组协调：分区消费

---

## 分布式场景分析

### 场景1：按属性分区（推荐）

```
WAL: [DP(service=A), DP(service=B), DP(service=A), DP(service=C)]
       ↓                ↓                ↓                ↓
   Instance1        Instance2        Instance1        Instance3
   (service=A)      (service=B)      (service=A)      (service=C)
```

**优势**：
- ✅ 同一个service的span到同一个实例
- ✅ 无冲突，独立聚合
- ✅ 水平扩展

**实现**：
```java
// WAL消费者组
String consumerGroup = "aggregation-group";
String partitionKey = dataPoint.getAttribute("service.name");
wal.consumeGroup(consumerGroup, partitionKey);
```

---

### 场景2：轮询负载均衡

```
WAL: [DP1, DP2, DP3, DP4, DP5]
       ↓    ↓    ↓    ↓    ↓
      I1   I2   I1   I2   I1
```

**问题**：
- ❌ 同一个窗口的DP分散到不同实例
- ❌ 每个实例只有部分聚合结果
- ❌ 需要二次聚合

---

## 一致性分析

### WAL先行架构的一致性保证

| 一致性维度 | 保证机制 | 可靠性 |
|-----------|---------|--------|
| **数据不丢失** | WAL持久化 (Redis AOF) | ✅✅✅ 强 |
| **顺序消费** | WAL单Consumer单Partition | ✅✅ 强 |
| **精确一次** | 幂等处理 + 去重 | ✅ 中等 |
| **最终一致性** | WAL重放保证 | ✅✅✅ 强 |

---

## 聚合能力分析

### 方案A：状态持久化

**并发冲突**：
```java
// Instance 1
WindowState state = repository.load(key);
state.add(dp1);  // service=A, duration=100
repository.save(key, state);  // duration=100

// Instance 2 (同时)
WindowState state = repository.load(key);
state.add(dp2);  // service=A, duration=200
repository.save(key, state);  // duration=200 ❌ 覆盖了dp1
```

**解决方案**：乐观锁
```java
// 需要版本号或CAS
WindowState state = repository.load(key);
WindowState updated = state.add(dp1);
boolean success = repository.saveIfVersion(key, updated, state.getVersion());
```

**性能问题**：
- 每次assign都需要repository操作
- 锁竞争严重
- 无法水平扩展

---

### 方案B：WAL先行

**无冲突聚合**：
```java
// Instance 1 (消费service=A的DP)
AggregationState state = localCache.get(key);
state.add(dp1);  // duration=100
state.add(dp3);  // duration=300
// → 输出: AggregatedSpan(duration=400)

// Instance 2 (消费service=B的DP)
AggregationState state = localCache.get(key);
state.add(dp2);  // duration=200
state.add(dp4);  // duration=150
// → 输出: AggregatedSpan(duration=350)
```

**优势**：
- ✅ 无锁竞争（独立service key）
- ✅ 纯内存操作（高性能）
- ✅ 水平扩展（增加实例）

---

## 故障恢复分析

### 方案A：状态持久化

**Instance 1 崩溃**：
```
1. Instance 1 崩溃
2. Instance 2 从repository加载WindowState
3. Instance 2 继续聚合
4. ✅ 快速恢复（秒级）
```

**问题**：
- ⚠️ 状态可能损坏
- ⚠️ 内存中未持久化的数据丢失

---

### 方案B：WAL先行

**Instance 1 崩溃**：
```
1. Instance 1 崩溃
2. WAL中Position记录最后消费位置
3. Instance 2 从Position重新消费
4. 重新聚合所有DP
5. ✅ 数据完整性强
```

**恢复时间**：
- 内存WAL：重启后全量重放（慢）
- Redis WAL：从Position增量重放（快）

---

## 最终一致性验证

### WAL先行架构的最终一致性

**正常场景**：
```
WAL: [DP1, DP2, DP3]
      ↓    ↓    ↓
  Instance1消费DP1, DP2, DP3
  → AggregatedSpan (merged attributes)
  → Export到下游
```

**故障场景**：
```
T0: Instance1消费DP1, DP2 → 状态在内存
T1: Instance1崩溃
T2: Instance2从WAL重放DP1, DP2, DP3
T3: Instance2重新聚合
T4: Instance2输出相同的AggregatedSpan
```

**一致性保证**：
- ✅ 所有DP都来自WAL（数据源一致）
- ✅ 聚合逻辑确定性的（AttributeMerger）
- ✅ 最终输出相同（最终一致性）

---

## 关键发现

### ✅ WAL先行架构的优势

1. **数据完整性**：WAL保证所有DP持久化
2. **水平扩展**：按service key分区
3. **无锁设计**：避免repository竞争
4. **故障恢复**：从WAL重放，状态可重建

### ⚠️ WAL先行架构的挑战

1. **恢复时间**：重放WAL需要时间
2. **内存压力**：本地聚合状态在内存
3. **去重机制**：需要幂等处理

---

## 推荐方案：混合架构

```
┌─────────────────────────────────────────────────────┐
│  WAL (Redis) - 数据持久化                           │
│  ┌─────────────────────────────────────────────┐   │
│  │ Consumer Group: 按service.name分区          │   │
│  │   - Instance1: service=A,C                  │   │
│  │   - Instance2: service=B                    │   │
│  └─────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────┘
           ↓                       ↓
    ┌────────────┐        ┌────────────┐
    │ Instance1  │        │ Instance2  │
    │ SpanEngine │        │ SpanEngine │
    │ (内存状态)  │        │ (内存状态)  │
    └────────────┘        └────────────┘
```

**关键设计**：
1. WAL分区：按`service.name`或自定义key
2. 本地状态：ConcurrentHashMap（纯内存）
3. 定期检查点：可选保存聚合状态到快速存储
4. 故障恢复：从上次checkpoint + WAL增量

---

## 结论

| 维度 | 状态持久化 | WAL先行 |
|------|-----------|---------|
| **数据完整性** | ⚠️ 中等（可能丢失） | ✅ 高（WAL保证） |
| **分布式能力** | ⚠️ 差（锁竞争） | ✅ 好（分区消费） |
| **性能** | ⚠️ 中等（repository I/O） | ✅ 高（内存聚合） |
| **故障恢复** | ✅ 快（秒级） | ⚠️ 慢（重放WAL） |
| **扩展性** | ⚠️ 差（共享状态） | ✅ 好（独立聚合） |

**推荐**：**WAL先行 + 按key分区** 的混合架构
