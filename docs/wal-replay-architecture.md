# WAL Replay架构设计文档

> OpenTelemetry Gateway WAL先行架构设计

---

## 架构概览

### 核心理念

**WAL先行（Write-Ahead Log First）**: 数据先持久化，后处理

```
┌─────────┐    ┌─────────┐    ┌─────────────┐    ┌──────────────┐
│Receiver │───>│   WAL   │───>│WALConsumer  │───>│WindowEngine  │
└─────────┘    └─────────┘    └─────────────┘    └──────────────┘
                     │                                  │
                     v                                  v
              ┌──────────┐                      ┌──────────┐
              │ Position │                      │Exporter │
              └──────────┘                      └──────────┘
```

### 数据流

```mermaid
sequenceDiagram
    participant Client
    participant Receiver
    participant WAL
    participant Position
    participant Consumer
    participant WindowEngine

    Client->>Receiver: OTLP Span数据
    Receiver->>WAL: append(data)
    WAL-->>Receiver: Position(seq, timestamp)
    
    Note over Consumer: 异步消费
    Consumer->>Position: loadLastPosition()
    Position-->>Consumer: Position(seq)
    Consumer->>WAL: readAll(after: seq)
    WAL-->>Consumer: Flux<Record>
    
    loop 每条记录
        Consumer->>WindowEngine: process(DataPoint)
        Consumer->>Position: update(pos)
    end
    
    Consumer->>Position: checkpoint()
```

---

## COLA分层架构

### 四层依赖

```
┌─────────────────────────────────────────────────────────┐
│                     Adapter Layer                        │
│  OTLPReceiver, HTTPReceiver                             │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│                   Application Layer                      │
│  WALConsumerService, PositionService, WindowEngineApp   │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│                      Domain Layer                        │
│  DataPoint, Window, Position, AggregatedSpan            │
│  IWAL, IPositionRepository, IWindowEngine               │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│                Infrastructure Layer                      │
│  MemoryWAL, RedisWAL, RedisPositionRepository           │
└─────────────────────────────────────────────────────────┘
```

### 依赖规则

| 层级 | 可依赖 | 不可依赖 |
|------|--------|----------|
| Adapter | App, Domain接口 | Infrastructure实现 |
| App | Domain接口, Infrastructure实现 | Domain实现 |
| Domain | Java标准库 | 框架、基础设施 |
| Infrastructure | Domain接口 | App层 |

### 示例

```java
// ✅ 正确 - App层依赖Domain接口
public class WALConsumerService {
    private final IWAL wal;                    // 接口
    private final IPositionRepository repo;     // 接口
}

// ❌ 错误 - 直接依赖Domain实现
public class WALConsumerService {
    private final MemoryWAL wal;  // 实现类 - 违反依赖倒置
}
```

---

## 核心组件

### 1. WAL（Write-Ahead Log）

**职责**: 持久化存储原始数据

**接口定义**:
```java
public interface IWAL {
    CompletableFuture<Position> append(byte[] data);
    Flux<Record> readAll();
    CompletableFuture<Position> ack(Position position);
}
```

**实现**:
- `MemoryWAL`: 内存实现（测试）
- `RedisWAL`: Redis实现（生产）

### 2. Position（位置管理）

**职责**: 记录消费进度

**接口定义**:
```java
public interface IPositionRepository {
    CompletableFuture<Void> save(Position position);
    CompletableFuture<Position> last();
}
```

**实现**:
- `MemoryPositionRepository`: 内存实现
- `RedisPositionRepository`: Redis实现

### 3. WALConsumerService（消费者服务）

**职责**: 从WAL消费数据并处理

**核心流程**:
```java
public Flux<AggregatedSpan> startConsumption() {
    Position start = positionService.loadLastPosition();
    
    return wal.readAll()
        .filter(r -> r.getPosition().compareTo(start) > 0)
        .doOnNext(r -> positionService.update(r.getPosition()))
        .map(this::deserializeDataPoint)
        .flatMap(dp -> windowEngine.process(Flux.just(dp)))
        .doOnComplete(() -> positionService.checkpoint());
}
```

### 4. PositionService（位置服务）

**职责**: 定期检查点保存

**核心功能**:
```java
public void start() {
    scheduler.scheduleAtFixedRate(
        this::checkpoint,
        5, 5, TimeUnit.SECONDS
    );
}
```

---

## 依赖倒置原则

### 问题

如果不使用接口，App层直接依赖Infrastructure实现：

```java
// ❌ 错误设计
public class WALConsumerService {
    private final RedisWAL wal;  // 依赖具体实现
    
    public WALConsumerService() {
        this.wal = new RedisWAL("localhost");  // 硬编码创建
    }
}
```

**问题**:
- 无法单元测试（无法Mock）
- 切换实现需要修改代码
- 违反开闭原则

### 解决方案

使用接口 + 依赖注入：

```java
// ✅ 正确设计
public class WALConsumerService {
    private final IWAL wal;  // 依赖抽象
    
    public WALConsumerService(IWAL wal) {  // 构造注入
        this.wal = wal;
    }
}

// Spring配置
@Bean
public IWAL wal(WALConfig config) {
    return new RedisWAL(config.getRedisHost());
}
```

**优势**:
- 可Mock测试
- 可切换实现（Redis → Kafka）
- 符合SOLID原则

---

## 数据模型

### Position（位置）

```java
public final class Position implements Comparable<Position> {
    private final long sequence;    // 序列号
    private final long timestamp;   // 时间戳
}
```

**特性**:
- 不可变（所有字段final）
- 可比较（实现Comparable）
- 值对象（无标识）

### Record（记录）

```java
public class Record {
    private final Position position;
    private final byte[] data;
    private final long timestamp;
}
```

### DataPoint（数据点）

```java
public class DataPoint {
    private final Map<String, String> attributes;
    private final long timestamp;
    private final byte[] traceData;
}
```

---

## 故障恢复流程

### 正常关闭

```
1. Receiver停止接收新数据
2. WALConsumer消费完所有记录
3. PositionService保存最终checkpoint
4. 系统关闭
```

### 异常崩溃

```
1. 系统崩溃
2. WAL中仍有未消费数据
3. 重启后：
   a. 从Redis加载Position
   b. 从Position之后开始消费
   c. 补偿处理未完成的窗口
```

### 恢复时间

```
恢复时间 = WAL消费延迟 + 窗口状态重建

优化：
- 增加checkpoint频率（5秒）
- 使用WAL状态快照
- 并行消费
```

---

## 监控指标

### 关键指标

| 指标名 | 类型 | 说明 |
|--------|------|------|
| `wal_consumer_lag` | Gauge | WAL未消费记录数 |
| `recovery_time_ms` | Timer | 恢复耗时 |
| `position_checkpoint_count` | Counter | checkpoint次数 |
| `position_checkpoint_duration` | Timer | checkpoint耗时 |

### Prometheus查询

```promql
# WAL消费延迟
wal_consumer_lag

# 恢复耗时P99
histogram_quantile(0.99, rate(recovery_time_ms_bucket[5m]))

# checkpoint成功率
rate(position_checkpoint_count_total[5m])
```

---

## 配置示例

### 完整配置

```yaml
gateway:
  window:
    session-gap: 60000
    max-duration: 300000
    processing:
      mode: "WAL_REPLAY"
  
  wal:
    type: "redis"
    max-size-bytes: 1073741824  # 1GB
  
  position:
    persistence: "redis"
    checkpoint-interval-seconds: 5

spring:
  redis:
    host: localhost
    port: 6379
    timeout: 5000
```

### 测试环境

```yaml
gateway:
  window:
    processing:
      mode: "REALTIME"
  wal:
    type: "memory"
    max-size-bytes: 10485760  # 10MB
  position:
    persistence: "memory"
```

---

## 最佳实践

1. **生产环境**: WAL_REPLAY + Redis持久化
2. **测试环境**: REALTIME + 内存实现
3. **监控**: 定期检查wal_consumer_lag
4. **备份**: 定期备份Redis Position数据
5. **容量**: WAL容量 ≥ 2倍峰值吞吐量
