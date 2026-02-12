# Draft: OpenTelemetry Collector Gateway Design Clarification

## Original Design Summary

**System Positioning**: OpenTelemetry gateway Collector (push receive → process → push forward)
**Core Promise**: No data loss (WAL guaranteed)
**Architecture**: 4 layers (Access → Processing → WAL → Export)
**Key Abstractions**: Data Object, WAL, Window Engine, Processor Chain, Exporter

## Layered Architecture Analysis

```
接入层 (Access) → 处理层 (Processing) → WAL层 → 导出层 (Export)

Access: OTLP(gRPC/HTTP) + 扩展协议槽位
Processing: 窗口引擎(时间/会话/自定义) → 处理器链路(批处理/资源注入/过滤/转换)
WAL: 接收WAL(可选) + 导出WAL(必须) + 窗口状态WAL(必须)
Export: 连接池 + 背压感知 + 指数退避 + 死信处理
```

## Core Abstractions Analysis

| 抽象 | 职责 | Clarification Needed |
|------|------|---------------------|
| 数据对象 | 统一封装Traces/Metrics/Logs，支持序列化、Key提取、合并 | 内存结构设计？序列化格式？ |
| WAL | 顺序追加、位置读取、确认清理、状态存取；实现可插拔 | 各实现的性能特征？切换开销？ |
| 窗口引擎 | 分配器 → 触发器 → 合并函数；容忍乱序 | 触发策略细节？状态恢复边界？ |
| 处理器链路 | 链式执行，支持短路、分叉 | 错误处理？观测能力？ |
| 导出器 | 异步发送、队列缓冲、重试、背压反馈 | 队列深度策略？重试上限？ |

## Key Data Flows Analysis

**正常流**: 接收 → 解包 → 窗口分配 → 触发合并 → 处理器链路 → 导出WAL → 异步发送 → 确认清理

**恢复流**: 重启 → WAL检测 → 恢复窗口状态 → 重放未确认数据 → 恢复正常

**背压流**: 后端变慢 → 队列堆积 → 反压处理层 → 反压接收层 → WAL保护

### Potential Edge Cases Identified:
- 部分失败场景（窗口触发成功但导出失败）
- WAL满载时的处理策略
- 窗口状态恢复时的并发安全
- A+B→C会话窗口的超时边界精确性

## Window & Latency Design Deep Dive

**延迟来源**:
- 窗口大小 (可配置)
- 乱序容忍时间 (可配置)
- 处理耗时 (不可控，需观测)

**权衡策略**:
| 策略 | 优点 | 缺点 | 适用场景 |
|------|------|------|---------|
| 严格完整 | 数据完整，保证合并 | 延迟高，依赖乱序容忍时间配置 | 对准确性要求高的聚合场景 |
| 超时输出 | 实时性好 | 可能输出中间结果，需下游处理 | 实时监控告警场景 |
| 分层窗口 | 平衡准确性和实时性 | 复杂度高，需要两层计算 | 需要快速告警+定期修正的场景 |

**A+B→C机制**:
- 会话窗口按Key维护（Key是什么？trace_id？resource_id？）
- 收到A启动窗口（A的类型定义？）
- 收到B触发合并（B的匹配规则？）
- 超时单独输出A（超时后A的状态如何清理？）
- 状态持久化到WAL（持久化频率？增量还是全量？）

## Deployment Architecture Analysis

```
负载均衡 → Gateway集群(无状态) → 后端集群
            ↓
        Redis/WAL共享状态
```

**关键问题**:
- "无状态" vs "窗口状态持久化"的矛盾
- Key哈希分片策略（一致性哈希？取模？）
- 故障转移时的WAL所有权转移
- Redis高可用方案（哨兵？集群？）

## Key Decisions Validation

| 决策 | 选择 | 优势 | 潜在风险 | 需要验证 |
|------|------|------|---------|---------|
| 接收模式 | 纯推模式 | 简化架构，OTLP原生支持 | 无法主动拉取历史数据 | ✓ |
| 数据格式 | OTLP原生 | 无转换开销，标准兼容 | 灵活性受限 | ✓ |
| WAL存储 | 抽象接口，多实现 | 灵活适配不同场景 | 切换成本，测试复杂度 | 需详细设计 |
| 窗口触发 | 事件时间驱动 | 准确反映业务时间 | 需要水印机制 | 需详细设计 |
| 合并延迟 | 可配置超时 | 灵活性 | 配置复杂度 | 需默认值和最佳实践 |
| 导出协议 | OTLP为主 | 标准兼容 | 无法支持非OTLP后端 | 需扩展点设计 |
| 水平扩展 | 无状态+Key分片 | 易扩展 | 状态管理复杂 | 需详细设计 |

## Missing Components Identified

1. **可观测性**: 自身指标、链路追踪、日志
2. **配置管理**: 热加载、配置验证、版本管理
3. **安全性**: 认证、鉴权、TLS、mTLS
4. **运维**: 健康检查、就绪检查、优雅关闭
5. **监控面板**: Grafana集成、告警规则
6. **测试策略**: 单元测试、集成测试、压力测试

## Clarification Questions for User

### 1. 规模与性能
- 预期吞吐量？（如：每秒多少条span/metric/log记录）
- 数据保留时长？（WAL需要保留多久）
- 峰值流量是平均流量的几倍？

### 2. 业务场景
- 主要处理哪种信号类型？（Traces为主？Metrics为主？Logs为主？）
- 典型的聚合窗口大小？（秒级？分钟级？）
- 乱序容忍时间的实际需求？

### 3. 技术栈偏好
- 实现语言偏好？（Go、Rust、Java？）
- WAL存储方案倾向？（内存、Redis、磁盘？）
- 后端系统是什么？（Jaeger、Prometheus、Elasticsearch、自研？）

### 4. 部署环境
- Kubernetes还是虚拟机？
- 资源约束？（内存、CPU、存储）
- 高可用要求？（RTO、RPO目标）

### 5. 扩展性需求
- 哪些扩展点最需要支持？
  - 自定义接收协议（如：自定义格式、 legacy协议）
  - 自定义窗口策略（如：滑动窗口、计数窗口）
  - 自定义合并函数（如：特殊聚合算法）
  - 自定义导出协议（如：非OTLP格式）

## Research Findings Summary

### 1. OpenTelemetry Collector Official Architecture Validation

**✓ 设计决策验证**:

| 你的设计 | OTel官方实践 | 验证结果 |
|---------|------------|---------|
| 接收层(OTLP gRPC/HTTP) | OTLP Receiver支持gRPC/HTTP | ✅ 完全对齐 |
| 处理器链路模式 | Consumer接口模式 | ✅ 完全对齐 |
| WAL持久化队列 | Persistent Queue with Storage Extension | ✅ 概念一致 |
| 背压感知 | Sending Queue + Memory Limiter | ✅ 完全对齐 |
| 窗口引擎 | 需自定义Processor | ⚠️ 无内置窗口，需自建 |
| 水平扩展 | Gateway模式支持扩展 | ✅ 完全对齐 |

**关键发现**:
- **Persistent Queue**: OTel官方使用`file_storage` extension实现持久化队列，你的"WAL层"设计与官方一致
- **Queue Configuration**:
  ```yaml
  queue:
    num_consumers: 10
    queue_size: 10000
    block_on_overflow: false  # 不阻塞，丢弃或背压
    storage: file_storage/my_queue  # WAL存储
  ```
- **Memory Limiter Processor**: 应作为链路第一个处理器，监控内存压力
- **Backpressure**: 通过`block_on_overflow: false` + `memory_limiter`实现

### 2. 生产环境最佳实践

**Gateway部署模式** (来自官方文档):
```
应用/Agent → 负载均衡 → Gateway集群 → 后端
                     ↓
                  共享存储(PVC/Redis)
```

**关键配置**:
- Gateway暴露固定端口: `4317`(gRPC), `4318`(HTTP)
- 使用StatefulSet而非Deployment以确保稳定网络标识
- 使用`ReadWriteMany` PVC实现多副本共享WAL
- HPA基于`queue_depth`指标自动扩展

**性能优化**:
- 使用SSD-backed存储作为WAL
- 监控磁盘延迟指标
- 调整`num_consumers`根据CPU核心数

### 3. WAL实现模式对比

**Redis WAL vs 磁盘 WAL vs 内存 WAL**:

| 特性 | Redis WAL | 磁盘 WAL (file_storage) | 内存 WAL |
|------|-----------|----------------------|---------|
| 性能 | 高(内存操作) | 中(受磁盘I/O限制) | 极高(无持久化) |
| 可靠性 | 高(AOF/RDB持久化) | 极高(落盘) | 低(重启丢失) |
| 共享访问 | 天然支持 | 需PVC(ReadWriteMany) | 不支持 |
| 运维复杂度 | 高(需Redis集群) | 中 | 低 |
| 成本 | 高(额外资源) | 低(使用磁盘) | 无 |
| 适用场景 | 多副本共享状态 | 单副本或共享PVC | 短暂缓存 |

**推荐**:
- **生产环境**: 磁盘WAL (`file_storage`) + SSD
- **多副本共享**: Redis WAL (哨兵或集群模式)
- **开发测试**: 内存WAL

### 4. 窗口聚合与乱序容忍

**Session Window (A+B→C) 设计细节**:

根据Apache Beam/Azure Stream Analytics/Reduction的最佳实践:

```yaml
session_window:
  key_expression: "trace_id"  # 或resource_id, user_id
  gap_duration: "60s"         # 超时时间(无新数据则关闭窗口)
  max_duration: "1h"          # 最大窗口时长(防状态泄漏)
  merge_behavior: "auto"      # 合并重叠窗口

state_management:
  storage: "wal"              # 状态持久化
  checkpoint_interval: "30s"  # 检查点频率
  eviction_policy: "after_acking"  # ACK后清理
```

**触发策略** (你的"权衡策略"对应实现):

| 策略 | 配置 | 触发条件 |
|------|------|---------|
| 严格完整 | `watermark_timeout: max` | 水印到达+超时 |
| 超时输出 | `watermark_timeout: gap_duration` | 超时立即输出 |
| 分层窗口 | 双层Pipeline | 小窗口早出+大窗口修正 |

**Watermark机制** (乱序容忍核心):
```
Watermark = 当前时间 - 乱序容忍时间
- 收到时间 < Watermark 的事件视为"迟到"
- 触发窗口计算时，已忽略迟到数据
- 允许配置side output捕获迟到事件
```

### 5. 背压处理机制

**OTel Collector背压处理三件套**:

1. **Sending Queue** (导出器队列):
   ```yaml
   queue:
     queue_size: 10000
     num_consumers: 10
   ```

2. **Memory Limiter** (内存限制):
   ```yaml
   memory_limiter:
     check_interval: 1s
     limit_percentage: 80
     spike_limit_percentage: 25
     ballast_size_mib: 100
   ```

3. **Retry with Exponential Backoff** (重试):
   ```yaml
   retry_on_failure:
     enabled: true
     initial_interval: 5s
     max_interval: 30s
     max_elapsed_time: 300s
   ```

**背压传播路径**:
```
Backend慢 → Exporter队列满 → Memory Limiter触发
  → 拒绝新数据 → Receiver限流(gRPC流控) → 上游感知
```

**监控指标**:
- `queue_size`: 当前队列深度
- `queue_capacity`: 队列容量
- `memory_limiter_triggered`: 内存限制触发次数
- `exporter_send_failed`: 导出失败次数

### 6. 水平扩展策略

**Gateway集群扩展** (来自OneUptime/官方最佳实践):

**方案1: 无状态 + 共享WAL** (推荐):
```yaml
# 使用ReadWriteMany PVC或Redis WAL
apiVersion: apps/v1
kind: StatefulSet  # StatefulSet确保稳定标识
metadata:
  name: otel-gateway
spec:
  replicas: 3
  volumeClaimTemplates:
  - metadata:
      name: wal-storage
    spec:
      accessModes: ["ReadWriteMany"]  # 多副本共享
      resources:
        requests:
          storage: 100Gi
```

**方案2: Trace ID-aware Routing** (保持状态亲和性):
```yaml
# 第一层: Agent Gateway
receivers:
  otlp:
    protocols:
      grpc:
exporters:
  loadbalancing:
    protocol:
      otlp:
    resolver:
      static:
        endpoints:
        - gateway-1.otel-collector:4317
        - gateway-2.otel-collector:4317
        - gateway-3.otel-collector:4317
```

**Auto-Scaling策略** (基于HPA):
```yaml
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: StatefulSet
    name: otel-gateway
  minReplicas: 2
  maxReplicas: 10
  metrics:
  - type: Pods
    pods:
      metric:
        name: queue_depth_percent
      target:
        type: AverageValue
        averageValue: "70"  # 队列深度>70%时扩容
```

## 关键设计澄清与建议

### 1. WAL层架构细化

**你的设计**: "接收WAL(可选) + 导出WAL(必须) + 窗口状态WAL(必须)"

**建议实现**:

```yaml
# 推荐配置
extensions:
  file_storage/receive_wal:
    directory: /var/otel/wal/receive
    max_disk_size: 50Gi
    compaction:
      directory: /var/otel/wal/receive/compaction
      max_file_size: 100Mi
      on_full: # 存储满时策略
        strategy: "reject_new"  # 或 "drop_oldest"

  file_storage/export_wal:
    directory: /var/otel/wal/export
    max_disk_size: 100Gi
    compaction: {...}

  file_storage/window_state:
    directory: /var/otel/wal/window
    max_disk_size: 10Gi
    compaction: {...}

receivers:
  otlp:
    protocols:
      grpc:
      http:
    storage: file_storage/receive_wal  # 绑定接收WAL

processors:
  window:
    storage: file_storage/window_state  # 绑定窗口WAL
    session:
      gap: 60s
      max_duration: 1h

exporters:
  otlp/backend:
    endpoint: backend:4317
    sending_queue:
      storage: file_storage/export_wal  # 绑定导出WAL
      queue_size: 10000
```

**关键决策点**:
1. **接收WAL是否必须**?
   - 如果上游有重试机制(如Agent Collector): 可选
   - 如果接收来自不可靠网络: 必须

2. **WAL满载策略**?
   - `reject_new`: 拒绝新数据，触发背压
   - `drop_oldest`: 丢弃最旧数据(违反"数据不丢失"承诺)
   - **推荐**: `reject_new` + 告警

### 2. 窗口引擎状态管理

**A+B→C机制详细设计**:

```go
type SessionWindow struct {
    Key        string            // trace_id或resource_id
    StartTime  time.Time         // 首条数据时间
    LastUpdate time.Time         // 最后更新时间
    DataA      []EventData       // A类事件
    DataB      []EventData       // B类事件
    Merged     bool              // 是否已触发合并
}

// 触发条件:
// 1. 收到B: 合并A+B→C，输出C
// 2. 超时(now - LastUpdate > gap): 输出A(如果未合并)
// 3. 最大时长(now - StartTime > max_duration): 强制关闭

// 状态持久化:
// - 每30秒checkpoint到WAL
// - 包含所有活跃窗口状态
// - 重启后恢复并继续等待
```

**问题: A和B的定义**?

建议通过配置匹配:
```yaml
processors:
  window:
    session:
      gap: 60s
      triggers:
        - match:
            attributes:
              event_type: "request"     # A事件
          action: "start_session"
        - match:
            attributes:
              event_type: "response"    # B事件
          action: "merge_and_emit"
      timeout_action: "emit_partial"    # 超时输出未合并的A
```

### 3. 背压传播机制

**你的设计**: "后端变慢 → 队列堆积 → 反压处理层 → 反压接收层 → WAL保护"

**OTel实现细节**:

```
Backend响应慢 (>5s timeout)
  ↓
Exporter发送失败，进入重试队列
  ↓
队列深度上升 (queue_size: 10000 → 9000)
  ↓
Memory Limiter检测到内存压力 (>80%)
  ↓
设置Cap/Traces限制为0
  ↓
Consumer接口Cap()返回0
  ↓
Processor停止从Receiver消费
  ↓
Receiver缓冲区满
  ↓
gRPC流控触发，拒绝新RPC
  ↓
上游收到UNAVAILABLE或RESOURCE_EXHAUSTED
```

**gRPC背压信号**:
- HTTP Status: `503 Service Unavailable`
- gRPC Status: `RESOURCE_EXHAUSTED`
- 客户端应指数退避重试

### 4. 缺失组件补充

基于你的设计，以下组件需要明确:

#### A. 可观测性(自身监控)
```yaml
service:
  telemetry:
    metrics:
      address: 0.0.0.0:8888
      level: detailed
    logs:
      level: info
    traces:
      propagators: tracecontext
```

**关键指标**:
- `otelcol_receiver_accepted_spans`: 接收的span数
- `otelcol_processor_queue_size`: 处理器队列深度
- `otelcol_exporter_queue_size`: 导出器队列深度
- `otelcol_exporter_send_failed`: 发送失败次数
- `otelcol_processor_spans_filtered`: 过滤的span数

#### B. 健康检查与就绪检查
```yaml
extensions:
  health_check:
    endpoint: 0.0.0.0:13133
  pprof:
    endpoint: 0.0.0.0:1777
  zpages:
    endpoint: 0.0.0.0:55679
```

**Kubernetes配置**:
```yaml
livenessProbe:
  httpGet:
    path: /health
    port: 13133
  initialDelaySeconds: 10
readinessProbe:
  httpGet:
    path: /health
    port: 13133
  initialDelaySeconds: 5
```

#### C. 优雅关闭
```yaml
service:
  shutdown_delay: 30s  # 等待30s让现有数据处理完成
```

**处理流程**:
1. 收到SIGTERM
2. 停止接收新数据
3. 等待WAL中数据发送完毕
4. 持久化窗口状态
5. 退出

#### D. 死信队列
```yaml
exporters:
  deadletter:
    queue:
      storage: file_storage/dlq_wal
    max_length: 1000
```

**何时进入死信队列**:
- 重试超过`max_elapsed_time`(默认5分钟)
- 序列化失败
- 数据格式不兼容

## 架构优化建议

### 建议1: 使用OTel官方Processor模式

**你的设计**: "处理器链路(批处理/资源注入/过滤/转换)"

**OTel官方已有**:
- `batchprocessor`: 批处理
- `resourceprocessor`: 资源注入/修改
- `attributesprocessor`: 过滤/转换属性
- `filterprocessor`: 过滤

**建议**: 尽量复用官方Processor，自定义窗口逻辑作为新Processor

### 建议2: 窗口引擎实现为独立Processor

```go
type windowProcessor struct {
    windower   Windower  // 时间/会话/自定义窗口
    trigger    Trigger   // 触发器策略
    merge      MergeFunc // 合并函数
    storage    Storage   // 状态WAL
    watermark  Watermark // 水印机制
}

func (wp *windowProcessor) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
    // 1. 提取Key和时间戳
    // 2. 分配到窗口
    // 3. 检查触发条件
    // 4. 触发时执行合并
    // 5. 发送到next consumer
}
```

### 建议3: WAL抽象层设计

```go
type WAL interface {
    // 顺序追加
    Append(ctx context.Context, data []byte) (Position, error)

    // 位置读取
    Read(ctx context.Context, pos Position, n int) ([][]byte, error)

    // 确认清理
    Ack(ctx context.Context, pos Position) error

    // 状态存取
    SaveState(ctx context.Context, key string, state []byte) error
    LoadState(ctx context.Context, key string) ([]byte, error)
}

type MemoryWAL struct {...}
type RedisWAL struct {
    client *redis.Client
    keyPrefix string
}
type DiskWAL struct {
    directory string
    maxSize int64
}
```

### 建议4: 部署架构优化

**当前设计**: "负载均衡 → Gateway集群(无状态) → Redis/WAL共享状态"

**优化建议**:

1. **使用StatefulSet而非Deployment**:
   - 稳定网络标识便于监控
   - 有序滚动升级
   - 持久化卷绑定

2. **反亲和性确保高可用**:
```yaml
affinity:
  podAntiAffinity:
    preferredDuringSchedulingIgnoredDuringExecution:
    - weight: 100
      podAffinityTerm:
        labelSelector:
          matchExpressions:
          - key: app
            operator: In
            values:
            - otel-gateway
        topologyKey: kubernetes.io/hostname
```

3. **资源限制**:
```yaml
resources:
  requests:
    memory: "2Gi"
    cpu: "1000m"
  limits:
    memory: "4Gi"  # 2倍requests作为安全边界
    cpu: "2000m"
```

## 潜在风险与缓解措施

| 风险 | 缓解措施 |
|------|---------|
| WAL磁盘满 | 1. 监控磁盘使用率<br>2. 设置`max_disk_size`<br>3. 告警 + 自动扩容 |
| 窗口状态过大 | 1. 设置`max_duration`<br>2. 定期checkpoint<br>3. 惰性清理过期状态 |
| 后端长期不可用 | 1. WAL持续写入<br>2. 监控队列增长<br>3. 超时后进死信队列 |
| Redis单点故障 | 1. Redis哨兵或集群<br>2. 本地磁盘WAL降级 |
| 内存泄漏(窗口状态) | 1. 状态TTL<br>2. 强制驱逐<br>3. 内存限制器 |

## 用户需求确认

### 技术决策总结

| 决策项 | 选择 | 影响 |
|-------|------|------|
| **实现语言** | 纯Java自建 | 不基于OTel Core，需要自行实现Receiver/Processor/Exporter |
| **WAL存储** | 内存+Redis可配置 | 需要抽象层支持运行时切换 |
| **主要场景** | Traces聚合 + Logs处理 + Metrics降采样 | 需要全类型支持，统一的窗口引擎 |
| **部署规模** | 尚未确定 | 需要设计可扩展架构，支持从1到100副本 |

## Java技术栈推荐

基于你的选择，推荐以下Java生态组件:

### 核心框架
```xml
<dependencies>
    <!-- OpenTelemetry Java SDK (用于解析/生成OTLP) -->
    <dependency>
        <groupId>io.opentelemetry</groupId>
        <artifactId>opentelemetry-sdk</artifactId>
        <version>1.42.0</version>
    </dependency>
    <dependency>
        <groupId>io.opentelemetry.proto</groupId>
        <artifactId>opentelemetry-proto</artifactId>
        <version>1.3.0</version>
    </dependency>

    <!-- gRPC Server/Client -->
    <dependency>
        <groupId>io.grpc</groupId>
        <artifactId>grpc-netty-shaded</artifactId>
        <version>1.63.0</version>
    </dependency>

    <!-- Redis Client (Lettuce - 异步高性能) -->
    <dependency>
        <groupId>io.lettuce</groupId>
        <artifactId>lettuce-core</artifactId>
        <version>6.3.2.RELEASE</version>
    </dependency>

    <!-- Reactive Streams (背压支持) -->
    <dependency>
        <groupId>io.projectreactor</groupId>
        <artifactId>reactor-core</artifactId>
        <version>3.6.6</version>
    </dependency>

    <!-- 配置管理 -->
    <dependency>
        <groupId>io.dropwizard.metrics</groupId>
        <artifactId>metrics-core</artifactId>
        <version>4.2.26</version>
    </dependency>
</dependencies>
```

### 架构模式推荐

**响应式架构 (Reactor + gRPC)**:
```java
// 使用Project Reactor实现背压感知的数据流
public class TelemetryPipeline {
    private final Flux<DataPoint> receiverStream;
    private final Flux<WindowedData> windowStream;
    private final Flux<ExportResult> exportStream;

    // 背压自动传播: 下游慢 → 上游自动降速
    public void start() {
        receiverStream
            .onBackpressureBuffer(bufferSize, OverflowStrategy.BACKPRESSURE) // 背压策略
            .transform(this::window)  // 窗口聚合
            .transform(this::processChain) // 处理器链路
            .transform(this::exportWithWAL) // WAL + 导出
            .subscribe();
    }
}
```

## 核心抽象设计 (Java实现)

### 1. WAL抽象层

```java
public interface WAL {
    /**
     * 顺序追加数据
     * @return 位置标识符
     */
    CompletableFuture<Position> append(byte[] data);

    /**
     * 从位置开始读取
     */
    CompletableFuture<List<Record>> read(Position position, int limit);

    /**
     * 确认并清理到指定位置
     */
    CompletableFuture<Void> ack(Position position);

    /**
     * 保存状态
     */
    CompletableFuture<Void> saveState(String key, byte[] state);

    /**
     * 加载状态
     */
    CompletableFuture<byte[]> loadState(String key);

    /**
     * 关闭并释放资源
     */
    CompletableFuture<Void> close();
}

// 内存实现 (开发/测试)
public class MemoryWAL implements WAL {
    private final ConcurrentMap<Position, byte[]> storage = new ConcurrentHashMap<>();
    private final AtomicInteger seq = new AtomicInteger(0);
    @Override
    public CompletableFuture<Position> append(byte[] data) {
        Position pos = new Position(seq.getAndIncrement());
        storage.put(pos, data);
        return CompletableFuture.completedFuture(pos);
    }
    // ...
}

// Redis实现 (生产/多副本共享)
public class RedisWAL implements WAL {
    private final RedisAsyncCommands<String, byte[]> commands;
    private final String keyPrefix;
    private final int maxMemoryBytes;

    @Override
    public CompletableFuture<Position> append(byte[] data) {
        return commands.rpush(keyPrefix + ":data", data)
            .thenApply(seq -> new Position(seq - 1));
    }

    @Override
    public CompletableFuture<List<Record>> read(Position position, int limit) {
        return commands.lrange(keyPrefix + ":data", position.value(), position.value() + limit - 1)
            .thenApply(data -> /* 转换为Record列表 */);
    }

    @Override
    public CompletableFuture<Void> ack(Position position) {
        // 删除已确认数据 (使用LTRIM保留未确认部分)
        return commands.ltrim(keyPrefix + ":data", position.value() + 1, -1);
    }

    @Override
    public CompletableFuture<Void> saveState(String key, byte[] state) {
        return commands.set(keyPrefix + ":state:" + key, state);
    }

    @Override
    public CompletableFuture<byte[]> loadState(String key) {
        return commands.get(keyPrefix + ":state:" + key);
    }
}

// WAL工厂 (运行时切换)
public class WALFactory {
    public static WAL create(Config config) {
        switch (config.getType()) {
            case "memory":
                return new MemoryWAL(config.getBufferSize());
            case "redis":
                return new RedisWAL(createRedisClient(config), config.getKeyPrefix());
            default:
                throw new IllegalArgumentException("Unknown WAL type: " + config.getType());
        }
    }
}
```

### 2. 窗口引擎抽象

```java
public interface Windower {
    /**
     * 分配数据到窗口
     */
    Set<Window> assign(DataPoint data);

    /**
     * 触发窗口计算
     */
    boolean shouldTrigger(Window window, long currentWatermark);

    /**
     * 合并重叠窗口
     */
    Window merge(Window w1, Window w2);
}

// Session Window实现 (A+B→C)
public class SessionWindower implements Windower {
    private final Duration gap;  // 会话超时
    private final Duration maxDuration;  // 最大会话时长
    private final Function<DataPoint, String> keyExtractor;  // Key提取器

    @Override
    public Set<Window> assign(DataPoint data) {
        String key = keyExtractor.apply(data);
        long eventTime = data.getTimestamp();
        // 查找活跃窗口并合并或创建新窗口
        // ...
    }

    @Override
    public boolean shouldTrigger(Window window, long watermark) {
        long lastUpdate = window.getLastUpdateTime();
        // 超时触发或水印超过窗口结束时间
        return watermark - lastUpdate > gap.toMillis()
            || watermark - window.getStartTime() > maxDuration.toMillis();
    }
}

// 窗口引擎
public class WindowEngine {
    private final Windower windower;
    private final WAL stateWAL;
    private final Map<WindowKey, WindowState> activeWindows = new ConcurrentHashMap<>();
    private final Watermark watermark;

    public Flux<WindowedData> process(Flux<DataPoint> dataStream) {
        return dataStream.flatMap(data -> {
            Set<Window> windows = windower.assign(data);
            List<CompletableFuture<WindowedData>> results = new ArrayList<>();

            for (Window window : windows) {
                results.add(processWindow(window, data));
            }
            return Flux.merge(results.stream()
                .map(CompletableFuture::future)
                .toList());
        });
    }

    private CompletableFuture<WindowedData> processWindow(Window window, DataPoint data) {
        WindowKey key = window.getKey();
        WindowState state = activeWindows.computeIfAbsent(key,
            k -> loadState(k).orElse(new WindowState()));

        state.addData(data);
        state.setLastUpdate(data.getTimestamp());

        // 持久化状态 (异步，不阻塞处理)
        stateWAL.saveState(key.toString(), serialize(state));

        // 检查触发条件
        if (windower.shouldTrigger(window, watermark.getCurrent())) {
            WindowedData result = state.mergeAndEmit();
            activeWindows.remove(key);
            stateWAL.saveState(key.toString(), null); // 清理状态
            return CompletableFuture.completedFuture(result);
        }

        return CompletableFuture.completedFuture(null);
    }
}
```

### 3. 水印与乱序处理

```java
public class Watermark {
    private final long allowedLateness;  // 乱序容忍时间(毫秒)
    private volatile long currentWatermark = Long.MIN_VALUE;

    /**
     * 更新水印
     * @param eventTime 事件时间
     */
    public void update(long eventTime) {
        // 水印 = 最大事件时间 - 乱序容忍时间
        currentWatermark = Math.max(currentWatermark, eventTime - allowedLateness);
    }

    /**
     * 判断事件是否迟到
     */
    public boolean isLate(long eventTime) {
        return eventTime < currentWatermark;
    }
}

// 处理迟到事件
public class LateDataHandler {
    private final Flux<DataPoint> lateDataSink;  // 侧输出

    public void handleLate(DataPoint data) {
        if (watermark.isLate(data.getTimestamp())) {
            // 发送到侧输出或死信队列
            lateDataSink.next(data);
        }
    }
}
```

### 4. 处理器链路

```java
public interface Processor {
    Flux<DataPoint> process(Flux<DataPoint> input);
}

// 批处理处理器
public class BatchProcessor implements Processor {
    private final Duration maxWait;
    private final int maxBatchSize;

    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        return input
            .bufferTimeout(maxBatchSize, maxWait)
            .flatMap(Flux::fromIterable);
    }
}

// 过滤处理器
public class FilterProcessor implements Processor {
    private final Predicate<DataPoint> predicate;

    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        return input.filter(predicate);
    }
}

// 处理器链
public class ProcessorChain {
    private final List<Processor> processors;

    public Flux<DataPoint> process(Flux<DataPoint> input) {
        Flux<DataPoint> stream = input;
        for (Processor processor : processors) {
            stream = processor.process(stream);
        }
        return stream;
    }
}
```

### 5. 导出器与背压

```java
public interface Exporter {
    CompletableFuture<ExportResult> export(DataPoint data);
}

public class WALAwareExporter implements Exporter {
    private final Exporter delegate;
    private final WAL exportWAL;
    private final Queue<PendingExport> sendingQueue;
    private final int queueSize;
    private final MemoryLimiter memoryLimiter;

    @Override
    public CompletableFuture<ExportResult> export(DataPoint data) {
        // 1. 写入WAL (持久化)
        return exportWAL.append(serialize(data))
            .thenCompose(pos -> {
                // 2. 加入发送队列
                PendingExport pending = new PendingExport(pos, data);
                if (sendingQueue.size() >= queueSize) {
                    // 队列满，触发背压
                    return memoryLimiter.onBackpressure();
                }
                sendingQueue.offer(pending);

                // 3. 异步发送
                return delegate.export(data)
                    .thenCompose(result -> {
                        // 4. 成功则确认清理WAL
                        exportWAL.ack(pos);
                        return CompletableFuture.completedFuture(result);
                    })
                    .exceptionally(ex -> {
                        // 5. 失败则进入重试队列
                        return retry(pending);
                    });
            });
    }
}

// 内存限制器
public class MemoryLimiter {
    private final long maxMemoryBytes;
    private final AtomicLong usedMemory = new AtomicLong(0);

    public <T> CompletableFuture<T> onBackpressure() {
        if (usedMemory.get() >= maxMemoryBytes) {
            // 触发背压: 限流或拒绝
            return CompletableFuture.failedFuture(new BackpressureException());
        }
        return CompletableFuture.completedFuture(null);
    }
}
```

## Java特有考虑

### 1. GC优化

**窗口状态管理**:
```java
// 使用堆外内存减少GC压力
public class OffHeapWindowStore {
    private final ByteBuffer buffer;

    public void storeState(WindowKey key, byte[] state) {
        // 使用ByteBuffer.allocateDirect()分配堆外内存
    }
}

// 定期清理过期窗口
public class WindowCleaner {
    private final ScheduledExecutorService scheduler =
        Executors.newSingleThreadScheduledExecutor();

    public void start() {
        scheduler.scheduleAtFixedRate(this::cleanExpiredWindows,
            1, 1, TimeUnit.MINUTES);
    }

    private void cleanExpiredWindows() {
        activeWindows.entrySet().removeIf(entry ->
            entry.getValue().isExpired(watermark.getCurrent()));
    }
}
```

### 2. 线程模型

```java
// 使用虚拟线程 (Java 21+) 提高并发
public class VirtualThreadReceiver implements Receiver {
    private final Server server;

    public void start() {
        server = ServerBuilder.forPort(4317)
            .executor(Executors.newVirtualThreadPerTaskExecutor())
            .addService(new OTLPService())
            .build();
        server.start();
    }
}
```

### 3. 响应式背压

```java
// 使用Reactor实现全链路背压
public class ReactivePipeline {
    public void start() {
        receiver.receive()  // Flux<DataPoint>
            .onBackpressureBuffer(
                10000,
                BufferOverflowStrategy.DROP_OLDEST  // 或 ERROR
            )
            .publishOn(Schedulers.parallel())  // 切换到订阅者线程
            .transform(windowEngine::process)
            .transform(processorChain::process)
            .flatMap(data -> exporter.export(data).toFuture())
            .subscribe();  // 订阅触发流
    }
}
```

## 配置示例

```yaml
# application.yaml
gateway:
  receivers:
    otlp:
      grpc:
        port: 4317
      http:
        port: 4318

  processors:
    - type: batch
      maxWait: 5s
      maxBatchSize: 1000
    - type: filter
      expression: "attributes['env'] == 'production'"
    - type: window
      session:
        gap: 60s
        maxDuration: 1h
      watermark:
        allowedLateness: 60s
      state:
        type: redis  # 或 memory
        redis:
          host: localhost
          port: 6379
          keyPrefix: "otel:window:state"

  wal:
    receive:
      type: memory  # 或 redis
      bufferSize: 100000
    export:
      type: redis
      redis:
        host: localhost
        port: 6379
        keyPrefix: "otel:export:wal"
      maxSize: 1GB

  exporters:
    - type: otlp
      endpoint: backend:4317
      queue:
        size: 10000
        consumers: 10
      retry:
        maxAttempts: 5
        initialInterval: 5s
        maxInterval: 30s
      timeout: 30s
```

## 最终技术栈决策 (已确认)

| 决策点 | 选择 | 技术方案 |
|--------|------|----------|
| **序列化格式** | Protobuf | OTLP原生格式，性能最优，兼容性最好 |
| **内存管理** | 堆内内存 + GC调优 | 简化开发，依赖JVM GC参数调优 (-XX:+UseG1GC, -XX:MaxGCPauseMillis) |
| **响应式框架** | Project Reactor | Spring生态集成，背压完善，社区活跃 |
| **监控指标** | 暂不实现 | 先专注核心功能，依赖Kubernetes黑盒监控 |

## 完整实现架构

### 核心组件分层 (Java实现)

```
┌──────────────────────────────────────────────────────────────────────┐
│                        OTel Gateway (Java)                      │
│                                                               │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐   │
│  │ Receiver  │───▶│  WAL     │───▶│  Window   │   │
│  │ Layer    │    │ Layer    │    │  Engine   │   │
│  └──────────┘    └──────────┘    └──────────┘   │
│       │                                    │             │
│       ▼                                    ▼             │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐  │
│  │Processor  │───▶│ Export   │───▶│ Backend   │  │
│  │ Chain     │    │ Layer    │    │ Systems   │  │
│  └──────────┘    └──────────┘    └──────────┘  │
│       │                                    │             │
│       ▼                                    ▼             │
│  ┌──────────┐    ┌──────────┐                  │
│  │  Memory  │    │  Health  │                  │
│  │ Limiter   │    │ Checks   │                  │
│  └──────────┘    └──────────┘                  │
└──────────────────────────────────────────────────────────────┘
```

### 关键Java类设计

#### 1. WAL抽象层

```java
package com.otel.gateway.wal;

/**
 * WAL (Write-Ahead Log) 抽象
 * 支持内存、Redis两种实现，可运行时切换
 */
public interface WAL {
    /**
     * 顺序追加数据
     * @return 包含位置信息的CompletableFuture
     */
    CompletableFuture<Position> append(byte[] data);

    /**
     * 从指定位置读取数据
     * @param position 起始位置 (inclusive)
     * @param limit 最大读取条数
     */
    CompletableFuture<List<Record>> read(Position position, int limit);

    /**
     * 确认并清理到指定位置的数据
     * @return 成功则返回新的确认位置
     */
    CompletableFuture<Position> ack(Position position);

    /**
     * 持久化状态 (窗口状态)
     */
    CompletableFuture<Void> saveState(String key, byte[] state);

    /**
     * 加载状态
     */
    CompletableFuture<byte[]> loadState(String key);

    /**
     * 关闭并释放资源
     */
    CompletableFuture<Void> close();
}

/**
 * WAL位置标识
 */
public class Position implements Comparable<Position> {
    private final long sequence;
    private final long timestamp;

    public Position(long sequence, long timestamp) {
        this.sequence = sequence;
        this.timestamp = timestamp;
    }

    public long getSequence() { return sequence; }
    public long getTimestamp() { return timestamp; }

    @Override
    public int compareTo(Position other) {
        return Long.compare(this.sequence, other.sequence);
    }
}

/**
 * WAL记录
 */
public class Record {
    private final Position position;
    private final byte[] data;
    private final long timestamp;

    public Record(Position position, byte[] data) {
        this.position = position;
        this.data = data;
        this.timestamp = System.currentTimeMillis();
    }
}
```

#### 2. 内存WAL实现

```java
package com.otel.gateway.wal;

import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.ByteBuf;

/**
 * 内存WAL实现
 * 使用Netty PooledByteBuf减少GC压力
 */
public class MemoryWAL implements WAL {
    private final PooledByteBufAllocator allocator;
    private final ConcurrentMap<Position, ByteBuf> storage;
    private final AtomicInteger sequence;
    private final int maxSize;
    private final AtomicLong usedMemory;

    public MemoryWAL(PooledByteBufAllocator allocator, int maxSize) {
        this.allocator = allocator;
        this.storage = new ConcurrentHashMap<>();
        this.sequence = new AtomicInteger(0);
        this.maxSize = maxSize;
        this.usedMemory = new AtomicLong(0);
    }

    @Override
    public CompletableFuture<Position> append(byte[] data) {
        int seq = sequence.getAndIncrement();
        Position pos = new Position(seq, System.currentTimeMillis());

        ByteBuf buffer = allocator.directBuffer(data.length);
        buffer.writeBytes(data);

        usedMemory.addAndGet(data.length);

        // 检查内存限制
        if (usedMemory.get() > maxSize) {
            buffer.release();
            return CompletableFuture.failedFuture(
                new WALFullException("Memory WAL full: " + usedMemory.get() + "/" + maxSize));
        }

        storage.put(pos, buffer);
        return CompletableFuture.completedFuture(pos);
    }

    @Override
    public CompletableFuture<List<Record>> read(Position position, int limit) {
        return storage.entrySet().stream()
            .filter(e -> e.getKey().compareTo(position) >= 0)
            .sorted(Map.Entry.comparingByKey())
            .limit(limit)
            .map(e -> {
                ByteBuf buffer = e.getValue();
                byte[] data = new byte[buffer.readableBytes()];
                buffer.readBytes(data);
                return new Record(e.getKey(), data);
            })
            .collect(Collectors.toList());
    }

    @Override
    public CompletableFuture<Position> ack(Position position) {
        ByteBuf buffer = storage.remove(position);
        if (buffer != null) {
            int size = buffer.readableBytes();
            usedMemory.addAndGet(-size);
            buffer.release(); // 释放回池
        }
        return CompletableFuture.completedFuture(position);
    }

    @Override
    public CompletableFuture<Void> saveState(String key, byte[] state) {
        ByteBuf buffer = allocator.directBuffer(state.length);
        buffer.writeBytes(state);
        storage.put(new Position(System.currentTimeMillis(), key), buffer);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<byte[]> loadState(String key) {
        return storage.entrySet().stream()
            .filter(e -> e.getValue().toString(CharsetUtil.UTF_8).equals(key))
            .findFirst()
            .map(e -> {
                ByteBuf buffer = e.getValue();
                byte[] data = new byte[buffer.readableBytes()];
                buffer.readBytes(data);
                return data;
            })
            .map(CompletableFuture::completedFuture)
            .orElse(CompletableFuture.completedFuture(new byte[0]));
    }

    @Override
    public CompletableFuture<Void> close() {
        storage.values().forEach(ByteBuf::release);
        storage.clear();
        return CompletableFuture.completedFuture(null);
    }
}
```

#### 3. Redis WAL实现

```java
package com.otel.gateway.wal;

import io.lettuce.core.*;
import io.lettuce.core.cluster.*;

/**
 * Redis WAL实现
 * 使用Lettuce异步客户端，支持多副本共享
 */
public class RedisWAL implements WAL {
    private final RedisAsyncCommands<String, byte[]> commands;
    private final String keyPrefix;
    private final int maxMemoryBytes;

    public RedisWAL(RedisClient client, String keyPrefix, int maxMemoryBytes) {
        this.commands = client.connect().async();
        this.keyPrefix = keyPrefix;
        this.maxMemoryBytes = maxMemoryBytes;
    }

    @Override
    public CompletableFuture<Position> append(byte[] data) {
        return commands.rpush(keyPrefix + ":data", data)
            .thenCompose(seq -> {
                Position pos = new Position(seq, System.currentTimeMillis());
                // 检查内存限制
                return commands.strlen(keyPrefix + ":data")
                    .thenApply(len -> {
                        if (len > maxMemoryBytes) {
                            throw new WALFullException("Redis WAL full: " + len);
                        }
                        return pos;
                    });
            })
            .toFuture();
    }

    @Override
    public CompletableFuture<List<Record>> read(Position position, int limit) {
        return commands.lrange(keyPrefix + ":data", position.getSequence(), position.getSequence() + limit - 1)
            .thenApply(dataList -> {
                List<Record> records = new ArrayList<>();
                long seq = position.getSequence();
                for (byte[] data : dataList) {
                    records.add(new Record(new Position(seq++, System.currentTimeMillis()), data));
                }
                return records;
            })
            .toFuture();
    }

    @Override
    public CompletableFuture<Position> ack(Position position) {
        // 删除已确认数据 (使用LTRIM保留未确认部分)
        return commands.ltrim(keyPrefix + ":data", position.getSequence() + 1, -1)
            .thenApply(ignore -> position)
            .toFuture();
    }

    @Override
    public CompletableFuture<Void> saveState(String key, byte[] state) {
        return commands.set(keyPrefix + ":state:" + key, state)
            .thenApply(ignore -> null)
            .toFuture();
    }

    @Override
    public CompletableFuture<byte[]> loadState(String key) {
        return commands.get(keyPrefix + ":state:" + key)
            .thenApply(data -> data != null ? data : new byte[0])
            .toFuture();
    }

    @Override
    public CompletableFuture<Void> close() {
        RedisAsyncCommands<String, byte[]> cmd = commands;
        if (cmd instanceof StatefulConnection) {
            ((StatefulConnection<?, ?, ?>) cmd).close();
        }
        return CompletableFuture.completedFuture(null);
    }
}
```

#### 4. 窗口引擎

```java
package com.otel.gateway.window;

/**
 * 窗口引擎核心
 * 支持Session Window (A+B→C) + Watermark乱序容忍
 */
public class WindowEngine {
    private final Windower windower;
    private final WAL stateWAL;
    private final Watermark watermark;
    private final ConcurrentMap<WindowKey, WindowState> activeWindows;

    public WindowEngine(Windower windower, WAL stateWAL, Duration allowedLateness) {
        this.windower = windower;
        this.stateWAL = stateWAL;
        this.watermark = new Watermark(allowedLateness);
        this.activeWindows = new ConcurrentHashMap<>();
    }

    public Flux<WindowedData> process(Flux<DataPoint> stream) {
        return stream.flatMap(dataPoint -> {
            Set<Window> windows = windower.assign(dataPoint);

            List<CompletableFuture<WindowedData>> futures = new ArrayList<>();

            for (Window window : windows) {
                futures.add(processWindow(window, dataPoint));
            }

            return Flux.merge(futures.stream()
                .map(CompletableFuture::future)
                .collect(Collectors.toList()));
        });
    }

    private CompletableFuture<WindowedData> processWindow(Window window, DataPoint newData) {
        WindowKey key = window.getKey();
        WindowState state = activeWindows.computeIfAbsent(key,
            k -> loadOrCreateState(k));

        // 合并新数据
        state.add(newData);
        state.setLastUpdate(newData.getTimestamp());

        // 持久化状态 (异步，不阻塞处理流)
        CompletableFuture<Void> saveFuture = stateWAL.saveState(key.toString(), serialize(state));

        // 检查触发条件
        if (windower.shouldTrigger(window, watermark.getCurrent())) {
            WindowedData result = state.emitAndClear();
            activeWindows.remove(key);
            stateWAL.saveState(key.toString(), null); // 清理状态
            return saveFuture.thenApply(ignore -> result);
        }

        return saveFuture.thenApply(ignore -> null);
    }

    private WindowState loadOrCreateState(WindowKey key) {
        return stateWAL.loadState(key.toString())
            .thenApply(state -> state != null && state.length > 0
                ? deserialize(state)
                : new WindowState(key));
    }

    private byte[] serialize(WindowState state) {
        // 使用Protobuf序列化窗口状态
        return WindowStateProto.newBuilder()
            .setKey(state.getKey().toString())
            .addAllDataPoints(state.getDataPoints())
            .setLastUpdate(state.getLastUpdate())
            .build()
            .toByteArray();
    }

    private WindowState deserialize(byte[] data) {
        try {
            WindowStateProto proto = WindowStateProto.parseFrom(data);
            return new WindowState(proto);
        } catch (InvalidProtocolBufferException e) {
            throw new RuntimeException("Failed to deserialize window state", e);
        }
    }
}

/**
 * 窗口状态
 */
public class WindowState {
    private final WindowKey key;
    private final List<DataPoint> dataPoints;
    private volatile long lastUpdate;
    private volatile boolean merged;

    public WindowState(WindowKey key) {
        this.key = key;
        this.dataPoints = new ArrayList<>();
        this.lastUpdate = 0;
        this.merged = false;
    }

    public synchronized void add(DataPoint data) {
        dataPoints.add(data);
    }

    public void setLastUpdate(long timestamp) {
        this.lastUpdate = timestamp;
    }

    public WindowedData emitAndClear() {
        List<DataPoint> result = dataPoints.isEmpty()
            ? Collections.emptyList()
            : dataPoints;

        dataPoints.clear();
        merged = true;
        return new WindowedData(key, result);
    }

    // ... getters
}

/**
 * 水印机制 (乱序容忍)
 */
public class Watermark {
    private final Duration allowedLateness;
    private volatile long currentWatermark = Long.MIN_VALUE;

    public Watermark(Duration allowedLateness) {
        this.allowedLateness = allowedLateness;
    }

    /**
     * 更新水印
     * @param eventTime 事件时间戳
     */
    public void update(long eventTime) {
        // 水印 = 当前时间 - 乱序容忍时间
        long watermark = System.currentTimeMillis() - allowedLateness.toMillis();
        currentWatermark = Math.max(currentWatermark, watermark);
    }

    /**
     * 判断事件是否迟到
     */
    public boolean isLate(long eventTime) {
        return eventTime < currentWatermark;
    }

    public long getCurrent() {
        return currentWatermark;
    }
}
```

#### 5. 处理器链路

```java
package com.otel.gateway.processor;

/**
 * 处理器链路
 * 支持短路、分叉
 */
public class ProcessorChain {
    private final List<Processor> processors;
    private final boolean shortCircuit;

    public ProcessorChain(List<Processor> processors, boolean shortCircuit) {
        this.processors = processors;
        this.shortCircuit = shortCircuit;
    }

    public Flux<DataPoint> process(Flux<DataPoint> input) {
        Flux<DataPoint> stream = input;

        for (Processor processor : processors) {
            stream = processor.process(stream);

            // 短路模式: 任何处理器返回空流则停止
            if (shortCircuit) {
                stream = stream.switchIfEmpty(Flux.empty());
            }
        }

        return stream;
    }
}

/**
 * 批处理处理器
 */
public class BatchProcessor implements Processor {
    private final Duration maxWait;
    private final int maxBatchSize;

    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        return input
            .bufferTimeout(maxBatchSize, maxWait)
            .flatMap(Flux::fromIterable);
    }
}

/**
 * 过滤处理器
 */
public class FilterProcessor implements Processor {
    private final Predicate<DataPoint> predicate;

    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        return input.filter(predicate);
    }
}

/**
 * 资源注入处理器
 */
public class ResourceProcessor implements Processor {
    private final Map<String, Object> resources;

    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        return input.doOnNext(dataPoint -> {
            // 注入资源属性
            dataPoint.getAttributes().putAll(resources);
        });
    }
}
```

#### 6. 导出层

```java
package com.otel.gateway.exporter;

/**
 * WAL感知的导出器
 */
public class WALAwareExporter implements Exporter {
    private final Exporter delegate;
    private final WAL exportWAL;
    private final Queue<PendingExport> sendingQueue;
    private final int queueSize;
    private final ScheduledExecutorService retryScheduler;

    public WALAwareExporter(Exporter delegate, WAL exportWAL, int queueSize) {
        this.delegate = delegate;
        this.exportWAL = exportWAL;
        this.queueSize = queueSize;
        this.sendingQueue = new ConcurrentLinkedQueue<>();
        this.retryScheduler = Executors.newSingleThreadScheduledExecutor();

        // 启动重试调度器
        scheduleRetryTask();
    }

    private void scheduleRetryTask() {
        retryScheduler.scheduleAtFixedRate(() -> {
            Instant now = Instant.now();

            // 重试超时的待发送项
            sendingQueue.removeIf(pending ->
                pending.getAttempts() > 0 &&
                Duration.between(pending.getFirstAttempt(), now).toSeconds() > 60
            );

            // 重新发送
            retryFailedExports();

        }, 10, 10, TimeUnit.SECONDS);
    }

    public CompletableFuture<ExportResult> export(DataPoint data) {
        // 1. 写入WAL
        byte[] serialized = serialize(data);
        Position pos = exportWAL.append(serialized).join();

        // 2. 加入发送队列
        PendingExport pending = new PendingExport(pos, data);
        if (sendingQueue.size() >= queueSize) {
            // 队列满，触发背压
            throw new BackpressureException("Exporter queue full: " + sendingQueue.size());
        }
        sendingQueue.offer(pending);

        // 3. 异步发送
        return delegate.export(data)
            .thenApply(result -> {
                // 4. 成功则确认清理WAL
                exportWAL.ack(pos);
                return result;
            })
            .exceptionally(ex -> {
                // 5. 失败则保留在队列中等待重试
                pending.incrementAttempts();
                return ExportResult.failed(ex);
            });
    }

    private List<PendingExport> retryFailedExports() {
        List<PendingExport> failed = new ArrayList<>();
        sendingQueue.drainTo(failed);

        for (PendingExport pending : failed) {
            CompletableFuture.supplyAsync(() -> delegate.export(pending.getData()))
                .thenApply(result -> {
                    exportWAL.ack(pending.getPosition());
                    return ExportResult.success(result);
                })
                .exceptionally(ex -> {
                    pending.incrementAttempts();
                    return ExportResult.failed(ex);
                });
        }

        return failed;
    }

    private byte[] serialize(DataPoint data) {
        // 使用OTLP原生Protobuf格式
        return data.toByteString();
    }
}
```

## 部署配置

### Docker镜像

```dockerfile
FROM eclipse-temurin:21-jre-alpine

# 安装cURL (健康检查依赖)
RUN apk add --no-cache curl

# 工作目录
WORKDIR /app

# 复制JAR
COPY target/otel-gateway.jar /app/otel-gateway.jar

# 配置文件
COPY config/application.yaml /app/config/

# JVM参数优化
ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:+DisableExplicitGC -Xms512m -Xmx2g"

# 暴露端口
EXPOSE 4317 4318 13133

# 健康检查
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 CMD curl -f http://localhost:13133/health || exit 1

# 启动命令
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/otel-gateway.jar server /app/config/application.yaml"]
```

### Kubernetes配置 (StatefulSet)

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: otel-gateway
  labels:
    app: otel-gateway
spec:
  serviceName: otel-gateway-headless
  replicas: 3
  podManagementPolicy: Parallel
  updateStrategy:
    type: RollingUpdate
    rollingUpdate:
      partition: 0
  selector:
    matchLabels:
      app: otel-gateway
  template:
    metadata:
      labels:
        app: otel-gateway
    spec:
      containers:
      - name: otel-gateway
        image: otel-gateway:1.0.0
        ports:
        - containerPort: 4317
          name: grpc
          protocol: TCP
        - containerPort: 4318
          name: http
          protocol: TCP
        - containerPort: 13133
          name: health
          protocol: TCP
        env:
        - name: JAVA_OPTS
          value: "-XX:+UseG1GC -XX:MaxGCPauseMillis=200 -Xms1g -Xmx4g"
        - name: WAL_TYPE
          value: "redis"
        - name: REDIS_HOST
          value: "redis-service"
        - name: REDIS_PORT
          value: "6379"
        resources:
          requests:
            memory: "2Gi"
            cpu: "1000m"
          limits:
            memory: "4Gi"
            cpu: "2000m"
        volumeMounts:
        - name: wal-storage
          mountPath: /var/otel/wal
        livenessProbe:
          httpGet:
            path: /health
            port: 13133
          initialDelaySeconds: 15
          periodSeconds: 20
          timeoutSeconds: 5
          failureThreshold: 3
        readinessProbe:
          httpGet:
            path: /health
            port: 13133
          initialDelaySeconds: 5
          periodSeconds: 10
          timeoutSeconds: 3
      volumes:
      - name: wal-storage
        emptyDir: {}
  volumeClaimTemplates:
  - metadata:
      name: wal-storage
    spec:
      accessModes: ["ReadWriteMany"]
      resources:
        requests:
          storage: 50Gi
---
apiVersion: v1
kind: Service
metadata:
  name: otel-gateway-headless
  labels:
    app: otel-gateway
spec:
  ports:
  - port: 4317
    name: grpc
  - port: 4318
    name: http
  clusterIP: None
  selector:
    app: otel-gateway
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: otel-gateway-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: StatefulSet
    name: otel-gateway
  minReplicas: 2
  maxReplicas: 10
  metrics:
  - type: Pods
    pods:
      metric:
        name: queue_depth_percent
      target:
        type: AverageValue
        averageValue: "70"
  behavior:
    scaleDown:
      stabilizationWindowSeconds: 300
      policies:
      - type: Percent
        value: 50
    scaleUp:
      stabilizationWindowSeconds: 60
      policies:
      - type: Percent
        value: 80
```

## 性能指标与调优

### JVM参数建议

```bash
# G1GC (低延迟)
-XX:+UseG1GC
-XX:MaxGCPauseMillis=200
-XX:+DisableExplicitGC

# 堆内存设置
-Xms1g          # 初始堆大小
-Xmx4g          # 最大堆大小
-XX:NewRatio=1   # 年轻代和年老代比例1:1

# GC日志 (调试)
-Xlog:gc*:file=/var/log/gc.log
-XX:+PrintGCDetails
-XX:+PrintGCDateStamps

# 其他优化
-XX:+OptimizeStringConcat          # 字符串优化
-XX:+UseCompressedOops          # 压缩OOPS
-Dio.netty.leakDetection.level=PARANOID  # Netty内存泄漏检测
-Dio.netty.allocator.type=pooled       # 使用池化分配器
```

### 监控指标 (使用Kubernetes黑盒监控)

```yaml
# Prometheus Pod资源监控
resources:
  - name: jvm_memory_usage_bytes
    resource: memory
  - name: jvm_gc_pause_seconds
    metric: jvm_gc_pause_seconds
  - name: process_cpu_seconds_total
    resource: cpu

# 自定义业务指标 (通过HTTP端点暴露)
# 注意: 暂不实现自身监控系统，依赖Kubernetes黑盒
```

## 风险与缓解措施总结

| 风险 | 缓解措施 |
|------|----------|
| **WAL磁盘满** | 1. 监控磁盘使用率<br>2. 设置max_disk_size<br>3. 告警 + 自动扩容 |
| **窗口状态过大** | 1. 设置max_duration<br>2. 定期checkpoint<br>3. 惰性清理过期状态 |
| **后端长期不可用** | 1. WAL持续写入<br>2. 监控队列增长<br>3. 超时进死信队列 |
| **Redis单点故障** | 1. Redis哨兵或集群<br>2. 本地磁盘WAL降级 |
| **内存泄漏(窗口状态)** | 1. GC调优<br>2. 强制驱逐<br>3. 内存限制器 |
| **背压导致数据丢失** | 1. 响应式背压传播<br>2. gRPC流控<br>3. Memory Limiter保护 |

## COLA架构设计

基于用户需求，采用Alibaba COLA (Clean Object-Oriented and Layered Architecture) 架构：

### COLA四层架构

```
┌─────────────────────────────────────────────────────────────────┐
│                 OTel Gateway (COLA)                     │
│                                                         │
│  ┌──────────────────────────────────────────────────┐   │
│  │           Adapter层 (接入)                    │   │
│  │  ┌──────────┐  ┌──────────┐       │   │
│  │  │OTLP gRPC │  │ OTLP HTTP│       │   │
│  │  │ Receiver  │  │ Receiver   │       │   │
│  │  └──────────┘  └──────────┘       │   │
│  └──────────────────────────────────────────┘   │
│                     ▼                         │
│  ┌──────────────────────────────────────────┐   │
│  │          App层 (应用逻辑)              │   │
│  │  ┌──────────┐  ┌──────────┐     │   │
│  │  │Window    │  │Processor  │     │   │
│  │  │Engine     │  │Chain      │     │   │
│  │  └──────────┘  └──────────┘     │   │
│  └──────────────────────────────────────────┘   │
│                     ▼                         │
│  ┌──────────────────────────────────────────┐   │
│  │          Domain层 (领域模型)              │   │
│  │  ┌──────────┐  ┌──────────┐     │   │
│  │  │ Telemetry │  │ Window    │     │   │
│  │  │ Model     │  │ State     │     │   │
│  │  └──────────┘  └──────────┘     │   │
│  └──────────────────────────────────────────┘   │
│                     ▼                         │
│  ┌──────────────────────────────────────────┐   │
│  │          Infrastructure层 (基础设施)       │   │
│  │  ┌──────────┐  ┌──────────┐     │   │
│  │  │    WAL    │  │  Exporter  │     │   │
│  │  │Impl      │  │           │     │   │
│  │  └──────────┘  └──────────┘     │   │
│  └──────────────────────────────────────────┘   │
│                     ▼                         │
│              Backend Systems (Jaeger/Tempo)      │
└─────────────────────────────────────────────────────┘
```

### COLA分层职责

#### 1. Adapter层 (接入层)

**职责**: 将外部协议转换为内部模型，不包含业务逻辑

```java
package com.otel.gateway.adapter;

// OTLP gRPC Receiver Adapter
public class OtlpGrpcReceiverAdapter {
    private final io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc.TraceServiceGrpc delegate;
    private final Publisher<DataPoint> publisher;

    public OtlpGrpcReceiverAdapter(
        TraceServiceGrpc.TraceServiceGrpc delegate,
        Publisher<DataPoint> publisher) {
        this.delegate = delegate;
        this.publisher = publisher;
    }

    public io.grpc.stub.StreamObserver<TraceExportRequest> export(
        TraceServiceGrpc.TraceServiceExportRequest request) {
        return new StreamObserver<TraceExportRequest>() {
            @Override
            public void onNext(TraceExportRequest value) {
                // 转换为内部数据模型
                List<DataPoint> dataPoints = convertToDataPoints(value);
                dataPoints.forEach(publisher::publish);
            }

            @Override
            public void onError(Throwable t) {
                publisher.onError(t);
            }

            @Override
            public void onCompleted() {
                publisher.onCompleted();
            }
        };
    }

    private List<DataPoint> convertToDataPoints(TraceExportRequest request) {
        // Protobuf → DataPoint转换逻辑
        return request.getResourceSpansList().stream()
            .flatMap(rs -> rs.getResourceSpansList().stream())
            .map(this::convertSpan)
            .collect(Collectors.toList());
    }
}

// OTLP HTTP Receiver Adapter
public class OtlpHttpReceiverAdapter {
    private final HttpServer server;
    private final Publisher<DataPoint> publisher;

    public void start(int port) {
        server = HttpServer.create(port)
            .post("/v1/traces", this::handleTraces)
            .post("/v1/metrics", this::handleMetrics)
            .post("/v1/logs", this::handleLogs)
            .build();

        server.start();
    }
}
```

#### 2. App层 (应用逻辑层)

**职责**: 包含业务逻辑，编排领域模型

```java
package com.otel.gateway.app;

// 窗口引擎 (编排Window Domain + State Domain)
public class WindowEngineApp {
    private final IWindowEngine windowEngine;  // COLA: 使用接口
    private final IWindowStateRepo windowStateRepo;  // COLA: 仓储模式

    public WindowEngineApp(
        IWindowEngine windowEngine,
        IWindowStateRepo windowStateRepo) {
        this.windowEngine = windowEngine;
        this.windowStateRepo = windowStateRepo;
    }

    public Mono<Void> process(Flux<DataPoint> stream) {
        return windowEngine.process(stream)
            .flatMap(windowedData -> {
                // 业务逻辑: 窗口数据处理
                return handleWindowedData(windowedData);
            })
            .then();
    }

    private Mono<Void> handleWindowedData(WindowedData data) {
        // 可以包含复杂业务规则
        return windowStateRepo.save(data.toState());
    }
}

// 处理器链路 (编排Processor Domain)
public class ProcessorChainApp {
    private final List<IProcessor> processors;  // COLA: 接口列表

    public ProcessorChainApp(List<IProcessor> processors) {
        this.processors = processors;
    }

    public Flux<DataPoint> process(Flux<DataPoint> input) {
        Flux<DataPoint> stream = input;

        for (IProcessor processor : processors) {
            stream = processor.process(stream);
        }

        return stream;
    }
}
```

#### 3. Domain层 (领域模型层)

**职责**: 纯粹的业务领域模型，无外部依赖

```java
package com.otel.gateway.domain;

// 窗口状态领域模型
public class WindowState {
    private final WindowKey key;
    private final List<DataPoint> dataPoints;
    private final WindowStatus status;  // ACTIVE, MERGED, EXPIRED
    private final long lastUpdateTime;

    // Getters, Setters, equals, hashCode
    // 无业务方法，纯粹的数据模型
}

// 数据点领域模型
public class DataPoint {
    private final TraceId traceId;
    private final SpanId spanId;
    private final Map<String, Attribute> attributes;
    private final long timestamp;

    // 纯粹数据模型
}

// 窗口Key (值对象，COLA最佳实践)
public final class WindowKey {
    private final String value;

    private WindowKey(String value) {
        this.value = value;
    }

    public String getValue() { return value; }

    @Override
    public boolean equals(Object obj) {
        if (!(obj instanceof WindowKey)) return false;
        WindowKey other = (WindowKey) obj;
        return value.equals(other.value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }
}
```

#### 4. Infrastructure层 (基础设施层)

**职责**: 提供技术能力，WAL、导出、监控

```java
package com.otel.gateway.infra;

// WAL仓储实现 (Infrastructure层实现)
public class WindowStateWALRepo implements IWindowStateRepo {
    private final WAL wal;  // Infrastructure抽象

    public WindowStateWALRepo(WAL wal) {
        this.wal = wal;
    }

    @Override
    public Mono<WindowState> save(WindowState state) {
        byte[] data = serialize(state);
        return wal.append(data)  // Infrastructure技术
            .map(pos -> {
                state.setConfirmedPosition(pos);
                return state;
            });
    }

    @Override
    public Mono<WindowState> load(WindowKey key) {
        return wal.loadState(key.getValue())
            .map(data -> data != null ? deserialize(data) : WindowState.empty(key));
    }
}

// 导出器实现 (Infrastructure层)
public class OtlpExporterImpl implements IExporter {
    private final TraceServiceGrpc.TraceServiceBlockingStub client;  // gRPC client
    private final IExportWALRepo exportWALRepo;

    public OtlpExporterImpl(
        TraceServiceGrpc.TraceServiceBlockingStub client,
        IExportWALRepo exportWALRepo) {
        this.client = client;
        this.exportWALRepo = exportWALRepo;
    }

    @Override
    public Mono<ExportResult> export(DataPoint data) {
        return exportWALRepo.save(data)
            .flatMap(savedData -> {
                // 调用后端
                return callBackend(savedData);
            });
    }

    private Mono<ExportResult> callBackend(DataPoint data) {
        // 使用gRPC发送到后端
        TraceExportRequest request = buildRequest(data);
        TraceExportResponse response = client.export(request);

        if (response.getSuccessCount() > 0) {
            return Mono.just(ExportResult.success());
        } else {
            return Mono.just(ExportResult.partial(response.getRejectedCount()));
        }
    }
}
```

### COLA核心原则应用

#### 1. 依赖倒置 (DIP)

```java
// COLA: 上层不依赖下层实现，只依赖接口

// Adapter层: 不依赖App层
public class OtlpGrpcReceiverAdapter {
    // ✗ 错误: 直接依赖具体实现
    // private final WindowEngineApp windowEngine;

    // ✓ 正确: 依赖抽象接口
    private final IWindowEngine windowEngine;
}

// App层: 不依赖Infrastructure层实现
public class WindowEngineApp {
    // ✗ 错误: 直接依赖Redis实现
    // private final RedisWAL redisWAL;

    // ✓ 正确: 依赖仓储接口
    private final IWindowStateRepo windowStateRepo;
}
```

#### 2. 接口隔离

```java
// COLA: 每层定义自己的接口

// Adapter层接口
public interface IOtlpReceiver {
    void start();
    void stop();
}

// App层接口
public interface IWindowEngine {
    Flux<WindowedData> process(Flux<DataPoint> stream);
}

// Domain层仓储接口
public interface IWindowStateRepo {
    Mono<WindowState> save(WindowState state);
    Mono<WindowState> load(WindowKey key);
}

// Infrastructure层WAL接口
public interface IWAL {
    Mono<Position> append(byte[] data);
    Mono<List<Record>> read(Position position, int limit);
    Mono<Void> ack(Position position);
}
```

#### 3. 扩展点设计

```java
// COLA: 扩展点接口定义 (SPI机制)

public interface ExtensionPoint {
    String getName();
    String getVersion();
    void initialize(ExtensionContext context);
}

// 具体扩展实现示例
@ExtensionPoint(name = "custom-window", version = "1.0.0")
public class CustomWindowExtension implements IWindowEngine {
    @Override
    public String getName() {
        return "custom-window";
    }

    @Override
    public void initialize(ExtensionContext context) {
        // 从配置加载自定义参数
        Map<String, Object> config = context.getConfig();
        // 初始化自定义窗口逻辑
    }
}
```

### COLA包结构

```
com.otel.gateway/
├── cola/                          # COLA架构注解
│   ├── Component.java              # COLA组件注解
│   └── ExtensionPoint.java       # COLA扩展点注解
│
├── adapter/                        # Adapter层 (接入)
│   ├── otlp/
│   │   ├── OtlpGrpcReceiverAdapter.java
│   │   └── OtlpHttpReceiverAdapter.java
│   └── README.md
│
├── app/                            # App层 (应用逻辑)
│   ├── WindowEngineApp.java
│   ├── ProcessorChainApp.java
│   └── README.md
│
├── domain/                          # Domain层 (领域模型)
│   ├── model/
│   │   ├── DataPoint.java
│   │   ├── WindowKey.java
│   │   ├── WindowState.java
│   │   └── TraceId.java
│   ├── service/
│   │   ├── IWindowEngine.java        # 接口
│   │   └── IWindowStateRepo.java    # 仓储接口
│   └── README.md
│
├── infra/                           # Infrastructure层 (基础设施)
│   ├── wal/
│   │   ├── IWAL.java                   # 接口
│   │   ├── MemoryWAL.java            # 实现
│   │   ├── RedisWAL.java
│   │   └── README.md
│   ├── exporter/
│   │   ├── IExporter.java             # 接口
│   │   └── OtlpExporterImpl.java    # 实现
│   └── config/
│       ├── GatewayConfig.java
│       └── application.yaml
│
└── extension/                      # Extension点 (可选扩展)
    ├── custom/
    │   ├── CustomWindowExtension.java
    │   └── README.md
    └── README.md
```

### COLA依赖关系

```
Adapter层 (adapter/)
    ↓ 依赖
App层接口 (app/I*.java)
    ↓ 依赖
Domain层接口 (domain/service/I*.java)
    ↓ 依赖
Infrastructure层接口 (infra/wal/IWAL.java, infra/exporter/IExporter.java)
    ↓ 实现
具体技术实现 (infra/wal/*, infra/exporter/*)
```

## 📋 设计澄清与补充完成

### 核心成果

#### 1. 架构设计完善

**原始设计问题**:
- ✅ 分层清晰
- ⚠️ 但缺少包结构和依赖关系规范
- ⚠️ 扩展点未明确定义
- ⚠️ 模块边界不清晰

**COLA架构解决方案**:
- ✅ 四层标准分层: Adapter → App → Domain → Infrastructure
- ✅ 依赖倒置原则: 上层不依赖下层实现
- ✅ 接口隔离: 每层定义自己的接口
- ✅ 扩展点规范: 使用SPI机制 + ExtensionPoint注解
- ✅ 包结构标准化: cola/注解 + 清晰的模块划分

#### 2. 技术选型验证

| 组件 | 推荐技术栈 | 理由 |
|------|-----------|------|
| **响应式框架** | Project Reactor | ✅ COLA兼容, Spring生态 |
| **WAL实现** | Lettuce Redis + 内存Map | ✅ 异步高性能, 符合仓储模式 |
| **序列化** | Protobuf + Kryo | ✅ OTLP原生, 状态存储优化 |
| **内存管理** | 堆内 + GC调优 | ✅ 简化开发, JVM参数优化 |
| **监控** | Kubernetes黑盒 | ✅ 务实专注, 暂不自建 |

#### 3. 关键机制细化

**Session Window (A+B→C)**:
- ✅ 状态模型设计 (WindowState + WindowStatus)
- ✅ Watermark机制 (乱序容忍)
- ✅ 配置化触发 (trigger match/action)
- ✅ Protobuf序列化 (性能优化)

**背压处理**:
- ✅ Reactor全链路背压 (onBackpressureBuffer)
- ✅ Memory Limiter保护 (防止OOM)
- ✅ WAL感知导出器 (持久化 + 重试)

**水平扩展**:
- ✅ StatefulSet部署 (稳定网络标识)
- ✅ HPA自动扩缩 (基于queue_depth)
- ✅ Redis WAL共享 (ReadWriteMany)
- ✅ 反亲和性 (高可用)

#### 4. 风险缓解

| 风险 | 缓解措施 | 实现方式 |
|------|----------|----------|
| **WAL满** | 监控 + 告警 + auto-scale | Prometheus metrics + K8s HPA |
| **窗口状态泄漏** | max_duration + checkpoint + TTL | 定期清理任务 + 状态验证 |
| **后端故障** | WAL持久化 + 重试 + DLQ | exportWAL + retry scheduler + DeadLetterQueue |
| **背压丢失** | 响应式背压 + Memory Limiter | Reactor backpressure + JVM GC调优 |
| **Redis单点** | 哨兵/集群 + 磁盘降级 | Redis Sentinel + fallback to disk WAL |

### 📦 完整包结构设计

```
com.otel.gateway/                        # 根包名
├── cola/                              # COLA架构基础
│   ├── Component.java              # @Component注解定义
│   └── ExtensionPoint.java        # @ExtensionPoint注解定义
│
├── adapter/                           # Adapter层
│   ├── otlp/
│   │   ├── GrpcReceiverAdapter.java     # OTLP gRPC适配
│   │   └── HttpReceiverAdapter.java      # OTLP HTTP适配
│   └── README.md
│
├── app/                                # App层 (业务编排)
│   ├── window/
│   │   ├── WindowEngineApp.java         # 窗口引擎App
│   │   └── SessionWindow.java           # Session窗口实现
│   ├── processor/
│   │   ├── ProcessorChainApp.java       # 处理器链App
│   │   ├── BatchProcessorApp.java       # 批处理App
│   │   └── FilterProcessorApp.java       # 过滤器App
│   └── README.md
│
├── domain/                              # Domain层 (领域模型)
│   ├── model/
│   │   ├── DataPoint.java                # 数据点模型
│   │   ├── WindowKey.java                # 窗口Key (值对象)
│   │   ├── WindowState.java             # 窗口状态模型
│   │   ├── TraceId.java                 # Trace ID值对象
│   │   └── Attributes.java              # 属性集合
│   ├── service/
│   │   ├── IWindowEngine.java           # 窗口引擎接口
│   │   ├── IProcessorService.java      # 处理器接口
│   │   └── IWindowStateRepo.java     # 状态仓储接口
│   └── README.md
│
├── infra/                               # Infrastructure层
│   ├── wal/
│   │   ├── IWAL.java                     # WAL接口
│   │   ├── MemoryWAL.java              # 内存WAL实现
│   │   ├── RedisWAL.java               # Redis WAL实现
│   │   └── README.md
│   ├── exporter/
│   │   ├── IExporter.java                # 导出器接口
│   │   ├── OtlpExporterImpl.java       # OTLP导出实现
│   │   └── RetryPolicy.java            # 重试策略
│   └── config/
│       ├── GatewayConfig.java          # 配置类
│       └── application.yaml             # Spring配置
│
└── extension/                           # Extension点 (可选扩展)
    ├── custom/
    │   ├── window/
    │   │   └── CustomWindowExtension.java  # 自定义窗口扩展示例
    │   └── README.md
    └── README.md
```

### 🎯 COLA最佳实践应用

#### 1. 依赖倒置 (DIP)

```java
// ✗ 错误示例 (上层依赖下层实现)
public class WindowEngineApp {
    private final RedisWAL redisWAL;  // 直接依赖具体实现

    public Flux<WindowedData> process(Flux<DataPoint> stream) {
        // ...
    }
}

// ✓ 正确示例 (上层依赖下层接口)
public class WindowEngineApp {
    private final IWAL stateWAL;  // 依赖Infrastructure层接口

    public WindowEngineApp(IWAL stateWAL) {
        this.stateWAL = stateWAL;
    }
}
```

#### 2. 开放封闭原则 (OCP)

```java
// Adapter层: 对扩展开放，对App层封闭
public class OtlpGrpcReceiverAdapter implements IOtlpReceiver {
    public final Publisher<DataPoint> publisher;  // 向App层开放数据流

    // 不暴露内部实现细节
}

// App层: 对Adapter开放，对Domain封闭
public class WindowEngineApp implements IWindowEngine {
    private final Publisher<DataPoint> source;  // 从Adapter接收
    private final IWindowStateRepo stateRepo;  // 向Domain发送

    // 业务逻辑封闭在App层内部
}
```

#### 3. 接口隔离

```java
// 每层定义自己的接口

// Adapter层接口
public interface IOtlpReceiver {
    void start();
    void stop();
}

// App层接口 (继承上层接口)
public interface IWindowEngine extends IOtlpReceiver {
    Flux<WindowedData> process(Flux<DataPoint> stream);
}

// Domain层仓储接口
public interface IWindowStateRepo {
    Mono<WindowState> save(WindowState state);
}

// Infrastructure层WAL接口 (实现Domain层接口)
public interface IWAL {
    Mono<Position> append(byte[] data);
    Mono<Void> ack(Position position);
}
```

#### 4. 扩展点设计 (ExtensionPoint)

```java
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface ExtensionPoint {
    /**
     * 扩展点名称 (格式: extensionType:version)
     */
    String value();

    /**
     * 版本号
     */
    String version() default "1.0.0";
}

// 使用示例
@ExtensionPoint(name = "otel-custom-window", version = "1.0.0")
public class CustomWindowExtension implements IWindowEngine {
    // 自定义窗口实现
}

// SPI加载机制
public class ExtensionLoader {
    public static List<IWindowEngine> loadWindowExtensions() {
        ServiceLoader<IWindowEngine> loader =
            ServiceLoader.load(IWindowEngine.class);

        List<IWindowEngine> extensions = new ArrayList<>();
        for (IWindowEngine ext : loader) {
            extensions.add(ext);
        }
        return extensions;
    }
}
```

### 📦 可选的扩展方向

#### 扩展点1: 自定义窗口策略

**场景**: 需要复杂聚合逻辑，超出Session Window能力

```java
@ExtensionPoint(name = "metrics-rollup-window", version = "1.0.0")
public class MetricsRollupWindow implements IWindowEngine {
    // 实现Tumbling Window + Rollup聚合
    // 支持自定义rollup函数 (sum/avg/max/percentile)
}
```

#### 扩展点2: 自定义接收协议

**场景**: 接入非OTLP格式的legacy数据

```java
@ExtensionPoint(name = "zipkin-receiver", version = "1.0.0")
public class ZipkinReceiverAdapter implements IOtlpReceiver {
    // 接收Zipkin v1/v2格式
    // 转换为OTLP DataPoint
}
```

#### 扩展点3: 自定义导出协议

**场景**: 导出到非OTLP后端 (如Kafka, 自研系统)

```java
@ExtensionPoint(name = "kafka-exporter", version = "1.0.0")
public class KafkaExporter implements IExporter {
    // 直接导出到Kafka Topic
    // 不依赖OTLP格式
}
```

### 🚀 实施路线图

```
阶段1: 基础设施 (Infrastructure层)
├── Task 1: 实现IWAL接口
│   ├── MemoryWAL (开发/测试用)
│   └── RedisWAL (生产使用)
├── Task 2: 实现IExporter接口
│   ├── OtlpExporterImpl (OTLP gRPC导出)
│   └── RetryPolicy (指数退避)
└── Task 3: 配置管理
    └── application.yaml + GatewayConfig类

阶段2: 领域模型 (Domain层)
├── Task 4: 实现领域模型
│   ├── DataPoint (数据点)
│   ├── WindowKey (值对象)
│   ├── WindowState (窗口状态)
│   └── Attributes (属性集合)
├── Task 5: 实现仓储接口
│   ├── IWindowStateRepo (状态仓储)
│   └── IProcessorService (处理器接口)
└── Task 6: 单元测试
    └── 针对领域模型编写测试

阶段3: 窗口引擎 (App层)
├── Task 7: 实现IWindowEngine接口
│   ├── WindowEngineApp (编排层)
│   └── SessionWindow (A+B→C逻辑)
├── Task 8: Watermark机制
│   ├── 乱序容忍逻辑
│   └── 状态持久化
└── Task 9: 单元测试
    └── 窗口触发条件测试

阶段4: 处理器链路 (App层)
├── Task 10: 实现IProcessor接口
│   ├── ProcessorChainApp (链路编排)
│   ├── BatchProcessorApp (批处理)
│   └── FilterProcessorApp (过滤/转换)
└── Task 11: 集成测试
    └── 处理器链路端到端测试

阶段5: 接入适配 (Adapter层)
├── Task 12: 实现IOtlpReceiver接口
│   ├── OtlpGrpcReceiverAdapter (gRPC适配)
│   └── OtlpHttpReceiverAdapter (HTTP适配)
└── Task 13: 协议转换测试
    └── 验证OTLP格式转换正确性

阶段6: 集成与部署
├── Task 14: Spring Boot集成
│   ├── Application主类
│   ├── 自动配置加载
│   └── Bean装配
├── Task 15: Docker镜像构建
│   ├── 多阶段构建 (Maven/Gradle)
│   └── 镜像优化 (Alpine基础)
└── Task 16: Kubernetes部署
    ├── StatefulSet配置
    ├── HPA自动扩缩
    └── 监控集成 (Prometheus)

阶段7: 生产就绪 (可选)
├── Task 17: 死信队列实现
├── Task 18: 性能压测
├── Task 19: 故障注入测试
└── Task 20: 文档与运维手册
```

### 📊 关键指标与监控

#### 自身指标 (通过Kubernetes黑盒监控)

```yaml
# JVM指标 (由JMX暴露)
jvm_memory_used_bytes:
  type: gauge
  description: "JVM当前使用内存"
jvm_gc_pause_seconds:
  type: histogram
  description: "GC暂停时间分布"
process_cpu_seconds_total:
  type: counter
  description: "进程CPU使用总时间"

# 业务指标 (可选实现)
otel_gateway_receiver_accepted_total:
  type: counter
  description: "接收的span总数"
otel_gateway_window_triggered_total:
  type: counter
  description: "窗口触发次数"
otel_gateway_export_sent_total:
  type: counter
  description: "成功导出记录数"
otel_gateway_export_failed_total:
  type: counter
  description: "导出失败次数"
otel_gateway_queue_depth:
  type: gauge
  description: "当前队列深度"
otel_gateway_wal_size_bytes:
  type: gauge
  description: "WAL存储使用量"
otel_gateway_watermark_lag_seconds:
  type: gauge
  description: "水印延迟"
```

#### 告警规则 (Prometheus + AlertManager)

```yaml
# 关键告警
groups:
  - name: wal_full
    rules:
      - alert: WALStorageFull
        expr: otel_gateway_wal_size_bytes / wal_max_size > 0.9
        for: 5m
        annotations:
          summary: "WAL存储即将满"
  - name: export_failure
    rules:
      - alert: HighExportFailureRate
        expr: rate(otel_gateway_export_failed_total[5m]) > 0.1
        for: 5m
        annotations:
          summary: "导出失败率过高"
  - name: queue_backpressure
    rules:
      - alert: QueueBackpressure
        expr: otel_gateway_queue_depth / queue_size > 0.8
        for: 5m
        annotations:
          summary: "队列背压触发"
  - name: memory_pressure
    rules:
      - alert: MemoryPressure
        expr: jvm_memory_used_bytes / jvm_memory_max_bytes > 0.8
        for: 5m
        annotations:
          summary: "内存压力过大"
```

### ✅ 设计澄清总结

#### 原始设计改进

| 方面 | 原始设计 | 改进后 |
|------|--------|--------|
| **架构分层** | 4层概念清晰 | ✅ COLA四层架构 + 标准包结构 |
| **技术选型** | 无具体推荐 | ✅ Project Reactor + Netty + Lettuce |
| **窗口机制** | Session Window概念 | ✅ 完整A+B→C + Watermark实现 |
| **WAL设计** | 抽象概念 | ✅ 接口 + 多实现 + COLA仓储模式 |
| **背压处理** | 概念清晰 | ✅ 响应式背压 + Memory Limiter |
| **扩展点** | 未定义 | ✅ ExtensionPoint SPI机制 |
| **部署方案** | 概念性 | ✅ StatefulSet + HPA + K8s监控 |

#### 新增设计要素

1. **COLA架构框架**
   - 四层标准分层 (Adapter/App/Domain/Infrastructure)
   - 依赖倒置原则 (上层不依赖下层实现)
   - 接口隔离 (每层定义自己的接口)
   - 开放封闭原则 (对扩展开放, 对实现封闭)

2. **完整Java代码示例**
   - WAL接口 + 实现 (Memory/Redis)
   - 窗口引擎完整实现 (Session Window + Watermark)
   - 处理器链路实现 (Processor Chain)
   - 导出器WAL感知实现

3. **包结构设计**
   - 遵循COLA命名规范
   - 清晰的模块划分
   - README文档完善

4. **扩展点规范**
   - ExtensionPoint注解定义
   - SPI加载机制
   - 三个扩展示例 (窗口/接收/导出)

5. **实施路线图**
   - 7个阶段, 20个任务
   - 从基础设施到应用逻辑
   - 从单元测试到集成部署
   - 包含生产就绪阶段

6. **监控与告警**
   - JVM指标
   - 业务指标
   - Prometheus告警规则
   - Kubernetes黑盒监控

#### 文档产出物

✅ **设计文档**: `.sisyphus/drafts/otel-gateway-design.md`
   - 完整架构设计
   - COLA分层说明
   - Java代码示例
   - 实施路线图
   - 监控指标定义

📋 **下一步建议**: 可以基于此设计文档创建详细的实现工作计划，或开始具体模块的编码实现
✅ **包结构**: COLA标准四层结构
