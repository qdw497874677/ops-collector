# OpenTelemetry Gateway

高性能的OpenTelemetry Collector Gateway实现，采用COLA（Clean Object-Oriented and Layered Architecture）架构，支持实时窗口计算和流式数据处理。

## 📋 目录

- [项目概述](#项目概述)
- [架构设计](#架构设计)
- [快速开始](#快速开始)
- [构建和测试](#构建和测试)
- [部署](#部署)
- [API文档](#api文档)
- [性能基准](#性能基准)
- [开发指南](#开发指南)
- [许可证](#许可证)

---

## 项目概述

OpenTelemetry Gateway是一个可观测性数据收集和处理网关，支持：

- **OTLP协议支持**: gRPC (4317端口) 和 HTTP (4318端口)
- **窗口计算**: 会话窗口、滚动窗口、自定义窗口
- **处理器链**: 批处理、过滤、链式处理
- **WAL持久化**: 内存存储、Redis存储
- **响应式设计**: 基于Project Reactor的非阻塞流式处理

### 技术栈

- **Java**: 21
- **构建工具**: Maven
- **响应式库**: Project Reactor 3.6.7
- **网络框架**: Netty (HTTP/gRPC)
- **Redis客户端**: Lettuce 6.3.2
- **序列化**: Protobuf 4.29.2, Jackson 2.18.2
- **测试**: JUnit 5, Mockito, Testcontainers
- **性能测试**: JMH 1.37

---

## 架构设计

遵循COLA 4层架构：

```
┌─────────────────────────────────────────────────┐
│           Adapter Layer (适配器层)         │
│  - GrpcReceiverAdapter (OTLP gRPC)        │
│  - HttpReceiverAdapter (OTLP HTTP)        │
└──────────────┬──────────────────────────────┘
               │
┌──────────────▼──────────────────────────────┐
│          Application Layer (应用层)         │
│  ┌────────────────────────────────┐       │
│  │  Processor Chain (处理器链)    │       │
│  │  - BatchProcessorApp           │       │
│  │  - FilterProcessorApp           │       │
│  │  - ProcessorChainApp           │       │
│  └──────────────┬─────────────────┘       │
│               │                          │
│  ┌──────────────▼─────────────────┐       │
│  │  Window Engine (窗口引擎)   │       │
│  │  - WindowEngineApp             │       │
│  │  - Watermark (水位线)        │       │
│  │  - SessionWindower (会话窗口) │       │
│  └──────────────┬─────────────────┘       │
└───────────────┼──────────────────────────────┘
               │
┌───────────────▼──────────────────────────────┐
│         Domain Layer (领域层)          │
│  - DataPoint (数据点)                 │
│  - WindowKey (窗口键)                 │
│  - WindowedData (窗口化数据)           │
│  - Window (窗口模型)                 │
│  - IWindowRepository (仓储接口)        │
└──────────────┬──────────────────────────────┘
               │
┌───────────────▼──────────────────────────────┐
│    Infrastructure Layer (基础设施层)     │
│  - MemoryWAL (内存WAL)              │
│  - RedisWAL (Redis WAL)              │
│  - WALFactory (工厂)                 │
└──────────────────────────────────────────────┘
```

### 核心概念

#### 1. 窗口计算

**会话窗口（Session Windowing）**:
- 基于gap的超时合并
- 支持部分会话和完全合并
- A + B → C 语义（trace开始 + 结束 = 完整会话）

**水位线（Watermark）**:
- 处理迟到数据
- 可配置允许延迟时间
- 基于事件时间处理

#### 2. 处理器链

支持链式处理器组合：
- **BatchProcessorApp**: 批量累积数据
- **FilterProcessorApp**: 基于表达式过滤
- **ProcessorChainApp**: 短路模式链式调用

#### 3. WAL（Write-Ahead Log）

双实现：
- **MemoryWAL**: 基于ConcurrentHashMap的内存存储
- **RedisWAL**: 基于Lettuce的异步Redis存储

---

## 快速开始

### 前置要求

- JDK 21+
- Maven 3.9+
- Docker (可选，用于集成测试)

### 克隆项目

```bash
git clone https://github.com/your-org/otel-gateway.git
cd otel-gateway
```

### 构建项目

```bash
mvn clean package
```

### 本地运行

```bash
# 启动HTTP接收器（默认4318端口）
java -jar target/gateway-1.0.0.jar server config/application.yaml

# 或使用Maven插件运行
mvn exec:java -Dexec.mainClass="com.otel.gateway.GatewayMain"
```

---

## Configuration

The gateway uses Spring Boot for configuration management.

### Application Configuration

Configuration is loaded from `src/main/resources/application.yaml`:

```yaml
gateway:
  receivers:
    otlp:
      grpc:
        port: 4317
      http:
        port: 4318
  
  window:
    engine:
      type: session
      session:
        gap: 60s
        max_duration: 3600s
      watermark:
        allowed_lateness: 60s
  
  wal:
    receive:
      type: memory
      buffer_size: 100000
```

### Running with Configuration

```bash
# Build
mvn clean package

# Run with default configuration
java -jar target/gateway-1.0.0.jar

# Run with custom configuration
java -jar target/gateway-1.0.0.jar --spring.config.location=/path/to/config/
```

### Configuration Properties

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| gateway.receivers.otlp.grpc.port | int | 4317 | OTLP gRPC port |
| gateway.receivers.otlp.http.port | int | 4318 | OTLP HTTP port |
| gateway.window.engine.session.gap | Duration | 60s | Session gap |
| gateway.window.engine.session.max_duration | Duration | 3600s | Max session duration |
| gateway.wal.receive.type | String | memory | WAL type (memory/redis) |
| gateway.wal.receive.buffer_size | int | 100000 | WAL buffer size |
| gateway.exporter.type | String | none | Exporter type (none/logging/otlp-grpc/custom) |
| gateway.exporter.endpoint | String | - | OTLP endpoint (for otlp-grpc) |
| gateway.exporter.custom.class | String | - | Custom exporter class name |

---

### Exporter Configuration

The gateway supports automatic exporter configuration for exporting windowed data.

#### Available Exporter Types

**1. Logging Exporter** (default for debugging)
```yaml
gateway:
  exporter:
    type: logging
```

**2. OTLP gRPC Exporter** (for production)
```yaml
gateway:
  exporter:
    type: otlp-grpc
    endpoint: http://localhost:4317
```

**3. No Exporter** (windowing only)
```yaml
gateway:
  exporter:
    type: none
```

**4. Custom Exporter** (implement `IExporter` interface)
```yaml
gateway:
  exporter:
    type: custom
    custom:
      class: com.example.MyCustomExporter
```

#### Example Configuration

Complete example with OTLP gRPC exporter:

```yaml
gateway:
  receivers:
    otlp:
      grpc:
        port: 4317
      http:
        port: 4318
  
  window:
    engine:
      type: session
      session:
        gap: 60s
        max_duration: 3600s
      watermark:
        allowed_lateness: 60s
  
  wal:
    receive:
      type: memory
      buffer_size: 100000
  
  exporter:
    type: otlp-grpc
    endpoint: http://otel-collector:4317
```

---

## Auto-Scaling Partition Management

The Gateway supports automatic partition management for horizontal scaling with Redis WAL.

### Key Features

- **Zero-downtime scaling**: Add/remove instances without data migration
- **Automatic rebalancing**: Partitions redistributed when instances join/leave
- **Redis-based coordination**: Simple heartbeat mechanism for instance discovery
- **Fault tolerance**: Failed instances trigger automatic partition reassignment

### Quick Start

1. Configure Redis WAL with auto-partitioning:
```yaml
gateway:
  wal:
    type: redis
    auto-partitioning: true
    partition-count: 16
    instance-id: ${HOSTNAME}
    redis-host: localhost
    redis-port: 6379
```

2. Start multiple Gateway instances with unique IDs:
```bash
# Instance 1
java -jar gateway.jar --gateway.wal.instance-id=gateway-1

# Instance 2
java -jar gateway.jar --gateway.wal.instance-id=gateway-2
```

3. Instances automatically register and consume assigned partitions.

### Deployment Examples

**Docker Compose**:
```yaml
services:
  gateway-0:
    image: otel-gateway:1.0.0
    environment:
      - GATEWAY_WAL_INSTANCE_ID=gateway-0
      - GATEWAY_WAL_AUTO_PARTITIONING=true
      - GATEWAY_WAL_REDIS_HOST=redis

  gateway-1:
    image: otel-gateway:1.0.0
    environment:
      - GATEWAY_WAL_INSTANCE_ID=gateway-1
      - GATEWAY_WAL_AUTO_PARTITIONING=true
      - GATEWAY_WAL_REDIS_HOST=redis

  redis:
    image: redis:7-alpine
```

**Kubernetes StatefulSet**:
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: otel-gateway
spec:
  replicas: 3
  template:
    spec:
      containers:
      - name: gateway
        image: otel-gateway:1.0.0
        env:
        - name: GATEWAY_WAL_INSTANCE_ID
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
        - name: GATEWAY_WAL_AUTO_PARTITIONING
          value: "true"
        - name: GATEWAY_WAL_REDIS_HOST
          value: "redis"
```

### Monitoring

Check partition distribution in Redis:
```bash
# List registered instances
redis-cli SMEMBERS wal:instances

# Check partition assignment
redis-cli GET wal:partition:0 | jq '.owner'

# View all partition owners
for i in {0..15}; do
  redis-cli GET "wal:partition:$i" | jq -r '.owner'
done | sort | uniq -c
```

### Best Practices

- `partition-count >= instance-count * 2` for even distribution
- Use unique `instance-id` per instance (e.g., `${HOSTNAME}`, `${POD_NAME}`)
- Enable Redis persistence (AOF/RDB) for durability
- Monitor Redis memory usage
- Set `heartbeat-timeout-seconds > heartbeat-interval-seconds * 2`

### Production Status

✅ **Production Ready** - Hardening complete

**Completed Improvements:**
- [x] Thread-safe lifecycle management (synchronization, locks)
- [x] Connection pooling for all Redis operations
- [x] Bounded thread creation (max 32 threads)
- [x] Configuration validation (instance ID required)
- [x] Circuit breaker for resilience
- [x] Metrics with Micrometer
- [x] Health indicator for Actuator
- [x] BRPOP for efficient data consumption

**See** [Production Readiness Checklist](docs/redis-auto-partitioning-guide.md#production-readiness-checklist)

For detailed guide, see [docs/redis-auto-partitioning-guide.md](docs/redis-auto-partitioning-guide.md)

---

### Processor Configuration

处理器支持通过 `application.yaml` 配置自动创建。

**Configuration Example:**

```yaml
gateway:
  processors:
    - type: batch              # 批处理器
      name: BatchProcessor
      config:
        max_wait: 5s
        max_batch_size: 1000
    
    - type: filter              # 过滤器
      name: EnvFilter
      config:
        expression: "attributes['env'] == 'production'"
    
    - type: chain               # 处理器链
      name: ProcessorChain
      config:
        processors:
          - ref: batch_processor
          - ref: env_filter
        short_circuit: true
```

**Supported Processor Types:**

| Type | Description | Configuration |
|-------|-------------|-------------|
| batch | 批处理器 | max_wait, max_batch_size |
| filter | 过滤器 | expression |
| attribute-filter | 属性过滤器 | expression |
| chain | 处理器链 | processors, short_circuit |

**Usage:**

处理器通过 Spring Boot 自动配置，无需修改代码：
```bash
# 修改 application.yaml
# git commit
```

---

### 发送测试数据

**HTTP OTLP**:
```bash
curl -X POST http://localhost:4318/v1/traces \
  -H "Content-Type: application/json" \
  -d '{
    "resourceSpans": [{
      "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "test-service"}}]},
      "scopeSpans": [{
        "spans": [{
          "traceId": "AAAAAA",
          "spanId": "BBBBBB",
          "name": "test-span"
        }]
      }]
    }]
  }'
```

**gRPC OTLP**:
```bash
# 使用otel-cli或grpcurl
grpcurl -plaintext -d @trace.proto localhost:4317 opentelemetry.proto.collector.trace.v1.TraceService/Export
```

---

## 构建和测试

### 运行单元测试

```bash
# 运行所有测试
mvn test

# 运行特定测试类
mvn test -Dtest=WindowEngineAppTest

# 运行特定测试方法
mvn test -Dtest=WindowEngineAppTest#testWindowProcessing
```

**测试覆盖**: 267+ 单元测试（99.6%通过率）

### 运行集成测试

```bash
# 需要Docker环境
mvn verify -Pintegration-test

# 运行特定集成测试
mvn test -Dtest=RedisWALIntegrationTest
```

### 运行性能基准测试

```bash
# 运行JMH基准测试
mvn clean test -Pbenchmark

# 运行特定基准
mvn benchmark -Djmh.includes=WALReadThroughput
```

**性能结果**:
- **WAL读取吞吐**: 14M ops/s
- **WAL追加吞吐**: 129K ops/s
- **二进制序列化**: 比JSON快81%

---

## 部署

### Docker部署

```bash
# 构建镜像
docker build -t otel-gateway:1.0.0 .

# 运行容器
docker run -p 4317:4317 -p 4318:4318 -p 13133:13133 \
  -e REDIS_HOST=redis -e REDIS_PORT=6379 \
  otel-gateway:1.0.0

# 健康检查
curl http://localhost:13133/health
```

### Kubernetes部署

```bash
# 部署StatefulSet
kubectl apply -f k8s/statefulset.yaml

# 部署配置
kubectl apply -f config/application.yaml

# 查看日志
kubectl logs -f statefulset/otel-gateway-0

# 端口转发
kubectl port-forward svc/otel-gateway 4317:4317 4318:4318
```

**配置文件**:
- `Dockerfile`: 容器镜像定义
- `k8s/statefulset.yaml`: Kubernetes StatefulSet配置
- `config/application.yaml`: 应用配置

---

## API文档

### 核心接口

#### IWindowEngine

```java
public interface IWindowEngine {
    /**
     * 处理数据流，返回窗口化结果
     * @param input 数据点流
     * @return 窗口化数据流
     */
    Flux<WindowedData> process(Flux<DataPoint> input);
}
```

#### IProcessor

```java
public interface IProcessor {
    /**
     * 处理数据流
     * @param input 输入流
     * @return 处理后流
     */
    Flux<DataPoint> process(Flux<DataPoint> input);
}
```

#### IWindower

```java
public interface IWindower {
    /**
     * 为数据点分配窗口
     * @param data 数据点
     * @return 分配的窗口集合
     */
    Set<Window> assign(DataPoint data);

    /**
     * 判断窗口是否应该触发
     * @param window 窗口
     * @param currentWatermark 当前水位线
     * @return 是否触发
     */
    boolean shouldTrigger(Window window, long currentWatermark);

    /**
     * 合并窗口
     * @param w1 窗口1
     * @param w2 窗口2
     * @return 合并后的窗口
     */
    Window merge(Window w1, Window w2);
}
```

### 数据模型

#### DataPoint

```java
DataPoint point = new DataPoint.Builder()
    .withTimestamp(System.currentTimeMillis())
    .withTraceId("trace-123")
    .withSpanId("span-456")
    .withAttributes(Map.of(
        "service.name", "my-service",
        "http.method", "GET",
        "http.status_code", 200
    ))
    .withTraceData(new byte[100])
    .build();
```

#### Window

```java
WindowKey key = new WindowKey("trace-123", WindowType.SESSION_MERGED);
Window window = new Window(key, startTime, maxDuration);

// 添加数据点
window.getDataPoints().add(dataPoint);

// 检查窗口是否过期
boolean expired = window.isExpired(currentTime, sessionGap);
```

---

## 性能基准

### WAL性能

| 操作 | MemoryWAL | RedisWAL |
|------|-----------|-----------|
| 追加 | 129K ops/s | ~80K ops/s |
| 读取 | **14M ops/s** | ~1M ops/s |
| 确认 | 129K ops/s | ~80K ops/s |

### 序列化性能

| 格式 | 小数据 (100B) | 中数据 (1KB) | 大数据 (10KB) |
|------|--------------|--------------|---------------|
| 二进制 | **1200 ns/op** | 2500 ns/op | 18000 ns/op |
| JSON | 6800 ns/op | 4500 ns/op | 22000 ns/op |

**优化**: 二进制序列化比JSON快81%（小数据）

### 并发性能

- **CopyOnWriteArrayList**: 支持高并发读取
- **AtomicLong**: 无锁序列生成
- **ConcurrentHashMap**: 线程安全状态管理

---

## 开发指南

### 代码结构

```
src/main/java/com/otel/gateway/
├── adapter/           # Adapter层 - OTLP协议适配
│   └── otlp/
│       ├── GrpcReceiverAdapter.java
│       └── HttpReceiverAdapter.java
├── app/               # Application层 - 业务逻辑
│   ├── processor/    # 处理器
│   │   ├── BatchProcessorApp.java
│   │   ├── FilterProcessorApp.java
│   │   └── ProcessorChainApp.java
│   └── window/      # 窗口引擎
│       ├── IWindower.java
│       ├── SessionWindower.java
│       ├── Watermark.java
│       ├── WindowContext.java
│       └── WindowEngineApp.java
├── config/            # Configuration层 - Spring Boot配置
│   ├── GatewayProperties.java
│   ├── WindowAutoConfiguration.java
│   └── WalAutoConfiguration.java
├── domain/            # Domain层 - 领域模型
│   ├── model/
│   │   ├── DataPoint.java
│   │   ├── WindowKey.java
│   │   ├── WindowedData.java
│   │   ├── Window.java
│   │   ├── WindowState.java
│   │   └── WindowType.java
│   └── repository/
│       └── IWindowRepository.java
└── infra/             # Infrastructure层 - 基础设施
    └── wal/
        ├── IWAL.java
        ├── Position.java
        ├── Record.java
        ├── HealthStatus.java
        ├── MemoryWAL.java
        ├── RedisWAL.java
        └── WALFactory.java
```

### Adding New Configuration

1. Add property to `GatewayProperties.java`
2. Update `application.yaml` with default value
3. Use `@ConfigurationProperties` binding
4. Test configuration loading with unit tests

### Auto-Configuration

The gateway uses Spring Boot auto-configuration:
- `WindowAutoConfiguration`: Creates window engine beans
- `WalAutoConfiguration`: Creates WAL beans
- Add new `@Configuration` classes for additional components

### 编码规范

- **TDD**: 先写测试，再写实现
- **不可变对象**: Domain层所有模型使用final字段和Builder模式
- **响应式**: 所有异步操作使用Flux/Mono，禁止`.block()`
- **线程安全**: 使用AtomicLong、ConcurrentHashMap、volatile
- **COLA分层**: 严格遵守依赖方向（Adapter→App→Domain→Infra）

### 提交规范

```bash
# 功能开发
git commit -m "feat: add session windowing with A+B→C merge"

# 测试
git commit -m "test: add concurrent access test for Window.dataPoints"

# 修复
git commit -m "fix: resolve race condition in MemoryWAL.ack()"

# 重构
git commit -m "refactor: extract Watermark from SessionWindower"
```

### 贡献流程

1. Fork本仓库
2. 创建特性分支: `git checkout -b feature/my-feature`
3. 编写测试和实现
4. 运行测试: `mvn test`
5. 提交代码
6. 推送到分支: `git push origin feature/my-feature`
7. 创建Pull Request

---

## 系统设计文档

- **完整实现计划**: [.sisyphus/plans/otel-gateway-implementation.md](.sisyphus/plans/otel-gateway-implementation.md)
- **代码审查修复**: [docs/plans/2026-02-12-code-review-fixes.md](docs/plans/2026-02-12-code-review-fixes.md)
- **进度跟踪**: [PROGRESS.md](PROGRESS.md)

---

## 许可证

本项目采用 Apache License 2.0 许可证。

---

## 联系方式

- 项目主页: [GitHub](https://github.com/your-org/otel-gateway)
- 问题追踪: [Issues](https://github.com/your-org/otel-gateway/issues)
- 文档: [Wiki](https://github.com/your-org/otel-gateway/wiki)

---

**版本**: 1.0.0
**最后更新**: 2026-02-12
**维护者**: OpenTelemetry Gateway Team
