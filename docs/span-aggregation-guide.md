# Span聚合用户指南

> OpenTelemetry Gateway Span聚合功能使用指南

---

## 快速开始

### 1. 配置窗口参数

```yaml
gateway:
  window:
    session-gap: 60000        # 会话超时时间（毫秒）
    max-duration: 300000      # 最大窗口时长（毫秒）
    processing:
      mode: "REALTIME"        # 处理模式: REALTIME | WAL_REPLAY
```

### 2. 启动Gateway

```bash
java -jar target/gateway-1.0.0.jar
```

### 3. 发送Span数据

```bash
# 使用OTLP协议发送
otelcol --config=/path/to/config.yaml
```

---

## 处理模式

### REALTIME模式（默认）

- **适用场景**: 低延迟、实时聚合
- **特点**: 数据进入后立即处理
- **配置**: `mode: "REALTIME"`

```yaml
gateway:
  window:
    processing:
      mode: "REALTIME"
```

### WAL_REPLAY模式（新增）

- **适用场景**: 高可靠性、故障恢复
- **特点**: 数据先持久化到WAL，再异步处理
- **配置**: `mode: "WAL_REPLAY"`

```yaml
gateway:
  window:
    processing:
      mode: "WAL_REPLAY"
```

---

## WAL先行架构

### 架构说明

1. **Receiver → WAL（持久化原始数据）**
   - 数据先写入WAL确保持久化
   - 支持故障恢复

2. **WAL → WindowEngine（无状态聚合）**
   - 异步消费WAL中的数据
   - 无状态处理，可水平扩展

3. **重启后：从Position恢复WAL消费**
   - 使用Position记录消费进度
   - 支持断点续传

### 配置示例

```yaml
gateway:
  window:
    processing:
      mode: "WAL_REPLAY"  # WAL先行模式
  position:
    persistence: "redis"  # 持久化位置

spring:
  redis:
    host: localhost
    port: 6379
```

### 监控指标

- `wal_consumer_lag`: WAL未消费数量
- `recovery_time_ms`: 恢复耗时
- `position_checkpoint_count`: checkpoint次数
- `position_checkpoint_duration`: checkpoint耗时

---

## 配置参数

| 参数 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `session-gap` | long | 60000 | 会话超时时间（毫秒） |
| `max-duration` | long | 300000 | 最大窗口时长（毫秒） |
| `processing.mode` | string | REALTIME | 处理模式 |
| `position.persistence` | string | memory | 位置持久化方式 |

---

## 故障排查

### WAL消费延迟

**现象**: `wal_consumer_lag`持续增长

**排查**:
1. 检查WindowEngine处理性能
2. 增加消费者并发度
3. 检查网络I/O性能

### Position恢复失败

**现象**: 启动时无法加载Position

**排查**:
1. 检查Redis连接
2. 验证Position数据格式
3. 查看日志中的异常堆栈

### 内存溢出

**现象**: OOM错误

**排查**:
1. 降低WAL容量配置
2. 调整JVM堆内存
3. 启用WAL清理策略

---

## 性能优化

### 调优参数

```yaml
gateway:
  window:
    session-gap: 30000       # 缩短会话超时
    max-duration: 120000     # 缩短最大窗口时长
```

### 监控指标

- **吞吐量**: `spans_per_second`
- **延迟**: `processing_latency_p99`
- **内存**: `jvm_memory_used_bytes`

---

## 最佳实践

1. **生产环境**: 使用WAL_REPLAY模式
2. **测试环境**: 使用REALTIME模式
3. **监控**: 定期检查WAL消费延迟
4. **备份**: 定期备份Position数据
