# Redis WAL 可靠消费设计

> **日期**: 2026-02-16
> **状态**: 已确认
> **作者**: AI Agent

---

## 1. 概述

### 1.1 背景

当前 Redis WAL 使用 BRPOP 破坏性读取，存在以下问题：
- 消费后处理失败，数据丢失
- 实例宕机，已消费未处理的数据无法恢复
- 无法保证"持久化成功才算消费成功"的语义

### 1.2 目标

实现可靠消费机制：
- **消费-确认语义**：消息只有持久化成功后才从 WAL 删除
- **故障恢复**：处理失败或宕机后，消息可重新消费
- **解耦设计**：通过事件总线实现业务层与 WAL 的解耦

### 1.3 设计决策

| 决策项 | 选择 |
|-------|------|
| 驱动原因 | 主动改进 |
| 重复消费 | 少量可接受（业务层幂等） |
| 消费成功定义 | 持久化成功 |
| pending 队列 | 分区级 |
| 回调机制 | 事件总线（内存实现） |
| 恢复机制 | 定时任务 + 启动恢复 |

---

## 2. 整体架构

```
┌──────────────────────────────────────────────────────────────────┐
│                      事件驱动架构                                 │
├──────────────────────────────────────────────────────────────────┤
│                                                                  │
│   ┌─────────────┐     fetch      ┌─────────────┐                │
│   │  Redis WAL  │ ◄───────────── │   消费者    │                │
│   │  (订阅者)   │                │             │                │
│   └─────────────┘                └─────────────┘                │
│         ▲                              │                         │
│         │ ack                          │                         │
│         │                              ▼                         │
│   ┌─────┴───────┐              ┌─────────────┐                  │
│   │   Event     │ ◄── publish ─│  事件总线   │                  │
│   │   Bus       │              │             │                  │
│   └─────────────┘              └─────────────┘                  │
│         ▲                              ▲                         │
│         │ subscribe                    │ publish                 │
│         │                              │                         │
│   ┌─────┴───────┐              ┌─────────────┐                  │
│   │ WAL订阅器   │              │  业务层     │                  │
│   │ (ACK处理)   │              │ (发布事件)  │                  │
│   └─────────────┘              └─────────────┘                  │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

### 2.1 Redis 双队列

```
┌──────────┐    RPOPLPUSH     ┌────────────────┐
│ 主队列   │ ────────────────► │ pending 队列   │
│ wal:0    │                   │ wal:0:pending  │
└──────────┘                   └────────────────┘
     ▲                                 │
     │ 恢复                            │ 成功 ACK
     │                                 │ LREM
     └─────────────────────────────────┘
```

### 2.2 解耦优势

- WAL 模块不依赖具体业务逻辑
- 业务层只需发布事件，不关心 ACK 实现
- 可替换事件总线实现（内存/Kafka/Redis Pub-Sub）

---

## 3. 消费流程

```
┌──────────────────────────────────────────────────────────────────┐
│                        消费流程                                   │
├──────────────────────────────────────────────────────────────────┤
│                                                                  │
│   1. fetch                                                       │
│      RPOPLPUSH main → pending                                    │
│                                                                  │
│   2. 处理                                                         │
│      解析 → 业务处理 → 持久化                                     │
│                                                                  │
│   3. 持久化成功                                                   │
│      发布 PersistSuccessEvent                                    │
│      → WAL 订阅器收到事件 → LREM pending                          │
│                                                                  │
│   4. 处理失败                                                     │
│      不发布事件，消息留在 pending                                  │
│      定时任务扫描恢复到 main                                      │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

---

## 4. 核心接口

### 4.1 事件总线

```java
/**
 * 事件总线接口（可替换实现）
 */
public interface EventBus {
    void publish(Object event);
    void subscribe(Class<?> eventType, Consumer<Object> handler);
}

/**
 * 内存事件总线（默认实现）
 */
@Component
public class InMemoryEventBus implements EventBus {
    
    private final Map<Class<?>, List<Consumer<Object>>> subscribers = new ConcurrentHashMap<>();
    
    @Override
    public void publish(Object event) {
        List<Consumer<Object>> handlers = subscribers.get(event.getClass());
        if (handlers != null) {
            handlers.forEach(h -> {
                try {
                    h.accept(event);
                } catch (Exception e) {
                    log.error("Event handler failed: {}", event.getClass(), e);
                }
            });
        }
    }
    
    @Override
    public void subscribe(Class<?> eventType, Consumer<Object> handler) {
        subscribers.computeIfAbsent(eventType, k -> new CopyOnWriteArrayList<>())
                   .add(handler);
    }
}
```

### 4.2 持久化成功事件

```java
/**
 * 持久化成功事件
 */
public class PersistSuccessEvent {
    private final int partitionId;
    private final byte[] rawData;
    private final long timestamp;
    
    public PersistSuccessEvent(int partitionId, byte[] rawData) {
        this.partitionId = partitionId;
        this.rawData = rawData;
        this.timestamp = System.currentTimeMillis();
    }
    
    // getters
}
```

### 4.3 可靠 WAL 接口

```java
/**
 * 可靠 WAL 接口
 */
public interface IReliableWAL {
    
    /**
     * 可靠获取消息（移入 pending）
     * @return 消息数据，队列为空返回 null
     */
    byte[] fetch(int partitionId);
    
    /**
     * 确认消费成功（从 pending 移除）
     */
    void ack(int partitionId, byte[] rawData);
    
    /**
     * 恢复 pending 中的消息到主队列
     * @return 恢复的消息数量
     */
    int recoverPending(int partitionId);
}
```

---

## 5. 核心实现

### 5.1 Redis 可靠 WAL

```java
/**
 * Redis 可靠 WAL 实现
 */
public class RedisReliableWAL implements IReliableWAL {
    
    private static final String PENDING = ":pending";
    private final GenericObjectPool<StatefulRedisConnection<String, byte[]>> pool;
    private final WALConfig config;

    @Override
    public byte[] fetch(int partitionId) {
        String main = key(partitionId);
        String pending = main + PENDING;
        
        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            return conn.sync().rpoplpush(main, pending);
        } catch (Exception e) {
            log.error("Fetch failed: partition={}", partitionId, e);
            return null;
        }
    }

    @Override
    public void ack(int partitionId, byte[] data) {
        String pending = key(partitionId) + PENDING;
        
        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            conn.sync().lrem(pending, 1, data);
            log.debug("Acked: partition={}", partitionId);
        } catch (Exception e) {
            log.error("Ack failed: partition={}", partitionId, e);
        }
    }

    @Override
    public int recoverPending(int partitionId) {
        String main = key(partitionId);
        String pending = main + PENDING;
        int count = 0;
        
        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            byte[] data;
            while ((data = conn.sync().rpoplpush(pending, main)) != null) {
                count++;
            }
            if (count > 0) {
                log.info("Recovered {} pending messages from partition {}", count, partitionId);
            }
        } catch (Exception e) {
            log.error("Recovery failed: partition={}", partitionId, e);
        }
        return count;
    }
    
    private String key(int partitionId) {
        return config.getKeyPrefix() + ":" + partitionId;
    }
}
```

### 5.2 WAL 事件订阅器

```java
/**
 * WAL 事件订阅器 - 订阅持久化成功事件，执行 ACK
 */
@Component
public class ReliableWALSubscriber {
    
    private final IReliableWAL wal;
    
    public ReliableWALSubscriber(EventBus eventBus, IReliableWAL wal) {
        this.wal = wal;
        eventBus.subscribe(PersistSuccessEvent.class, this::handleEvent);
    }
    
    private void handleEvent(Object event) {
        PersistSuccessEvent e = (PersistSuccessEvent) event;
        wal.ack(e.getPartitionId(), e.getRawData());
    }
}
```

---

## 6. 恢复机制

### 6.1 定时恢复

```java
/**
 * 定时恢复任务
 */
@Component
public class PendingRecoveryScheduler {
    
    private static final long RECOVERY_INTERVAL_MS = 60000; // 1分钟
    
    private final IReliableWAL wal;
    private final List<Integer> partitions;
    
    @Scheduled(fixedRate = RECOVERY_INTERVAL_MS)
    public void recoverAll() {
        for (int partitionId : partitions) {
            int recovered = wal.recoverPending(partitionId);
            if (recovered > 0) {
                log.warn("Recovered {} pending messages from partition {}", 
                         recovered, partitionId);
            }
        }
    }
}
```

### 6.2 启动恢复

```java
/**
 * 启动时恢复
 */
@Component
public class StartupRecoveryListener implements ApplicationListener<ContextRefreshedEvent> {
    
    private final IReliableWAL wal;
    private final List<Integer> partitions;
    
    @Override
    public void onApplicationEvent(ContextRefreshedEvent event) {
        log.info("Starting pending message recovery...");
        int total = 0;
        for (int partitionId : partitions) {
            total += wal.recoverPending(partitionId);
        }
        log.info("Recovered {} pending messages on startup", total);
    }
}
```

---

## 7. 业务层使用示例

```java
/**
 * Span 聚合消费者示例
 */
public class SpanAggregationConsumer {
    
    private final IReliableWAL wal;
    private final EventBus eventBus;
    private final SpanAggregationEngine engine;
    private final IAggregatedSpanRepository repository;
    
    public void consume(int partitionId) {
        // 1. 可靠获取
        byte[] data = wal.fetch(partitionId);
        if (data == null) return;
        
        try {
            // 2. 解析
            DataPoint dp = parse(data);
            
            // 3. 聚合
            Set<AggregatedSpan> completed = engine.assign(dp);
            
            // 4. 落库
            if (!completed.isEmpty()) {
                for (AggregatedSpan span : completed) {
                    repository.save(span);
                }
            }
            
            // 5. 发布持久化成功事件（触发 ACK）
            eventBus.publish(new PersistSuccessEvent(partitionId, data));
            
        } catch (Exception e) {
            // 不发布事件，消息留在 pending 等待恢复
            log.error("Process failed, message will be recovered later", e);
        }
    }
}
```

---

## 8. 配置

### 8.1 配置属性

```yaml
gateway:
  wal:
    reliable:
      enabled: true
      recovery-interval-ms: 60000    # 恢复任务间隔
      pending-timeout-ms: 300000     # pending 超时（5分钟）
```

### 8.2 自动装配

```java
@Configuration
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled", 
                       havingValue = "true", matchIfMissing = true)
public class ReliableWALAutoConfiguration {
    
    @Bean
    @ConditionalOnMissingBean
    public EventBus eventBus() {
        return new InMemoryEventBus();
    }
    
    @Bean
    public IReliableWAL reliableWAL(RedisClient client, WALConfig config) {
        return new RedisReliableWAL(client, config);
    }
    
    @Bean
    public ReliableWALSubscriber reliableWALSubscriber(EventBus bus, IReliableWAL wal) {
        return new ReliableWALSubscriber(bus, wal);
    }
}
```

---

## 9. 文件结构

```
src/main/java/com/otel/gateway/
├── infra/
│   ├── event/
│   │   ├── EventBus.java                    # 事件总线接口
│   │   ├── InMemoryEventBus.java            # 内存实现（默认）
│   │   └── PersistSuccessEvent.java         # 持久化成功事件
│   │
│   └── wal/
│       ├── IReliableWAL.java                # 可靠 WAL 接口
│       ├── RedisReliableWAL.java            # Redis 实现
│       └── ReliableWALSubscriber.java       # WAL 事件订阅器
│
└── config/
    └── ReliableWALAutoConfiguration.java    # 自动配置
```

---

## 10. 可靠性保证

| 场景 | 行为 | 数据丢失 |
|-----|------|---------|
| 正常消费 | fetch → 处理 → 持久化 → publish → ack | ❌ 不丢失 |
| 处理失败 | 不 publish，留在 pending | ❌ 不丢失 |
| 持久化失败 | 不 publish，留在 pending | ❌ 不丢失 |
| 实例宕机 | pending 中消息，启动时恢复 | ❌ 不丢失 |
| 定时恢复 | pending → main，重新消费 | ❌ 不丢失（可能重复） |

---

## 11. 后续扩展

### 11.1 事件总线扩展

可替换为其他实现：
- **Redis Pub-Sub**：跨实例事件传播
- **Kafka**：持久化事件，支持回放
- **Spring ApplicationEvent**：Spring 生态集成

### 11.2 精确恢复

当前实现为全量恢复，可扩展为：
- 记录每条消息的 fetchTime
- 只恢复超过 timeout 的消息
- 减少重复消费
