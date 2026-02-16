# Redis WAL 可靠消费设计

> **日期**: 2026-02-16
> **版本**: v1.1（审查修正版）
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
- **COLA 合规**：接口在 Domain 层，实现在 Infrastructure 层

### 1.3 设计决策

| 决策项 | 选择 |
|-------|------|
| 驱动原因 | 主动改进 |
| 重复消费 | 少量可接受（业务层幂等） |
| 消费成功定义 | 持久化成功 |
| pending 队列 | 分区级 |
| 回调机制 | 事件总线（内存实现） |
| 恢复机制 | 定时任务 + 启动恢复（超时恢复） |
| 恢复顺序 | Lua 脚本原子操作，保持原始顺序 |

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

### 4.1 事件总线（Infrastructure 层）

```java
/**
 * 事件总线接口（可替换实现）
 * 位置: infra/event/EventBus.java
 */
public interface EventBus {
    
    /**
     * 发布事件
     */
    void publish(Object event);
    
    /**
     * 订阅事件
     */
    <T> void subscribe(Class<T> eventType, Consumer<T> handler);
}

/**
 * 内存事件总线（默认实现）
 * 位置: infra/event/InMemoryEventBus.java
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
    @SuppressWarnings("unchecked")
    public <T> void subscribe(Class<T> eventType, Consumer<T> handler) {
        subscribers.computeIfAbsent(eventType, k -> new CopyOnWriteArrayList<>())
                   .add((Consumer<Object>) handler);
    }
}
```

### 4.2 持久化成功事件（Infrastructure 层）

```java
/**
 * 持久化成功事件
 * 位置: infra/event/PersistSuccessEvent.java
 */
public class PersistSuccessEvent {
    
    private final int partitionId;
    private final byte[] rawData;
    private final long fetchTime;
    private final long timestamp;
    
    public PersistSuccessEvent(int partitionId, byte[] rawData, long fetchTime) {
        this.partitionId = partitionId;
        this.rawData = rawData;
        this.fetchTime = fetchTime;
        this.timestamp = System.currentTimeMillis();
    }
    
    public int getPartitionId() { return partitionId; }
    public byte[] getRawData() { return rawData; }
    public long getFetchTime() { return fetchTime; }
    public long getTimestamp() { return timestamp; }
}
```

### 4.3 可靠 WAL 接口（Domain 层）

```java
/**
 * 可靠 WAL 接口 - 定义在 Domain 层
 * 位置: domain/repository/IReliableWAL.java
 * 
 * 遵循 COLA 架构：接口属于 Domain 层，实现属于 Infrastructure 层
 */
public interface IReliableWAL {
    
    /**
     * 可靠获取消息（移入 pending）
     * @param partitionId 分区 ID
     * @return 消息数据 + fetchTime，队列为空返回 null
     */
    FetchResult fetch(int partitionId);
    
    /**
     * 确认消费成功（从 pending 移除）
     * @return true=成功删除, false=未找到匹配消息（可能已恢复）
     */
    boolean ack(int partitionId, byte[] rawData);
    
    /**
     * 恢复超时的 pending 消息到主队列
     * @param partitionId 分区 ID
     * @param fetchTimeThreshold 只有 fetchTime < threshold 的才恢复
     * @return 恢复的消息数量
     */
    int recoverPending(int partitionId, long fetchTimeThreshold);
    
    /**
     * 获取 pending 队列长度（用于监控）
     */
    long getPendingSize(int partitionId);
    
    /**
     * fetch 返回结果
     */
    record FetchResult(byte[] data, long fetchTime) {
        public static FetchResult empty() { return null; }
    }
}
```

---

## 5. 核心实现

### 5.1 Redis 可靠 WAL（Infrastructure 层）

```java
/**
 * Redis 可靠 WAL 实现
 * 位置: infra/wal/RedisReliableWAL.java
 */
public class RedisReliableWAL implements IReliableWAL {
    
    private static final String PENDING_SUFFIX = ":pending";
    private static final String FETCH_TIME_SUFFIX = ":fetchTime";
    
    private final GenericObjectPool<StatefulRedisConnection<String, byte[]>> pool;
    private final ReliableWALConfig config;
    private final ReliableWALMetrics metrics;
    
    /**
     * Lua 脚本：原子性 fetch（RPOPLPUSH + 记录 fetchTime）
     */
    private static final String FETCH_SCRIPT = """
        local main = KEYS[1]
        local pending = KEYS[2]
        local fetchTimeKey = KEYS[3]
        local now = tonumber(ARGV[1])
        
        local data = redis.call('RPOPLPUSH', main, pending)
        if data then
            redis.call('HSET', fetchTimeKey, data, now)
            return {data, tostring(now)}
        end
        return nil
        """;
    
    /**
     * Lua 脚本：原子性 ack（LREM + 删除 fetchTime）
     */
    private static final String ACK_SCRIPT = """
        local pending = KEYS[1]
        local fetchTimeKey = KEYS[2]
        local data = ARGV[1]
        
        local removed = redis.call('LREM', pending, 1, data)
        if removed > 0 then
            redis.call('HDEL', fetchTimeKey, data)
            return 1
        end
        return 0
        """;
    
    /**
     * Lua 脚本：原子性恢复（RPOP pending + LPUSH main，保持顺序）
     */
    private static final String RECOVER_SCRIPT = """
        local pending = KEYS[1]
        local main = KEYS[2]
        local fetchTimeKey = KEYS[3]
        local threshold = tonumber(ARGV[1])
        local maxCount = tonumber(ARGV[2])
        
        local recovered = 0
        while recovered < maxCount do
            local data = redis.call('LINDEX', pending, -1)  -- 查看队尾
            if not data then break end
            
            local fetchTime = redis.call('HGET', fetchTimeKey, data)
            if fetchTime and tonumber(fetchTime) < threshold then
                redis.call('RPOP', pending)
                redis.call('LPUSH', main, data)  -- LPUSH 保持原始顺序
                redis.call('HDEL', fetchTimeKey, data)
                recovered = recovered + 1
            else
                break  -- 队尾未超时，停止
            end
        end
        return recovered
        """;
    
    private final String fetchScriptSha;
    private final String ackScriptSha;
    private final String recoverScriptSha;
    
    public RedisReliableWAL(
            GenericObjectPool<StatefulRedisConnection<String, byte[]>> pool,
            ReliableWALConfig config,
            ReliableWALMetrics metrics) {
        this.pool = pool;
        this.config = config;
        this.metrics = metrics;
        
        // 加载脚本
        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            this.fetchScriptSha = conn.sync().scriptLoad(FETCH_SCRIPT);
            this.ackScriptSha = conn.sync().scriptLoad(ACK_SCRIPT);
            this.recoverScriptSha = conn.sync().scriptLoad(RECOVER_SCRIPT);
        } catch (Exception e) {
            throw new RuntimeException("Failed to load Lua scripts", e);
        }
    }
    
    @Override
    public FetchResult fetch(int partitionId) {
        String main = key(partitionId);
        String pending = main + PENDING_SUFFIX;
        String fetchTimeKey = main + FETCH_TIME_SUFFIX;
        long now = System.currentTimeMillis();
        
        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            List<Object> result = conn.sync().evalsha(
                fetchScriptSha,
                ScriptOutputType.MULTI,
                main, pending, fetchTimeKey,
                String.valueOf(now)
            );
            
            if (result != null && !result.isEmpty()) {
                byte[] data = (byte[]) result.get(0);
                long fetchTime = Long.parseLong((String) result.get(1));
                metrics.recordFetch(partitionId);
                return new FetchResult(data, fetchTime);
            }
            return FetchResult.empty();
            
        } catch (Exception e) {
            log.error("Fetch failed: partition={}", partitionId, e);
            metrics.recordFetchError(partitionId);
            return FetchResult.empty();
        }
    }
    
    @Override
    public boolean ack(int partitionId, byte[] data) {
        String pending = key(partitionId) + PENDING_SUFFIX;
        String fetchTimeKey = key(partitionId) + FETCH_TIME_SUFFIX;
        
        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            Long removed = conn.sync().evalsha(
                ackScriptSha,
                ScriptOutputType.INTEGER,
                pending, fetchTimeKey,
                data
            );
            
            boolean success = removed != null && removed > 0;
            if (success) {
                metrics.recordAck(partitionId);
                log.debug("Acked: partition={}", partitionId);
            } else {
                log.warn("Ack failed (not found): partition={}", partitionId);
                metrics.recordAckMiss(partitionId);
            }
            return success;
            
        } catch (Exception e) {
            log.error("Ack error: partition={}", partitionId, e);
            metrics.recordAckError(partitionId);
            return false;
        }
    }
    
    @Override
    public int recoverPending(int partitionId, long fetchTimeThreshold) {
        String main = key(partitionId);
        String pending = main + PENDING_SUFFIX;
        String fetchTimeKey = main + FETCH_TIME_SUFFIX;
        int maxRecover = config.getMaxRecoverPerRun();
        
        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            Long count = conn.sync().evalsha(
                recoverScriptSha,
                ScriptOutputType.INTEGER,
                pending, main, fetchTimeKey,
                String.valueOf(fetchTimeThreshold),
                String.valueOf(maxRecover)
            );
            
            int recovered = count != null ? count.intValue() : 0;
            if (recovered > 0) {
                log.warn("Recovered {} pending messages from partition {}", recovered, partitionId);
                metrics.recordRecovery(partitionId, recovered);
            }
            return recovered;
            
        } catch (Exception e) {
            log.error("Recovery failed: partition={}", partitionId, e);
            metrics.recordRecoveryError(partitionId);
            return 0;
        }
    }
    
    @Override
    public long getPendingSize(int partitionId) {
        String pending = key(partitionId) + PENDING_SUFFIX;
        
        try (StatefulRedisConnection<String, byte[]> conn = pool.borrowObject()) {
            return conn.sync().llen(pending);
        } catch (Exception e) {
            log.error("Get pending size failed: partition={}", partitionId, e);
            return -1;
        }
    }
    
    private String key(int partitionId) {
        return config.getKeyPrefix() + ":" + partitionId;
    }
}
```

### 5.2 WAL 事件订阅器（Infrastructure 层）

```java
/**
 * WAL 事件订阅器 - 订阅持久化成功事件，执行 ACK
 * 位置: infra/wal/ReliableWALSubscriber.java
 */
@Component
public class ReliableWALSubscriber {
    
    private static final Logger log = LoggerFactory.getLogger(ReliableWALSubscriber.class);
    
    private final IReliableWAL wal;
    
    public ReliableWALSubscriber(EventBus eventBus, IReliableWAL wal) {
        this.wal = wal;
        eventBus.subscribe(PersistSuccessEvent.class, this::handleEvent);
        log.info("ReliableWALSubscriber registered");
    }
    
    private void handleEvent(PersistSuccessEvent event) {
        boolean success = wal.ack(event.getPartitionId(), event.getRawData());
        if (!success) {
            log.warn("Ack returned false for partition={}, message may have been recovered", 
                     event.getPartitionId());
        }
    }
}
```

### 5.3 可靠 WAL 配置（Infrastructure 层）

```java
/**
 * 可靠 WAL 配置属性
 * 位置: infra/wal/ReliableWALConfig.java
 */
@ConfigurationProperties(prefix = "gateway.wal.reliable")
public class ReliableWALConfig {
    
    /**
     * 是否启用可靠消费
     */
    private boolean enabled = true;
    
    /**
     * 恢复任务间隔（毫秒）
     */
    private long recoveryIntervalMs = 60000;
    
    /**
     * pending 超时时间（毫秒），超过此时间的消息会被恢复
     */
    private long pendingTimeoutMs = 300000;
    
    /**
     * 每次恢复的最大消息数
     */
    private int maxRecoverPerRun = 100;
    
    /**
     * WAL key 前缀
     */
    private String keyPrefix = "otel:wal";
    
    // getters and setters
}
```

---

## 6. 恢复机制

### 6.1 定时恢复（Infrastructure 层）

```java
/**
 * 定时恢复任务 - 恢复超时的 pending 消息
 * 位置: infra/wal/PendingRecoveryScheduler.java
 */
@Component
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled", 
                       havingValue = "true", matchIfMissing = true)
public class PendingRecoveryScheduler {
    
    private static final Logger log = LoggerFactory.getLogger(PendingRecoveryScheduler.class);
    
    private final IReliableWAL wal;
    private final ReliableWALConfig config;
    private final PartitionManager partitionManager;
    private final AtomicBoolean running = new AtomicBoolean(false);
    
    public PendingRecoveryScheduler(IReliableWAL wal, 
                                    ReliableWALConfig config,
                                    PartitionManager partitionManager) {
        this.wal = wal;
        this.config = config;
        this.partitionManager = partitionManager;
    }
    
    @Scheduled(fixedRateString = "${gateway.wal.reliable.recovery-interval-ms:60000}")
    public void recoverAll() {
        if (!running.compareAndSet(false, true)) {
            log.debug("Recovery already in progress, skipping");
            return;
        }
        
        try {
            long threshold = System.currentTimeMillis() - config.getPendingTimeoutMs();
            List<Integer> partitions = partitionManager.getMyPartitions();
            
            int total = 0;
            for (int partitionId : partitions) {
                total += wal.recoverPending(partitionId, threshold);
            }
            
            if (total > 0) {
                log.info("Recovery completed: {} messages recovered from {} partitions", 
                         total, partitions.size());
            }
        } finally {
            running.set(false);
        }
    }
}
```

### 6.2 启动恢复（Infrastructure 层）

```java
/**
 * 启动时恢复 - 恢复上次未处理完的 pending 消息
 * 位置: infra/wal/StartupRecoveryListener.java
 */
@Component
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled", 
                       havingValue = "true", matchIfMissing = true)
public class StartupRecoveryListener implements ApplicationListener<ContextRefreshedEvent> {
    
    private static final Logger log = LoggerFactory.getLogger(StartupRecoveryListener.class);
    
    private final IReliableWAL wal;
    private final ReliableWALConfig config;
    private final PartitionManager partitionManager;
    
    public StartupRecoveryListener(IReliableWAL wal,
                                   ReliableWALConfig config,
                                   PartitionManager partitionManager) {
        this.wal = wal;
        this.config = config;
        this.partitionManager = partitionManager;
    }
    
    @Override
    public void onApplicationEvent(ContextRefreshedEvent event) {
        log.info("Starting pending message recovery on startup...");
        
        // 启动时恢复所有 pending 消息（不判断超时）
        long threshold = Long.MAX_VALUE;
        List<Integer> partitions = partitionManager.getMyPartitions();
        
        int total = 0;
        for (int partitionId : partitions) {
            total += wal.recoverPending(partitionId, threshold);
        }
        
        log.info("Startup recovery completed: {} pending messages recovered", total);
    }
}
```

---

## 7. 业务层使用示例

```java
/**
 * Span 聚合消费者示例
 * 位置: app/processor/SpanAggregationConsumer.java
 */
public class SpanAggregationConsumer {
    
    private static final Logger log = LoggerFactory.getLogger(SpanAggregationConsumer.class);
    
    private final IReliableWAL wal;
    private final EventBus eventBus;
    private final SpanAggregationEngine engine;
    private final IAggregatedSpanRepository repository;
    
    public void consume(int partitionId) {
        // 1. 可靠获取
        IReliableWAL.FetchResult result = wal.fetch(partitionId);
        if (result == null) {
            return;  // 队列为空
        }
        
        byte[] data = result.data();
        long fetchTime = result.fetchTime();
        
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
            eventBus.publish(new PersistSuccessEvent(partitionId, data, fetchTime));
            
        } catch (Exception e) {
            // 不发布事件，消息留在 pending 等待恢复
            log.error("Process failed, message will stay in pending for recovery: partition={}", 
                      partitionId, e);
        }
    }
    
    private DataPoint parse(byte[] data) {
        // 解析逻辑
        return DataPoint.fromBytes(data);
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
      enabled: true                    # 是否启用可靠消费
      key-prefix: "otel:wal"           # WAL key 前缀
      recovery-interval-ms: 60000      # 恢复任务间隔（1分钟）
      pending-timeout-ms: 300000       # pending 超时（5分钟）
      max-recover-per-run: 100         # 每次恢复的最大消息数
```

### 8.2 自动装配（Configuration 层）

```java
/**
 * 可靠 WAL 自动配置
 * 位置: config/ReliableWALAutoConfiguration.java
 */
@Configuration
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled", 
                       havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(ReliableWALConfig.class)
public class ReliableWALAutoConfiguration {
    
    private static final Logger log = LoggerFactory.getLogger(ReliableWALAutoConfiguration.class);
    
    @Bean
    @ConditionalOnMissingBean
    public EventBus eventBus() {
        log.info("Using InMemoryEventBus as default EventBus implementation");
        return new InMemoryEventBus();
    }
    
    @Bean
    @ConditionalOnMissingBean
    public IReliableWAL reliableWAL(
            GenericObjectPool<StatefulRedisConnection<String, byte[]>> pool,
            ReliableWALConfig config,
            ReliableWALMetrics metrics) {
        log.info("Initializing RedisReliableWAL with keyPrefix={}", config.getKeyPrefix());
        return new RedisReliableWAL(pool, config, metrics);
    }
    
    @Bean
    public ReliableWALSubscriber reliableWALSubscriber(EventBus eventBus, IReliableWAL wal) {
        return new ReliableWALSubscriber(eventBus, wal);
    }
    
    @Bean
    public ReliableWALMetrics reliableWALMetrics(MeterRegistry meterRegistry) {
        return new ReliableWALMetrics(meterRegistry);
    }
    
    @Bean
    @ConditionalOnMissingBean
    public PendingRecoveryScheduler pendingRecoveryScheduler(
            IReliableWAL wal,
            ReliableWALConfig config,
            PartitionManager partitionManager) {
        return new PendingRecoveryScheduler(wal, config, partitionManager);
    }
    
    @Bean
    public StartupRecoveryListener startupRecoveryListener(
            IReliableWAL wal,
            ReliableWALConfig config,
            PartitionManager partitionManager) {
        return new StartupRecoveryListener(wal, config, partitionManager);
    }
}
```

---

## 9. 文件结构（COLA 合规）

```
src/main/java/com/otel/gateway/
├── domain/
│   └── repository/
│       └── IReliableWAL.java                # 可靠 WAL 接口（Domain 层）
│
├── infra/
│   ├── event/
│   │   ├── EventBus.java                    # 事件总线接口
│   │   ├── InMemoryEventBus.java            # 内存实现（默认）
│   │   └── PersistSuccessEvent.java         # 持久化成功事件
│   │
│   ├── wal/
│   │   ├── RedisReliableWAL.java            # Redis 实现
│   │   ├── ReliableWALConfig.java           # 配置属性
│   │   ├── ReliableWALMetrics.java          # Metrics（NEW）
│   │   ├── ReliableWALSubscriber.java       # WAL 事件订阅器
│   │   ├── PendingRecoveryScheduler.java    # 定时恢复
│   │   └── StartupRecoveryListener.java     # 启动恢复
│   │
│   └── health/
│       └── ReliableWALHealthIndicator.java  # 健康检查（NEW）
│
└── config/
    └── ReliableWALAutoConfiguration.java    # 自动配置

src/test/java/com/otel/gateway/
├── infra/event/
│   └── InMemoryEventBusTest.java            # 事件总线测试
│
├── infra/wal/
│   ├── RedisReliableWALTest.java            # Redis WAL 单元测试
│   └── ReliableWALIntegrationTest.java      # 集成测试（Testcontainers）
│
└── infra/health/
    └── ReliableWALHealthIndicatorTest.java  # 健康检查测试
```

---

## 10. 可靠性保证

| 场景 | 行为 | 数据丢失 |
|-----|------|---------|
| 正常消费 | fetch → 处理 → 持久化 → publish → ack | ❌ 不丢失 |
| 处理失败 | 不 publish，留在 pending | ❌ 不丢失 |
| 持久化失败 | 不 publish，留在 pending | ❌ 不丢失 |
| 实例宕机 | pending 中消息，启动时恢复 | ❌ 不丢失 |
| 定时恢复 | pending（超时）→ main，重新消费 | ❌ 不丢失（可能重复） |
| ack 失败 | 消息仍在 pending，下次恢复 | ❌ 不丢失 |

---

## 11. 监控与可观测性

### 11.1 Metrics（Infrastructure 层）

```java
/**
 * 可靠 WAL Metrics
 * 位置: infra/wal/ReliableWALMetrics.java
 */
public class ReliableWALMetrics {
    
    private final Counter fetchCounter;
    private final Counter fetchErrorCounter;
    private final Counter ackCounter;
    private final Counter ackMissCounter;
    private final Counter ackErrorCounter;
    private final Counter recoveryCounter;
    private final Counter recoveryErrorCounter;
    private final Gauge pendingSizeGauge;
    
    public ReliableWALMetrics(MeterRegistry registry) {
        this.fetchCounter = Counter.builder("wal.fetch.count")
            .description("Number of WAL fetch operations")
            .tag("type", "reliable")
            .register(registry);
        
        this.fetchErrorCounter = Counter.builder("wal.fetch.errors")
            .description("Number of WAL fetch errors")
            .register(registry);
        
        this.ackCounter = Counter.builder("wal.ack.count")
            .description("Number of successful ACK operations")
            .register(registry);
        
        this.ackMissCounter = Counter.builder("wal.ack.miss")
            .description("Number of ACK operations that found no matching message")
            .register(registry);
        
        this.ackErrorCounter = Counter.builder("wal.ack.errors")
            .description("Number of ACK errors")
            .register(registry);
        
        this.recoveryCounter = Counter.builder("wal.recovery.count")
            .description("Number of recovered messages")
            .register(registry);
        
        this.recoveryErrorCounter = Counter.builder("wal.recovery.errors")
            .description("Number of recovery errors")
            .register(registry);
        
        this.pendingSizeGauge = Gauge.builder("wal.pending.size", this, 
            m -> 0 /* 需要从外部设置 */)
            .description("Current pending queue size")
            .register(registry);
    }
    
    public void recordFetch(int partitionId) {
        fetchCounter.increment();
    }
    
    public void recordFetchError(int partitionId) {
        fetchErrorCounter.increment();
    }
    
    public void recordAck(int partitionId) {
        ackCounter.increment();
    }
    
    public void recordAckMiss(int partitionId) {
        ackMissCounter.increment();
    }
    
    public void recordAckError(int partitionId) {
        ackErrorCounter.increment();
    }
    
    public void recordRecovery(int partitionId, int count) {
        recoveryCounter.increment(count);
    }
    
    public void recordRecoveryError(int partitionId) {
        recoveryErrorCounter.increment();
    }
}
```

### 11.2 健康检查（Infrastructure 层）

```java
/**
 * 可靠 WAL 健康检查
 * 位置: infra/health/ReliableWALHealthIndicator.java
 */
@Component
@ConditionalOnProperty(prefix = "gateway.wal.reliable", name = "enabled", 
                       havingValue = "true", matchIfMissing = true)
public class ReliableWALHealthIndicator implements HealthIndicator {
    
    private static final Logger log = LoggerFactory.getLogger(ReliableWALHealthIndicator.class);
    
    private final IReliableWAL wal;
    private final ReliableWALConfig config;
    private final List<Integer> partitions;
    
    /**
     * pending 队列警告阈值
     */
    private static final long PENDING_WARN_THRESHOLD = 1000;
    
    public ReliableWALHealthIndicator(IReliableWAL wal, 
                                      ReliableWALConfig config,
                                      PartitionManager partitionManager) {
        this.wal = wal;
        this.config = config;
        this.partitions = partitionManager.getMyPartitions();
    }
    
    @Override
    public Health health() {
        Health.Builder builder = Health.up();
        long totalPending = 0;
        
        for (int partitionId : partitions) {
            long pendingSize = wal.getPendingSize(partitionId);
            totalPending += pendingSize;
            
            builder.withDetail("partition." + partitionId + ".pending", pendingSize);
            
            if (pendingSize > PENDING_WARN_THRESHOLD) {
                builder = Health.down()
                    .withDetail("warning", "High pending size for partition " + partitionId);
            }
        }
        
        return builder
            .withDetail("totalPending", totalPending)
            .withDetail("partitions", partitions.size())
            .withDetail("pendingTimeoutMs", config.getPendingTimeoutMs())
            .build();
    }
}
```

---

## 12. 后续扩展

### 12.1 事件总线扩展

可替换为其他实现：
- **Redis Pub-Sub**：跨实例事件传播（适用于多实例部署）
- **Kafka**：持久化事件，支持回放（适用于审计场景）
- **Spring ApplicationEvent**：Spring 生态集成

```java
/**
 * Redis Pub-Sub 事件总线示例
 */
public class RedisPubSubEventBus implements EventBus {
    
    private final StatefulRedisPubSubConnection<String, String> connection;
    private final ObjectMapper objectMapper;
    
    @Override
    public void publish(Object event) {
        String json = objectMapper.writeValueAsString(event);
        connection.sync().publish("events:" + event.getClass().getSimpleName(), json);
    }
    
    @Override
    public <T> void subscribe(Class<T> eventType, Consumer<T> handler) {
        connection.addListener(new RedisPubSubAdapter<>() {
            @Override
            public void message(String channel, String message) {
                T event = objectMapper.readValue(message, eventType);
                handler.accept(event);
            }
        });
        connection.sync().subscribe("events:" + eventType.getSimpleName());
    }
}
```

### 12.2 死信队列

对于多次恢复仍失败的消息，可扩展为死信队列：

```java
public interface IReliableWAL {
    // ... existing methods ...
    
    /**
     * 将消息移入死信队列（超过最大重试次数）
     */
    void moveToDeadLetter(int partitionId, byte[] data, String reason);
}

/**
 * Lua 脚本：移入死信队列
 */
private static final String DEAD_LETTER_SCRIPT = """
    local pending = KEYS[1]
    local deadLetter = KEYS[2]
    local fetchTimeKey = KEYS[3]
    local retryCountKey = KEYS[4]
    local data = ARGV[1]
    local reason = ARGV[2]
    local maxRetries = tonumber(ARGV[3])
    
    local retries = redis.call('HINCRBY', retryCountKey, data, 1)
    if retries >= maxRetries then
        redis.call('LREM', pending, 1, data)
        redis.call('LPUSH', deadLetter, data)
        redis.call('HDEL', fetchTimeKey, data)
        redis.call('HDEL', retryCountKey, data)
        return 1  -- moved to dead letter
    end
    return 0  -- will retry
    """;
```

### 12.3 可视化监控

可通过 Grafana 展示 Metrics：
- `wal.fetch.count` - 消费速率
- `wal.ack.count` - 确认速率
- `wal.pending.size` - pending 队列积压
- `wal.recovery.count` - 恢复消息数

---

## 13. 测试策略

### 13.1 单元测试

| 测试类 | 覆盖场景 |
|--------|----------|
| `InMemoryEventBusTest` | 发布/订阅/异常处理/多订阅者 |
| `RedisReliableWALTest` | fetch/ack/recover（Mock Redis） |
| `ReliableWALSubscriberTest` | 事件处理/ack 调用 |
| `PendingRecoverySchedulerTest` | 定时恢复/并发控制 |
| `StartupRecoveryListenerTest` | 启动恢复 |

### 13.2 集成测试

```java
@SpringBootTest
@Testcontainers
class ReliableWALIntegrationTest {
    
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine")
        .withExposedPorts(6379);
    
    @Autowired
    private IReliableWAL wal;
    
    @Autowired
    private EventBus eventBus;
    
    @Test
    void shouldAckAfterPersistSuccess() {
        // 1. 写入测试数据
        byte[] data = "test-data".getBytes();
        redisTemplate.opsForList().rightPush("otel:wal:0", data);
        
        // 2. fetch
        FetchResult result = wal.fetch(0);
        assertNotNull(result);
        
        // 3. 模拟业务处理
        // ...
        
        // 4. 发布事件
        eventBus.publish(new PersistSuccessEvent(0, result.data(), result.fetchTime()));
        
        // 5. 验证 ack
        await().atMost(1, TimeUnit.SECONDS)
            .untilAsserted(() -> {
                Long pendingSize = redisTemplate.opsForList()
                    .size("otel:wal:0:pending");
                assertEquals(0, pendingSize);
            });
    }
    
    @Test
    void shouldRecoverPendingAfterTimeout() {
        // 1. fetch but no ack
        byte[] data = "test-data".getBytes();
        redisTemplate.opsForList().rightPush("otel:wal:0", data);
        wal.fetch(0);
        
        // 2. 模拟超时
        Long pendingSize = redisTemplate.opsForList().size("otel:wal:0:pending");
        assertEquals(1, pendingSize);
        
        // 3. 恢复（threshold = now，即超时）
        int recovered = wal.recoverPending(0, System.currentTimeMillis());
        assertEquals(1, recovered);
        
        // 4. 验证消息回到主队列
        Long mainSize = redisTemplate.opsForList().size("otel:wal:0");
        assertEquals(1, mainSize);
    }
}
```

---

## 14. 实现检查清单

### Phase 1: 核心组件

- [ ] `domain/repository/IReliableWAL.java` - 接口定义
- [ ] `infra/event/EventBus.java` - 事件总线接口
- [ ] `infra/event/InMemoryEventBus.java` - 内存实现
- [ ] `infra/event/PersistSuccessEvent.java` - 持久化成功事件
- [ ] `infra/wal/ReliableWALConfig.java` - 配置属性
- [ ] `infra/wal/RedisReliableWAL.java` - Redis 实现（含 Lua 脚本）

### Phase 2: 订阅与恢复

- [ ] `infra/wal/ReliableWALSubscriber.java` - 事件订阅器
- [ ] `infra/wal/PendingRecoveryScheduler.java` - 定时恢复
- [ ] `infra/wal/StartupRecoveryListener.java` - 启动恢复

### Phase 3: 监控与配置

- [ ] `infra/wal/ReliableWALMetrics.java` - Metrics
- [ ] `infra/health/ReliableWALHealthIndicator.java` - 健康检查
- [ ] `config/ReliableWALAutoConfiguration.java` - 自动配置

### Phase 4: 测试

- [ ] `InMemoryEventBusTest.java`
- [ ] `RedisReliableWALTest.java`
- [ ] `ReliableWALIntegrationTest.java`
- [ ] `PendingRecoverySchedulerTest.java`
- [ ] `ReliableWALHealthIndicatorTest.java`

---

## 15. 变更历史

| 版本 | 日期 | 变更内容 |
|------|------|----------|
| v1.0 | 2026-02-16 | 初始设计 |
| v1.1 | 2026-02-16 | 审查修正：COLA 合规、Lua 脚本恢复、超时机制、Metrics、健康检查、测试策略 |
