# OpenTelemetry Collector Gateway 实现计划

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 基于COLA架构实现OpenTelemetry Collector Gateway的三个核心模块（WAL层 → 窗口引擎 → 处理器链路）

**Architecture:** 采用COLA四层架构（Adapter/App/Domain/Infrastructure），使用Project Reactor实现响应式流处理，WAL层支持Memory和Redis两种实现，窗口引擎支持Session合并和超时处理。

**Tech Stack:** Java 21, Maven, Project Reactor, Netty (ByteBuf), Lettuce (Redis), gRPC, Protobuf, JUnit 5, Testcontainers, JMH

---

### 模块组织

```
com.otel.gateway/
├── cola/                              # COLA架构基础
│   ├── Component.java
│   └── ExtensionPoint.java
│
├── adapter/                           # Adapter层 (接入)
│   ├── otlp/
│   │   ├── GrpcReceiverAdapter.java
│   │   └── HttpReceiverAdapter.java
│   └── README.md
│
├── app/                                # App层 (应用逻辑)
│   ├── window/
│   │   ├── WindowEngineApp.java
│   │   └── SessionWindow.java
│   ├── processor/
│   │   ├── ProcessorChainApp.java
│   │   ├── BatchProcessorApp.java
│   │   └── FilterProcessorApp.java
│   └── README.md
│
├── domain/                              # Domain层 (领域模型)
│   ├── model/
│   │   ├── DataPoint.java
│   │   ├── WindowKey.java
│   │   ├── WindowedData.java
│   │   ├── Window.java
│   │   ├── WindowContext.java
│   │   └── TraceId.java
│   ├── service/
│   │   ├── IWindowEngine.java
│   │   ├── IProcessorService.java
│   │   └── IWindowRepository.java
│   └── README.md
│
├── infra/                               # Infrastructure层 (基础设施)
│   ├── wal/
│   │   ├── IWAL.java
│   │   ├── MemoryWAL.java
│   │   ├── RedisWAL.java
│   │   ├── WALFactory.java
│   │   └── README.md
│   ├── exporter/
│   │   ├── IExporter.java
│   │   ├── OtlpExporterImpl.java
│   │   └── RetryPolicy.java
│   ├── config/
│   │   ├── GatewayConfig.java
│   │   └── application.yaml
│   └── test/                             # 集成测试
│       ├── unit/                          # 单元测试
│       │   ├── wal/
│       │   ├── window/
│       │   └── processor/
│       └── integration/                     # 集成测试
│           └── wal/                         # WAL集成测试
└── pom.xml                              # Maven构建
```

---

## 阶段1: 基础设施层 (Infrastructure)

### 目标

实现WAL层的三个核心组件，为上层提供可靠的持久化能力。

### Task 1.1: 实现WAL接口定义

**模块**: `infra/wal/IWAL.java`

**实现内容**:
```java
package com.otel.gateway.infra.wal;

/**
 * WAL (Write-Ahead Log) 接口
 * COLA: Infrastructure层接口定义
 */
public interface IWAL {
    CompletableFuture<Position> append(byte[] data);
    CompletableFuture<List<Record>> read(Position position, int limit);
    CompletableFuture<Position> ack(Position position);
    CompletableFuture<Void> saveState(String key, byte[] state);
    CompletableFuture<byte[]> loadState(String key);
    CompletableFuture<Long> getUsedSize();
    CompletableFuture<Long> getMaxSize();
    CompletableFuture<Void> close();
    CompletableFuture<HealthStatus> health();
}
```

**验收标准**:
- [ ] 接口定义完整，包含所有必需方法
- [ ] 方法签名正确（使用CompletableFuture）
- [ ] JavaDoc注释完整
- [ ] 参数验证逻辑清晰（抛出WALFullException等）

**推荐Agent Profile**: `quick` - 简单接口定义，快速实现

---

### Task 1.2: 实现Position类

**模块**: `infra/wal/Position.java` (创建新文件)

**实现内容**:
```java
package com.otel.gateway.infra.wal;

/**
 * WAL位置标识
 * COLA: 值对象，不可变
 */
public final class Position implements Comparable<Position> {
    private final long sequence;
    private final long timestamp;

    public Position(long sequence, long timestamp) {
        this.sequence = sequence;
        this.timestamp = timestamp;
    }

    public long getSequence() {
        return sequence;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public int compareTo(Position other) {
        return Long.compare(this.sequence, other.sequence);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (!(obj instanceof Position)) return false;
        Position other = (Position) obj;
        return sequence == other.sequence;
    }

    @Override
    public int hashCode() {
        return Long.hashCode(sequence);
    }
}
```

**验收标准**:
- [ ] Position类定义完整
- [ ] 实现Comparable接口
- [ ] 实现equals/hashCode/toString
- [ ] 字段不可变（final）
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 1.3: 实现Record类

**模块**: `infra/wal/Record.java` (创建新文件)

**实现内容**:
```java
package com.otel.gateway.infra.wal;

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

    public Position getPosition() {
        return position;
    }

    public byte[] getData() {
        return data;
    }

    public long getTimestamp() {
        return timestamp;
    }
}
```

**验收标准**:
- [ ] Record类定义完整
- [ ] 字段完整（position/data/timestamp）
- [ ] 构造函数实现
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 1.4: 实现HealthStatus类

**模块**: `infra/wal/HealthStatus.java` (创建新文件)

**实现内容**:
```java
package com.otel.gateway.infra.wal;

/**
 * WAL健康状态
 */
public class HealthStatus {
    private final boolean healthy;
    private final String message;
    private final long usedSize;
    private final long maxSize;

    public HealthStatus(boolean healthy, String message, long usedSize, long maxSize) {
        this.healthy = healthy;
        this.message = message;
        this.usedSize = usedSize;
        this.maxSize = maxSize;
    }

    public boolean isHealthy() {
        return healthy;
    }

    public String getMessage() {
        return message;
    }

    public long getUsedSize() {
        return usedSize;
    }

    public long getMaxSize() {
        return maxSize;
    }
}
```

**验收标准**:
- [ ] HealthStatus类定义完整
- [ ] 所有字段实现
- [ ] 构造函数
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 1.5: 实现异常类

**模块**: `infra/wal/WALFullException.java` (创建新文件)
**实现内容**:
```java
package com.otel.gateway.infra.wal;

/**
 * WAL满载异常
 */
public class WALFullException extends RuntimeException {
    public WALFullException(String message) {
        super(message);
    }
}
```

**验收标准**:
- [ ] 继承RuntimeException
- [ ] 构造函数实现
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 1.6: 实现PositionNotFoundException类

**模块**: `infra/wal/PositionNotFoundException.java` (创建新文件)

**实现内容**:
```java
package com.otel.gateway.infra.wal;

/**
 * 位置未找到异常
 */
public class PositionNotFoundException extends RuntimeException {
    public PositionNotFoundException(String message) {
        super(message);
    }
}
```

**验收标准**:
- [ ] 继承RuntimeException
- [ ] 构造函数实现
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 1.7: 实现MemoryWAL（TDD分解）

**文件:**
- 创建: `src/main/java/com/otel/gateway/infra/wal/MemoryWAL.java`
- 测试: `src/test/java/com/otel/gateway/infra/wal/MemoryWALTest.java`

**Step 1: 添加Netty依赖到pom.xml**

```xml
<dependency>
    <groupId>io.netty</groupId>
    <artifactId>netty-buffer</artifactId>
    <version>4.1.100.Final</version>
</dependency>
```

Run: `mvn dependency:tree`
Expected: 输出包含 netty-buffer

**Step 2: 编写MemoryWAL的基础构造测试**

```java
package com.otel.gateway.infra.wal;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class MemoryWALTest {
    @Test
    void testConstructor() {
        MemoryWAL wal = new MemoryWAL(1024 * 1024); // 1MB
        assertNotNull(wal);
    }
}
```

Run: `mvn test -Dtest=MemoryWALTest#testConstructor`
Expected: FAIL with "class not found"

**Step 3: 创建MemoryWAL类骨架**

```java
package com.otel.gateway.infra.wal;

public class MemoryWAL implements IWAL {
    private final long maxMemoryBytes;

    public MemoryWAL(long maxMemoryBytes) {
        this.maxMemoryBytes = maxMemoryBytes;
    }

    @Override
    public CompletableFuture<Position> append(byte[] data) {
        return null;
    }

    @Override
    public CompletableFuture<List<Record>> read(Position position, int limit) {
        return null;
    }

    @Override
    public CompletableFuture<Position> ack(Position position) {
        return null;
    }

    @Override
    public CompletableFuture<Void> saveState(String key, byte[] state) {
        return null;
    }

    @Override
    public CompletableFuture<byte[]> loadState(String key) {
        return null;
    }

    @Override
    public CompletableFuture<Long> getUsedSize() {
        return null;
    }

    @Override
    public CompletableFuture<Long> getMaxSize() {
        return CompletableFuture.completedFuture(maxMemoryBytes);
    }

    @Override
    public CompletableFuture<Void> close() {
        return null;
    }

    @Override
    public CompletableFuture<HealthStatus> health() {
        return null;
    }
}
```

Run: `mvn test -Dtest=MemoryWALTest#testConstructor`
Expected: PASS

**Step 4: 编写append方法测试**

```java
@Test
void testAppend() throws Exception {
    MemoryWAL wal = new MemoryWAL(1024);
    byte[] data = "test".getBytes();
    Position pos = wal.append(data).get();
    assertNotNull(pos);
    assertTrue(pos.getSequence() >= 0);
}
```

Run: `mvn test -Dtest=MemoryWALTest#testAppend`
Expected: FAIL with NullPointerException

**Step 5: 实现append方法**

```java
private final AtomicLong sequenceGenerator = new AtomicLong(0);
private final ConcurrentHashMap<Long, byte[]> buffer = new ConcurrentHashMap<>();
private final AtomicLong usedMemory = new AtomicLong(0);

@Override
public CompletableFuture<Position> append(byte[] data) {
    return CompletableFuture.supplyAsync(() -> {
        // 检查内存限制
        if (usedMemory.get() + data.length > maxMemoryBytes) {
            throw new WALFullException("WAL is full: " + usedMemory.get() + "/" + maxMemoryBytes);
        }

        long seq = sequenceGenerator.incrementAndGet();
        buffer.put(seq, data);
        usedMemory.addAndGet(data.length);

        return new Position(seq, System.currentTimeMillis());
    });
}
```

Run: `mvn test -Dtest=MemoryWALTest#testAppend`
Expected: PASS

**Step 6: 编写read方法测试**

```java
@Test
void testRead() throws Exception {
    MemoryWAL wal = new MemoryWAL(1024);
    byte[] data1 = "test1".getBytes();
    byte[] data2 = "test2".getBytes();

    Position pos1 = wal.append(data1).get();
    Position pos2 = wal.append(data2).get();

    List<Record> records = wal.read(pos1, 10).get();
    assertEquals(2, records.size());
    assertArrayEquals(data1, records.get(0).getData());
    assertArrayEquals(data2, records.get(1).getData());
}
```

Run: `mvn test -Dtest=MemoryWALTest#testRead`
Expected: FAIL

**Step 7: 实现read方法**

```java
@Override
public CompletableFuture<List<Record>> read(Position position, int limit) {
    return CompletableFuture.supplyAsync(() -> {
        List<Record> records = new ArrayList<>();
        long startSeq = position.getSequence();

        for (long i = startSeq; i < startSeq + limit && i <= sequenceGenerator.get(); i++) {
            byte[] data = buffer.get(i);
            if (data != null) {
                records.add(new Record(new Position(i, 0), data));
            }
        }

        return records;
    });
}
```

Run: `mvn test -Dtest=MemoryWALTest#testRead`
Expected: PASS

**Step 8: 编写健康检查测试**

```java
@Test
void testHealth() throws Exception {
    MemoryWAL wal = new MemoryWAL(100);
    HealthStatus status = wal.health().get();
    assertTrue(status.isHealthy());
    assertEquals(0, status.getUsedSize());

    // 填充到90%
    byte[] data = new byte[90];
    wal.append(data).get();
    status = wal.health().get();
    assertTrue(status.isHealthy());

    // 超过90%
    byte[] largeData = new byte[10];
    wal.append(largeData).get();
    status = wal.health().get();
    assertFalse(status.isHealthy());
}
```

Run: `mvn test -Dtest=MemoryWALTest#testHealth`
Expected: FAIL

**Step 9: 实现健康检查**

```java
@Override
public CompletableFuture<HealthStatus> health() {
    return CompletableFuture.supplyAsync(() -> {
        long used = usedMemory.get();
        boolean healthy = used < (maxMemoryBytes * 0.9);
        String message = healthy ? "OK" : "WAL is 90% full";

        return new HealthStatus(healthy, message, used, maxMemoryBytes);
    });
}
```

Run: `mvn test -Dtest=MemoryWALTest#testHealth`
Expected: PASS

**Step 10: 完整测试套件**

Run: `mvn test -Dtest=MemoryWALTest`
Expected: All tests PASS

**Step 11: 提交**

```bash
git add src/main/java/com/otel/gateway/infra/wal/MemoryWAL.java
git add src/test/java/com/otel/gateway/infra/wal/MemoryWALTest.java
git add pom.xml
git commit -m "feat: implement MemoryWAL with TDD approach"
```

---

### Task 1.8: 实现RedisWAL

**模块**: `infra/wal/RedisWAL.java`

**关键实现**:
- 使用Lettuce异步客户端
- 实现append/read/ack接口
- 实现saveState/loadState
- 实现健康检查
- 处理Redis连接异常
- 支持Redis集群（RedisClusterClient）

**验收标准**:
- [ ] IWAL接口所有方法实现
- [ ] Redis连接管理（异步命令）
- [ ] 内存限制检查（STRLEN命令）
- [ ] 健康检查逻辑（PING + STRLEN）
- [ ] 单元测试通过

**推荐Agent Profile**: `unspecified-low` - 需要Redis和Lettuce依赖

**测试依赖**:
```xml
<dependency>
    <groupId>io.lettuce</groupId>
    <artifactId>lettuce-core</artifactId>
    <version>6.3.2.RELEASE</version>
    <scope>test</scope>
    <groupId>io.lettuce</groupId>
    <artifactId>lettuce-core</artifactId>
    <version>6.3.2.RELEASE</version>
    <classifier>test</classifier>
    <scope>test</scope>
</dependency>
```

---

### Task 1.9: 实现WALFactory

**模块**: `infra/wal/WALFactory.java`

**实现内容**:
```java
package com.otel.gateway.infra.wal;

/**
 * WAL工厂
 * COLA: 工厂模式
 */
public class WALFactory {

    public enum WALType {
        MEMORY,
        REDIS
    }

    public static IWAL create(WALType type, WALConfig config) {
        switch (type) {
            case MEMORY:
                return new MemoryWAL(
                        config.getAllocator(),
                        config.getMaxMemoryBytes());
            case REDIS:
                return new RedisWAL(
                        config.getRedisClient(),
                        config.getKeyPrefix(),
                        config.getMaxMemoryBytes());
            default:
                throw new IllegalArgumentException("Unknown WAL type: " + type);
        }
    }
}
```

**验收标准**:
- [ ] WALFactory类实现
- [ ] 支持MEMORY和REDIS两种类型
- [ ] 使用WALConfig参数化
- [ ] 异常处理完善
- [ ] 单元测试通过

**推荐Agent Profile**: `quick`

---

## 阶段2: 领域模型层 (Domain)

### 目标

实现窗口引擎所需的领域模型和仓储接口。

### Task 2.1: 实现DataPoint模型

**模块**: `domain/model/DataPoint.java`

**实现内容**:
```java
package com.otel.gateway.domain.model;

import java.util.Map;
import java.util.HashMap;

/**
 * 数据点领域模型
 * COLA: 纯粹的数据模型
 */
public class DataPoint {
    private final Map<String, String> attributes;
    private final long timestamp;
    private byte[] traceData;

    public DataPoint() {
        this.attributes = new HashMap<>();
        this.timestamp = 0;
        this.traceData = new byte[0];
    }

    public Map<String, String> getAttributes() {
        return attributes;
    }

    public void setAttributes(Map<String, String> attributes) {
        this.attributes.putAll(attributes);
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public byte[] getTraceData() {
        return traceData;
    }

    public void setTraceData(byte[] traceData) {
        this.traceData = traceData;
    }
}
```

**验收标准**:
- [ ] DataPoint类定义完整
- [ ] 字段封装（attributes/timestamp/traceData）
- [ ] Getter/Setter方法
- [ ] 不可变性（考虑使用Builder模式）
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 2.2: 实现WindowKey值对象

**模块**: `domain/model/WindowKey.java`

**实现内容**:
```java
package com.otel.gateway.domain.model;

/**
 * 窗口键值对象
 * COLA: 值对象，不可变
 */
public final class WindowKey {
    private final String value;

    public WindowKey(String value) {
        this.value = value;
    }

    public String getValue() {
        return value;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (!(obj instanceof WindowKey)) return false;
        WindowKey other = (WindowKey) obj;
        return value.equals(other.value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }

    @Override
    public String toString() {
        return "WindowKey(" + value + ")";
    }
}
```

**验收标准**:
- [ ] WindowKey类定义完整
- [ ] 值对象模式（不可变final类）
- [ ] equals/hashCode/toString实现
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 2.3: 实现WindowedData模型

**模块**: `domain/model/WindowedData.java`

**实现内容**:
```java
package com.otel.gateway.domain.model;

import java.util.List;
import java.util.Collections;

/**
 * 窗口化数据
 * COLA: 领域模型
 */
public class WindowedData {
    private final WindowKey key;
    private final List<DataPoint> dataPoints;
    private final WindowType type;

    public WindowedData(WindowKey key, List<DataPoint> dataPoints, WindowType type) {
        this.key = key;
        this.dataPoints = dataPoints != null
                ? dataPoints
                : Collections.emptyList();
        this.type = type;
    }

    public WindowKey getKey() {
        return key;
    }

    public List<DataPoint> getDataPoints() {
        return dataPoints;
    }

    public WindowType getType() {
        return type;
    }
}
```

**验收标准**:
- [ ] WindowedData类定义完整
- [ ] 字段封装（key/dataPoints/type）
- [ ] 构造函数
- [ ] Getter方法
- [ ] JavaDoc完整
- [ ] 支持空列表

**推荐Agent Profile**: `quick`

---

### Task 2.4: 实现WindowType枚举

**模块**: `domain/model/WindowType.java`

**实现内容**:
```java
package com.otel.gateway.domain.model;

/**
 * 窗口类型
 * COLA: 领域模型枚举
 */
public enum WindowType {
    SESSION_MERGED,     // A+B→C合并结果
    SESSION_PARTIAL,     // 超时时单独输出A
    TUMBLING,         // 滚动窗口
    CUSTOM            // 自定义窗口
}
```

**验收标准**:
- [ ] WindowType枚举定义
- [ ] 包含所有窗口类型
- [ ] JavaDoc注释完整
- [ ] 单元测试通过

**推荐Agent Profile**: `quick`

---

### Task 2.5: 实现Window领域模型

**模块**: `domain/model/Window.java`

**实现内容**:
```java
package com.otel.gateway.domain.model;

import java.util.List;
import java.util.ArrayList;

/**
 * 窗口领域模型
 * COLA: 领域模型
 */
public class Window {
    private final WindowKey key;
    private final long startTime;
    private final List<DataPoint> dataPoints;

    public Window(WindowKey key, long startTime, List<DataPoint> dataPoints) {
        this.key = key;
        this.startTime = startTime;
        this.dataPoints = dataPoints != null
                ? new ArrayList<>(dataPoints)
                : new ArrayList<>();
    }

    public boolean isExpired(long currentTime, Duration sessionGap) {
        return dataPoints.isEmpty()
                && (currentTime - getLastUpdateTime()) > sessionGap.toMillis() * 2;
    }

    // Getters
    public WindowKey getKey() {
        return key;
    }

    public long getStartTime() {
        return startTime;
    }

    public List<DataPoint> getDataPoints() {
        return dataPoints;
    }

    public long getLastUpdateTime() {
        return dataPoints.isEmpty()
                ? startTime
                : dataPoints.get(dataPoints.size() - 1).getTimestamp();
    }
}
```

**验收标准**:
- [ ] Window类定义完整
- [ ] 字段完整（key/startTime/dataPoints）
- [ ] 构造函数
- [ ] 业务方法（isExpired）
- [ ] Getter方法
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 2.6: 实现IWindowRepository仓储接口

**模块**: `domain/service/IWindowRepository.java`

**实现内容**:
```java
package com.otel.gateway.domain.service;

import com.otel.gateway.domain.model.WindowState;
import com.otel.gateway.domain.model.WindowKey;

/**
 * 窗口状态仓储接口
 * COLA: Domain层仓储接口定义
 */
public interface IWindowRepository {
    /**
     * 保存窗口状态
     */
    void save(WindowKey key, WindowState state);

    /**
     * 加载窗口状态
     */
    WindowState load(WindowKey key);

    /**
     * 删除窗口状态
     */
    void delete(WindowKey key);
}
```

**验收标准**:
- [ ] IWindowRepository接口定义
- [ ] save/load/delete方法签名
- [ ] 使用领域模型作为参数
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 2.7: 定义WindowState领域模型

**模块**: `domain/model/WindowState.java`

**实现内容**:
```java
package com.otel.gateway.domain.model;

import java.util.List;
import java.util.ArrayList;

/**
 * 窗口状态领域模型
 * COLA: 领域模型
 */
public class WindowState {
    private final WindowKey key;
    private final List<DataPoint> dataPoints;
    private final long lastUpdate;

    public WindowState(WindowKey key) {
        this.key = key;
        this.dataPoints = new ArrayList<>();
        this.lastUpdate = 0;
    }

    public WindowKey getKey() {
        return key;
    }

    public List<DataPoint> getDataPoints() {
        return dataPoints;
    }

    public long getLastUpdate() {
        return lastUpdate;
    }

    public void setLastUpdate(long lastUpdate) {
        this.lastUpdate = lastUpdate;
    }

    public void addDataPoint(DataPoint dataPoint) {
        dataPoints.add(dataPoint);
        if (dataPoint.getTimestamp() > lastUpdate) {
            lastUpdate = dataPoint.getTimestamp();
        }
    }
}
```

**验收标准**:
- [ ] WindowState类定义完整
- [ ] 字段完整（key/dataPoints/lastUpdate）
- [ ] 构造函数
- [ ] 业务方法（addDataPoint）
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

## 阶段3: 应用逻辑层 (App)

### 目标

实现窗口引擎和处理器链路的应用逻辑。

### Task 3.1: 实现IWindowEngine接口

**模块**: `app/service/IWindowEngine.java`

**实现内容**:
```java
package com.otel.gateway.app.service;

import com.otel.gateway.domain.model.WindowedData;
import reactor.core.publisher.Flux;

/**
 * 窗口引擎接口
 * COLA: App层接口定义
 */
public interface IWindowEngine {
    /**
     * 处理数据流，返回窗口化后的数据
     */
    Flux<WindowedData> process(Flux<DataPoint> stream);

    /**
     * 获取当前水印位置
     */
    long getCurrentWatermark();

    /**
     * 关闭窗口引擎
     */
    reactor.core.publisher.Mono<Void> close();
}
```

**验收标准**:
- [ ] IWindowEngine接口定义
- [ ] 方法签名正确（使用Flux/Mono）
- [ ] JavaDoc完整
- [ ] 参数验证逻辑清晰

**推荐Agent Profile**: `quick`

---

### Task 3.2: 实现IWindower抽象

**模块**: `app/window/IWindower.java`

**实现内容**:
```java
package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.Window;
import java.util.Set;

/**
 * 窗口分配器抽象
 */
public interface IWindower {
    Set<Window> assign(com.otel.gateway.domain.model.DataPoint data);

    boolean shouldTrigger(Window window, long currentWatermark);

    Window merge(Window w1, Window w2);
}
```

**验收标准**:
- [ ] IWindower接口定义
- [ ] assign方法（返回Set<Window>）
- [ ] shouldTrigger方法（返回boolean）
- [ ] merge方法（返回Window）
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 3.3: 实现Watermark机制

**模块**: `app/window/Watermark.java`

**实现内容**:
```java
package com.otel.gateway.app.window;

import java.time.Duration;

/**
 * 水印机制
 * 用于处理乱序数据
 */
public class Watermark {
    private final Duration allowedLateness;
    private volatile long currentWatermark = Long.MIN_VALUE;

    public Watermark(Duration allowedLateness) {
        this.allowedLateness = allowedLateness;
    }

    public void update(long eventTime) {
        long watermark = System.currentTimeMillis() - allowedLateness.toMillis();
        currentWatermark = Math.max(currentWatermark, watermark);
    }

    public boolean isLate(long eventTime) {
        return eventTime < currentWatermark;
    }

    public long getCurrent() {
        return currentWatermark;
    }

    public Duration getAllowedLateness() {
        return allowedLateness;
    }
}
```

**验收标准**:
- [ ] Watermark类实现
- [ ] 水印更新逻辑（currentTime - allowedLateness）
- [ ] 迟到判断（eventTime < watermark）
- [ ] 线程安全（volatile）
- [ ] 单元测试通过

**推荐Agent Profile**: `quick`

---

### Task 3.4: 实现SessionWindower

**模块**: `app/window/SessionWindower.java`

**关键实现**:
- 实现A+B→C逻辑
- 实现状态机（IDLE/WAITING_FOR_B/MERGED）
- 处理会话超时
- 集成Watermark机制

**验收标准**:
- [ ] SessionWindower类实现
- [ ] IWindower接口所有方法实现
- [ ] 会话超时处理正确
- [ ] 合并逻辑正确（A+B触发合并）
- [ ] 状态转换正确
- [ ] 单元测试覆盖（正常流/超时/乱序）
- [ ] JavaDoc完整

**推荐Agent Profile**: `unspecified-low` - 需要状态机和并发处理

---

### Task 3.5: 实现WindowContext

**模块**: `app/window/WindowContext.java`

**实现内容**:
```java
package com.otel.gateway.app.window;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.WindowKey;
import java.util.List;
import java.util.ArrayList;

/**
 * 窗口上下文
 * COLA: 管理窗口状态
 */
public class WindowContext {
    private final WindowKey key;
    private final Window window;
    private final List<DataPoint> dataPoints;
    private volatile long lastUpdate;

    public WindowContext(WindowKey key, Window window) {
        this.key = key;
        this.window = window;
        this.dataPoints = new ArrayList<>();
        this.lastUpdate = 0;
    }

    public synchronized void addDataPoint(DataPoint data) {
        dataPoints.add(data);
        if (dataPoint.getTimestamp() > lastUpdate) {
            lastUpdate = dataPoint.getTimestamp();
        }
    }

    public List<DataPoint> getDataPoints() {
        return new ArrayList<>(dataPoints);
    }

    public WindowedData emitAndReset() {
        List<DataPoint> result = new ArrayList<>(dataPoints);
        dataPoints.clear();
        return new WindowedData(key, result, com.otel.gateway.domain.model.WindowType.SESSION_MERGED);
    }

    public com.otel.gateway.domain.model.WindowState toState() {
        return com.otel.gateway.domain.model.WindowState.builder()
                .key(key.getValue())
                .dataPoints(convertDataPoints())
                .lastUpdate(lastUpdate)
                .build();
    }

    private List<com.otel.gateway.domain.model.DataPointProto> convertDataPoints() {
        return dataPoints.stream()
                .map(dp -> com.otel.gateway.domain.model.DataPointProto.newBuilder()
                        .putAllAttributes(dp.getAttributes())
                        .setTimestamp(dp.getTimestamp())
                        .build())
                .collect(java.util.stream.Collectors.toList());
    }
}
```

**验收标准**:
- [ ] WindowContext类实现
- [ ] 线程安全（synchronized）
- [ ] 状态管理（addDataPoint/emitAndReset）
- [ ] Protobuf序列化
- [ ] 单元测试通过

**推荐Agent Profile**: `quick`

---

### Task 3.6: 实现WindowEngineApp

**模块**: `app/window/WindowEngineApp.java`

**关键实现**:
- 实现IWindowEngine接口
- 集成IWindower和Watermark
- 集成IWindowRepository
- 实现状态机逻辑
- 处理数据流和窗口触发

**验收标准**:
- [ ] WindowEngineApp类实现
- [ ] IWindowEngine接口所有方法实现
- [ ] 窗口上下文管理（ConcurrentHashMap）
- [ ] 状态持久化（通过IWindowRepository）
- [ ] Watermark更新
- [ ] 异常处理
- [ ] 单元测试覆盖

**推荐Agent Profile**: `unspecified-low` - 需要状态管理和仓储集成

---

### Task 3.7: 实现IProcessor接口

**模块**: `app/service/IProcessorService.java`

**实现内容**:
```java
package com.otel.gateway.app.service;

import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;

/**
 * 处理器接口
 * COLA: App层接口定义
 */
public interface IProcessor {
    /**
     * 处理数据流
     */
    Flux<DataPoint> process(Flux<DataPoint> input);
}
```

**验收标准**:
- [ ] IProcessor接口定义
- [ ] process方法签名正确
- [ ] JavaDoc完整

**推荐Agent Profile**: `quick`

---

### Task 3.8: 实现BatchProcessorApp

**模块**: `app/processor/BatchProcessorApp.java`

**实现内容**:
```java
package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import reactor.core.publisher.Flux;
import java.time.Duration;

/**
 * 批处理处理器
 * COLA: App层实现类
 */
public class BatchProcessorApp implements IProcessor {

    private final Duration maxWait;
    private final int maxBatchSize;

    public BatchProcessorApp(Duration maxWait, int maxBatchSize) {
        this.maxWait = maxWait;
        this.maxBatchSize = maxBatchSize;
    }

    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        return input
                .bufferTimeout(maxBatchSize, maxWait)
                .flatMap(Flux::fromIterable);
    }
}
```

**验收标准**:
- [ ] BatchProcessorApp类实现
- [ ] IProcessor接口实现
- [ ] 批处理逻辑（bufferTimeout + bufferSize）
- [ ] 单元测试通过

**推荐Agent Profile**: `quick`

---

### Task 3.9: 实现FilterProcessorApp

**模块**: `app/processor/FilterProcessorApp.java`

**实现内容**:
```java
package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import reactor.core.publisher.Flux;
import java.util.function.Predicate;

/**
 * 过滤处理器
 * COLA: App层实现类
 */
public class FilterProcessorApp implements IProcessor {

    private final Predicate<DataPoint> predicate;

    public FilterProcessorApp(Predicate<DataPoint> predicate) {
        this.predicate = predicate;
    }

    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        return input.filter(predicate);
    }
}
```

**验收标准**:
- [ ] FilterProcessorApp类实现
- [ ] IProcessor接口实现
- [ ] Predicate过滤逻辑
- [ ] 单元测试通过

**推荐Agent Profile**: `quick`

---

### Task 3.10: 实现ProcessorChainApp

**模块**: `app/processor/ProcessorChainApp.java`

**关键实现**:
- 实现处理器链路编排
- 支持短路机制
- 支持动态配置处理器列表

**验收标准**:
- [ ] ProcessorChainApp类实现
- [ ] IProcessor接口实现
- [ ] 处理器循环逻辑
- [ ] 短路机制
- [ ] 单元测试通过

**推荐Agent Profile**: `quick`

---

## 阶段4: 接入适配层 (Adapter)

### 目标

实现OTLP协议的接收适配器。

### Task 4.1: 实现GrpcReceiverAdapter

**模块**: `adapter/otlp/GrpcReceiverAdapter.java`

**实现内容**:
- 使用gRPC ServerBuilder
- 实现TraceService服务
- 处理OTLP TraceExportRequest
- 转换为DataPoint并发布

**验收标准**:
- [ ] 接收器启动成功
- [ ] gRPC流处理正确
- [ ] 数据转换逻辑正确
- [ ] 单元测试通过

**推荐Agent Profile**: `unspecified-low` - 需要gRPC和Protobuf依赖

---

### Task 4.2: 实现HttpReceiverAdapter

**模块**: `adapter/otlp/HttpReceiverAdapter.java`

**实现内容**:
- 使用HttpServer
- 实现POST /v1/traces端点
- 处理JSON格式OTLP请求

**验收标准**:
- [ ] HTTP服务器启动成功
- [ ] JSON解析正确
- [ ] 数据转换逻辑正确
- [ ] 单元测试通过

**推荐Agent Profile**: `unspecified-low` - 需要HTTP和JSON依赖

---

## 阶段5: 集成测试

### 目标

验证WAL、窗口、处理器的集成和性能。

### Task 5.1: WAL单元测试

**模块**: `test/unit/wal/MemoryWALTest.java`

**验收标准**:
- [ ] append/read/ack功能测试
- [ ] 内存限制测试
- [ ] 健康检查测试
- [ ] 异常处理测试

**推荐Agent Profile**: `quick`

---

### Task 5.2: WAL集成测试

**模块**: `test/integration/wal/RedisWALIntegrationTest.java`

**验收标准**:
- [ ] 使用Testcontainers启动Redis
- [ ] Redis WAL功能验证
- [ ] 集成测试通过

**推荐Agent Profile**: `unspecified-low` - 需要Testcontainers和Redis依赖

---

### Task 5.3: 窗口引擎单元测试

**模块**: `test/unit/window/SessionWindowerTest.java`

**验收标准**:
- [ ] Session Window功能测试
- [ ] 状态转换测试
- [ ] 超时处理测试
- [ ] 合并逻辑测试

**推荐Agent Profile**: `quick`

---

### Task 5.4: 处理器单元测试

**模块**: `test/unit/processor/ProcessorChainTest.java`

**验收标准**:
- [ ] 批处理功能测试
- [ ] 过滤功能测试
- [ ] 处理器链路测试
- [ ] 短路机制测试

**推荐Agent Profile**: `quick`

---

### Task 5.5: 性能基准测试

**模块**: `test/jmh/WALBenchmark.java`

**验收标准**:
- [ ] Protobuf vs JSON序列化对比
- [ ] MemoryWAL vs RedisWAL性能对比
- [ ] JMH配置正确
- [ ] 基准测试结果可分析

**推荐Agent Profile**: `unspecified-low` - 需要JMH和性能分析依赖

---

## 阶段6: 部署配置

### 目标

创建Docker镜像和Kubernetes配置。

### Task 6.1: 创建Dockerfile

**模块**: `Dockerfile`

**实现内容**:
```dockerfile
FROM eclipse-temurin:21-jre-alpine
COPY target/otel-gateway.jar /app/otel-gateway.jar
COPY config/application.yaml /app/config/

ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxGCPauseMillis=200"

EXPOSE 4317 4318 13133

HEALTHCHECK --interval=30s --timeout=3s --retries=3 \
    CMD curl -f http://localhost:13133/health || exit 1

ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar /app/otel-gateway.jar server /app/config/application.yaml"]
```

**验收标准**:
- [ ] Dockerfile创建
- [ ] 基础镜像选择正确
- [ ] JVM参数优化
- [ ] 健康检查配置

**推荐Agent Profile**: `quick`

---

### Task 6.2: 创建Kubernetes配置

**模块**: `k8s/statefulset.yaml`

**实现内容**:
```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: otel-gateway
  labels:
    app: otel-gateway
spec:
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
          value: redis
        - name: REDIS_HOST
          value: redis-service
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
  volumeClaimTemplates:
  - metadata:
      name: wal-storage
    spec:
      accessModes: ["ReadWriteMany"]
      resources:
        requests:
          storage: 50Gi
```

**验收标准**:
- [ ] StatefulSet配置
- [ ] 副本数和更新策略
- [ ] 资源限制配置
- [ ] 健康检查配置
- [ ] PVC配置

**推荐Agent Profile**: `quick`

---

### Task 6.3: 创建应用配置

**模块**: `config/application.yaml`

**实现内容**:
```yaml
gateway:
  receivers:
    otlp:
      grpc:
        port: 4317
      http:
        port: 4318

  processors:
    - type: batch
      name: batch_processor
      config:
        max_wait: 5s
        max_batch_size: 1000
    - type: filter
      name: env_filter
      config:
        expression: "attributes['env'] == 'production'"
    - type: chain
      name: processor_chain
      config:
        processors:
          - ref: batch_processor
          - ref: env_filter
        short_circuit: true

  window:
    engine:
      type: session
      session:
        gap: 60s
        max_duration: 3600s
      key_extractor: "trace_id"
    watermark:
      allowed_lateness: 60s
    triggers:
      - match:
          attributes:
            event_type: request
        action: start_session
      - match:
          attributes:
            event_type: response
        action: merge_and_emit
      timeout_action: emit_partial

    state:
      storage: redis
      ttl: 7200s
      checkpoint_interval: 30s

  wal:
    receive:
      type: memory
      buffer_size: 100000
    export:
      type: redis
      redis:
        host: ${REDIS_HOST}
        port: ${REDIS_PORT}
        key_prefix: otel:export:wal
      max_size: 1GB

  exporters:
    - type: otlp
      endpoint: backend:4317
      queue:
        size: 10000
        consumers: 10
      retry:
        max_attempts: 5
        initial_interval: 5s
        max_interval: 30s
        timeout: 30s
```

**验收标准**:
- [ ] application.yaml创建
- [ ] Gateway配置完整
- [ ] WAL配置
- [ ] 窗口配置
- [ ] 处理器配置
- [ ] 导出器配置

**推荐Agent Profile**: `quick`

---

## 执行策略

### TDD工作流

每个任务遵循严格TDD流程：
1. **Red**: 写失败的测试
2. **Green**: 写最小实现让测试通过
3. **Refactor**: 重构代码
4. **Commit**: 提交代码

### 依赖顺序

按照依赖关系顺序执行：
1. **阶段1**: Infrastructure层 (WAL) - 提供持久化能力
2. **阶段2**: Domain层（模型） - 定义领域概念
3. **阶段3**: App层（逻辑） - 实现窗口和处理器
4. **阶段4**: Adapter层（接入） - OTLP协议适配
5. **阶段5**: Integration Test - 验证集成
6. **阶段6**: Deployment - K8s部署

### 并行策略

**Wave 1**: Task 1.1-1.6 (WAL接口和值对象) → 可并行
**Wave 2**: Task 1.7-1.9 (WAL实现) → 串行（依赖接口）
**Wave 3**: Task 2.1-2.7 (领域模型) → 可并行
**Wave 4**: Task 3.1-3.6 (窗口引擎) → 串行（依赖领域模型）
**Wave 5**: Task 3.7-3.10 (处理器) → 可并行
**Wave 6**: Task 4.1-4.2 (适配器) → 可并行

### 测试策略

每个模块的测试要求：
- **单元测试**: 覆盖率 > 80%
- **集成测试**: 使用Testcontainers
- **性能测试**: JMH基准测试

### Git提交规范

```bash
# 功能开发
git commit -m "feat: add WAL interface definition"

# 测试
git commit -m "test: add MemoryWAL unit tests"

# 修复
git commit -m "fix: resolve concurrent issue in RedisWAL"

# 重构
git commit -m "refactor: extract WindowContext from Window"
```

### 关键里程碑

1. ✅ **M1**: Domain模型完成 - Task 2.1-2.7
2. ✅ **M2**: 窗口引擎基础 - Task 3.1-3.8
3. ✅ **M3**: 处理器链路 - Task 3.10
4. ✅ **M4**: 接入适配器 - Task 4.1 + 4.2
5. ✅ **M5**: 集成测试完成
6. ✅ **M6**: 部署就绪

---

## 附录

### A. 相关文档

- OpenTelemetry官方文档: https://opentelemetry.io/docs/
- COLA架构规范: https://github.com/alibaba/COLA
- Project Reactor文档: https://projectreactor.io/
- Lettuce文档: https://lettuce.io/core/release/reference/

### B. 验收检查清单

每个任务完成后验证：
- [ ] 代码编译通过
- [ ] 单元测试通过
- [ ] 集成测试通过
- [ ] 代码Review完成
- [ ] 文档更新

---

**计划重新梳理完成！**

完整实现计划已保存至: `.sisyphus/plans/otel-gateway-implementation.md`

总计: **6个阶段**, **39个任务**

改进内容：
- ✅ 添加标准计划头部（Goal/Architecture/Tech Stack）
- ✅ 示例任务TDD分解（Task 1.7: MemoryWAL）
- ✅ 更新执行策略（TDD工作流/测试策略/Git规范）
- ✅ 明确验收标准和提交步骤

## 执行选项

**Plan complete and saved to `.sisyphus/plans/otel-gateway-implementation.md`. Two execution options:**

**1. Subagent-Driven (当前会话)** - 我为每个任务分派新的子代理，在任务之间审查代码，快速迭代

**2. Parallel Session (独立会话)** - 在worktree中打开新会话，使用executing-plans批量执行

**Which approach?**

**If Subagent-Driven chosen:**
- **REQUIRED SUB-SKILL:** Use superpowers:subagent-driven-development
- 留在当前会话
- 每个任务使用新子代理 + 代码审查

**If Parallel Session chosen:**
- 指导在worktree中打开新会话
- **REQUIRED SUB-SKILL:** 新会话使用 superpowers:executing-plans