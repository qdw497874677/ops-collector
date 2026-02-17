# Connector 模式实现计划

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 实现 OTel Collector 风格的 Connector 模式，支持跨信号数据转换（如 Traces → Metrics）。

**Architecture:** 
- Domain 层定义 `IConnector<IN, OUT>` 泛型接口和 `SignalType` 枚举
- Domain 层新增 `MetricData` 值对象和 `MetricsBatch` 作为 Metrics 信号类型
- App 层实现 `SpanToMetricConnector` 将 WindowedData 转换为 MetricsBatch
- App 层实现 `ConnectorFactory` 工厂类创建 Connector 实例
- Config 层实现 `ConnectorAutoConfiguration` 自动配置

**Tech Stack:** Java 17, Spring Boot 3.3.2, Reactor, Micrometer

---

## Task 1: 创建 SignalType 枚举

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/model/SignalType.java`
- Create: `src/test/java/com/otel/gateway/domain/model/SignalTypeTest.java`

**Step 1: 写失败的测试**

```java
// src/test/java/com/otel/gateway/domain/model/SignalTypeTest.java
package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SignalTypeTest {

    @Test
    void shouldHaveTracesSignal() {
        assertNotNull(SignalType.TRACES);
        assertEquals("traces", SignalType.TRACES.getName());
    }

    @Test
    void shouldHaveMetricsSignal() {
        assertNotNull(SignalType.METRICS);
        assertEquals("metrics", SignalType.METRICS.getName());
    }

    @Test
    void shouldHaveLogsSignal() {
        assertNotNull(SignalType.LOGS);
        assertEquals("logs", SignalType.LOGS.getName());
    }

    @Test
    void shouldParseFromString() {
        assertEquals(SignalType.TRACES, SignalType.fromName("traces"));
        assertEquals(SignalType.METRICS, SignalType.fromName("metrics"));
        assertEquals(SignalType.LOGS, SignalType.fromName("logs"));
    }

    @Test
    void shouldThrowOnInvalidName() {
        assertThrows(IllegalArgumentException.class, () -> SignalType.fromName("invalid"));
    }
}
```

**Step 2: 运行测试确认失败**

```bash
mvn test -Dtest=SignalTypeTest -q
```
Expected: FAIL - 类不存在

**Step 3: 实现最小代码**

```java
// src/main/java/com/otel/gateway/domain/model/SignalType.java
package com.otel.gateway.domain.model;

/**
 * 遥测信号类型枚举
 * COLA: Domain 层值对象
 */
public enum SignalType {

    TRACES("traces"),
    METRICS("metrics"),
    LOGS("logs");

    private final String name;

    SignalType(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }

    public static SignalType fromName(String name) {
        if (name == null) {
            throw new IllegalArgumentException("Signal name cannot be null");
        }
        for (SignalType type : values()) {
            if (type.name.equalsIgnoreCase(name)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown signal type: " + name);
    }
}
```

**Step 4: 运行测试确认通过**

```bash
mvn test -Dtest=SignalTypeTest -q
```
Expected: PASS - 5 tests

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/domain/model/SignalType.java src/test/java/com/otel/gateway/domain/model/SignalTypeTest.java
git commit -m "feat(domain): add SignalType enum for connector signal types"
```

---

## Task 2: 创建 MetricData 值对象

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/model/MetricData.java`
- Create: `src/test/java/com/otel/gateway/domain/model/MetricDataTest.java`

**Step 1: 写失败的测试**

```java
// src/test/java/com/otel/gateway/domain/model/MetricDataTest.java
package com.otel.gateway.domain.model;

import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class MetricDataTest {

    @Test
    void shouldCreateMetricDataWithBuilder() {
        MetricData metric = MetricData.builder()
            .name("http.requests")
            .type(MetricData.Type.COUNTER)
            .value(100.0)
            .timestamp(System.currentTimeMillis())
            .attributes(Map.of("service", "api-gateway"))
            .build();

        assertEquals("http.requests", metric.getName());
        assertEquals(MetricData.Type.COUNTER, metric.getType());
        assertEquals(100.0, metric.getValue());
        assertEquals(1, metric.getAttributes().size());
    }

    @Test
    void shouldCreateGaugeMetric() {
        MetricData metric = MetricData.gauge("cpu.usage", 75.5);
        assertEquals("cpu.usage", metric.getName());
        assertEquals(MetricData.Type.GAUGE, metric.getType());
        assertEquals(75.5, metric.getValue());
    }

    @Test
    void shouldCreateCounterMetric() {
        MetricData metric = MetricData.counter("request.count", 42.0);
        assertEquals("request.count", metric.getName());
        assertEquals(MetricData.Type.COUNTER, metric.getType());
        assertEquals(42.0, metric.getValue());
    }

    @Test
    void shouldCreateHistogramMetric() {
        MetricData metric = MetricData.histogram("latency", 150.0);
        assertEquals("latency", metric.getName());
        assertEquals(MetricData.Type.HISTOGRAM, metric.getType());
        assertEquals(150.0, metric.getValue());
    }

    @Test
    void shouldReturnImmutableAttributes() {
        MetricData metric = MetricData.builder()
            .name("test").type(MetricData.Type.GAUGE).value(1.0)
            .attributes(Map.of("key", "value")).build();

        assertThrows(UnsupportedOperationException.class, () -> 
            metric.getAttributes().put("new", "value"));
    }
}
```

**Step 2: 运行测试确认失败**

```bash
mvn test -Dtest=MetricDataTest -q
```
Expected: FAIL

**Step 3: 实现代码**

```java
// src/main/java/com/otel/gateway/domain/model/MetricData.java
package com.otel.gateway.domain.model;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 指标数据值对象
 * COLA: Domain 层值对象，不可变
 */
public final class MetricData {

    public enum Type { GAUGE, COUNTER, HISTOGRAM }

    private final String name;
    private final Type type;
    private final double value;
    private final long timestamp;
    private final Map<String, String> attributes;

    private MetricData(Builder builder) {
        this.name = builder.name;
        this.type = builder.type;
        this.value = builder.value;
        this.timestamp = builder.timestamp;
        this.attributes = Collections.unmodifiableMap(new HashMap<>(builder.attributes));
    }

    public String getName() { return name; }
    public Type getType() { return type; }
    public double getValue() { return value; }
    public long getTimestamp() { return timestamp; }
    public Map<String, String> getAttributes() { return attributes; }

    public static MetricData gauge(String name, double value) {
        return builder().name(name).type(Type.GAUGE).value(value)
            .timestamp(System.currentTimeMillis()).build();
    }

    public static MetricData counter(String name, double value) {
        return builder().name(name).type(Type.COUNTER).value(value)
            .timestamp(System.currentTimeMillis()).build();
    }

    public static MetricData histogram(String name, double value) {
        return builder().name(name).type(Type.HISTOGRAM).value(value)
            .timestamp(System.currentTimeMillis()).build();
    }

    public static Builder builder() { return new Builder(); }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        MetricData that = (MetricData) o;
        return Double.compare(that.value, value) == 0 &&
               Objects.equals(name, that.name) && type == that.type &&
               Objects.equals(attributes, that.attributes);
    }

    @Override
    public int hashCode() { return Objects.hash(name, type, value, attributes); }

    @Override
    public String toString() {
        return "MetricData{name='" + name + "', type=" + type + ", value=" + value + '}';
    }

    public static class Builder {
        private String name;
        private Type type = Type.GAUGE;
        private double value;
        private long timestamp = System.currentTimeMillis();
        private Map<String, String> attributes = new HashMap<>();

        public Builder name(String name) { this.name = name; return this; }
        public Builder type(Type type) { this.type = type; return this; }
        public Builder value(double value) { this.value = value; return this; }
        public Builder timestamp(long timestamp) { this.timestamp = timestamp; return this; }
        public Builder attributes(Map<String, String> attrs) {
            this.attributes = attrs != null ? new HashMap<>(attrs) : new HashMap<>();
            return this;
        }
        public Builder addAttribute(String key, String value) {
            this.attributes.put(key, value); return this;
        }
        public MetricData build() {
            Objects.requireNonNull(name, "name cannot be null");
            return new MetricData(this);
        }
    }
}
```

**Step 4: 运行测试确认通过**

```bash
mvn test -Dtest=MetricDataTest -q
```
Expected: PASS - 5 tests

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/domain/model/MetricData.java src/test/java/com/otel/gateway/domain/model/MetricDataTest.java
git commit -m "feat(domain): add MetricData value object for metrics signal"
```

---

## Task 3: 创建 MetricsBatch 批量类

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/model/MetricsBatch.java`
- Create: `src/test/java/com/otel/gateway/domain/model/MetricsBatchTest.java`

**测试要点:**
- empty() 创建空批次
- of(MetricData...) 创建带指标的批次
- add() 返回新实例
- merge() 合并两个批次
- 不可变验证

**提交:**
```bash
git commit -m "feat(domain): add MetricsBatch for batch metrics output"
```

---

## Task 4: 创建 IConnector 接口

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/connector/IConnector.java`
- Create: `src/test/java/com/otel/gateway/domain/connector/IConnectorTest.java`

**接口定义:**
```java
public interface IConnector<IN, OUT> {
    SignalType inputType();
    SignalType outputType();
    Mono<OUT> connect(IN input);
    default String getName() { return this.getClass().getSimpleName(); }
    default String getDescription() { return inputType().getName() + " → " + outputType().getName(); }
}
```

**提交:**
```bash
git commit -m "feat(domain): add IConnector interface for cross-signal transformation"
```

---

## Task 5: 实现 SpanToMetricConnector

**Files:**
- Create: `src/main/java/com/otel/gateway/app/connector/SpanToMetricConnector.java`
- Create: `src/test/java/com/otel/gateway/app/connector/SpanToMetricConnectorTest.java`

**生成的指标:**
- span.count - Span 数量
- span.latency.min - 最小延迟
- span.latency.max - 最大延迟
- span.latency.avg - 平均延迟
- span.latency.range - 延迟范围

**提交:**
```bash
git commit -m "feat(app): add SpanToMetricConnector for traces to metrics transformation"
```

---

## Task 6: 实现 ConnectorFactory 工厂类

**Files:**
- Create: `src/main/java/com/otel/gateway/app/connector/ConnectorFactory.java`
- Create: `src/test/java/com/otel/gateway/app/connector/ConnectorFactoryTest.java`

**核心方法:**
- find(inputType, outputType) - 查找匹配的 Connector
- findByInputType(type) - 按输入类型查找
- findByOutputType(type) - 按输出类型查找
- getAll() - 获取所有 Connector

**提交:**
```bash
git commit -m "feat(app): add ConnectorFactory for connector management and lookup"
```

---

## Task 7: 实现 ConnectorAutoConfiguration

**Files:**
- Create: `src/main/java/com/otel/gateway/config/ConnectorAutoConfiguration.java`
- Create: `src/main/java/com/otel/gateway/config/ConnectorProperties.java`
- Create: `src/test/java/com/otel/gateway/config/ConnectorAutoConfigurationTest.java`

**配置属性:**
```yaml
gateway:
  connector:
    enabled: true
```

**提交:**
```bash
git commit -m "feat(config): add ConnectorAutoConfiguration for Spring Boot integration"
```

---

## Task 8: 验证和格式化

**Step 1: 运行所有 Connector 相关测试**
```bash
mvn test -Dtest=*Connector*,*SignalType*,*MetricData*,*MetricsBatch* -q
```

**Step 2: 运行完整测试套件**
```bash
mvn test -q
```

**Step 3: 检查代码风格**
```bash
mvn checkstyle:check -q
```

---

## 总结

| 任务 | 描述 | 新增文件 |
|------|------|----------|
| Task 1 | SignalType 枚举 | 2 |
| Task 2 | MetricData 值对象 | 2 |
| Task 3 | MetricsBatch 批量类 | 2 |
| Task 4 | IConnector 接口 | 2 |
| Task 5 | SpanToMetricConnector | 2 |
| Task 6 | ConnectorFactory | 2 |
| Task 7 | ConnectorAutoConfiguration | 3 |
| Task 8 | 验证和格式化 | - |

**新增文件总计：** 15 个（8 源文件 + 7 测试文件）

**架构图:**
```
┌─────────────────────────────────────────────────────────┐
│                    Config Layer                         │
│  ConnectorAutoConfiguration → ConnectorProperties       │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│                     App Layer                           │
│  ConnectorFactory ─→ SpanToMetricConnector              │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│                   Domain Layer                          │
│  IConnector<IN,OUT> ─→ SignalType ─→ MetricData         │
│                              └─→ MetricsBatch           │
└─────────────────────────────────────────────────────────┘
```

**使用示例:**
```java
@Autowired
ConnectorFactory factory;

// 获取 Traces → Metrics 的 Connector
IConnector<WindowedData, MetricsBatch> connector = 
    factory.find(SignalType.TRACES, SignalType.METRICS);

// 执行转换
MetricsBatch metrics = connector.connect(windowedData).block();
```
