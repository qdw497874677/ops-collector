# Span聚合引擎设计文档

**日期**: 2026-02-15
**状态**: 设计已完成，待实施
**作者**: OpenTelemetry Gateway Team

---

## 概述

### 背景

当前Gateway的SessionWindower采用**窗口拼接模式**：
- Window包含多个DataPoint（span）的列表
- merge()方法简单拼接span列表
- 导出WindowedData（包含所有span）

**问题**：无法实现真正的span聚合（多个span → 1个合并span）。

### 目标

实现**真正的Span聚合引擎**：
- **按属性组合分组**（如：service.name + endpoint）
- **时间/属性双触发**（最大窗口 OR 明确结束属性）
- **属性级别合并**（覆盖/计算/拼接）
- **完全可配置**（分组属性、合并策略）

### 核心改进

| 特性 | SessionWindower | SpanAggregationEngine |
|------|----------------|-------------------|
| **分组方式** | 按trace_id | 按属性组合（可配置） |
| **输出格式** | List<DataPoint> | 单个AggregatedSpan |
| **属性处理** | 不变 | 按策略合并（覆盖/计算/拼接） |
| **触发条件** | sessionGap/maxDuration | 时间 + 属性标志 |

---

## 架构设计

### COLA层次

```
app/aggregation/
├── SpanAggregationEngine.java       # 聚合引擎（IWindower实现）
├── AggregationKey.java                # 分组键
├── AggregationState.java              # 聚合状态
├── AggregatedSpan.java               # 聚合后的span
├── AttributeMerger.java              # 属性合并器
└── AggregationConfig.java             # 配置模型

config/
└── AggregationAutoConfiguration.java  # Spring自动配置
```

### 数据流

```
DataPoint → ProcessorChain → SpanAggregationEngine
    ↓
  按(trace_id + 属性组合)分组
    ↓
  累加到AggregationState
    ↓
  检查触发条件（时间/属性）
    ↓
  生成AggregatedSpan（属性级别合并）
    ↓
  IExporter导出
```

---

## 核心组件

### 1. AggregationConfig（配置模型）

```java
public class AggregationConfig {
    // 分组配置
    private List<String> groupByAttributes;  // ["service.name", "endpoint"]

    // 触发配置
    private Duration maxWindowDuration;      // 最大窗口时间
    private String endWindowAttribute;       // "window.end" 或 null

    // 属性合并策略配置
    private Map<String, MergeStrategy> attributeStrategies;

    public enum MergeStrategy {
        KEEP_FIRST,      // 保留第一个
        KEEP_LAST,       // 保留最后一个（默认）
        SUM,             // 累加（数值型）
        CONCAT           // 拼接追加（字符串）
    }
}
```

**配置示例**：
```yaml
aggregation:
  group-by: ["service.name", "endpoint"]
  max-window: 30s
  end-window-attribute: "window.end"
  attribute-strategies:
    service.name: KEEP_LAST
    span.duration: SUM
    span.count: SUM
    http.status_code: KEEP_LAST
    error.message: CONCAT
    # 其他属性默认 KEEP_LAST
```

### 2. AggregationKey（分组键）

```java
public class AggregationKey {
    private final String traceId;
    private final Map<String, String> groupByValues;

    // 从DataPoint提取键值
    public static AggregationKey from(DataPoint dp, List<String> groupByAttrs) {
        Map<String, String> values = groupByAttrs.stream()
            .collect(toMap(
                attr -> attr,
                attr -> dp.getAttributes().get(attr)
            ));
        return new AggregationKey(dp.getTraceId(), values);
    }

    // 相同trace + 相同分组值 = 同一组
    @Override
    public boolean equals(Object o) {
        // traceId + groupByValues都相等
    }
}
```

### 3. AggregationState（聚合状态）

```java
public class AggregationState {
    private final AggregationKey key;
    private final long startTime;
    private final List<DataPoint> dataPoints;
    private final Map<String, Attribute> mergedAttributes;

    // 添加新span（按策略合并属性）
    public AggregationState addDataPoint(DataPoint dp) {
        Map<String, Attribute> updatedAttrs = attributeMerger.merge(
            Collections.singletonList(dp),  // 新span
            this.mergedAttributes
        );

        List<DataPoint> updatedPoints = new ArrayList<>(this.dataPoints);
        updatedPoints.add(dp);

        return new AggregationState(key, startTime, updatedPoints, updatedAttrs);
    }

    // 生成最终AggregatedSpan
    public AggregatedSpan toAggregatedSpan(TriggerType triggerType) {
        return new AggregatedSpan(
            key,
            mergedAttributes,  // 已按策略合并
            calculateDuration(),
            triggerType
        );
    }
}
```

### 4. SpanAggregationEngine（聚合引擎）

```java
public class SpanAggregationEngine implements IWindower {
    private final AggregationConfig config;
    private final ConcurrentHashMap<AggregationKey, AggregationState> states;
    private final AttributeMerger attributeMerger;

    @Override
    public Set<AggregatedSpan> assign(DataPoint data) {
        // 1. 提取分组键
        AggregationKey key = AggregationKey.from(data, config.getGroupByAttributes());

        // 2. 原子更新聚合状态
        final AggregatedSpan[] result = new AggregatedSpan[1];
        states.compute(key, (k, state) -> {
            if (state == null) {
                return new AggregationState(data, config);
            }
            return state.addDataPoint(data);  // 按策略累加
        });

        // 3. 检查触发条件
        return checkTrigger(key);
    }

    @Override
    public AggregatedSpan merge(AggregatedSpan s1, AggregatedSpan s2) {
        // 合并两个聚合span（用于延迟数据）
    }
}
```

### 5. AttributeMerger（属性合并器）

```java
public class AttributeMerger {
    private final Map<String, MergeStrategy> strategies;

    public Map<String, Attribute> merge(
        List<DataPoint> dataPoints,
        Map<String, Attribute> currentAttrs
    ) {
        Map<String, Attribute> result = new HashMap<>(currentAttrs);

        // 遍历所有dataPoint的属性
        for (DataPoint dp : dataPoints) {
            for (Map.Entry<String, Attribute> entry : dp.getAttributes().entrySet()) {
                String attrName = entry.getKey();
                MergeStrategy strategy = strategies.getOrDefault(attrName,
                    MergeStrategy.KEEP_LAST);  // 默认

                result.put(attrName, mergeByStrategy(
                    attrName,
                    entry.getValue(),
                    result.get(attrName),
                    strategy
                ));
            }
        }
        return result;
    }

    private Attribute mergeByStrategy(String name, Attribute newValue,
        Attribute currentValue, MergeStrategy strategy) {
        return switch (strategy) {
            case KEEP_FIRST -> currentValue != null ? currentValue : newValue;
            case KEEP_LAST -> newValue;
            case SUM -> new Attribute(
                name,
                parseDouble(currentValue) + parseDouble(newValue)
            );
            case CONCAT -> new Attribute(
                name,
                currentValue.getValue() + ";" + newValue.getValue()
            );
        };
    }
}
```

---

## 触发条件检查

### 触发逻辑

```java
private Set<AggregatedSpan> checkTrigger(AggregationKey key) {
    AggregationState state = states.get(key);
    if (state == null) return Collections.emptySet();

    // 1. 属性触发：检查是否有"窗口结束"属性
    boolean hasEndAttribute = state.hasAttribute(config.getEndWindowAttribute());
    if (hasEndAttribute) {
        return emitAndRemove(key, state, TriggerType.ATTRIBUTE);
    }

    // 2. 时间触发：检查是否超过最大窗口
    long windowDuration = currentTimeMillis() - state.getStartTime();
    if (windowDuration >= config.getMaxWindowDuration().toMillis()) {
        return emitAndRemove(key, state, TriggerType.TIMEOUT);
    }

    return Collections.emptySet();
}

private Set<AggregatedSpan> emitAndRemove(AggregationKey key,
    AggregationState state, TriggerType triggerType) {
    AggregatedSpan result = state.toAggregatedSpan(triggerType);
    states.remove(key);  // 清除状态
    return Collections.singleton(result);
}
```

### 触发优先级

| 优先级 | 条件 | 说明 |
|-------|------|------|
| **1. 属性触发** | 遇到`window.end`属性 | 立即触发，不等时间窗口 |
| **2. 时间触发** | 超过`maxWindowDuration` | 超时强制触发 |

---

## 错误处理和边界情况

### 1. 策略不匹配

```java
private void handleInvalidStrategy(Attribute attr, MergeStrategy strategy) {
    logger.warn("Incompatible strategy {} for attribute {}",
        strategy, attr.getKey());

    // 回退到默认策略
    if (strategy == MergeStrategy.SUM && !attr.isNumeric()) {
        strategies.put(attr.getKey(), MergeStrategy.KEEP_LAST);
    }
}
```

### 2. 内存保护

```java
private void handleOverflow(Map<String, Attribute> attrs) {
    // 防止CONCAT策略导致内存溢出
    if (attrs.get("error.message").getLength() > MAX_CONCAT_LENGTH) {
        attrs.put("error.message",
            new Attribute("error.message", "[TRUNCATED]"));
    }
}
```

### 3. 容错机制

```java
public Set<AggregatedSpan> assign(DataPoint data) {
    try {
        AggregationKey key = extractKey(data);
        if (key == null) {
            logger.debug("Cannot extract key from DataPoint, skipping");
            return Collections.emptySet();
        }
        // ... 正常处理
    } catch (Exception e) {
        logger.error("Failed to aggregate span: {}", e.getMessage());
        return Collections.emptySet();  // 不阻塞主流程
    }
}
```

### 设计原则

- **优雅降级**：策略不匹配时回退到KEEP_LAST
- **内存保护**：CONCAT策略限制最大长度
- **不阻塞**：聚合失败不影响主流程

---

## 集成点

### 1. 替换SessionWindower

```java
// WindowEngineApp
public class WindowEngineApp implements IWindowEngine {
    private final IWindower windower;  // 改为SpanAggregationEngine

    // 构造函数保持兼容
    public WindowEngineApp(IWindower windower, IExporter exporter) {
        this.windower = windower;
        this.exporter = exporter;
    }
}
```

### 2. Spring自动配置

```java
@Configuration
@EnableConfigurationProperties(AggregationProperties.class)
public class AggregationAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public IWindower spanAggregationEngine(AggregationConfig config) {
        return new SpanAggregationEngine(config);
    }
}
```

---

## 测试策略

### 1. 单元测试

| 测试类 | 覆盖 |
|--------|------|
| `AggregationKeyTest` | 分组键生成、equals/hashCode |
| `AttributeMergerTest` | 各种合并策略（KEEP_FIRST/LAST/SUM/CONCAT） |
| `AggregationStateTest` | 添加span、属性合并、生成AggregatedSpan |
| `SpanAggregationEngineTest` | 分组、触发、并发 |

### 2. 集成测试

```java
@SpringBootTest
class SpanAggregationIntegrationTest {

    @Test
    void shouldAggregateSpansByAttribute() {
        // 按service.name分组
        // 验证两个service生成两个AggregatedSpan
    }

    @Test
    void shouldTriggerOnAttribute() {
        // 验证window.end属性立即触发
    }

    @Test
    void shouldCalculateSummedAttributes() {
        // 验证SUM策略（duration求和）
    }
}
```

---

## 实施计划

### 阶段1：核心实现
1. AggregationConfig + MergeStrategy
2. AggregationKey + AggregationState
3. AttributeMerger
4. SpanAggregationEngine基础功能

### 阶段2：触发和集成
1. 触发条件检查逻辑
2. AggregationAutoConfiguration
3. 集成测试

### 阶段3：错误处理和优化
1. 容错机制
2. 内存保护
3. 性能优化（并发）

---

## 预期效果

### 对比SessionWindower

| 场景 | SessionWindower | SpanAggregationEngine |
|------|----------------|-------------------|
| **输出** | Window{dataPoints: [span1, span2, span3]} | AggregatedSpan{service: "api", duration: 150, count: 3} |
| **属性** | 保持不变 | 按策略合并（覆盖/计算） |
| **分组** | 仅按trace_id | 按属性组合（可配置） |
| **触发** | sessionGap | 时间 + 属性标志 |

### 关键指标

- **聚合度**：多个span → 1个AggregatedSpan（减少导出数据量）
- **灵活性**：分组、触发、合并策略全可配置
- **准确性**：属性级合并（duration求和、count计数）

---

## 风险和缓解

| 风险 | 缓解措施 |
|------|---------|
| **配置复杂** | 提供默认配置、文档示例 |
| **并发问题** | ConcurrentHashMap.compute()原子更新 |
| **内存占用** | CONCAT长度限制、状态超时清理 |
| **性能下降** | JMH基准测试、优化热路径 |

---

## 后续改进

1. **动态配置**：支持运行时修改聚合策略
2. **聚合验证**：配置前的策略验证（SUM vs 非数值）
3. **部分聚合**：支持部分span聚合、部分保留
4. **多级聚合**：先按service聚合，再按endpoint聚合
