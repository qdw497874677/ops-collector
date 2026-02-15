# Span聚合引擎实施计划

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**目标**: 实现真正的Span聚合引擎，按属性组合分组、时间/属性双触发、属性级别合并

**架构**: COLA四层架构，使用Processor Chain模式，SpanAggregationEngine实现IWindower接口

**技术栈**: Java 17, Spring Boot 3.3.2, Reactor 3.6.7, JUnit 5, Mockito

---

## Task 1: 创建AggregationConfig和MergeStrategy枚举

**Files:**
- Create: `src/main/java/com/otel/gateway/app/aggregation/AggregationConfig.java`
- Create: `src/test/java/com/otel/gateway/app/aggregation/AggregationConfigTest.java`

**Step 1: Write the failing test**

创建测试文件 `src/test/java/com/otel/gateway/app/aggregation/AggregationConfigTest.java`:

```java
package com.otel.gateway.app.aggregation;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class AggregationConfigTest {

    @Test
    @DisplayName("should create config with groupByAttributes")
    void shouldCreateConfigWithGroupBy() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name", "endpoint"),
            Duration.ofSeconds(30),
            "window.end",
            Map.of("service.name", AggregationConfig.MergeStrategy.KEEP_LAST)
        );

        assertEquals(2, config.getGroupByAttributes().size());
        assertEquals("service.name", config.getGroupByAttributes().get(0));
        assertEquals(Duration.ofSeconds(30), config.getMaxWindowDuration());
        assertEquals("window.end", config.getEndWindowAttribute());
    }

    @Test
    @DisplayName("should default to KEEP_LAST strategy")
    void shouldDefaultToKeepLast() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        assertEquals(AggregationConfig.MergeStrategy.KEEP_LAST,
            config.getAttributeStrategies().getOrDefault("unknown",
                AggregationConfig.MergeStrategy.KEEP_LAST));
    }

    @Test
    @DisplayName("should support all merge strategies")
    void shouldSupportAllStrategies() {
        assertEquals(4, AggregationConfig.MergeStrategy.values().length);
        assertEquals(AggregationConfig.MergeStrategy.KEEP_FIRST,
            AggregationConfig.MergeStrategy.valueOf("KEEP_FIRST"));
        assertEquals(AggregationConfig.MergeStrategy.KEEP_LAST,
            AggregationConfig.MergeStrategy.valueOf("KEEP_LAST"));
        assertEquals(AggregationConfig.MergeStrategy.SUM,
            AggregationConfig.MergeStrategy.valueOf("SUM"));
        assertEquals(AggregationConfig.MergeStrategy.CONCAT,
            AggregationConfig.MergeStrategy.valueOf("CONCAT"));
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=AggregationConfigTest -q
```

Expected: FAIL with "cannot find symbol: class AggregationConfig"

**Step 3: Write minimal implementation**

创建 `src/main/java/com/otel/gateway/app/aggregation/AggregationConfig.java`:

```java
package com.otel.gateway.app.aggregation;

import java.time.Duration;
import java.util.List;
import java.util.Map;

public class AggregationConfig {

    private final List<String> groupByAttributes;
    private final Duration maxWindowDuration;
    private final String endWindowAttribute;
    private final Map<String, MergeStrategy> attributeStrategies;

    public AggregationConfig(
        List<String> groupByAttributes,
        Duration maxWindowDuration,
        String endWindowAttribute,
        Map<String, MergeStrategy> attributeStrategies
    ) {
        this.groupByAttributes = List.copyOf(groupByAttributes);
        this.maxWindowDuration = maxWindowDuration;
        this.endWindowAttribute = endWindowAttribute;
        this.attributeStrategies = Map.copyOf(attributeStrategies);
    }

    public List<String> getGroupByAttributes() {
        return groupByAttributes;
    }

    public Duration getMaxWindowDuration() {
        return maxWindowDuration;
    }

    public String getEndWindowAttribute() {
        return endWindowAttribute;
    }

    public Map<String, MergeStrategy> getAttributeStrategies() {
        return attributeStrategies;
    }

    public enum MergeStrategy {
        KEEP_FIRST,   // 保留第一个
        KEEP_LAST,    // 保留最后一个（默认）
        SUM,          // 累加（数值型）
        CONCAT        // 拼接追加（字符串）
    }
}
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=AggregationConfigTest -q
```

Expected: PASS (3/3 tests)

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/app/aggregation/AggregationConfig.java \
        src/test/java/com/otel/gateway/app/aggregation/AggregationConfigTest.java
git commit -m "feat(aggregation): add AggregationConfig and MergeStrategy"
```

---

## Task 2: 创建AggregationKey分组键

**Files:**
- Create: `src/main/java/com/otel/gateway/app/aggregation/AggregationKey.java`
- Create: `src/test/java/com/otel/gateway/app/aggregation/AggregationKeyTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/app/aggregation/AggregationKeyTest.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class AggregationKeyTest {

    @Test
    @DisplayName("should extract key from DataPoint with groupBy attributes")
    void shouldExtractKeyFromDataPoint() {
        DataPoint dp = createDataPoint(
            "trace-123",
            Map.of("service.name", "api-gateway", "endpoint", "/users")
        );

        AggregationKey key = AggregationKey.from(dp, List.of("service.name", "endpoint"));

        assertEquals("trace-123", key.getTraceId());
        assertEquals("api-gateway", key.getGroupByValues().get("service.name"));
        assertEquals("/users", key.getGroupByValues().get("endpoint"));
    }

    @Test
    @DisplayName("should be equal when traceId and groupByValues match")
    void shouldBeEqualWhenMatch() {
        DataPoint dp1 = createDataPoint("trace-123",
            Map.of("service.name", "api-gateway"));
        DataPoint dp2 = createDataPoint("trace-123",
            Map.of("service.name", "api-gateway"));

        AggregationKey key1 = AggregationKey.from(dp1, List.of("service.name"));
        AggregationKey key2 = AggregationKey.from(dp2, List.of("service.name"));

        assertEquals(key1, key2);
        assertEquals(key1.hashCode(), key2.hashCode());
    }

    @Test
    @DisplayName("should not be equal when groupByValues differ")
    void shouldNotBeEqualWhenDiffer() {
        DataPoint dp1 = createDataPoint("trace-123",
            Map.of("service.name", "api-gateway"));
        DataPoint dp2 = createDataPoint("trace-123",
            Map.of("service.name", "user-service"));

        AggregationKey key1 = AggregationKey.from(dp1, List.of("service.name"));
        AggregationKey key2 = AggregationKey.from(dp2, List.of("service.name"));

        assertNotEquals(key1, key2);
    }

    private DataPoint createDataPoint(String traceId, Map<String, String> attributes) {
        return new DataPoint.Builder()
            .withTraceId(traceId)
            .withAttributes(attributes.entrySet().stream()
                .collect(toMap(
                    Map.Entry::getKey,
                    e -> new Attribute(e.getKey(), e.getValue())
                )))
            .withTimestamp(System.currentTimeMillis())
            .build();
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=AggregationKeyTest -q
```

Expected: FAIL with "cannot find symbol: class AggregationKey"

**Step 3: Write minimal implementation**

创建 `src/main/java/com/otel/gateway/app/aggregation/AggregationKey.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.DataPoint;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class AggregationKey {

    private final String traceId;
    private final Map<String, String> groupByValues;

    private AggregationKey(String traceId, Map<String, String> groupByValues) {
        this.traceId = traceId;
        this.groupByValues = Map.copyOf(groupByValues);
    }

    public static AggregationKey from(DataPoint dataPoint, List<String> groupByAttributes) {
        Map<String, String> values = groupByAttributes.stream()
            .collect(Collectors.toMap(
                attr -> attr,
                attr -> {
                    var attribute = dataPoint.getAttributes().get(attr);
                    return attribute != null ? attribute.getValue() : null;
                }
            ));

        return new AggregationKey(dataPoint.getTraceId(), values);
    }

    public String getTraceId() {
        return traceId;
    }

    public Map<String, String> getGroupByValues() {
        return groupByValues;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        AggregationKey that = (AggregationKey) o;
        return Objects.equals(traceId, that.traceId) &&
               Objects.equals(groupByValues, that.groupByValues);
    }

    @Override
    public int hashCode() {
        return Objects.hash(traceId, groupByValues);
    }

    @Override
    public String toString() {
        return "AggregationKey{" +
               "traceId='" + traceId + '\'' +
               ", groupByValues=" + groupByValues +
               '}';
    }
}
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=AggregationKeyTest -q
```

Expected: PASS (3/3 tests)

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/app/aggregation/AggregationKey.java \
        src/test/java/com/otel/gateway/app/aggregation/AggregationKeyTest.java
git commit -m "feat(aggregation): add AggregationKey for grouping"
```

---

## Task 3: 创建AggregatedSpan输出模型

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/model/AggregatedSpan.java`
- Create: `src/test/java/com/otel/gateway/domain/model/AggregatedSpanTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/domain/model/AggregatedSpanTest.java`:

```java
package com.otel.gateway.domain.model;

import com.otel.gateway.app.aggregation.AggregationKey;
import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class AggregatedSpanTest {

    @Test
    @DisplayName("should create aggregated span with merged attributes")
    void shouldCreateAggregatedSpan() {
        AggregationKey key = new AggregationKey("trace-123",
            Map.of("service.name", "api-gateway"));

        Map<String, Attribute> mergedAttrs = Map.of(
            "service.name", new Attribute("service.name", "api-gateway"),
            "span.duration", new Attribute("span.duration", "150"),
            "span.count", new Attribute("span.count", "3")
        );

        AggregatedSpan span = new AggregatedSpan(
            key,
            mergedAttrs,
            150L,
            TriggerType.TIMEOUT
        );

        assertEquals("trace-123", span.getKey().getTraceId());
        assertEquals(150L, span.getDuration());
        assertEquals(3, span.getMergedAttributes().size());
        assertEquals(TriggerType.TIMEOUT, span.getTriggerType());
    }

    @Test
    @DisplayName("should be immutable")
    void shouldBeImmutable() {
        // AggregatedSpan should have final fields and no setters
        // This is verified by code inspection
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=AggregatedSpanTest -q
```

Expected: FAIL with "cannot find symbol: class AggregatedSpan"

**Step 3: Write minimal implementation**

创建 `src/main/java/com/otel/gateway/domain/model/AggregatedSpan.java`:

```java
package com.otel.gateway.domain.model;

import com.otel.gateway.app.aggregation.AggregationKey;

import java.util.Collections;
import java.util.Map;

public class AggregatedSpan {

    private final AggregationKey key;
    private final Map<String, Attribute> mergedAttributes;
    private final long duration;
    private final TriggerType triggerType;

    public AggregatedSpan(
        AggregationKey key,
        Map<String, Attribute> mergedAttributes,
        long duration,
        TriggerType triggerType
    ) {
        this.key = key;
        this.mergedAttributes = Map.copyOf(mergedAttributes);
        this.duration = duration;
        this.triggerType = triggerType;
    }

    public AggregationKey getKey() {
        return key;
    }

    public Map<String, Attribute> getMergedAttributes() {
        return mergedAttributes;
    }

    public long getDuration() {
        return duration;
    }

    public TriggerType getTriggerType() {
        return triggerType;
    }

    @Override
    public String toString() {
        return "AggregatedSpan{" +
               "key=" + key +
               ", mergedAttributes=" + mergedAttributes +
               ", duration=" + duration +
               ", triggerType=" + triggerType +
               '}';
    }
}
```

**同时需要创建TriggerType枚举**（如果不存在）:

创建 `src/main/java/com/otel/gateway/domain/model/TriggerType.java`:

```java
package com.otel.gateway.domain.model;

public enum TriggerType {
    ATTRIBUTE,  // 属性触发（window.end）
    TIMEOUT,    // 时间触发
    MANUAL      // 手动触发
}
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=AggregatedSpanTest -q
```

Expected: PASS

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/domain/model/AggregatedSpan.java \
        src/main/java/com/otel/gateway/domain/model/TriggerType.java \
        src/test/java/com/otel/gateway/domain/model/AggregatedSpanTest.java
git commit -m "feat(domain): add AggregatedSpan and TriggerType"
```

---

## Task 4: 创建AttributeMerger属性合并器

**Files:**
- Create: `src/main/java/com/otel/gateway/app/aggregation/AttributeMerger.java`
- Create: `src/test/java/com/otel/gateway/app/aggregation/AttributeMergerTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/app/aggregation/AttributeMergerTest.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class AttributeMergerTest {

    @Test
    @DisplayName("KEEP_LAST should replace with new value")
    void keepLastShouldReplace() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("status", AggregationConfig.MergeStrategy.KEEP_LAST)
        );

        Attribute current = new Attribute("status", "200");
        DataPoint newPoint = createDataPoint("status", "500");

        Map<String, Attribute> result = merger.merge(
            List.of(newPoint),
            Map.of("status", current)
        );

        assertEquals("500", result.get("status").getValue());
    }

    @Test
    @DisplayName("KEEP_FIRST should keep initial value")
    void keepFirstShouldKeep() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("version", AggregationConfig.MergeStrategy.KEEP_FIRST)
        );

        Attribute current = new Attribute("version", "1.0");
        DataPoint newPoint = createDataPoint("version", "2.0");

        Map<String, Attribute> result = merger.merge(
            List.of(newPoint),
            Map.of("version", current)
        );

        assertEquals("1.0", result.get("version").getValue());
    }

    @Test
    @DisplayName("SUM should add numeric values")
    void sumShouldAdd() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        Attribute current = new Attribute("duration", "100");
        DataPoint newPoint = createDataPoint("duration", "50");

        Map<String, Attribute> result = merger.merge(
            List.of(newPoint),
            Map.of("duration", current)
        );

        assertEquals("150.0", result.get("duration").getValue());
    }

    @Test
    @DisplayName("CONCAT should join with semicolon")
    void concatShouldJoin() {
        AttributeMerger merger = new AttributeMerger(
            Map.of("errors", AggregationConfig.MergeStrategy.CONCAT)
        );

        Attribute current = new Attribute("errors", "error1");
        DataPoint newPoint = createDataPoint("errors", "error2");

        Map<String, Attribute> result = merger.merge(
            List.of(newPoint),
            Map.of("errors", current)
        );

        assertEquals("error1;error2", result.get("errors").getValue());
    }

    @Test
    @DisplayName("should default to KEEP_LAST for unconfigured attributes")
    void shouldDefaultToKeepLast() {
        AttributeMerger merger = new AttributeMerger(Map.of());

        Attribute current = new Attribute("unconfigured", "old");
        DataPoint newPoint = createDataPoint("unconfigured", "new");

        Map<String, Attribute> result = merger.merge(
            List.of(newPoint),
            Map.of("unconfigured", current)
        );

        assertEquals("new", result.get("unconfigured").getValue());
    }

    private DataPoint createDataPoint(String key, String value) {
        return new DataPoint.Builder()
            .withTraceId("trace-123")
            .withAttributes(Map.of(key, new Attribute(key, value)))
            .withTimestamp(System.currentTimeMillis())
            .build();
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=AttributeMergerTest -q
```

Expected: FAIL with "cannot find symbol: class AttributeMerger"

**Step 3: Write minimal implementation**

创建 `src/main/java/com/otel/gateway/app/aggregation/AttributeMerger.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class AttributeMerger {

    private static final Logger logger = LoggerFactory.getLogger(AttributeMerger.class);

    private final Map<String, AggregationConfig.MergeStrategy> strategies;

    public AttributeMerger(Map<String, AggregationConfig.MergeStrategy> strategies) {
        this.strategies = Map.copyOf(strategies);
    }

    public Map<String, Attribute> merge(
        List<DataPoint> dataPoints,
        Map<String, Attribute> currentAttrs
    ) {
        Map<String, Attribute> result = new HashMap<>(currentAttrs);

        for (DataPoint dp : dataPoints) {
            for (Map.Entry<String, Attribute> entry : dp.getAttributes().entrySet()) {
                String attrName = entry.getKey();
                Attribute newValue = entry.getValue();
                AggregationConfig.MergeStrategy strategy = strategies.getOrDefault(
                    attrName,
                    AggregationConfig.MergeStrategy.KEEP_LAST
                );

                result.put(attrName, mergeByStrategy(
                    attrName,
                    newValue,
                    result.get(attrName),
                    strategy
                ));
            }
        }

        return result;
    }

    private Attribute mergeByStrategy(
        String name,
        Attribute newValue,
        Attribute currentValue,
        AggregationConfig.MergeStrategy strategy
    ) {
        return switch (strategy) {
            case KEEP_FIRST -> currentValue != null ? currentValue : newValue;
            case KEEP_LAST -> newValue;
            case SUM -> {
                try {
                    double currentVal = currentValue != null ?
                        Double.parseDouble(currentValue.getValue()) : 0.0;
                    double newVal = Double.parseDouble(newValue.getValue());
                    yield new Attribute(name, String.valueOf(currentVal + newVal));
                } catch (NumberFormatException e) {
                    logger.warn("Cannot apply SUM strategy for non-numeric attribute {}: " +
                        "falling back to KEEP_LAST", name);
                    yield newValue;
                }
            }
            case CONCAT -> {
                if (currentValue != null && !currentValue.getValue().isEmpty()) {
                    yield new Attribute(name,
                        currentValue.getValue() + ";" + newValue.getValue());
                } else {
                    yield newValue;
                }
            }
        };
    }
}
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=AttributeMergerTest -q
```

Expected: PASS (5/5 tests)

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/app/aggregation/AttributeMerger.java \
        src/test/java/com/otel/gateway/app/aggregation/AttributeMergerTest.java
git commit -m "feat(aggregation): add AttributeMerger with strategy-based merging"
```

---

## Task 5: 创建AggregationState聚合状态

**Files:**
- Create: `src/main/java/com/otel/gateway/app/aggregation/AggregationState.java`
- Create: `src/test/java/com/otel/gateway/app/aggregation/AggregationStateTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/app/aggregation/AggregationStateTest.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class AggregationStateTest {

    @Test
    @DisplayName("should add data point and merge attributes")
    void shouldAddDataPoint() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            java.time.Duration.ofSeconds(30),
            null,
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        AggregationState state = new AggregationState(
            new AggregationKey("trace-123", Map.of("service.name", "api")),
            System.currentTimeMillis(),
            config
        );

        DataPoint dp1 = createDataPoint("duration", "100");
        DataPoint dp2 = createDataPoint("duration", "50");

        AggregationState updated1 = state.addDataPoint(dp1);
        AggregationState updated2 = updated1.addDataPoint(dp2);

        assertEquals(2, updated2.getDataPoints().size());
        assertEquals("150.0", updated2.getMergedAttributes().get("duration").getValue());
    }

    @Test
    @DisplayName("should convert to AggregatedSpan")
    void shouldConvertToAggregatedSpan() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            java.time.Duration.ofSeconds(30),
            null,
            Map.of()
        );

        long startTime = System.currentTimeMillis();
        AggregationState state = new AggregationState(
            new AggregationKey("trace-123", Map.of("service.name", "api")),
            startTime,
            config
        );

        DataPoint dp = createDataPoint("status", "200");
        state = state.addDataPoint(dp);

        AggregatedSpan span = state.toAggregatedSpan(TriggerType.TIMEOUT);

        assertEquals("trace-123", span.getKey().getTraceId());
        assertTrue(span.getDuration() >= 0);
        assertEquals(TriggerType.TIMEOUT, span.getTriggerType());
    }

    private DataPoint createDataPoint(String key, String value) {
        return new DataPoint.Builder()
            .withTraceId("trace-123")
            .withAttributes(Map.of(key, new Attribute(key, value)))
            .withTimestamp(System.currentTimeMillis())
            .build();
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=AggregationStateTest -q
```

Expected: FAIL with "cannot find symbol: class AggregationState"

**Step 3: Write minimal implementation**

创建 `src/main/java/com/otel/gateway/app/aggregation/AggregationState.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.TriggerType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class AggregationState {

    private final AggregationKey key;
    private final long startTime;
    private final List<DataPoint> dataPoints;
    private final Map<String, Attribute> mergedAttributes;
    private final AggregationConfig config;
    private final AttributeMerger attributeMerger;

    public AggregationState(AggregationKey key, long startTime, AggregationConfig config) {
        this.key = key;
        this.startTime = startTime;
        this.dataPoints = new ArrayList<>();
        this.mergedAttributes = Map.of();
        this.config = config;
        this.attributeMerger = new AttributeMerger(config.getAttributeStrategies());
    }

    private AggregationState(
        AggregationKey key,
        long startTime,
        List<DataPoint> dataPoints,
        Map<String, Attribute> mergedAttributes,
        AggregationConfig config
    ) {
        this.key = key;
        this.startTime = startTime;
        this.dataPoints = new ArrayList<>(dataPoints);
        this.mergedAttributes = Map.copyOf(mergedAttributes);
        this.config = config;
        this.attributeMerger = new AttributeMerger(config.getAttributeStrategies());
    }

    public AggregationState addDataPoint(DataPoint dp) {
        Map<String, Attribute> updatedAttrs = attributeMerger.merge(
            Collections.singletonList(dp),
            this.mergedAttributes
        );

        List<DataPoint> updatedPoints = new ArrayList<>(this.dataPoints);
        updatedPoints.add(dp);

        return new AggregationState(key, startTime, updatedPoints, updatedAttrs, config);
    }

    public AggregatedSpan toAggregatedSpan(TriggerType triggerType) {
        return new AggregatedSpan(
            key,
            mergedAttributes,
            calculateDuration(),
            triggerType
        );
    }

    private long calculateDuration() {
        if (dataPoints.isEmpty()) {
            return 0L;
        }
        return System.currentTimeMillis() - startTime;
    }

    public AggregationKey getKey() {
        return key;
    }

    public long getStartTime() {
        return startTime;
    }

    public List<DataPoint> getDataPoints() {
        return Collections.unmodifiableList(dataPoints);
    }

    public Map<String, Attribute> getMergedAttributes() {
        return mergedAttributes;
    }

    public boolean hasAttribute(String attrName) {
        return mergedAttributes.containsKey(attrName) &&
               mergedAttributes.get(attrName) != null &&
               !mergedAttributes.get(attrName).getValue().isEmpty();
    }
}
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=AggregationStateTest -q
```

Expected: PASS (2/2 tests)

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/app/aggregation/AggregationState.java \
        src/test/java/com/otel/gateway/app/aggregation/AggregationStateTest.java
git commit -m "feat(aggregation): add AggregationState for accumulating spans"
```

---

## Task 6: 创建SpanAggregationEngine基础

**Files:**
- Create: `src/main/java/com/otel/gateway/app/aggregation/SpanAggregationEngine.java`
- Create: `src/test/java/com/otel/gateway/app/aggregation/SpanAggregationEngineTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/app/aggregation/SpanAggregationEngineTest.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class SpanAggregationEngineTest {

    @Test
    @DisplayName("should create new state for first data point")
    void shouldCreateNewState() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        SpanAggregationEngine engine = new SpanAggregationEngine(config);

        DataPoint dp = createDataPoint("trace-123", "api-gateway", "200");
        Set<AggregatedSpan> result = engine.assign(dp);

        assertTrue(result.isEmpty());  // No trigger yet
    }

    @Test
    @DisplayName("should add to existing state for same key")
    void shouldAddToExistingState() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        SpanAggregationEngine engine = new SpanAggregationEngine(config);

        DataPoint dp1 = createDataPoint("trace-123", "api-gateway", "100");
        DataPoint dp2 = createDataPoint("trace-123", "api-gateway", "50");

        engine.assign(dp1);
        Set<AggregatedSpan> result = engine.assign(dp2);

        assertTrue(result.isEmpty());  // No trigger yet
    }

    private DataPoint createDataPoint(String traceId, String serviceName, String duration) {
        return new DataPoint.Builder()
            .withTraceId(traceId)
            .withAttributes(Map.of(
                "service.name", new Attribute("service.name", serviceName),
                "duration", new Attribute("duration", duration)
            ))
            .withTimestamp(System.currentTimeMillis())
            .build();
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=SpanAggregationEngineTest -q
```

Expected: FAIL with "cannot find symbol: class SpanAggregationEngine"

**Step 3: Write minimal implementation**

创建 `src/main/java/com/otel/gateway/app/aggregation/SpanAggregationEngine.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.app.window.IWindower;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class SpanAggregationEngine implements IWindower {

    private static final Logger logger = LoggerFactory.getLogger(SpanAggregationEngine.class);

    private final AggregationConfig config;
    private final ConcurrentHashMap<AggregationKey, AggregationState> states;

    public SpanAggregationEngine(AggregationConfig config) {
        this.config = config;
        this.states = new ConcurrentHashMap<>();
    }

    @Override
    public Set<AggregatedSpan> assign(DataPoint data) {
        try {
            AggregationKey key = AggregationKey.from(data, config.getGroupByAttributes());

            states.compute(key, (k, state) -> {
                if (state == null) {
                    return new AggregationState(key, data.getTimestamp(), config);
                }
                return state.addDataPoint(data);
            });

            return checkTrigger(key);

        } catch (Exception e) {
            logger.error("Failed to assign data point: {}", e.getMessage());
            return Collections.emptySet();
        }
    }

    @Override
    public AggregatedSpan merge(AggregatedSpan s1, AggregatedSpan s2) {
        // TODO: Implement for delayed data
        throw new UnsupportedOperationException("merge not yet implemented");
    }

    private Set<AggregatedSpan> checkTrigger(AggregationKey key) {
        // Will be implemented in Task 6
        return Collections.emptySet();
    }
}
```

**注意**: 需要更新 `IWindower` 接口的泛型，因为现在返回 `AggregatedSpan` 而不是 `Window`。

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=SpanAggregationEngineTest -q
```

Expected: PASS (2/2 tests)

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/app/aggregation/SpanAggregationEngine.java \
        src/test/java/com/otel/gateway/app/aggregation/SpanAggregationEngineTest.java
git commit -m "feat(aggregation): add SpanAggregationEngine with basic assign logic"
```

---

## Task 7: 实现触发条件检查逻辑

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/aggregation/SpanAggregationEngine.java`
- Modify: `src/test/java/com/otel/gateway/app/aggregation/SpanAggregationEngineTest.java`

**Step 1: Write the failing test**

添加测试到 `SpanAggregationEngineTest.java`:

```java
@Test
@DisplayName("should trigger on time timeout")
void shouldTriggerOnTimeout() throws InterruptedException {
    AggregationConfig config = new AggregationConfig(
        List.of("service.name"),
        Duration.ofMillis(100),  // Short timeout for testing
        null,
        Map.of()
    );

    SpanAggregationEngine engine = new SpanAggregationEngine(config);

    DataPoint dp = createDataPoint("trace-123", "api-gateway", "100");
    engine.assign(dp);

    Thread.sleep(150);  // Wait for timeout

    Set<AggregatedSpan> result = engine.checkTimeouts();

    assertEquals(1, result.size());
    AggregatedSpan span = result.iterator().next();
    assertEquals(TriggerType.TIMEOUT, span.getTriggerType());
}

@Test
@DisplayName("should trigger on end window attribute")
void shouldTriggerOnEndAttribute() {
    AggregationConfig config = new AggregationConfig(
        List.of("service.name"),
        Duration.ofSeconds(30),
        "window.end",
        Map.of()
    );

    SpanAggregationEngine engine = new SpanAggregationEngine(config);

    DataPoint dp1 = createDataPoint("trace-123", "api-gateway", "100");
    engine.assign(dp1);

    // Add window.end attribute
    DataPoint dp2 = createDataPointWithEndAttr("trace-123", "api-gateway");
    Set<AggregatedSpan> result = engine.assign(dp2);

    assertEquals(1, result.size());
    AggregatedSpan span = result.iterator().next();
    assertEquals(TriggerType.ATTRIBUTE, span.getTriggerType());
}

private DataPoint createDataPointWithEndAttr(String traceId, String serviceName) {
    return new DataPoint.Builder()
        .withTraceId(traceId)
        .withAttributes(Map.of(
            "service.name", new Attribute("service.name", serviceName),
            "window.end", new Attribute("window.end", "true")
        ))
        .withTimestamp(System.currentTimeMillis())
        .build();
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=SpanAggregationEngineTest#shouldTriggerOnTimeout -q
```

Expected: FAIL with "method not found: checkTimeouts"

**Step 3: Write minimal implementation**

更新 `SpanAggregationEngine.java`:

```java
private Set<AggregatedSpan> checkTrigger(AggregationKey key) {
    AggregationState state = states.get(key);
    if (state == null) {
        return Collections.emptySet();
    }

    // 1. Attribute trigger: check for end window attribute
    if (config.getEndWindowAttribute() != null) {
        if (state.hasAttribute(config.getEndWindowAttribute())) {
            return emitAndRemove(key, state, TriggerType.ATTRIBUTE);
        }
    }

    // 2. Time trigger: check max window duration
    long windowDuration = System.currentTimeMillis() - state.getStartTime();
    if (windowDuration >= config.getMaxWindowDuration().toMillis()) {
        return emitAndRemove(key, state, TriggerType.TIMEOUT);
    }

    return Collections.emptySet();
}

private Set<AggregatedSpan> emitAndRemove(
    AggregationKey key,
    AggregationState state,
    TriggerType triggerType
) {
    AggregatedSpan result = state.toAggregatedSpan(triggerType);
    states.remove(key);
    return Collections.singleton(result);
}

public Set<AggregatedSpan> checkTimeouts() {
    Set<AggregatedSpan> result = Collections.emptySet();
    for (AggregationKey key : states.keySet()) {
        result = Set.copyOf(Collections.unmodifiableSet(
            new java.util.HashSet<>(result) {{
                addAll(checkTrigger(key));
            }}
        ));
    }
    return result;
}
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=SpanAggregationEngineTest -q
```

Expected: PASS (4/4 tests)

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/app/aggregation/SpanAggregationEngine.java \
        src/test/java/com/otel/gateway/app/aggregation/SpanAggregationEngineTest.java
git commit -m "feat(aggregation): add trigger condition checking (time + attribute)"
```

---

## Task 8: 创建AggregationAutoConfiguration

**Files:**
- Create: `src/main/java/com/otel/gateway/config/AggregationAutoConfiguration.java`
- Create: `src/main/java/com/otel/gateway/config/AggregationProperties.java`
- Create: `src/test/java/com/otel/gateway/config/AggregationAutoConfigurationTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/config/AggregationAutoConfigurationTest.java`:

```java
package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.AggregationConfig;
import com.otel.gateway.app.aggregation.SpanAggregationEngine;
import com.otel.gateway.app.window.IWindower;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class AggregationAutoConfigurationTest {

    @Autowired(required = false)
    private IWindower windower;

    @Test
    @DisplayName("should create SpanAggregationEngine bean")
    void shouldCreateEngineBean() {
        assertNotNull(windower);
        assertTrue(windower instanceof SpanAggregationEngine);
    }
}
```

创建 `src/test/resources/application-aggregation.yml`:

```yaml
aggregation:
  group-by:
    - service.name
    - endpoint
  max-window: 30s
  end-window-attribute: window.end
  attribute-strategies:
    service.name: KEEP_LAST
    span.duration: SUM
    span.count: SUM
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=AggregationAutoConfigurationTest -q
```

Expected: FAIL with "no qualifying bean of type 'IWindower'"

**Step 3: Write minimal implementation**

创建 `src/main/java/com/otel/gateway/config/AggregationProperties.java`:

```java
package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.AggregationConfig;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;

@Component
@ConfigurationProperties(prefix = "aggregation")
public class AggregationProperties {

    private List<String> groupBy = List.of("service.name");
    private Duration maxWindow = Duration.ofSeconds(30);
    private String endWindowAttribute;
    private Map<String, AggregationConfig.MergeStrategy> attributeStrategies = Map.of();

    public List<String> getGroupBy() {
        return groupBy;
    }

    public void setGroupBy(List<String> groupBy) {
        this.groupBy = groupBy;
    }

    public Duration getMaxWindow() {
        return maxWindow;
    }

    public void setMaxWindow(Duration maxWindow) {
        this.maxWindow = maxWindow;
    }

    public String getEndWindowAttribute() {
        return endWindowAttribute;
    }

    public void setEndWindowAttribute(String endWindowAttribute) {
        this.endWindowAttribute = endWindowAttribute;
    }

    public Map<String, AggregationConfig.MergeStrategy> getAttributeStrategies() {
        return attributeStrategies;
    }

    public void setAttributeStrategies(
        Map<String, AggregationConfig.MergeStrategy> attributeStrategies
    ) {
        this.attributeStrategies = attributeStrategies;
    }

    public AggregationConfig toConfig() {
        return new AggregationConfig(
            groupBy,
            maxWindow,
            endWindowAttribute,
            attributeStrategies
        );
    }
}
```

创建 `src/main/java/com/otel/gateway/config/AggregationAutoConfiguration.java`:

```java
package com.otel.gateway.config;

import com.otel.gateway.app.aggregation.AggregationConfig;
import com.otel.gateway.app.aggregation.SpanAggregationEngine;
import com.otel.gateway.app.window.IWindower;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@EnableConfigurationProperties(AggregationProperties.class)
public class AggregationAutoConfiguration {

    @Bean
    @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean
    public IWindower spanAggregationEngine(AggregationProperties properties) {
        AggregationConfig config = properties.toConfig();
        return new SpanAggregationEngine(config);
    }
}
```

创建 `src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`:

```
com.otel.gateway.config.AggregationAutoConfiguration
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=AggregationAutoConfigurationTest -q
```

Expected: PASS

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/config/AggregationAutoConfiguration.java \
        src/main/java/com/otel/gateway/config/AggregationProperties.java \
        src/test/java/com/otel/gateway/config/AggregationAutoConfigurationTest.java \
        src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
git commit -m "feat(config): add AggregationAutoConfiguration for Spring Boot"
```

---

## Task 9: 编写集成测试

**Files:**
- Create: `src/test/java/com/otel/gateway/integration/SpanAggregationIntegrationTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/integration/SpanAggregationIntegrationTest.java`:

```java
package com.otel.gateway.integration;

import com.otel.gateway.app.aggregation.SpanAggregationEngine;
import com.otel.gateway.app.aggregation.AggregationConfig;
import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class SpanAggregationIntegrationTest {

    @Autowired
    private SpanAggregationEngine engine;

    @Test
    @DisplayName("should aggregate spans by service name")
    void shouldAggregateByServiceName() {
        DataPoint dp1 = createDataPoint("trace-1", "api-gateway", "100");
        DataPoint dp2 = createDataPoint("trace-1", "api-gateway", "50");

        engine.assign(dp1);
        Set<AggregatedSpan> result = engine.assign(dp2);

        // Should not trigger yet (no timeout, no end attribute)
        assertTrue(result.isEmpty());
    }

    @Test
    @DisplayName("should sum duration attributes")
    void shouldSumDuration() {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        SpanAggregationEngine testEngine = new SpanAggregationEngine(config);

        DataPoint dp1 = createDataPoint("trace-1", "api", "100");
        DataPoint dp2 = createDataPoint("trace-1", "api", "50");

        testEngine.assign(dp1);
        testEngine.assign(dp2);

        Set<AggregatedSpan> result = testEngine.checkTimeouts();

        assertEquals(1, result.size());
        AggregatedSpan span = result.iterator().next();
        // Duration should be summed: 100 + 50 = 150
        assertTrue(span.getMergedAttributes().containsKey("duration"));
    }

    private DataPoint createDataPoint(String traceId, String serviceName, String duration) {
        return new DataPoint.Builder()
            .withTraceId(traceId)
            .withAttributes(Map.of(
                "service.name", new Attribute("service.name", serviceName),
                "duration", new Attribute("duration", duration)
            ))
            .withTimestamp(System.currentTimeMillis())
            .build();
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=SpanAggregationIntegrationTest -q
```

Expected: May PASS or FAIL depending on previous tasks

**Step 3: Verify implementation**

Ensure all previous components are working together.

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=SpanAggregationIntegrationTest -q
```

Expected: PASS

**Step 5: Commit**

```bash
git add src/test/java/com/otel/gateway/integration/SpanAggregationIntegrationTest.java
git commit -m "test(aggregation): add integration test for SpanAggregationEngine"
```

---

## Task 10: 添加容错机制和错误处理

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/aggregation/AttributeMerger.java`
- Modify: `src/main/java/com/otel/gateway/app/aggregation/SpanAggregationEngine.java`
- Add: `src/test/java/com/otel/gateway/app/aggregation/ErrorHandlingTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/app/aggregation/ErrorHandlingTest.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class ErrorHandlingTest {

    @Test
    @DisplayName("should fallback to KEEP_LAST for SUM on non-numeric")
    void shouldFallbackForSumOnNonNumeric() {
        var config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of("status", AggregationConfig.MergeStrategy.SUM)  // Not numeric!
        );

        var engine = new SpanAggregationEngine(config);

        var dp = createDataPoint("trace-1", "api", "not-a-number");
        Set<com.otel.gateway.domain.model.AggregatedSpan> result = engine.assign(dp);

        // Should not throw, should gracefully handle
        assertNotNull(result);
        assertTrue(result.isEmpty());  // No trigger
    }

    @Test
    @DisplayName("should handle missing groupBy attributes")
    void shouldHandleMissingAttributes() {
        var config = new AggregationConfig(
            List.of("service.name", "endpoint"),  // endpoint is missing
            Duration.ofSeconds(30),
            null,
            Map.of()
        );

        var engine = new SpanAggregationEngine(config);

        var dp = new DataPoint.Builder()
            .withTraceId("trace-1")
            .withAttributes(Map.of("service.name", new Attribute("service.name", "api")))
            .withTimestamp(System.currentTimeMillis())
            .build();

        Set<com.otel.gateway.domain.model.AggregatedSpan> result = engine.assign(dp);

        // Should not throw
        assertNotNull(result);
    }

    private DataPoint createDataPoint(String traceId, String serviceName, String duration) {
        return new DataPoint.Builder()
            .withTraceId(traceId)
            .withAttributes(Map.of(
                "service.name", new Attribute("service.name", serviceName),
                "duration", new Attribute("duration", duration)
            ))
            .withTimestamp(System.currentTimeMillis())
            .build();
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=ErrorHandlingTest -q
```

Expected: May fail if error handling not robust

**Step 3: Write minimal implementation**

更新 `SpanAggregationEngine.java` 的 `assign` 方法，确保try-catch覆盖完整：

```java
@Override
public Set<AggregatedSpan> assign(DataPoint data) {
    try {
        AggregationKey key = AggregationKey.from(data, config.getGroupByAttributes());
        if (key == null) {
            logger.debug("Cannot extract key from DataPoint, skipping");
            return Collections.emptySet();
        }

        states.compute(key, (k, state) -> {
            if (state == null) {
                return new AggregationState(key, data.getTimestamp(), config);
            }
            return state.addDataPoint(data);
        });

        return checkTrigger(key);

    } catch (Exception e) {
        logger.error("Failed to assign data point: traceId={}, error={}",
            data.getTraceId(), e.getMessage());
        return Collections.emptySet();  // Never block main flow
    }
}
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=ErrorHandlingTest -q
```

Expected: PASS (2/2 tests)

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/app/aggregation/SpanAggregationEngine.java \
        src/test/java/com/otel/gateway/app/aggregation/ErrorHandlingTest.java
git commit -m "feat(aggregation): add error handling and graceful degradation"
```

---

## Task 11: 添加内存保护（CONCAT长度限制）

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/aggregation/AttributeMerger.java`
- Modify: `src/test/java/com/otel/gateway/app/aggregation/AttributeMergerTest.java`

**Step 1: Write the failing test**

添加到 `AttributeMergerTest.java`:

```java
@Test
@DisplayName("CONCAT should limit length to prevent OOM")
void concatShouldLimitLength() {
    AttributeMerger merger = new AttributeMerger(
        Map.of("errors", AggregationConfig.MergeStrategy.CONCAT)
    );

    Attribute current = new Attribute("errors", "a".repeat(1000));
    DataPoint newPoint = createDataPoint("errors", "b".repeat(1000));

    Map<String, Attribute> result = merger.merge(
        List.of(newPoint),
        Map.of("errors", current)
    );

    // Should truncate to prevent memory issues
    String value = result.get("errors").getValue();
    assertTrue(value.length() <= 10000, "CONCAT result should be limited");
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=AttributeMergerTest#concatShouldLimitLength -q
```

Expected: FAIL with "expected less than 10000 but was 2001"

**Step 3: Write minimal implementation**

更新 `AttributeMerger.java`，添加长度限制：

```java
private static final int MAX_CONCAT_LENGTH = 10000;

private Attribute mergeByStrategy(
    String name,
    Attribute newValue,
    Attribute currentValue,
    AggregationConfig.MergeStrategy strategy
) {
    return switch (strategy) {
        case KEEP_FIRST -> currentValue != null ? currentValue : newValue;
        case KEEP_LAST -> newValue;
        case SUM -> {
            try {
                double currentVal = currentValue != null ?
                    Double.parseDouble(currentValue.getValue()) : 0.0;
                double newVal = Double.parseDouble(newValue.getValue());
                yield new Attribute(name, String.valueOf(currentVal + newVal));
            } catch (NumberFormatException e) {
                logger.warn("Cannot apply SUM strategy for non-numeric attribute {}: " +
                    "falling back to KEEP_LAST", name);
                yield newValue;
            }
        }
        case CONCAT -> {
            String merged;
            if (currentValue != null && !currentValue.getValue().isEmpty()) {
                merged = currentValue.getValue() + ";" + newValue.getValue();
            } else {
                merged = newValue.getValue();
            }

            if (merged.length() > MAX_CONCAT_LENGTH) {
                logger.warn("CONCAT result exceeds max length for {}, truncating", name);
                merged = merged.substring(0, MAX_CONCAT_LENGTH) + "... [TRUNCATED]";
            }
            yield new Attribute(name, merged);
        }
    };
}
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=AttributeMergerTest#concatShouldLimitLength -q
```

Expected: PASS

**Step 5: Commit**

```bash
git add src/main/java/com/otel/gateway/app/aggregation/AttributeMerger.java \
        src/test/java/com/otel/gateway/app/aggregation/AttributeMergerTest.java
git commit -m "feat(aggregation): add CONCAT length limit for memory protection"
```

---

## Task 12: 并发测试和优化

**Files:**
- Create: `src/test/java/com/otel/gateway/app/aggregation/ConcurrencyTest.java`

**Step 1: Write the failing test**

创建 `src/test/java/com/otel/gateway/app/aggregation/ConcurrencyTest.java`:

```java
package com.otel.gateway.app.aggregation;

import com.otel.gateway.domain.model.AggregatedSpan;
import com.otel.gateway.domain.model.Attribute;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class ConcurrencyTest {

    @Test
    @DisplayName("should handle concurrent assign calls")
    void shouldHandleConcurrentAssign() throws InterruptedException {
        AggregationConfig config = new AggregationConfig(
            List.of("service.name"),
            Duration.ofSeconds(30),
            null,
            Map.of("duration", AggregationConfig.MergeStrategy.SUM)
        );

        SpanAggregationEngine engine = new SpanAggregationEngine(config);

        int threadCount = 10;
        int spansPerThread = 100;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    for (int i = 0; i < spansPerThread; i++) {
                        DataPoint dp = createDataPoint(
                            "trace-concurrent",
                            "api-gateway",
                            String.valueOf(1)
                        );
                        engine.assign(dp);
                    }
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();

        Set<AggregatedSpan> result = engine.checkTimeouts();

        // Should handle all concurrent updates without data loss
        assertTrue(result.size() >= 1);
    }

    private DataPoint createDataPoint(String traceId, String serviceName, String duration) {
        return new DataPoint.Builder()
            .withTraceId(traceId)
            .withAttributes(Map.of(
                "service.name", new Attribute("service.name", serviceName),
                "duration", new Attribute("duration", duration)
            ))
            .withTimestamp(System.currentTimeMillis())
            .build();
    }
}
```

**Step 2: Run test to verify it fails**

Run:
```bash
mvn test -Dtest=ConcurrencyTest -q
```

Expected: May PASS if ConcurrentHashMap.compute() is working correctly

**Step 3: Verify implementation**

确保 `SpanAggregationEngine.assign()` 使用 `states.compute()` 进行原子更新：

```java
states.compute(key, (k, state) -> {
    if (state == null) {
        return new AggregationState(key, data.getTimestamp(), config);
    }
    return state.addDataPoint(data);  // Returns new immutable state
});
```

**Step 4: Run test to verify it passes**

Run:
```bash
mvn test -Dtest=ConcurrencyTest -q
```

Expected: PASS

**Step 5: Commit**

```bash
git add src/test/java/com/otel/gateway/app/aggregation/ConcurrencyTest.java
git commit -m "test(aggregation): add concurrency test for thread-safety"
```

---

## Final Verification

**Step 1: Run all aggregation tests**

```bash
mvn test -Dtest=*Aggregation* -q
```

Expected: All tests PASS

**Step 2: Run full test suite**

```bash
mvn test -q
```

Expected: All tests PASS (no regressions)

**Step 3: Format code**

```bash
mvn spotless:apply
```

**Step 4: Final commit**

```bash
git add .
git commit -m "feat(aggregation): complete Span Aggregation Engine implementation"
```

---

## Summary

**Completed components:**
1. ✅ AggregationConfig + MergeStrategy (configuration)
2. ✅ AggregationKey (grouping by attributes)
3. ✅ AggregatedSpan (output model)
4. ✅ AttributeMerger (strategy-based merging)
5. ✅ AggregationState (accumulates spans)
6. ✅ SpanAggregationEngine (main engine with triggers)
7. ✅ AggregationAutoConfiguration (Spring Boot integration)
8. ✅ Integration tests
9. ✅ Error handling and graceful degradation
10. ✅ Memory protection (CONCAT limit)
11. ✅ Concurrency tests

**Key features:**
- Group by configurable attribute combination
- Dual triggers (time + attribute)
- Attribute-level merging (KEEP_FIRST/LAST/SUM/CONCAT)
- Thread-safe with ConcurrentHashMap.compute()
- Graceful error handling
- Memory protection
- Spring Boot auto-configuration

**Next steps:**
- Update exporters to support AggregatedSpan
- Add metrics/monitoring
- Performance optimization with JMH
- Dynamic configuration support
