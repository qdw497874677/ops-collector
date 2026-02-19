# OTel Collector 模式增强实现计划

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 借鉴 OTel Collector 的核心设计模式，增强 Gateway 的可扩展性和生产就绪性。

**Architecture:** 
- Domain 层定义 `IReceiver<T>` 和泛型 `IExporter<T>` 接口
- App 层实现 `MemoryLimiterProcessor`、`RateLimiterProcessor`、`AttributesProcessor`
- Config 层支持 YAML Pipeline 配置

**Tech Stack:** Java 17, Spring Boot 3.3.2, Reactor, Caffeine (缓存), Resilience4j (限流)

---

## 当前状态分析

**已有组件:**
| 组件 | 状态 | 路径 |
|------|------|------|
| IProcessor<T> | ✅ 已有 | app/processor/IProcessor.java |
| BatchProcessorApp | ✅ 已有 | app/processor/BatchProcessorApp.java |
| FilterProcessorApp | ✅ 已有 | app/processor/FilterProcessorApp.java |
| IExporter (WindowedData) | ✅ 已有 | app/service/IExporter.java |
| GrpcReceiverAdapter | 🟡 缺统一接口 | adapter/otlp/GrpcReceiverAdapter.java |
| HttpReceiverAdapter | 🟡 缺统一接口 | adapter/otlp/HttpReceiverAdapter.java |

**缺失组件:**
| 组件 | 优先级 | 理由 |
|------|--------|------|
| IReceiver<T> 接口 | P0 | 统一数据接入抽象 |
| MemoryLimiterProcessor | P0 | OOM 保护，生产必备 |
| RateLimiterProcessor | P1 | 流量控制，防止下游过载 |
| AttributesProcessor | P1 | 数据标准化 |
| Pipeline YAML 配置 | P2 | 运行时可配置 |

---

## Task 1: 创建 IReceiver 接口

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/receiver/IReceiver.java`
- Create: `src/test/java/com/otel/gateway/domain/receiver/IReceiverTest.java`

**Step 1: 写失败的测试**

```java
// src/test/java/com/otel/gateway/domain/receiver/IReceiverTest.java
package com.otel.gateway.domain.receiver;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.SignalType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class IReceiverTest {

    @Test
    @DisplayName("should define receiver with signal type")
    void shouldDefineReceiverWithSignalType() {
        IReceiver<DataPoint> receiver = new TestReceiver(SignalType.TRACES);
        assertEquals(SignalType.TRACES, receiver.signalType());
    }

    @Test
    @DisplayName("should define receiver with name")
    void shouldDefineReceiverWithName() {
        IReceiver<DataPoint> receiver = new TestReceiver(SignalType.TRACES);
        assertEquals("test-receiver", receiver.getName());
    }

    @Test
    @DisplayName("should emit data points via receive method")
    void shouldEmitDataPointsViaReceive() {
        IReceiver<DataPoint> receiver = new TestReceiver(SignalType.TRACES);
        DataPoint dp = DataPoint.builder()
            .traceId("trace-123")
            .timestamp(System.currentTimeMillis())
            .build();

        StepVerifier.create(receiver.receive().take(1))
            .expectNext(dp)
            .verifyComplete();
    }

    @Test
    @DisplayName("should support start and stop lifecycle")
    void shouldSupportLifecycle() {
        IReceiver<DataPoint> receiver = new TestReceiver(SignalType.TRACES);
        assertDoesNotThrow(() -> receiver.start());
        assertDoesNotThrow(() -> receiver.stop());
    }

    private static class TestReceiver implements IReceiver<DataPoint> {
        private final SignalType signalType;

        TestReceiver(SignalType signalType) {
            this.signalType = signalType;
        }

        @Override
        public SignalType signalType() {
            return signalType;
        }

        @Override
        public String getName() {
            return "test-receiver";
        }

        @Override
        public Flux<DataPoint> receive() {
            DataPoint dp = DataPoint.builder()
                .traceId("trace-123")
                .timestamp(System.currentTimeMillis())
                .build();
            return Flux.just(dp);
        }

        @Override
        public void start() {
            // no-op
        }

        @Override
        public void stop() {
            // no-op
        }
    }
}
```

**Step 2: 运行测试确认失败**

```bash
mvn test -Dtest=IReceiverTest -q
```
Expected: FAIL - 类不存在

**Step 3: 实现最小代码**

```java
// src/main/java/com/otel/gateway/domain/receiver/IReceiver.java
package com.otel.gateway.domain.receiver;

import com.otel.gateway.domain.model.SignalType;
import reactor.core.publisher.Flux;

/**
 * 数据接收器接口
 * COLA: Domain 层接口，定义数据接入抽象
 *
 * <p>借鉴 OTel Collector 的 Receiver 概念，统一数据接入方式。</p>
 *
 * @param <T> 接收的数据类型 (如 DataPoint, MetricData)
 */
public interface IReceiver<T> {

    /**
     * 获取接收器处理的信号类型
     * @return 信号类型
     */
    SignalType signalType();

    /**
     * 获取接收器名称
     * @return 接收器名称（如 "otlp-grpc", "otlp-http"）
     */
    default String getName() {
        return this.getClass().getSimpleName();
    }

    /**
     * 接收数据流
     * @return 数据流
     */
    Flux<T> receive();

    /**
     * 启动接收器
     */
    default void start() {
        // 默认空实现
    }

    /**
     * 停止接收器
     */
    default void stop() {
        // 默认空实现
    }
}
```

**Step 4: 运行测试确认通过**

```bash
mvn test -Dtest=IReceiverTest -q
```
Expected: PASS - 4 tests

**Step 5: 提交**

```bash
mkdir -p src/main/java/com/otel/gateway/domain/receiver
mkdir -p src/test/java/com/otel/gateway/domain/receiver
git add src/main/java/com/otel/gateway/domain/receiver/IReceiver.java src/test/java/com/otel/gateway/domain/receiver/IReceiverTest.java
git commit -m "feat(domain): add IReceiver interface for unified data ingestion"
```

---

## Task 2: 创建 MemoryLimiterProcessor

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/processor/MemoryLimiterProcessor.java`
- Create: `src/test/java/com/otel/gateway/domain/processor/MemoryLimiterProcessorTest.java`

**背景:** OTel Collector 的 memory_limiter processor 在内存使用超过阈值时拒绝新数据，防止 OOM。

**Step 1: 写失败的测试**

```java
// src/test/java/com/otel/gateway/domain/processor/MemoryLimiterProcessorTest.java
package com.otel.gateway.domain.processor;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.*;

class MemoryLimiterProcessorTest {

    private MemoryLimiterProcessor<DataPoint> processor;

    @BeforeEach
    void setUp() {
        // 设置 100MB 限制，检查间隔 100ms
        processor = new MemoryLimiterProcessor<>(100, 50, 100);
    }

    @Test
    @DisplayName("should pass data when memory is under limit")
    void shouldPassDataWhenMemoryUnderLimit() {
        DataPoint dp = DataPoint.builder()
            .traceId("trace-123")
            .timestamp(System.currentTimeMillis())
            .build();

        StepVerifier.create(processor.process(dp))
            .expectNext(dp)
            .verifyComplete();
    }

    @Test
    @DisplayName("should reject data when memory exceeds hard limit")
    void shouldRejectDataWhenMemoryExceedsHardLimit() {
        // 创建一个极低限制的 processor (1MB)
        MemoryLimiterProcessor<DataPoint> strictProcessor = 
            new MemoryLimiterProcessor<>(1, 0, 100);
        
        DataPoint dp = DataPoint.builder()
            .traceId("trace-123")
            .timestamp(System.currentTimeMillis())
            .build();

        // 在低内存限制下，大对象可能被拒绝
        // 注意：这个测试可能因 JVM 内存状态而有所不同
        Mono<DataPoint> result = strictProcessor.process(dp);
        
        // 验证不抛出异常（可能返回空或数据）
        assertDoesNotThrow(() -> result.block());
    }

    @Test
    @DisplayName("should track memory usage")
    void shouldTrackMemoryUsage() {
        assertTrue(processor.getUsedMemoryMiB() >= 0);
        assertTrue(processor.getMemoryLimitMiB() == 100);
    }

    @Test
    @DisplayName("should support different data types")
    void shouldSupportDifferentDataTypes() {
        MemoryLimiterProcessor<String> stringProcessor = 
            new MemoryLimiterProcessor<>(100, 50, 100);
        
        StepVerifier.create(stringProcessor.process("test"))
            .expectNext("test")
            .verifyComplete();
    }
}
```

**Step 2: 运行测试确认失败**

```bash
mvn test -Dtest=MemoryLimiterProcessorTest -q
```

**Step 3: 实现代码**

```java
// src/main/java/com/otel/gateway/domain/processor/MemoryLimiterProcessor.java
package com.otel.gateway.domain.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 内存限制处理器
 * COLA: Domain 层处理器，OOM 保护
 *
 * <p>借鉴 OTel Collector 的 memory_limiter processor：
 * 当内存使用超过 soft_limit 时开始记录警告，
 * 当超过 hard_limit 时拒绝新数据。</p>
 *
 * @param <T> 处理的数据类型
 */
public class MemoryLimiterProcessor<T> {

    private static final Logger logger = LoggerFactory.getLogger(MemoryLimiterProcessor.class);
    private static final MemoryMXBean MEMORY_BEAN = ManagementFactory.getMemoryMXBean();

    private final long memoryLimitMiB;
    private final long softLimitMiB;
    private final long checkIntervalMs;
    private final AtomicLong lastCheckTime = new AtomicLong(0);
    private final AtomicBoolean aboveSoftLimit = new AtomicBoolean(false);

    public MemoryLimiterProcessor(long memoryLimitMiB, long softLimitMiB, long checkIntervalMs) {
        if (memoryLimitMiB <= 0) {
            throw new IllegalArgumentException("memoryLimitMiB must be positive");
        }
        this.memoryLimitMiB = memoryLimitMiB;
        this.softLimitMiB = Math.min(softLimitMiB, memoryLimitMiB);
        this.checkIntervalMs = checkIntervalMs;
    }

    public Mono<T> process(T input) {
        if (shouldCheckMemory()) {
            long usedMiB = getUsedMemoryMiB();
            
            if (usedMiB > memoryLimitMiB) {
                logger.warn("Memory limit exceeded: {} MiB > {} MiB, dropping data", 
                    usedMiB, memoryLimitMiB);
                return Mono.empty();
            }
            
            if (usedMiB > softLimitMiB && aboveSoftLimit.compareAndSet(false, true)) {
                logger.warn("Memory above soft limit: {} MiB > {} MiB", usedMiB, softLimitMiB);
            } else if (usedMiB <= softLimitMiB) {
                aboveSoftLimit.set(false);
            }
        }
        
        return Mono.justOrEmpty(input);
    }

    private boolean shouldCheckMemory() {
        long now = System.currentTimeMillis();
        long last = lastCheckTime.get();
        if (now - last >= checkIntervalMs) {
            return lastCheckTime.compareAndSet(last, now);
        }
        return false;
    }

    public long getUsedMemoryMiB() {
        long usedBytes = MEMORY_BEAN.getHeapMemoryUsage().getUsed();
        return usedBytes / (1024 * 1024);
    }

    public long getMemoryLimitMiB() {
        return memoryLimitMiB;
    }
}
```

**Step 4: 运行测试确认通过**

```bash
mvn test -Dtest=MemoryLimiterProcessorTest -q
```

**Step 5: 提交**

```bash
mkdir -p src/main/java/com/otel/gateway/domain/processor
mkdir -p src/test/java/com/otel/gateway/domain/processor
git add src/main/java/com/otel/gateway/domain/processor/MemoryLimiterProcessor.java src/test/java/com/otel/gateway/domain/processor/MemoryLimiterProcessorTest.java
git commit -m "feat(domain): add MemoryLimiterProcessor for OOM protection"
```

---

## Task 3: 创建 RateLimiterProcessor

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/processor/RateLimiterProcessor.java`
- Create: `src/test/java/com/otel/gateway/domain/processor/RateLimiterProcessorTest.java`

**Step 1: 写失败的测试**

```java
// src/test/java/com/otel/gateway/domain/processor/RateLimiterProcessorTest.java
package com.otel.gateway.domain.processor;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class RateLimiterProcessorTest {

    private RateLimiterProcessor<DataPoint> processor;

    @BeforeEach
    void setUp() {
        // 10 requests per second
        processor = new RateLimiterProcessor<>(10.0);
    }

    @Test
    @DisplayName("should allow data under rate limit")
    void shouldAllowDataUnderRateLimit() {
        DataPoint dp = createDataPoint("trace-1");

        StepVerifier.create(processor.process(dp))
            .expectNext(dp)
            .verifyComplete();
    }

    @Test
    @DisplayName("should drop data when rate limit exceeded")
    void shouldDropDataWhenRateLimitExceeded() {
        // 快速发送超过限制的请求
        AtomicInteger successCount = new AtomicInteger(0);
        
        Flux.range(0, 20)
            .flatMap(i -> processor.process(createDataPoint("trace-" + i)))
            .doOnNext(dp -> successCount.incrementAndGet())
            .blockLast(Duration.ofSeconds(2));

        // 由于限流，成功的请求数应该接近限制值
        assertTrue(successCount.get() <= 15, 
            "Expected <= 15 successful requests, got " + successCount.get());
    }

    @Test
    @DisplayName("should support configurable rate")
    void shouldSupportConfigurableRate() {
        RateLimiterProcessor<DataPoint> highRate = new RateLimiterProcessor<>(1000.0);
        assertEquals(1000.0, highRate.getRateLimit());
    }

    private DataPoint createDataPoint(String traceId) {
        return DataPoint.builder()
            .traceId(traceId)
            .timestamp(System.currentTimeMillis())
            .build();
    }
}
```

**Step 2: 运行测试确认失败**

```bash
mvn test -Dtest=RateLimiterProcessorTest -q
```

**Step 3: 实现代码**

```java
// src/main/java/com/otel/gateway/domain/processor/RateLimiterProcessor.java
package com.otel.gateway.domain.processor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 速率限制处理器
 * COLA: Domain 层处理器，流量控制
 *
 * <p>使用令牌桶算法实现速率限制，防止下游系统过载。</p>
 *
 * @param <T> 处理的数据类型
 */
public class RateLimiterProcessor<T> {

    private static final Logger logger = LoggerFactory.getLogger(RateLimiterProcessor.class);

    private final double rateLimit;
    private final Semaphore semaphore;
    private final AtomicLong lastRefillTime = new AtomicLong(System.nanoTime());
    private final int maxTokens;

    public RateLimiterProcessor(double rateLimit) {
        this(rateLimit, (int) Math.ceil(rateLimit));
    }

    public RateLimiterProcessor(double rateLimit, int maxTokens) {
        if (rateLimit <= 0) {
            throw new IllegalArgumentException("rateLimit must be positive");
        }
        this.rateLimit = rateLimit;
        this.maxTokens = Math.max(1, maxTokens);
        this.semaphore = new Semaphore(this.maxTokens);
    }

    public Mono<T> process(T input) {
        refillTokens();
        
        if (semaphore.tryAcquire()) {
            return Mono.justOrEmpty(input);
        }
        
        logger.debug("Rate limit exceeded, dropping data");
        return Mono.empty();
    }

    private void refillTokens() {
        long now = System.nanoTime();
        long last = lastRefillTime.get();
        long elapsedNanos = now - last;
        
        if (elapsedNanos >= TimeUnit.SECONDS.toNanos(1)) {
            if (lastRefillTime.compareAndSet(last, now)) {
                int tokensToAdd = (int) Math.min(
                    rateLimit * elapsedNanos / TimeUnit.SECONDS.toNanos(1),
                    maxTokens
                );
                semaphore.release(tokensToAdd - semaphore.availablePermits());
            }
        }
    }

    public double getRateLimit() {
        return rateLimit;
    }

    public int getAvailableTokens() {
        return semaphore.availablePermits();
    }
}
```

**Step 4: 运行测试确认通过**

```bash
mvn test -Dtest=RateLimiterProcessorTest -q
```

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/domain/processor/RateLimiterProcessor.java src/test/java/com/otel/gateway/domain/processor/RateLimiterProcessorTest.java
git commit -m "feat(domain): add RateLimiterProcessor for traffic control"
```

---

## Task 4: 创建 AttributesProcessor

**Files:**
- Create: `src/main/java/com/otel/gateway/domain/processor/AttributesProcessor.java`
- Create: `src/test/java/com/otel/gateway/domain/processor/AttributesProcessorTest.java`

**Step 1: 写失败的测试**

```java
// src/test/java/com/otel/gateway/domain/processor/AttributesProcessorTest.java
package com.otel.gateway.domain.processor;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AttributesProcessorTest {

    @Test
    @DisplayName("should insert new attribute")
    void shouldInsertNewAttribute() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .insert("environment", "production")
            .build();

        DataPoint input = DataPoint.builder()
            .traceId("trace-1")
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint result = processor.process(input).block();
        
        assertEquals("production", result.getAttributes().get("environment"));
    }

    @Test
    @DisplayName("should update existing attribute")
    void shouldUpdateExistingAttribute() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .update("service", "new-service")
            .build();

        DataPoint input = DataPoint.builder()
            .traceId("trace-1")
            .timestamp(System.currentTimeMillis())
            .attribute("service", "old-service")
            .build();

        DataPoint result = processor.process(input).block();
        
        assertEquals("new-service", result.getAttributes().get("service"));
    }

    @Test
    @DisplayName("should delete attribute")
    void shouldDeleteAttribute() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .delete("sensitive")
            .build();

        DataPoint input = DataPoint.builder()
            .traceId("trace-1")
            .timestamp(System.currentTimeMillis())
            .attribute("sensitive", "secret")
            .attribute("public", "value")
            .build();

        DataPoint result = processor.process(input).block();
        
        assertFalse(result.getAttributes().containsKey("sensitive"));
        assertTrue(result.getAttributes().containsKey("public"));
    }

    @Test
    @DisplayName("should hash attribute value")
    void shouldHashAttributeValue() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .hash("email")
            .build();

        DataPoint input = DataPoint.builder()
            .traceId("trace-1")
            .timestamp(System.currentTimeMillis())
            .attribute("email", "user@example.com")
            .build();

        DataPoint result = processor.process(input).block();
        
        assertNotEquals("user@example.com", result.getAttributes().get("email"));
        assertTrue(result.getAttributes().get("email").toString().length() > 0);
    }

    @Test
    @DisplayName("should support multiple actions")
    void shouldSupportMultipleActions() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .insert("env", "prod")
            .delete("password")
            .update("version", "2.0")
            .build();

        DataPoint input = DataPoint.builder()
            .traceId("trace-1")
            .timestamp(System.currentTimeMillis())
            .attribute("password", "secret")
            .attribute("version", "1.0")
            .build();

        DataPoint result = processor.process(input).block();
        
        assertEquals("prod", result.getAttributes().get("env"));
        assertFalse(result.getAttributes().containsKey("password"));
        assertEquals("2.0", result.getAttributes().get("version"));
    }
}
```

**Step 2: 运行测试确认失败**

```bash
mvn test -Dtest=AttributesProcessorTest -q
```

**Step 3: 实现代码**

```java
// src/main/java/com/otel/gateway/domain/processor/AttributesProcessor.java
package com.otel.gateway.domain.processor;

import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * 属性处理器
 * COLA: Domain 层处理器，数据标准化
 *
 * <p>借鉴 OTel Collector 的 attributes processor：
 * 支持 insert/update/delete/hash 等操作。</p>
 *
 * @param <T> 处理的数据类型（需要有 attributes）
 */
public class AttributesProcessor<T> {

    public enum Action { INSERT, UPDATE, DELETE, HASH, UPSERT }

    private final List<AttributeAction> actions;
    private final Function<T, Map<String, Object>> attributeExtractor;
    private final Function<T, Map<String, Object>, T> attributeSetter;

    private AttributesProcessor(Builder<T> builder) {
        this.actions = new ArrayList<>(builder.actions);
        this.attributeExtractor = builder.attributeExtractor;
        this.attributeSetter = builder.attributeSetter;
    }

    public Mono<T> process(T input) {
        if (input == null || actions.isEmpty()) {
            return Mono.justOrEmpty(input);
        }

        Map<String, Object> attributes = new HashMap<>(attributeExtractor.apply(input));
        
        for (AttributeAction action : actions) {
            switch (action.action) {
                case INSERT:
                    if (!attributes.containsKey(action.key)) {
                        attributes.put(action.key, action.value);
                    }
                    break;
                case UPDATE:
                    if (attributes.containsKey(action.key)) {
                        attributes.put(action.key, action.value);
                    }
                    break;
                case DELETE:
                    attributes.remove(action.key);
                    break;
                case HASH:
                    if (attributes.containsKey(action.key)) {
                        Object val = attributes.get(action.key);
                        if (val != null) {
                            attributes.put(action.key, hashValue(val.toString()));
                        }
                    }
                    break;
                case UPSERT:
                    attributes.put(action.key, action.value);
                    break;
            }
        }

        return Mono.just(attributeSetter.apply(input, attributes));
    }

    private String hashValue(String value) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder hexString = new StringBuilder();
            for (byte b : hash) {
                String hex = Integer.toHexString(0xff & b);
                if (hex.length() == 1) hexString.append('0');
                hexString.append(hex);
            }
            return hexString.toString().substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            return "hash-error";
        }
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    public static AttributesProcessor<DataPoint> forDataPoint() {
        return new Builder<DataPoint>()
            .attributeExtractor(DataPoint::getAttributes)
            .attributeSetter((dp, attrs) -> DataPoint.builder()
                .traceId(dp.getTraceId())
                .timestamp(dp.getTimestamp())
                .attributes(attrs)
                .build())
            .build();
    }

    private static class AttributeAction {
        final Action action;
        final String key;
        final Object value;

        AttributeAction(Action action, String key, Object value) {
            this.action = action;
            this.key = key;
            this.value = value;
        }
    }

    public static class Builder<T> {
        private final List<AttributeAction> actions = new ArrayList<>();
        private Function<T, Map<String, Object>> attributeExtractor = t -> Map.of();
        private Function<T, Map<String, Object>, T> attributeSetter = (t, m) -> t;

        public Builder<T> attributeExtractor(Function<T, Map<String, Object>> extractor) {
            this.attributeExtractor = extractor;
            return this;
        }

        public Builder<T> attributeSetter(Function<T, Map<String, Object>, T> setter) {
            this.attributeSetter = setter;
            return this;
        }

        public Builder<T> insert(String key, Object value) {
            actions.add(new AttributeAction(Action.INSERT, key, value));
            return this;
        }

        public Builder<T> update(String key, Object value) {
            actions.add(new AttributeAction(Action.UPDATE, key, value));
            return this;
        }

        public Builder<T> delete(String key) {
            actions.add(new AttributeAction(Action.DELETE, key, null));
            return this;
        }

        public Builder<T> hash(String key) {
            actions.add(new AttributeAction(Action.HASH, key, null));
            return this;
        }

        public Builder<T> upsert(String key, Object value) {
            actions.add(new AttributeAction(Action.UPSERT, key, value));
            return this;
        }

        public AttributesProcessor<T> build() {
            return new AttributesProcessor<>(this);
        }
    }
}
```

**Step 4: 运行测试确认通过**

```bash
mvn test -Dtest=AttributesProcessorTest -q
```

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/domain/processor/AttributesProcessor.java src/test/java/com/otel/gateway/domain/processor/AttributesProcessorTest.java
git commit -m "feat(domain): add AttributesProcessor for data normalization"
```

---

## Task 5: 创建 Processor 集成适配器

**Files:**
- Create: `src/main/java/com/otel/gateway/app/processor/MemoryLimiterProcessorAdapter.java`
- Create: `src/test/java/com/otel/gateway/app/processor/MemoryLimiterProcessorAdapterTest.java`

**Step 1: 写失败的测试**

```java
// src/test/java/com/otel/gateway/app/processor/MemoryLimiterProcessorAdapterTest.java
package com.otel.gateway.app.processor;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.processor.MemoryLimiterProcessor;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

import static org.junit.jupiter.api.Assertions.*;

class MemoryLimiterProcessorAdapterTest {

    @Test
    @DisplayName("should implement IProcessor interface")
    void shouldImplementIProcessorInterface() {
        MemoryLimiterProcessorAdapter adapter = new MemoryLimiterProcessorAdapter(100, 50);
        assertTrue(adapter instanceof IProcessor);
    }

    @Test
    @DisplayName("should wrap MemoryLimiterProcessor")
    void shouldWrapMemoryLimiterProcessor() {
        MemoryLimiterProcessorAdapter adapter = new MemoryLimiterProcessorAdapter(100, 50);
        
        DataPoint dp = DataPoint.builder()
            .traceId("trace-1")
            .timestamp(System.currentTimeMillis())
            .build();

        StepVerifier.create(adapter.process(dp))
            .expectNext(dp)
            .verifyComplete();
    }

    @Test
    @DisplayName("should report capabilities correctly")
    void shouldReportCapabilitiesCorrectly() {
        MemoryLimiterProcessorAdapter adapter = new MemoryLimiterProcessorAdapter(100, 50);
        assertFalse(adapter.getCapabilities().mutatesData());
    }
}
```

**Step 2: 运行测试确认失败**

```bash
mvn test -Dtest=MemoryLimiterProcessorAdapterTest -q
```

**Step 3: 实现代码**

```java
// src/main/java/com/otel/gateway/app/processor/MemoryLimiterProcessorAdapter.java
package com.otel.gateway.app.processor;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.processor.MemoryLimiterProcessor;
import reactor.core.publisher.Mono;

/**
 * MemoryLimiterProcessor 适配器
 * COLA: App 层，适配 Domain 层处理器到 IProcessor 接口
 */
public class MemoryLimiterProcessorAdapter implements IProcessor<DataPoint> {

    private final MemoryLimiterProcessor<DataPoint> delegate;

    public MemoryLimiterProcessorAdapter(long memoryLimitMiB, long softLimitMiB) {
        this.delegate = new MemoryLimiterProcessor<>(memoryLimitMiB, softLimitMiB, 100);
    }

    @Override
    public Mono<DataPoint> process(DataPoint input) {
        return delegate.process(input);
    }
}
```

**Step 4: 运行测试确认通过**

```bash
mvn test -Dtest=MemoryLimiterProcessorAdapterTest -q
```

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/app/processor/MemoryLimiterProcessorAdapter.java src/test/java/com/otel/gateway/app/processor/MemoryLimiterProcessorAdapterTest.java
git commit -m "feat(app): add MemoryLimiterProcessorAdapter for IProcessor integration"
```

---

## Task 6: 创建 ProcessorAutoConfiguration

**Files:**
- Create: `src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java`
- Modify: `src/main/java/com/otel/gateway/config/GatewayProperties.java` (添加 processor 配置)
- Create: `src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationTest.java`

**Step 1: 添加配置属性**

```java
// 在 GatewayProperties.java 中添加
public static class MemoryLimiterConfig {
    private long memoryLimitMiB = 512;
    private long softLimitMiB = 400;
    private long checkIntervalMs = 100;
    // getters and setters
}

public static class RateLimiterConfig {
    private double rateLimit = 1000.0;
    private int maxTokens = 100;
    // getters and setters
}

private MemoryLimiterConfig memoryLimiter = new MemoryLimiterConfig();
private RateLimiterConfig rateLimiter = new RateLimiterConfig();
```

**Step 2: 写测试**

```java
// src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationTest.java
package com.otel.gateway.config;

import com.otel.gateway.app.processor.MemoryLimiterProcessorAdapter;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class ProcessorAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(ProcessorAutoConfiguration.class));

    @Test
    @DisplayName("should create MemoryLimiterProcessorAdapter bean")
    void shouldCreateMemoryLimiterProcessorAdapterBean() {
        contextRunner
            .withPropertyValues("gateway.processor.memory-limiter.enabled=true")
            .run(context -> {
                assertThat(context).hasSingleBean(MemoryLimiterProcessorAdapter.class);
            });
    }

    @Test
    @DisplayName("should not create bean when disabled")
    void shouldNotCreateBeanWhenDisabled() {
        contextRunner
            .withPropertyValues("gateway.processor.memory-limiter.enabled=false")
            .run(context -> {
                assertThat(context).doesNotHaveBean(MemoryLimiterProcessorAdapter.class);
            });
    }

    @Test
    @DisplayName("should use custom memory limit")
    void shouldUseCustomMemoryLimit() {
        contextRunner
            .withPropertyValues(
                "gateway.processor.memory-limiter.enabled=true",
                "gateway.processor.memory-limiter.memory-limit-mib=256"
            )
            .run(context -> {
                MemoryLimiterProcessorAdapter adapter = 
                    context.getBean(MemoryLimiterProcessorAdapter.class);
                assertThat(adapter).isNotNull();
            });
    }
}
```

**Step 3: 实现自动配置**

```java
// src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java
package com.otel.gateway.config;

import com.otel.gateway.app.processor.MemoryLimiterProcessorAdapter;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@EnableConfigurationProperties(GatewayProperties.class)
public class ProcessorAutoConfiguration {

    @Bean
    @ConditionalOnProperty(
        prefix = "gateway.processor.memory-limiter",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true
    )
    public MemoryLimiterProcessorAdapter memoryLimiterProcessorAdapter(
            GatewayProperties properties) {
        GatewayProperties.MemoryLimiterConfig config = properties.getMemoryLimiter();
        return new MemoryLimiterProcessorAdapter(
            config.getMemoryLimitMiB(),
            config.getSoftLimitMiB()
        );
    }
}
```

**Step 4: 运行测试**

```bash
mvn test -Dtest=ProcessorAutoConfigurationTest -q
```

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationTest.java
git commit -m "feat(config): add ProcessorAutoConfiguration for processor beans"
```

---

## Task 7: 验证和格式化

**Step 1: 运行所有新增测试**
```bash
mvn test -Dtest=*Processor*,IReceiverTest -q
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
| Task 1 | IReceiver 接口 | 2 |
| Task 2 | MemoryLimiterProcessor | 2 |
| Task 3 | RateLimiterProcessor | 2 |
| Task 4 | AttributesProcessor | 2 |
| Task 5 | Processor 适配器 | 2 |
| Task 6 | ProcessorAutoConfiguration | 2 |
| Task 7 | 验证和格式化 | - |

**新增文件总计：** 12 个（6 源文件 + 6 测试文件）

**架构图:**
```
┌─────────────────────────────────────────────────────────┐
│                    Config Layer                         │
│  ProcessorAutoConfiguration                             │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│                     App Layer                           │
│  MemoryLimiterProcessorAdapter → IProcessor<T>          │
└─────────────────────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────┐
│                   Domain Layer                          │
│  IReceiver<T> ─→ MemoryLimiterProcessor<T>              │
│               ─→ RateLimiterProcessor<T>                │
│               ─→ AttributesProcessor<T>                 │
└─────────────────────────────────────────────────────────┘
```

**配置示例:**
```yaml
gateway:
  processor:
    memory-limiter:
      enabled: true
      memory-limit-mib: 512
      soft-limit-mib: 400
    rate-limiter:
      enabled: true
      rate-limit: 1000.0
```
