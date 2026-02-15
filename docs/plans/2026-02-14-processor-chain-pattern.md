# Processor Chain Pattern Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 实现Processor链式模式，支持灵活组装多个处理器，提升Gateway的可扩展性和可测试性。

**Architecture:**
1. 定义统一的`IProcessor<T>`接口，封装数据处理逻辑
2. 实现`ProcessorChain<T>`类，支持顺序执行多个Processor
3. 创建`SessionWindowProcessor`适配器，将现有`SessionWindower`包装为Processor
4. 更新`WindowEngineApp`使用Processor链，支持配置化组装
5. 保持现有`SessionWindower`的A+B→C窗口聚合逻辑完全不变

**Tech Stack:** Java 17, Spring Boot 3.3.2, Reactor 3.6.7, JUnit 5, Maven 3.9.8

---

## Task 1: Create IProcessor Interface

**Files:**
- Create: `src/main/java/com/otel/gateway/app/processor/IProcessor.java`
- Create: `src/test/java/com/otel/gateway/app/processor/IProcessorTest.java`

**Step 1: Write the failing test**

Create: `src/test/java/com/otel/gateway/app/processor/IProcessorTest.java`

```java
package com.otel.gateway.app.processor;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import static org.junit.jupiter.api.Assertions.*;

class IProcessorTest {
    
    @Test
    void interfaceShouldExist() {
        // 验证接口可以创建实现类
        IProcessor<String> processor = input -> Mono.just(input.toUpperCase());
        
        assertNotNull(processor, "Processor should be created");
    }
    
    @Test
    void processShouldReturnMono() {
        IProcessor<String> processor = input -> Mono.just(input + "-processed");
        
        Mono<String> result = processor.process("test");
        
        assertNotNull(result, "Process should return Mono");
        assertEquals("test-processed", result.block(), "Result should be processed");
    }
    
    @Test
    void capabilitiesShouldHaveDefault() {
        IProcessor<String> processor = input -> Mono.just(input);
        
        IProcessor.Capabilities caps = processor.getCapabilities();
        
        assertNotNull(caps, "Capabilities should not be null");
        assertFalse(caps.mutatesData(), "Default should not mutate data");
    }
}
```

**Step 2: Run test to verify it fails**

Run: `mvn test -Dtest=IProcessorTest -q`

Expected:
```
[ERROR] cannot find symbol: class IProcessor
```

**Step 3: Create the IProcessor interface**

Create: `src/main/java/com/otel/gateway/app/processor/IProcessor.java`

```java
package com.otel.gateway.app.processor;

import reactor.core.publisher.Mono;

/**
 * 统一处理器接口，支持链式处理
 *
 * <p>每个Processor接收一个输入，返回一个Mono包装的输出。
* 支持异步处理和错误传播。</p>
 *
 * @param <T> 输入和输出类型（支持流式转换）
 */
public interface IProcessor<T> {

    /**
     * 处理数据并返回结果
     *
     * @param input 输入数据
     * @return 处理后的数据，包装在Mono中
     */
    Mono<T> process(T input);

    /**
     * 处理器能力声明
     *
     * @return 能力描述
     */
    default Capabilities getCapabilities() {
        return new Capabilities(false);
    }

    /**
     * 能力描述
     *
     * @param mutatesData 是否修改输入数据
     */
    record Capabilities(
        boolean mutatesData  // 是否修改输入数据
    ) {}
}
```

**Step 4: Run test to verify it passes**

Run: `mvn test -Dtest=IProcessorTest -q`

Expected: PASS (all 3 tests pass)

**Step 5: Format code and commit**

Run: `mvn spotless:apply`

Run:
```bash
git add src/main/java/com/otel/gateway/app/processor/IProcessor.java
git add src/test/java/com/otel/gateway/app/processor/IProcessorTest.java
git commit -m "feat(app): add IProcessor interface for chain pattern"
```

---

## Task 2: Create ProcessorChain Implementation

**Files:**
- Create: `src/main/java/com/otel/gateway/app/processor/ProcessorChain.java`
- Create: `src/test/java/com/otel/gateway/app/processor/ProcessorChainTest.java`

**Step 1: Write the failing test**

Create: `src/test/java/com/otel/gateway/app/processor/ProcessorChainTest.java`

```java
package com.otel.gateway.app.processor;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class ProcessorChainTest {
    
    @Test
    void chainShouldExecuteProcessorsInOrder() {
        // 创建3个处理器，依次追加后缀
        IProcessor<String> p1 = input -> Mono.just(input + "-1");
        IProcessor<String> p2 = input -> Mono.just(input + "-2");
        IProcessor<String> p3 = input -> Mono.just(input + "-3");
        
        ProcessorChain<String> chain = new ProcessorChain<>(List.of(p1, p2, p3));
        
        Mono<String> result = chain.process("test");
        
        assertEquals("test-1-2-3", result.block(), "Should execute in order");
    }
    
    @Test
    void chainWithEmptyListShouldReturnInput() {
        ProcessorChain<String> chain = new ProcessorChain<>(List.of());
        
        Mono<String> result = chain.process("test");
        
        assertEquals("test", result.block(), "Should return input unchanged");
    }
    
    @Test
    void chainWithSingleProcessor() {
        IProcessor<String> processor = input -> Mono.just(input.toUpperCase());
        
        ProcessorChain<String> chain = new ProcessorChain<>(List.of(processor));
        
        Mono<String> result = chain.process("test");
        
        assertEquals("TEST", result.block(), "Should execute single processor");
    }
    
    @Test
    void chainShouldPropagateError() {
        IProcessor<String> p1 = input -> Mono.just(input);
        IProcessor<String> p2 = input -> Mono.error(new RuntimeException("Processing failed"));
        
        ProcessorChain<String> chain = new ProcessorChain<>(List.of(p1, p2));
        
        Mono<String> result = chain.process("test");
        
        assertThrows(RuntimeException.class, () -> result.block(), "Should propagate error");
    }
    
    @Test
    void capabilitiesShouldIndicateMutationIfAnyProcessorMutates() {
        IProcessor<String> p1 = input -> Mono.just(input);
        IProcessor<String> p2 = input -> Mono.just(input);  // mutates
        IProcessor<String> p3 = input -> Mono.just(input);
        
        // p2声明会修改数据
        IProcessor<String> mutatingProcessor = new IProcessor<>() {
            @Override
            public Mono<String> process(String input) {
                return Mono.just(input);
            }
            
            @Override
            public Capabilities getCapabilities() {
                return new Capabilities(true);  // mutates data
            }
        };
        
        ProcessorChain<String> chain = new ProcessorChain<>(
            List.of(p1, mutatingProcessor, p3)
        );
        
        IProcessor.Capabilities caps = chain.getCapabilities();
        
        assertTrue(caps.mutatesData(), "Chain should indicate mutation if any processor mutates");
    }
}
```

**Step 2: Run test to verify it fails**

Run: `mvn test -Dtest=ProcessorChainTest -q`

Expected:
```
[ERROR] cannot find symbol: class ProcessorChain
```

**Step 3: Create ProcessorChain implementation**

Create: `src/main/java/com/otel/gateway/app/processor/ProcessorChain.java`

```java
package com.otel.gateway.app.processor;

import reactor.core.publisher.Mono;
import java.util.List;

/**
 * 处理器链，支持顺序执行多个Processor
 *
 * <p>将多个Processor串联起来，按顺序执行。每个Processor的输出作为下一个的输入。</p>
 *
 * @param <T> 处理的数据类型
 */
public class ProcessorChain<T> implements IProcessor<T> {

    private final List<IProcessor<T>> processors;

    /**
     * 创建处理器链
     *
     * @param processors 处理器列表（按执行顺序）
     * @throws IllegalArgumentException 如果processors为null
     */
    public ProcessorChain(List<IProcessor<T>> processors) {
        if (processors == null) {
            throw new IllegalArgumentException("processors cannot be null");
        }
        this.processors = List.copyOf(processors);  // 创建不可变副本
    }

    /**
     * 按顺序执行所有处理器
     *
     * @param input 输入数据
     * @return 处理后的数据
     */
    @Override
    public Mono<T> process(T input) {
        Mono<T> result = Mono.just(input);

        for (IProcessor<T> processor : processors) {
            result = result.flatMap(processor::process);
        }

        return result;
    }

    /**
     * 如果任何一个Processor修改数据，则整个链修改数据
     *
     * @return 能力描述
     */
    @Override
    public Capabilities getCapabilities() {
        boolean mutates = processors.stream()
            .anyMatch(p -> p.getCapabilities().mutatesData());
        return new Capabilities(mutates);
    }
}
```

**Step 4: Run test to verify it passes**

Run: `mvn test -Dtest=ProcessorChainTest -q`

Expected: PASS (all 5 tests pass)

**Step 5: Format code and commit**

Run: `mvn spotless:apply`

Run:
```bash
git add src/main/java/com/otel/gateway/app/processor/ProcessorChain.java
git add src/test/java/com/otel/gateway/app/processor/ProcessorChainTest.java
git commit -m "feat(app): add ProcessorChain for sequential execution"
```

---

## Task 3: Create SessionWindowProcessor Adapter

**Files:**
- Create: `src/main/java/com/otel/gateway/app/processor/SessionWindowProcessor.java`
- Create: `src/test/java/com/otel/gateway/app/processor/SessionWindowProcessorTest.java`

**Step 1: Write the failing test**

First, check existing IWindower interface to understand the API:

Run: `grep -n "public interface IWindower" src/main/java/com/otel/gateway/app/window/IWindower.java -A 20`

Expected output:
```java
public interface IWindower {
    Set<Window> assign(DataPoint data);
    boolean shouldTrigger(Window window, long currentWatermark);
    Window merge(Window w1, Window w2);
}
```

Now create the test:

Create: `src/test/java/com/otel/gateway/app/processor/SessionWindowProcessorTest.java`

```java
package com.otel.gateway.app.processor;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.WindowKey;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SessionWindowProcessorTest {
    
    @Test
    void processShouldDelegateToWindower() {
        // Mock IWindower
        IWindower mockWindower = mock(IWindower.class);
        
        // 创建测试数据
        Map<String, String> attrs = new HashMap<>();
        attrs.put("trace_id", "test-trace-123");
        DataPoint inputData = new DataPoint(
            new WindowKey("session:test-trace-123"),
            Instant.now().toEpochMilli(),
            attrs
        );
        
        // Mock返回的窗口
        Window mockWindow = mock(Window.class);
        when(mockWindower.computeWindow(eq(inputData)))
            .thenReturn(Mono.just(mockWindow));
        
        // 创建Processor
        SessionWindowProcessor processor = new SessionWindowProcessor(mockWindower);
        
        // 执行
        DataPoint result = processor.process(inputData).block();
        
        // 验证
        assertNotNull(result, "Result should not be null");
        assertEquals(inputData, result, "Should return the same DataPoint with window attached");
        verify(mockWindower, times(1)).computeWindow(eq(inputData));
    }
    
    @Test
    void processShouldPropagateError() {
        IWindower mockWindower = mock(IWindower.class);
        DataPoint inputData = createTestDataPoint();
        
        when(mockWindower.computeWindow(any()))
            .thenReturn(Mono.error(new RuntimeException("Window computation failed")));
        
        SessionWindowProcessor processor = new SessionWindowProcessor(mockWindower);
        
        Mono<DataPoint> result = processor.process(inputData);
        
        assertThrows(RuntimeException.class, () -> result.block(),
            "Should propagate error from windower");
    }
    
    @Test
    void capabilitiesShouldNotMutateData() {
        IWindower mockWindower = mock(IWindower.class);
        SessionWindowProcessor processor = new SessionWindowProcessor(mockWindower);
        
        IProcessor.Capabilities caps = processor.getCapabilities();
        
        assertFalse(caps.mutatesData(), "SessionWindowProcessor should not mutate input data");
    }
    
    private DataPoint createTestDataPoint() {
        Map<String, String> attrs = new HashMap<>();
        attrs.put("trace_id", "test-trace-123");
        return new DataPoint(
            new WindowKey("session:test-trace-123"),
            Instant.now().toEpochMilli(),
            attrs
        );
    }
}
```

**Step 2: Run test to verify it fails**

Run: `mvn test -Dtest=SessionWindowProcessorTest -q`

Expected:
```
[ERROR] cannot find symbol: class SessionWindowProcessor
```

Also need to check if DataPoint constructor matches - adjust if needed:

Run: `grep -n "public DataPoint" src/main/java/com/otel/gateway/domain/model/DataPoint.java -A 5`

**Step 3: Create SessionWindowProcessor implementation**

Create: `src/main/java/com/otel/gateway/app/processor/SessionWindowProcessor.java`

```java
package com.otel.gateway.app.processor;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

/**
 * 会话窗口处理器，实现IProcessor接口
 *
 * <p>将现有的IWindower适配为Processor接口，保持SessionWindower的
 * A+B→C窗口聚合逻辑完全不变。</p>
 *
 * <p>这个类是一个轻量级适配器，实际的窗口计算逻辑委托给IWindower。</p>
 */
public class SessionWindowProcessor implements IProcessor<DataPoint> {

    private static final Logger logger = LoggerFactory.getLogger(SessionWindowProcessor.class);

    private final IWindower windower;

    /**
     * 创建会话窗口处理器
     *
     * @param windower 窗口计算器
     * @throws IllegalArgumentException 如果windower为null
     */
    public SessionWindowProcessor(IWindower windower) {
        if (windower == null) {
            throw new IllegalArgumentException("windower cannot be null");
        }
        this.windower = windower;
    }

    /**
     * 处理数据点，计算窗口
     *
     * <p>调用IWindower.computeWindow()进行窗口计算，保持原有的
     * A+B→C状态机逻辑不变。</p>
     *
     * @param input 输入数据点
     * @return 处理后的数据点（包含窗口信息）
     */
    @Override
    public Mono<DataPoint> process(DataPoint input) {
        logger.debug("Processing data point: {}", input.getKey());
        
        return windower.computeWindow(input)
            .map(window -> {
                logger.debug("Window computed: {}", window.getType());
                // 将窗口信息附加到DataPoint
                // 注意：这里假设DataPoint不可变，返回同一个实例
                // 如果DataPoint需要附加窗口信息，可以在Domain层修改
                return input;
            })
            .doOnError(e -> logger.error("Failed to compute window for key: {}",
                input.getKey(), e));
    }

    @Override
    public Capabilities getCapabilities() {
        // SessionWindowProcessor不修改输入DataPoint
        // 只是委托给windower进行计算
        return new Capabilities(false);
    }
}
```

**Step 4: Run test to verify it passes**

Run: `mvn test -Dtest=SessionWindowProcessorTest -q`

Expected: PASS (all 3 tests pass)

**Step 5: Format code and commit**

Run: `mvn spotless:apply`

Run:
```bash
git add src/main/java/com/otel/gateway/app/processor/SessionWindowProcessor.java
git add src/test/java/com/otel/gateway/app/processor/SessionWindowProcessorTest.java
git commit -m "feat(app): add SessionWindowProcessor adapter"
```

---

## Task 4: Update WindowEngineApp to Use ProcessorChain

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/window/WindowEngineApp.java`
- Modify: `src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java`

**Step 1: Check current WindowEngineApp implementation**

Run: `cat src/main/java/com/otel/gateway/app/window/WindowEngineApp.java`

Expected: Current implementation with IWindower and IExporter

**Step 2: Write test for updated WindowEngineApp**

Modify: `src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java`

First, read existing test:

Run: `cat src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java`

Then add new test case:

```java
package com.otel.gateway.app.window;

import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.app.processor.SessionWindowProcessor;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.WindowKey;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class WindowEngineAppTest {
    
    @Test
    void shouldAcceptProcessorChain() {
        // Mock dependencies
        IWindower mockWindower = mock(IWindower.class);
        IProcessor<DataPoint> mockProcessor = mock(IProcessor.class);
        
        when(mockWindower.computeWindow(any()))
            .thenReturn(Mono.empty());
        when(mockProcessor.process(any()))
            .thenReturn(Mono.empty());
        
        // 创建Processor链
        IProcessor<DataPoint> chain = new ProcessorChain<>(
            List.of(new SessionWindowProcessor(mockWindower))
        );
        
        // 创建WindowEngineApp
        WindowEngineApp app = new WindowEngineApp(chain);
        
        assertNotNull(app, "WindowEngineApp should be created");
    }
    
    @Test
    void processShouldDelegateToProcessorChain() {
        IProcessor<DataPoint> mockProcessor = mock(IProcessor.class);
        DataPoint testData = createTestDataPoint();
        
        when(mockProcessor.process(any()))
            .thenReturn(Mono.empty());
        
        WindowEngineApp app = new WindowEngineApp(mockProcessor);
        
        Mono<Void> result = app.process(testData);
        
        assertNotNull(result, "Process should return Mono");
        result.block();  // 等待完成
        
        verify(mockProcessor, times(1)).process(eq(testData));
    }
    
    private DataPoint createTestDataPoint() {
        Map<String, String> attrs = new HashMap<>();
        attrs.put("trace_id", "test-trace-123");
        return new DataPoint(
            new WindowKey("session:test-trace-123"),
            Instant.now().toEpochMilli(),
            attrs
        );
    }
}
```

**Step 3: Run test to verify it fails**

Run: `mvn test -Dtest=WindowEngineAppTest -q`

Expected: Test compilation fails (WindowEngineApp constructor doesn't accept IProcessor yet)

**Step 4: Update WindowEngineApp implementation**

Modify: `src/main/java/com/otel/gateway/app/window/WindowEngineApp.java`

Read current implementation first, then modify:

```java
package com.otel.gateway.app.window;

import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.domain.model.DataPoint;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * 窗口引擎应用，使用Processor链处理数据点
 *
 * <p>重构后使用Processor链式模式，支持灵活组装多个处理器。</p>
 *
 * <p>原有的A+B→C窗口聚合逻辑保留在SessionWindower中，
 * 通过SessionWindowProcessor适配器接入Processor链。</p>
 */
@Component
public class WindowEngineApp implements IWindowEngine {

    private static final Logger logger = LoggerFactory.getLogger(WindowEngineApp.class);

    private final IProcessor<DataPoint> processorChain;

    /**
     * 创建窗口引擎
     *
     * @param processorChain 处理器链
     * @throws IllegalArgumentException 如果processorChain为null
     */
    public WindowEngineApp(IProcessor<DataPoint> processorChain) {
        if (processorChain == null) {
            throw new IllegalArgumentException("processorChain cannot be null");
        }
        this.processorChain = processorChain;
        logger.info("WindowEngineApp initialized with processor chain");
    }

    /**
     * 处理数据点
     *
     * <p>通过Processor链处理数据点，支持多个处理器顺序执行。</p>
     *
     * @param dataPoint 输入数据点
     * @return 完成信号
     */
    @Override
    public Mono<Void> process(DataPoint dataPoint) {
        logger.debug("Processing data point: {}", dataPoint.getKey());
        
        return processorChain.process(dataPoint)
            .then()
            .doOnError(e -> logger.error("Failed to process data point: {}",
                dataPoint.getKey(), e));
    }
}
```

**Step 5: Run test to verify it passes**

Run: `mvn test -Dtest=WindowEngineAppTest -q`

Expected: PASS

**Step 6: Verify existing tests still pass**

Run: `mvn test -Dtest=SessionWindowerTest -q`

Expected: PASS (all existing SessionWindower tests should pass)

**Step 7: Format code and commit**

Run: `mvn spotless:apply`

Run:
```bash
git add src/main/java/com/otel/gateway/app/window/WindowEngineApp.java
git add src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java
git commit -m "refactor(app): update WindowEngineApp to use ProcessorChain"
```

---

## Task 5: Create ProcessorAutoConfiguration

**Files:**
- Create: `src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java`
- Create: `src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationIntegrationTest.java`

**Step 1: Write the integration test**

Create: `src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationIntegrationTest.java`

```java
package com.otel.gateway.config;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.app.processor.SessionWindowProcessor;
import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.WindowEngineApp;
import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import reactor.core.publisher.Mono;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
class ProcessorAutoConfigurationIntegrationTest {
    
    @Autowired
    private ApplicationContext context;
    
    @Autowired(required = false)
    private WindowEngineApp windowEngineApp;
    
    @Autowired(required = false)
    private IWindower windower;
    
    @Test
    void shouldLoadWindowEngineAppBean() {
        assertNotNull(windowEngineApp, "WindowEngineApp bean should be loaded");
    }
    
    @Test
    void shouldLoadSessionWindowProcessor() {
        IProcessor<DataPoint> processor = context.getBean(SessionWindowProcessor.class);
        assertNotNull(processor, "SessionWindowProcessor should be loaded");
    }
    
    @Test
    void shouldLoadProcessorChain() {
        IProcessor<DataPoint> chain = context.getBean("processorChain", IProcessor.class);
        assertNotNull(chain, "ProcessorChain should be loaded");
        assertTrue(chain instanceof ProcessorChain, "Should be ProcessorChain instance");
    }
    
    @Test
    void windowEngineAppShouldUseProcessorChain() {
        assertNotNull(windowEngineApp, "WindowEngineApp should be available");
        
        DataPoint testData = createTestDataPoint();
        
        assertDoesNotThrow(() -> {
            windowEngineApp.process(testData).block();
        }, "WindowEngineApp should process data without error");
    }
    
    private DataPoint createTestDataPoint() {
        return new DataPoint(
            new com.otel.gateway.domain.model.WindowKey("test-key"),
            System.currentTimeMillis(),
            java.util.Map.of("trace_id", "test-123")
        );
    }
}
```

**Step 2: Run test to verify it fails**

Run: `mvn test -Dtest=ProcessorAutoConfigurationIntegrationTest -q`

Expected:
```
[ERROR] No qualifying bean of type 'IProcessor<DataPoint>'
```

**Step 3: Create ProcessorAutoConfiguration**

Create: `src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java`

```java
package com.otel.gateway.config;

import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.app.processor.SessionWindowProcessor;
import com.otel.gateway.app.window.IWindower;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import java.util.List;

/**
 * Processor自动配置
 *
 * <p>配置Processor链和相关Bean，支持Spring自动注入。</p>
 */
@Configuration
public class ProcessorAutoConfiguration {

    /**
     * 配置SessionWindowProcessor
     *
     * @param windower 窗口计算器
     * @return SessionWindowProcessor实例
     */
    @Bean
    @ConditionalOnMissingBean
    public SessionWindowProcessor sessionWindowProcessor(IWindower windower) {
        return new SessionWindowProcessor(windower);
    }

    /**
     * 配置ProcessorChain
     *
     * <p>自动注入所有IProcessor<DataPoint>类型的Bean，按顺序组装成链。</p>
     *
     * @param processors 所有Processor Bean
     * @return ProcessorChain实例
     */
    @Bean
    @ConditionalOnMissingBean(name = "processorChain")
    public IProcessor<DataPoint> processorChain(List<IProcessor<DataPoint>> processors) {
        return new ProcessorChain<>(processors);
    }
}
```

**Step 4: Run test to verify it passes**

Run: `mvn test -Dtest=ProcessorAutoConfigurationIntegrationTest -q`

Expected: PASS (all 4 tests pass)

**Step 5: Format code and commit**

Run: `mvn spotless:apply`

Run:
```bash
git add src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java
git add src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationIntegrationTest.java
git commit -m "feat(config): add ProcessorAutoConfiguration for Spring integration"
```

---

## Task 6: Verify All Existing Tests Pass

**Files:**
- None (verification task)

**Step 1: Run all window-related tests**

Run: `mvn test -Dtest=*Window*Test -q`

Expected: All tests PASS including:
- SessionWindowerTest
- WindowEngineAppTest
- ProcessorChainTest
- SessionWindowProcessorTest
- ProcessorAutoConfigurationIntegrationTest

**Step 2: Run all processor-related tests**

Run: `mvn test -Dtest=*Processor*Test -q`

Expected: All tests PASS

**Step 3: Run all app tests**

Run: `mvn test -Dtest=com.otel.gateway.app.* -q`

Expected: All tests PASS

**Step 4: Run full test suite**

Run: `mvn test -q`

Expected: All tests PASS

**Step 5: Performance check (optional)**

Run: `mvn test -Dtest=SessionWindowerTest -q`

Verify: Test execution time is within 5% of baseline (before changes)

**Step 6: Final commit if all pass**

If all tests pass, commit any minor adjustments:

Run:
```bash
git add -A
git commit -m "test: verify all tests pass with ProcessorChain pattern"
```

---

## Task 7: Update Documentation

**Files:**
- Modify: `AGENTS.md`
- Create: `docs/plans/README.md` (if not exists)

**Step 1: Update AGENTS.md with Processor pattern**

Add to AGENTS.md after the window section:

```markdown
## Processor Chain Pattern

Gateway使用Processor链式模式处理数据点：

```java
IProcessor<DataPoint> chain = new ProcessorChain<>(
    List.of(
        new SessionWindowProcessor(windower),
        new BatchProcessor(...),
        new ExportProcessor(exporter)
    )
);
```

**核心接口**:
- `IProcessor<T>`: 统一处理器接口
- `ProcessorChain<T>`: 处理器链
- `SessionWindowProcessor`: 会话窗口适配器

**优势**:
- ✅ 灵活组装多个处理器
- ✅ 每个Processor可独立测试
- ✅ 支持配置化组装
- ✅ 保持SessionWindower的A+B→C逻辑不变

**测试**:
```bash
mvn test -Dtest=*Processor*Test
```
```

**Step 2: Create architecture diagram (optional)**

Create: `docs/architecture/processor-chain.md`

```markdown
# Processor Chain Architecture

## Data Flow

```
DataPoint → ProcessorChain → SessionWindowProcessor → BatchProcessor → ExportProcessor → Void
```

## Component Responsibilities

- **IProcessor<T>**: 统一处理器接口
- **ProcessorChain<T>**: 顺序执行多个Processor
- **SessionWindowProcessor**: 适配IWindower为Processor
- **WindowEngineApp**: 使用Processor链处理数据

## Key Design Decisions

1. **保持不变**: SessionWindower的A+B→C状态机逻辑
2. **适配器模式**: SessionWindowProcessor包装SessionWindower
3. **依赖注入**: Spring自动注入所有IProcessor<DataPoint> beans
4. **不可变性**: ProcessorChain使用不可变List
```

**Step 3: Commit documentation**

Run:
```bash
git add AGENTS.md docs/architecture/processor-chain.md
git commit -m "docs: add Processor chain pattern documentation"
```

---

## Task 8: Code Quality Checks

**Files:**
- None (verification task)

**Step 1: Run Checkstyle**

Run: `mvn checkstyle:check`

Expected: No violations

**Step 2: Run Spotless check**

Run: `mvn spotless:check`

Expected: No formatting issues

**Step 3: Apply Spotless if needed**

Run: `mvn spotless:apply`

**Step 4: Run dependency check**

Run: `mvn dependency:tree | grep -i reactor`

Expected: Reactor 3.6.7 (already in project)

**Step 5: Final commit**

Run:
```bash
git add -A
git commit -m "style: apply code formatting and quality checks"
```

---

## Verification Checklist

Before marking this plan complete, verify:

- [ ] All new files created with correct package structure
- [ ] All tests pass (mvn test)
- [ ] Checkstyle passes (mvn checkstyle:check)
- [ ] Spotless passes (mvn spotless:check)
- [ ] SessionWindower logic unchanged (verify by comparing git diff)
- [ ] No compilation warnings
- [ ] Documentation updated
- [ ] Integration tests pass
- [ ] Performance impact < 5%

## Summary

This implementation:

1. ✅ **Adds Processor chain pattern** without modifying SessionWindower
2. ✅ **Maintains A+B→C logic** completely unchanged
3. ✅ **Enables flexibility** - easy to add new processors
4. ✅ **Improves testability** - each processor independently testable
5. ✅ **Follows TDD** - tests written first
6. ✅ **Frequent commits** - each task committed separately
7. ✅ **Zero breaking changes** - all existing tests pass

**Expected Benefits:**
- Flexibility: Easy to insert filtering, batch processing, etc.
- Testability: Each processor has isolated tests
- Maintainability: Clear separation of concerns
- Extensibility: New processors via configuration

**Files Modified:**
- `src/main/java/com/otel/gateway/app/window/WindowEngineApp.java`
- `src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java`

**Files Added:**
- `src/main/java/com/otel/gateway/app/processor/IProcessor.java`
- `src/main/java/com/otel/gateway/app/processor/ProcessorChain.java`
- `src/main/java/com/otel/gateway/app/processor/SessionWindowProcessor.java`
- `src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java`
- `src/test/java/com/otel/gateway/app/processor/IProcessorTest.java`
- `src/test/java/com/otel/gateway/app/processor/ProcessorChainTest.java`
- `src/test/java/com/otel/gateway/app/processor/SessionWindowProcessorTest.java`
- `src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationIntegrationTest.java`

---

**Plan complete and saved to `docs/plans/2026-02-14-processor-chain-pattern.md`**

**Two execution options:**

**1. Subagent-Driven (this session)** - I dispatch fresh subagent per task, review between tasks, fast iteration

**2. Parallel Session (separate)** - Open new session with executing-plans, batch execution with checkpoints

**Which approach?**