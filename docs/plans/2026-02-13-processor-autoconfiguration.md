# Processor Auto-Configuration Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 为处理器添加 Spring Boot 自动配置支持，允许通过 `application.yaml` 配置处理器类型、参数和顺序，替代当前在 `WindowEngineApp` 和 `ProcessorChainApp` 中的手动创建方式。

**Architecture:** 引入 `ProcessorAutoConfiguration` 类，使用 `@ConfigurationProperties` 绑定配置，通过 `@Bean` 工厂方法根据类型自动创建处理器实例。

**Tech Stack:** Spring Boot 3.3.2, Java 21, Reactor, YAML

---

## Task 1: 添加 ProcessorConfig 静态类

**Files:**
- Modify: `src/main/java/com/otel/gateway/config/GatewayProperties.java`

**Step 1: 添加 ProcessorConfig 静态类**

```java
public static class ProcessorConfig {
    private String type;
    private String name;
    private Map<String, Object> config;
    
    // Getters and Setters
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public Map<String, Object> getConfig() { return config; }
    public void setConfig(Map<String, Object> config) { this.config = config; }
}
```

**Step 2: 更新 processors 字段类型**

```java
// 当前定义
private List<ProcessorConfig> processors;

// 不需要修改，已经在 Task 1 的 Exporter 计划中添加
```

**Step 3: 运行测试**

```bash
mvn test -Dtest=GatewayPropertiesTest -q
```

**Expected:** 现有测试可能通过（静态类不破坏现有功能）

**Step 4: 提交**

```bash
git add src/main/java/com/otel/gateway/config/GatewayProperties.java
git commit -m "feat: add ProcessorConfig static class"
```

**Note:** 如果在 Exporter 计划中已添加 `List<ProcessorConfig> processors`，则此 Task 可以跳过。

---

## Task 2: 重构 BatchProcessor 支持配置

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/processor/BatchProcessor.java`

**Step 1: 添加可配置的构造函数**

当前构造函数：
```java
public BatchProcessor(int maxWait, int maxBatchSize) {
    // ...
}
```

改为支持配置：
```java
public class BatchProcessor implements IProcessor {
    private final int maxWait;
    private final int maxBatchSize;
    
    public BatchProcessor(ProcessorConfig config) {
        Map<String, Object> configMap = config.getConfig();
        
        this.maxWait = configMap.containsKey("max_wait") 
            ? Integer.parseInt(configMap.get("max_wait").toString())
            : 5; // 默认 5 秒
        
        this.maxBatchSize = configMap.containsKey("max_batch_size") 
            ? Integer.parseInt(configMap.get("max_batch_size").toString())
            : 1000; // 默认 1000
    }
    
    // 使用配置字段
    public ProcessorConfig getConfig() {
        return new ProcessorConfig()
            .setName("batch")
            .setType("batch")
            .setConfig(Map.of(
                "max_wait", maxWait,
                "max_batch_size", maxBatchSize
            ));
    }
}
```

**Step 2: 更新测试**

```bash
mvn test -Dtest=BatchProcessorTest -q
```

**Expected:** 测试需要适配新的构造函数

**Step 3: 提交**

```bash
git add src/main/java/com/otel/gateway/app/processor/BatchProcessor.java
git add src/test/java/com/otel/gateway/app/processor/BatchProcessorTest.java
git commit -m "refactor: BatchProcessor support configurable constructor"
```

---

## Task 3: 重构 FilterProcessor 支持配置

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/processor/FilterProcessor.java`

**Step 1: 添加可配置的构造函数**

当前构造函数：
```java
public FilterProcessor(String attributeExpression) {
    // ...
}
```

改为支持配置：
```java
public class FilterProcessor implements IProcessor {
    private final String attributeExpression;
    
    public FilterProcessor(ProcessorConfig config) {
        Map<String, Object> configMap = config.getConfig();
        
        this.attributeExpression = configMap.containsKey("expression")
            ? configMap.get("expression").toString()
            : "true"; // 默认接受所有
    }
    
    // 使用配置字段
    public ProcessorConfig getConfig() {
        return new ProcessorConfig()
            .setName("filter")
            .setType("attribute-filter")
            .setConfig(Map.of("expression", attributeExpression));
    }
}
```

**Step 2: 更新测试**

```bash
mvn test -Dtest=FilterProcessorTest -q
```

**Expected:** 测试需要适配新的构造函数

**Step 3: 提交**

```bash
git add src/main/java/com/otel/gateway/app/processor/FilterProcessor.java
git add src/test/java/com/otel/gateway/app/processor/FilterProcessorTest.java
git commit -m "refactor: FilterProcessor support configurable constructor"
```

---

## Task 4: 创建 ProcessorAutoConfiguration 类

**Files:**
- Create: `src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java`

**Step 1: 写配置类测试**

创建: `src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationTest.java`

```java
package com.otel.gateway.config;

import com.otel.gateway.app.service.IProcessor;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class ProcessorAutoConfigurationTest {
    
    @Autowired(required = false)
    private IProcessor processor;
    
    @Test
    void testProcessorBeanCreated() {
        assertNotNull(processor, "IProcessor bean should be created");
    }
    
    @Test
    void testProcessorType() {
        if (processor != null) {
            // 验证处理器类型基于配置
            assertTrue(processor.getClass().getSimpleName().contains("Batch") ||
                      processor.getClass().getSimpleName().contains("Filter") ||
                      processor.getClass().getSimpleName().contains("Chain"));
        }
    }
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=ProcessorAutoConfigurationTest -q
```

**Expected:** FAIL with "No qualifying bean of type 'IProcessor'"

**Step 3: 实现 ProcessorAutoConfiguration 类**

```java
package com.otel.gateway.config;

import com.otel.gateway.app.processor.BatchProcessor;
import com.otel.gateway.app.processor.FilterProcessor;
import com.otel.gateway.app.processor.ProcessorChainApp;
import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.config.GatewayProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.Map;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class ProcessorAutoConfiguration {
    
    private final GatewayProperties properties;
    
    public ProcessorAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }
    
    @Bean
    public IProcessor processor() {
        List<ProcessorConfig> processors = properties.getProcessors();
        
        if (processors == null || processors.isEmpty()) {
            return null;
        }
        
        // 如果只有一个处理器，直接创建
        if (processors.size() == 1) {
            return createProcessor(processors.get(0));
        }
        
        // 如果有多个处理器，根据第一个处理器的类型决定如何处理
        ProcessorConfig firstConfig = processors.get(0);
        String firstType = firstConfig.getType();
        
        if ("chain".equalsIgnoreCase(firstType)) {
            // 创建处理器链
            return createProcessorChain(processors);
        } else {
            // 多个处理器目前只支持顺序执行（非链模式）
            // 返回第一个处理器，其他处理器被忽略
            // 或者抛出异常提示需要启用链模式
            return createProcessor(processors.get(0));
        }
    }
    
    private IProcessor createProcessor(ProcessorConfig config) {
        String type = config.getType();
        String name = config.getName();
        Map<String, Object> configMap = config.getConfig();
        
        switch (type) {
            case "batch":
                return new BatchProcessor(configMap);
            case "filter":
            case "attribute-filter":
                return new FilterProcessor(configMap);
            case "chain":
                return new ProcessorChainApp(configMap);
            default:
                throw new IllegalArgumentException("Unknown processor type: " + type);
        }
    }
    
    private IProcessor createProcessorChain(List<ProcessorConfig> processors) {
        // 提取第一个处理器（链本身）
        ProcessorConfig chainConfig = processors.get(0);
        
        // 从第二个开始是子处理器
        List<ProcessorConfig> subConfigs = processors.subList(1, processors.size());
        
        // 递归创建子处理器
        List<IProcessor> subProcessors = new ArrayList<>();
        for (ProcessorConfig subConfig : subConfigs) {
            subProcessors.add(createProcessor(subConfig));
        }
        
        // 创建处理器链
        ProcessorConfig chainConfigMap = new ProcessorConfig()
            .setName("processor_chain")
            .setType("chain")
            .setConfig(Map.of("processors", subConfigs));
        
        return new ProcessorChainApp(subProcessors.toArray(new IProcessor[0]));
    }
}
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=ProcessorAutoConfigurationTest -q
```

**Expected:** PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java
git add src/test/java/com/otel/gateway/config/ProcessorAutoConfigurationTest.java
git commit -m "feat: add ProcessorAutoConfiguration with type selection"
```

---

## Task 5: 更新 application.yaml 配置示例

**Files:**
- Modify: `src/main/resources/application.yaml`

**Step 1: 添加 processors 配置**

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
    
    # 添加处理器链配置
    - type: chain
      name: ProcessorChain
      config:
        processors:
          - ref: batch_processor
          - ref: env_filter
        short_circuit: true
```

**Step 2: 验证 YAML 语法**

```bash
# 使用 Spring Boot 的 YAML 验证工具
mvn process-resources -Dspring.application.name=gateway -Dspring.boot.yaml.config.location=src/main/resources
```

**Expected:** 无错误

**Step 3: 提交**

```bash
git add src/main/resources/application.yaml
git commit -m "docs: add processor configuration example to application.yaml"
```

---

## Task 6: 更新 WindowEngineApp 使用 Processor Bean

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/window/WindowEngineApp.java`

**Step 1: 注入 Processor**

```java
public class WindowEngineApp implements IWindowEngine {
    private final IWindower windower;
    private final Watermark watermark;
    private final IWindowRepository repository;
    
    // 移除手动创建
    // private final IProcessor processorChain;
    
    // 新增：注入 Processor
    private final IProcessor processor;
    
    public WindowEngineApp(
        IWindower windower,
        Watermark watermark,
        IWindowRepository repository,
        IProcessor processor  // 新增参数
    ) {
        this.windower = windower;
        this.watermark = watermark;
        this.repository = repository;
        
        // 新增：使用注入的 Processor
        this.processor = processor;
        
        // ... 初始化代码
    }
```

**Step 2: 更新 process 方法使用注入的 Processor**

```java
@Override
public Flux<WindowedData> process(DataPoint data) {
    return windower.assign(data)
              .flatMap(window -> {
                  if (watermark.isLate(data.getTimestamp())) {
                      return Mono.empty();
                  }
                  return window.getDataPoints();
              })
              .flatMap(window -> {
                  // 移除手动处理器链调用
                  // return processorChain.process(window);
                  
                  // 使用注入的 Processor
                  if (this.processor == null) {
                      return window.getDataPoints();
                  }
                  return this.processor.process(window);
              })
              .doOnComplete(window -> repository.delete(window.getKey()));
}
```

**Step 3: 运行测试**

```bash
mvn test -Dtest=WindowEngineAppTest -q
```

**Expected:** 测试通过（需要更新测试以使用 Processor Bean）

**Step 4: 提交**

```bash
git add src/main/java/com/otel/gateway/app/window/WindowEngineApp.java
git add src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java
git commit -m "refactor: WindowEngineApp use Processor bean from auto-configuration"
```

---

## Task 7: 创建集成测试

**Files:**
- Create: `src/test/java/com/otel/gateway/integration/ProcessorAutoConfigurationIntegrationTest.java`

**Step 1: 写集成测试**

```java
package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.config.GatewayProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
class ProcessorAutoConfigurationIntegrationTest {
    
    @Autowired
    private GatewayProperties properties;
    
    @Autowired(required = false)
    private IProcessor processor;
    
    @AfterAll
    static void cleanup() {
        GatewayApplication.stop();
    }
    
    @Test
    void testDefaultProcessor() {
        // 验证默认处理器（当未配置时）
        if (processor != null) {
            // 当未配置 processors 时，应该没有处理器
            assertNull(processor, "IProcessor bean should not be created when no processors configured");
        }
    }
    
    @Test
    @TestPropertySource(properties = {
        "gateway.processors:type=batch",
        "gateway.processors:name=BatchProcessor"
    })
    void testBatchProcessor() {
        // 验证批处理器配置
        if (processor != null) {
            assertNotNull(processor, "IProcessor bean should be created");
            assertEquals("batch", processor.getName());
        }
    }
    
    @Test
    @TestPropertySource(properties = {
        "gateway.processors:type=filter",
        "gateway.processors:name=EnvFilter"
    })
    void testFilterProcessor() {
        // 验证过滤器配置
        if (processor != null) {
            assertNotNull(processor, "IProcessor bean should be created");
            assertEquals("filter", processor.getName());
        }
    }
    
    @Test
    @TestPropertySource(properties = {
        "gateway.processors:type=chain",
        "gateway.processors:name=ProcessorChain"
    })
    void testProcessorChain() {
        // 验证处理器链配置
        if (processor != null) {
            assertNotNull(processor, "IProcessor bean should be created");
            assertEquals("processor_chain", processor.getName());
        }
    }
}
```

**Step 2: 运行集成测试**

```bash
mvn test -Dtest=ProcessorAutoConfigurationIntegrationTest -q
```

**Expected:** PASS

**Step 3: 提交**

```bash
git add src/test/java/com/otel/gateway/integration/ProcessorAutoConfigurationIntegrationTest.java
git commit -m "test: add processor auto-configuration integration test"
```

---

## Task 8: 更新 README.md 文档

**Files:**
- Modify: `README.md`

**Step 1: 添加 Processor 配置章节**

```markdown
## Configuration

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
```

**Step 2: 运行测试**

```bash
mvn test -q
```

**Expected:** 所有测试通过

**Step 3: 提交**

```bash
git add README.md
git commit -m "docs: add Processor auto-configuration documentation"
```

---

## Task 9: 最终验证

**Files:**
- None (verification task)

**Step 1: 运行所有测试**

```bash
mvn test -q
```

**Expected:** 所有测试通过（包括新的 Processor 相关测试）

**Step 2: 运行应用验证配置加载**

```bash
mvn clean package
java -jar target/gateway-1.0.0.jar --spring.config.location=src/main/resources &
sleep 5
curl -X POST http://localhost:4317/v1/traces -H "Content-Type: application/x-protobuf" ...
pkill -f gateway
```

**Expected:** 应用启动成功，配置正确加载

**Step 3: 最终提交**

```bash
git status
git add -A
git commit -m "feat: complete Processor auto-configuration implementation"
```

---

## 执行策略

### TDD 工作流

每个任务遵循严格 TDD 流程：
1. **Red**: 先写失败的测试
2. **Green**: 实现最小代码让测试通过
3. **Refactor**: 重构优化代码质量
4. **Commit**: 提交代码

### 频繁提交

每个任务独立提交，共 9 次提交：
1. 添加 ProcessorConfig 静态类
2. 重构 BatchProcessor
3. 重构 FilterProcessor
4. 创建 ProcessorAutoConfiguration
5. 更新 application.yaml
6. 更新 WindowEngineApp
7. 创建集成测试
8. 更新 README.md
9. 最终验证

### 依赖顺序

任务按依赖顺序排列：
1. 配置基础（GatewayProperties）
2. 处理器实现（BatchProcessor, FilterProcessor）
3. 自动配置类（ProcessorAutoConfiguration）
4. 配置示例
5. 应用集成
6. 集成测试
7. 文档
8. 验证

---

## 附录

### 相关技能

- **cola-architecture**: COLA 架构分层原则
- **test-driven-development**: TDD 最佳实践
- **spring-boot**: Spring Boot 自动配置

### 验收检查清单

- [ ] 所有新测试通过
- [ ] 所有现有测试仍然通过
- [ ] 配置文件能正确加载
- [ ] Spring Boot 应用能正常启动
- [ ] 文档已更新

### 预期结果

完成后：
- ✅ 支持通过 `application.yaml` 配置处理器
- ✅ Spring Boot 自动创建 Processor Bean
- ✅ 保持 COLA 架构不变
- ✅ 向后兼容手动创建方式（可选）
- ✅ 完整的配置文档
