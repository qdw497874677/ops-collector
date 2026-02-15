# OTel Collector 可借鉴设计分析

> **分析日期**: 2026-02-14  
> **基于**: OpenTelemetry Collector 架构深度分析  
> **目标**: 明确可借鉴设计和实施路径

---

## 📋 执行摘要

通过深入分析OpenTelemetry Collector官方实现，识别出**7个高价值可借鉴设计**，按优先级排序：

| 优先级 | 设计 | 收益 | 复杂度 | 工作量 |
|--------|------|------|--------|--------|
| **P0** | Processor链式模式 | ⭐⭐⭐⭐⭐ | ⭐⭐⭐ | 2-3天 |
| **P0** | 批处理机制 | ⭐⭐⭐⭐⭐ | ⭐⭐⭐⭐ | 3-5天 |
| **P1** | 配置驱动组装 | ⭐⭐⭐⭐ | ⭐⭐⭐⭐ | 5-7天 |
| **P1** | 稳定性分级 | ⭐⭐⭐ | ⭐ | 1天 |
| **P2** | WAL Extension模式 | ⭐⭐⭐⭐ | ⭐⭐⭐ | 3-4天 |
| **P2** | 指标暴露 | ⭐⭐⭐⭐ | ⭐⭐ | 2天 |
| **P3** | Connector机制 | ⭐⭐⭐ | ⭐⭐⭐⭐ | 4-5天 |

**核心发现**: Processor链式模式+批处理机制可立即实施，预期提升吞吐2-5倍。

---

## 🔥 优先级P0：Processor链式模式

### 当前Gateway状态

**问题**: 硬编码处理流程，无法灵活插入逻辑

```java
// src/main/java/com/otel/gateway/app/window/WindowEngineApp.java
public class WindowEngineApp implements IWindowEngine {
    private final IWindower windower;
    private final IExporter exporter;
    
    public Mono<Void> process(DataPoint dp) {
        // ❌ 硬编码流程：窗口 → 导出
        return windower.computeWindow(dp)
            .flatMap(window -> exporter.export(window));
        // 无法插入：过滤、批处理、聚合等逻辑
    }
}
```

**痛点**:
- 添加新处理逻辑需修改`WindowEngineApp`
- 无法根据环境动态启用/禁用处理步骤
- 测试困难（无法mock单个处理步骤）

### OTel Collector实现

**设计**: Consumer接口链式处理

```go
// consumer/consumer.go
type Traces interface {
    Capabilities() Capabilities
    ConsumeTraces(ctx context.Context, td ptrace.Traces) error
}

// processor/batchprocessor.go
type BatchProcessor struct {
    next consumer.Traces  // 下一个处理器
}

func (p *BatchProcessor) ConsumeTraces(ctx, td) error {
    // 1. 批处理逻辑
    batched := p.batch(td)
    
    // 2. 转发给下一个
    return p.next.ConsumeTraces(ctx, batched)
}
```

**优势**:
- ✅ 单向数据流，清晰易懂
- ✅ 支持动态组装（配置文件定义）
- ✅ 每个Processor可独立测试
- ✅ 支持可选的`MutatesData`声明

### 借鉴方案

#### 第1步：定义统一Processor接口

```java
// src/main/java/com/otel/gateway/app/processor/IProcessor.java
package com.otel.gateway.app.processor;

import reactor.core.publisher.Mono;

/**
 * 统一处理器接口，支持链式处理
 * @param <T> 输入输出类型（支持流式转换）
 */
public interface IProcessor<T> {
    
    /**
     * 处理数据并返回结果
     */
    Mono<T> process(T input);
    
    /**
     * 处理器能力声明
     */
    default Capabilities getCapabilities() {
        return new Capabilities(false);
    }
    
    /**
     * 能力描述
     */
    record Capabilities(
        boolean mutatesData  // 是否修改输入数据
    ) {}
}
```

#### 第2步：实现Processor链

```java
// src/main/java/com/otel/gateway/app/processor/ProcessorChain.java
package com.otel.gateway.app.processor;

import reactor.core.publisher.Mono;
import java.util.List;

/**
 * 处理器链，支持顺序执行多个Processor
 */
public class ProcessorChain<T> implements IProcessor<T> {
    
    private final List<IProcessor<T>> processors;
    
    public ProcessorChain(List<IProcessor<T>> processors) {
        this.processors = List.copyOf(processors);
    }
    
    @Override
    public Mono<T> process(T input) {
        Mono<T> result = Mono.just(input);
        
        for (IProcessor<T> processor : processors) {
            result = result.flatMap(processor::process);
        }
        
        return result;
    }
    
    @Override
    public Capabilities getCapabilities() {
        boolean mutates = processors.stream()
            .anyMatch(p -> p.getCapabilities().mutatesData());
        return new Capabilities(mutates);
    }
}
```

#### 第3步：重构SessionWindower

```java
// src/main/java/com/otel/gateway/app/window/SessionWindower.java (修改前)
public class SessionWindower implements IWindower {
    public Mono<Window> computeWindow(DataPoint dp) { ... }
}

// src/main/java/com/otel/gateway/app/processor/SessionWindowProcessor.java (修改后)
package com.otel.gateway.app.processor;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.domain.model.Window;
import reactor.core.publisher.Mono;

/**
 * 会话窗口处理器，实现IProcessor接口
 */
public class SessionWindowProcessor implements IProcessor<DataPoint> {
    
    private final IWindower windower;
    
    public SessionWindowProcessor(IWindower windower) {
        this.windower = windower;
    }
    
    @Override
    public Mono<DataPoint> process(DataPoint dp) {
        // 计算窗口
        return windower.computeWindow(dp)
            .map(window -> {
                // 将窗口信息附加到DataPoint
                return dp.withWindow(window);
            });
    }
}
```

#### 第4步：更新WindowEngineApp

```java
// src/main/java/com/otel/gateway/app/window/WindowEngineApp.java
package com.otel.gateway.app.window;

import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.domain.model.DataPoint;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class WindowEngineApp implements IWindowEngine {
    
    private final IProcessor<DataPoint> processorChain;
    
    public WindowEngineApp(List<IProcessor<DataPoint>> processors) {
        this.processorChain = new ProcessorChain<>(processors);
    }
    
    @Override
    public Mono<Void> process(DataPoint dp) {
        return processorChain.process(dp)
            .then();  // 返回Mono<Void>
    }
}
```

#### 第5步：Spring自动配置

```java
// src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java
package com.otel.gateway.config;

import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.SessionWindowProcessor;
import com.otel.gateway.app.window.IWindower;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class ProcessorAutoConfiguration {
    
    @Bean
    @ConditionalOnMissingBean
    public SessionWindowProcessor sessionWindowProcessor(IWindower windower) {
        return new SessionWindowProcessor(windower);
    }
    
    // ProcessorChain会自动注入所有IProcessor<DataPoint> beans
    // Spring会按@Order排序（如果有）
}
```

### 实施步骤

**Day 1: 接口定义**
- [ ] 创建`IProcessor<T>`接口
- [ ] 创建`ProcessorChain<T>`实现
- [ ] 单元测试验证链式调用

**Day 2: 重构核心组件**
- [ ] 重构`SessionWindower` → `SessionWindowProcessor`
- [ ] 更新`WindowEngineApp`使用Processor链
- [ ] 验证现有测试通过

**Day 3: 配置与集成**
- [ ] 创建`ProcessorAutoConfiguration`
- [ ] 集成测试端到端流程
- [ ] 性能基准测试

### 验收标准

- [ ] 所有现有测试通过
- [ ] 可以轻松插入新Processor（如过滤）
- [ ] Processor链支持配置化组装
- [ ] 性能无明显下降（<5%）

### 预期收益

- ✅ **灵活性**: 新增处理逻辑无需修改核心类
- ✅ **可测试性**: 每个Processor独立测试
- ✅ **可维护性**: 清晰的数据流动路径
- ✅ **可扩展性**: 支持动态组装

---

## 🔥 优先级P0：批处理机制

### 当前Gateway状态

**问题**: 每个DataPoint立即处理，高频调用开销大

```java
// src/main/java/com/otel/gateway/app/window/WindowEngineApp.java
public Mono<Void> process(DataPoint dp) {
    // ❌ 每个dp都触发窗口计算和导出
    return windower.computeWindow(dp)
        .flatMap(window -> exporter.export(window));
}

// 问题：
// 1. 高频调用：每秒1000个dp = 1000次窗口计算
// 2. 网络开销：每次导出可能只包含少量数据
// 3. 内存碎片：频繁创建小对象
```

### OTel Collector实现

**设计**: 超时+量级双重触发

```go
// processor/batchprocessor/batchprocessor.go
type BatchProcessor struct {
    timeout       time.Duration
    maxSize       int
    buffer        []pdata.Metrics
    next          consumer.Metrics
    trigger       chan struct{}
}

func (p *BatchProcessor) ConsumeMetrics(ctx, md) error {
    // 1. 加入缓冲区
    p.buffer = append(p.buffer, md)
    
    // 2. 检查量级阈值
    if len(p.buffer) >= p.maxSize {
        return p.flush(ctx)
    }
    
    // 3. 启动超时触发器
    select {
    case <-p.trigger:
        // 已有触发器在运行
    case <-time.After(p.timeout):
        return p.flush(ctx)
    }
    
    return nil
}

func (p *BatchProcessor) flush(ctx) error {
    batch := p.buffer
    p.buffer = nil
    
    // 发送批处理数据
    return p.next.ConsumeMetrics(ctx, batch)
}
```

**关键配置**:
```yaml
processors:
  batch:
    timeout: 5s              # 超时触发
    max_batch_size: 10000    # 量级触发
    max_queue_size: 10000    # 队列限制
```

### 借鉴方案

#### 第1步：定义批处理接口

```java
// src/main/java/com/otel/gateway/app/processor/BatchProcessor.java
package com.otel.gateway.app.processor;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 批处理器，累积数据到阈值后触发处理
 */
public class BatchProcessor<T> implements IProcessor<T> {
    
    private final Duration timeout;
    private final int maxSize;
    private final IProcessor<List<T>> next;
    
    public BatchProcessor(Duration timeout, int maxSize, IProcessor<List<T>> next) {
        this.timeout = timeout;
        this.maxSize = maxSize;
        this.next = next;
    }
    
    private final List<T> buffer = new ArrayList<>();
    private final AtomicBoolean flushing = new AtomicBoolean(false);
    
    @Override
    public synchronized Mono<T> process(T input) {
        // 1. 加入缓冲区
        buffer.add(input);
        
        // 2. 检查是否需要flush
        if (buffer.size() >= maxSize) {
            return flushInternal().thenReturn(input);
        }
        
        // 3. 启动超时触发器
        if (flushing.compareAndSet(false, true)) {
            Mono.delay(timeout)
                .flatMap(t -> flushInternal())
                .subscribe();
        }
        
        return Mono.just(input);
    }
    
    private synchronized Mono<Void> flushInternal() {
        if (buffer.isEmpty()) {
            flushing.set(false);
            return Mono.empty();
        }
        
        List<T> batch = List.copyOf(buffer);
        buffer.clear();
        flushing.set(false);
        
        return next.process(batch);
    }
}
```

#### 第2步：集成到Processor链

```java
// src/main/java/com/otel/gateway/app/window/WindowEngineApp.java
@Component
public class WindowEngineApp implements IWindowEngine {
    
    private final IProcessor<DataPoint> processorChain;
    
    public WindowEngineApp(
            IWindower windower,
            IExporter exporter,
            @Value("${gateway.processor.batch.enabled:true}") boolean batchEnabled,
            @Value("${gateway.processor.batch.timeout:5s}") Duration timeout,
            @Value("${gateway.processor.batch.max-size:10000}") int maxSize) {
        
        // 单个处理器
        IProcessor<DataPoint> windowProcessor = new SessionWindowProcessor(windower);
        IProcessor<DataPoint> exportProcessor = new ExportProcessor(exporter);
        
        if (batchEnabled) {
            // 包装为批处理
            IProcessor<List<DataPoint>> batchNext = batch -> {
                // 批量导出
                return Flux.fromIterable(batch)
                    .flatMap(exportProcessor::process)
                    .then();
            };
            
            BatchProcessor<DataPoint> batchProcessor = 
                new BatchProcessor<>(timeout, maxSize, batchNext);
            
            this.processorChain = new ProcessorChain<>(List.of(
                windowProcessor,
                batchProcessor
            ));
        } else {
            this.processorChain = new ProcessorChain<>(List.of(
                windowProcessor,
                exportProcessor
            ));
        }
    }
}
```

#### 第3步：配置文件

```yaml
# src/main/resources/application.yaml
gateway:
  processor:
    batch:
      enabled: true
      timeout: 5s
      max-size: 10000
```

### 实施步骤

**Day 1-2: 批处理器实现**
- [ ] 实现`BatchProcessor<T>`类
- [ ] 单元测试验证触发逻辑
- [ ] 并发测试验证线程安全

**Day 3: 集成与配置**
- [ ] 集成到`WindowEngineApp`
- [ ] 添加配置属性
- [ ] 集成测试验证端到端流程

**Day 4-5: 性能优化与测试**
- [ ] JMH基准测试对比
- [ ] 调优timeout和maxSize
- [ ] 压力测试验证吞吐提升

### 验收标准

- [ ] JMH基准测试显示吞吐提升≥2倍
- [ ] 延迟增加<10%（p99）
- [ ] 内存使用无明显增长
- [ ] 支持配置开关（可禁用）

### 预期收益

- ✅ **吞吐量**: 预期提升2-5倍
- ✅ **网络效率**: 减少网络调用次数
- ✅ **CPU效率**: 减少上下文切换
- ✅ **可配置**: 灵活调整批处理参数

---

## 🔥 优先级P1：配置驱动组装

### 当前Gateway状态

**问题**: 处理器链硬编码，调整需重新编译

```java
// ❌ 硬编码组装
@Component
public class WindowEngineApp {
    public WindowEngineApp(IWindower windower, IExporter exporter) {
        this.processorChain = new ProcessorChain<>(List.of(
            new SessionWindowProcessor(windower),
            new BatchProcessor(...),
            new ExportProcessor(exporter)
        ));
        // 想要调整顺序或添加新处理器？重新编译！
    }
}
```

### OTel Collector实现

**设计**: YAML配置文件驱动组装

```yaml
# otel-collector-config.yaml
receivers:
  otlp:
    protocols:
      grpc:

processors:
  batch:
    timeout: 5s
  filter:
    expression: trace_id in ["abc", "def"]

exporters:
  logging:
    loglevel: debug

service:
  pipelines:
    traces:
      receivers: [otlp]
      processors: [batch, filter]  # ← 配置驱动
      exporters: [logging]
```

**启动流程**:
```go
// config/config.go
func (cfg *Config) Build() (*Service, error) {
    // 1. 解析配置
    factories := cfg.GetFactories()
    
    // 2. 根据配置创建组件
    processors := make([]Processor, 0)
    for _, procCfg := range cfg.Service.Pipelines[0].Processors {
        factory := factories.Processors[procCfg.Type()]
        proc := factory.Create(procCfg)
        processors = append(processors, proc)
    }
    
    // 3. 组装Pipeline
    return NewService(processors)
}
```

### 借鉴方案

#### 第1步：定义配置模型

```java
// src/main/java/com/otel/gateway/config/ProcessorConfig.java
package com.otel.gateway.config;

import java.time.Duration;
import java.util.Map;

public class ProcessorConfig {
    private String type;
    private String name;
    private Map<String, Object> properties;
    
    // getters/setters
    public String getType() { return type; }
    public void setType(String type) { this.type = type; }
    
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }
    
    public Map<String, Object> getProperties() { return properties; }
    public void setProperties(Map<String, Object> properties) { 
        this.properties = properties; 
    }
}

// src/main/java/com/otel/gateway/config/PipelineConfig.java
package com.otel.gateway.config;

import java.util.List;

public class PipelineConfig {
    private List<String> processors;
    private List<String> exporters;
    
    // getters/setters
    public List<String> getProcessors() { return processors; }
    public void setProcessors(List<String> processors) { 
        this.processors = processors; 
    }
    
    public List<String> getExporters() { return exporters; }
    public void setExporters(List<String> exporters) { 
        this.exporters = exporters; 
    }
}

// src/main/java/com/otel/gateway/config/GatewayPipelineProperties.java
package com.otel.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import java.util.List;

@Component
@ConfigurationProperties(prefix = "gateway.pipeline")
public class GatewayPipelineProperties {
    
    private List<ProcessorConfig> processors;
    private List<PipelineConfig> pipelines;
    
    // getters/setters
    public List<ProcessorConfig> getProcessors() { return processors; }
    public void setProcessors(List<ProcessorConfig> processors) { 
        this.processors = processors; 
    }
    
    public List<PipelineConfig> getPipelines() { return pipelines; }
    public void setPipelines(List<PipelineConfig> pipelines) { 
        this.pipelines = pipelines; 
    }
}
```

#### 第2步：创建Processor工厂

```java
// src/main/java/com/otel/gateway/app/processor/ProcessorFactory.java
package com.otel.gateway.app.processor;

import com.otel.gateway.config.ProcessorConfig;
import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.exporter.IExporter;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.util.Map;

@Component
public class ProcessorFactory {
    
    private final IWindower windower;
    private final IExporter exporter;
    
    public ProcessorFactory(IWindower windower, IExporter exporter) {
        this.windower = windower;
        this.exporter = exporter;
    }
    
    public IProcessor<?> create(ProcessorConfig config) {
        return switch (config.getType()) {
            case "session-window" -> createSessionWindow(config);
            case "batch" -> createBatch(config);
            case "export" -> createExport(config);
            default -> throw new IllegalArgumentException(
                "Unknown processor type: " + config.getType());
        };
    }
    
    private IProcessor<?> createSessionWindow(ProcessorConfig config) {
        return new SessionWindowProcessor(windower);
    }
    
    private IProcessor<?> createBatch(ProcessorConfig config) {
        Map<String, Object> props = config.getProperties();
        Duration timeout = Duration.parse((String) props.get("timeout"));
        int maxSize = (Integer) props.get("max-size");
        
        IProcessor<List<DataPoint>> next = batch -> Flux.fromIterable(batch)
            .flatMap(dp -> exporter.export(dp))
            .then();
        
        return new BatchProcessor<>(timeout, maxSize, next);
    }
    
    private IProcessor<?> createExport(ProcessorConfig config) {
        return new ExportProcessor(exporter);
    }
}
```

#### 第3步：配置驱动组装

```java
// src/main/java/com/otel/gateway/config/PipelineAutoConfiguration.java
package com.otel.gateway.config;

import com.otel.gateway.app.processor.IProcessor;
import com.otel.gateway.app.processor.ProcessorChain;
import com.otel.gateway.app.processor.ProcessorFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import java.util.List;
import java.util.stream.Collectors;

@Configuration
@EnableConfigurationProperties(GatewayPipelineProperties.class)
public class PipelineAutoConfiguration {
    
    @Bean
    public ProcessorChain<?> processorChain(
            GatewayPipelineProperties properties,
            ProcessorFactory factory) {
        
        // 获取第一个pipeline的处理器配置
        PipelineConfig pipeline = properties.getPipelines().get(0);
        
        // 根据配置创建处理器
        List<IProcessor<?>> processors = pipeline.getProcessors().stream()
            .map(name -> properties.getProcessors().stream()
                .filter(p -> p.getName().equals(name))
                .findFirst()
                .orElseThrow())
            .map(factory::create)
            .collect(Collectors.toList());
        
        return new ProcessorChain<>(processors);
    }
}
```

#### 第4步：配置文件

```yaml
# src/main/resources/application.yaml
gateway:
  pipeline:
    processors:
      - type: session-window
        name: sessioner
        properties:
          gap: 60s
          max-duration: 3600s
      
      - type: batch
        name: batcher
        properties:
          timeout: 5s
          max-size: 10000
      
      - type: export
        name: exporter
    
    pipelines:
      - processors: [sessioner, batcher, exporter]
```

### 实施步骤

**Day 1-2: 配置模型**
- [ ] 定义配置类
- [ ] 单元测试配置绑定
- [ ] 验证YAML解析

**Day 3-4: Processor工厂**
- [ ] 实现`ProcessorFactory`
- [ ] 支持所有现有Processor
- [ ] 单元测试创建逻辑

**Day 5-6: 集成测试**
- [ ] 实现配置驱动组装
- [ ] 集成测试端到端流程
- [ ] 文档更新

**Day 7: 文档与验收**
- [ ] 更新README
- [ ] 添加配置示例
- [ ] 验收测试

### 验收标准

- [ ] 修改YAML即可调整Processor顺序
- [ ] 添加新Processor无需修改Java代码
- [ ] 支持Processor属性配置
- [ ] 向后兼容（无配置时使用默认）

### 预期收益

- ✅ **灵活性**: 零代码修改调整管道
- ✅ **可维护性**: 配置即文档
- ✅ **可测试性**: 支持多环境配置
- ✅ **可扩展性**: 新Processor自动支持

---

## 🔥 优先级P1：稳定性分级

### 当前Gateway状态

**问题**: 无法区分API稳定性级别

```java
// ❌ 无稳定性标记
public class ExperimentalWindower implements IWindower {
    // 这是实验性的吗？生产可用吗？
    // API变更会破坏用户代码吗？
}
```

### OTel Collector实现

**设计**: 明确的稳定性级别

```go
// component/stability.go
type StabilityLevel int

const (
    StabilityLevelUndefined
    StabilityLevelUnmaintained
    StabilityLevelDeprecated
    StabilityLevelDevelopment
    StabilityLevelAlpha
    StabilityLevelBeta
    StabilityLevelStable  // ← 生产可用
)

// factory/factory.go
type Factory interface {
    CreateTraces(...) (Traces, error)
    TracesStabilityLevel() StabilityLevel
}
```

**API演进策略**:
- **Development**: 早期开发，不稳定
- **Alpha**: 实验性，可能breaking changes
- **Beta**: 功能完整，可能小幅调整
- **Stable**: 生产级，向后兼容

### 借鉴方案

#### 第1步：定义稳定性级别

```java
// src/main/java/com/otel/gateway/app/StabilityLevel.java
package com.otel.gateway.app;

/**
 * API稳定性级别
 */
public enum StabilityLevel {
    /**
     * 早期开发，不稳定
     */
    DEVELOPMENT,
    
    /**
     * 实验性，可能breaking changes
     */
    ALPHA,
    
    /**
     * 功能完整，可能小幅调整
     */
    BETA,
    
    /**
     * 生产可用，向后兼容
     */
    STABLE
}
```

#### 第2步：定义注解

```java
// src/main/java/com/otel/gateway/app/ComponentStability.java
package com.otel.gateway.app;

import org.springframework.context.annotation.Conditional;
import java.lang.annotation.*;

/**
 * 标记组件稳定性级别
 */
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Conditional(StabilityLevelCondition.class)
public @interface ComponentStability {
    
    /**
     * 稳定性级别
     */
    StabilityLevel value();
    
    /**
     * 起始版本
     */
    String since() default "";
    
    /**
     * 说明文档
     */
    String description() default "";
}
```

#### 第3步：实现条件

```java
// src/main/java/com/otel/gateway/config/StabilityLevelCondition.java
package com.otel.gateway.config;

import com.otel.gateway.app.ComponentStability;
import com.otel.gateway.app.StabilityLevel;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.core.env.Environment;

/**
 * 稳定性级别条件
 * 
 * 配置: gateway.stability.minimum-level=ALPHA
 * 则只加载ALPHA及更高级别（BETA, STABLE）的组件
 */
public class StabilityLevelCondition implements Condition {
    
    private static final String PROPERTY = "gateway.stability.minimum-level";
    private static final StabilityLevel DEFAULT = StabilityLevel.BETA;
    
    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        // 1. 获取注解
        ComponentStability annotation = metadata.getAnnotations()
            .get(ComponentStability.class)
            .synthesize();
        
        if (annotation == null) {
            return true;  // 无注解，默认加载
        }
        
        // 2. 获取配置的最低级别
        Environment env = context.getEnvironment();
        String configuredLevel = env.getProperty(PROPERTY, DEFAULT.name());
        StabilityLevel minimum = StabilityLevel.valueOf(configuredLevel);
        
        // 3. 比较级别
        StabilityLevel required = annotation.value();
        return required.ordinal() >= minimum.ordinal();
    }
}
```

#### 第4步：使用示例

```java
// src/main/java/com/otel/gateway/app/window/SessionWindower.java
@ComponentStability(
    value = StabilityLevel.BETA,
    since = "1.0.0",
    description = "会话窗口实现，基于时间间隔合并数据点"
)
public class SessionWindower implements IWindower {
    // 实现
}

// src/main/java/com/otel/gateway/app/window/ExperimentalTumblingWindower.java
@ComponentStability(
    value = StabilityLevel.ALPHA,
    since = "1.1.0",
    description = "滚动窗口实验性实现"
)
public class ExperimentalTumblingWindower implements IWindower {
    // 实验性功能
}
```

#### 第5步：配置文件

```yaml
# src/main/resources/application.yaml
gateway:
  stability:
    minimum-level: BETA  # 只加载BETA及以上组件
```

### 实施步骤

**Day 1: 实现稳定性分级**
- [ ] 定义`StabilityLevel`枚举
- [ ] 实现`@ComponentStability`注解
- [ ] 实现`StabilityLevelCondition`
- [ ] 单元测试

**验收**:
- [ ] 配置`minimum-level=ALPHA`加载所有组件
- [ ] 配置`minimum-level=STABLE`只加载STABLE组件
- [ ] 文档更新说明API演进策略

### 预期收益

- ✅ **API演进**: 清晰的演进路径
- ✅ **用户预期**: 明确的稳定性保证
- ✅ **生产安全**: 默认只使用稳定组件
- ✅ **实验友好**: 安全地实验新特性

---

## 🔥 优先级P2：WAL Extension模式

### 当前Gateway状态

**问题**: WAL直接耦合在处理流程

```java
// ❌ WAL硬编码依赖
public class WindowEngineApp {
    private final IWAL wal;  // 必须依赖
    private final IWindower windower;
    
    public Mono<Void> process(DataPoint dp) {
        return wal.append(dp)  // 必须持久化
            .then(windower.computeWindow(dp));
    }
}
```

### OTel Collector实现

**设计**: WAL作为Extension，可选依赖

```go
// extension/extension.go
type Extension interface {
    component.Component
    // 不实现consumer - 不参与数据流
}

// extension/wal/wal.go
type WALExtension struct {
    storage Storage
}

func (w *WALExtension) Start(ctx) error {
    return w.storage.Start()
}

func (w *WALExtension) Store(data) error {
    return w.storage.Write(data)
}
```

**关键**: Extension不实现Consumer接口，不参与数据流，可被Processor可选使用。

### 借鉴方案

#### 第1步：定义Extension接口

```java
// src/main/java/com/otel/gateway/infra/extension/IExtension.java
package com.otel.gateway.infra.extension;

import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextRefreshedEvent;

/**
 * 扩展接口，不参与数据流
 */
public interface IExtension extends ApplicationListener<ContextRefreshedEvent> {
    
    /**
     * 启动扩展
     */
    void onStart();
    
    /**
     * 停止扩展
     */
    void onShutdown();
    
    @Override
    default void onApplicationEvent(ContextRefreshedEvent event) {
        onStart();
    }
}
```

#### 第2步：WAL Extension实现

```java
// src/main/java/com/otel/gateway/infra/wal/WalExtension.java
package com.otel.gateway.infra.wal;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.extension.IExtension;
import com.otel.gateway.infra.wal.IWAL;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import org.springframework.stereotype.Component;

/**
 * WAL扩展，可选持久化
 */
@Component
public class WalExtension implements IExtension {
    
    private final IWAL wal;
    
    public WalExtension(IWAL wal) {
        this.wal = wal;
    }
    
    @Override
    public void onStart() {
        // 启动WAL
        wal.start();
    }
    
    @Override
    public void onShutdown() {
        // 关闭WAL
        wal.shutdown();
    }
    
    /**
     * 持久化数据点
     */
    public Mono<Void> append(DataPoint dp) {
        return wal.append(dp);
    }
    
    /**
     * 恢复数据点
     */
    public Flux<DataPoint> recover() {
        return wal.recover();
    }
    
    /**
     * 提交偏移量
     */
    public Mono<Void> commit(long offset) {
        return wal.commit(offset);
    }
}
```

#### 第3步：Processor可选使用WAL

```java
// src/main/java/com/otel/gateway/app/processor/PersistenceProcessor.java
package com.otel.gateway.app.processor;

import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.WalExtension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * 持久化处理器，可选使用WAL
 */
@Component
public class PersistenceProcessor implements IProcessor<DataPoint> {
    
    private static final Logger logger = LoggerFactory.getLogger(PersistenceProcessor.class);
    
    private final WalExtension wal;  // 可选依赖
    
    public PersistenceProcessor(@Autowired(required = false) WalExtension wal) {
        this.wal = wal;  // 可能为null
    }
    
    @Override
    public Mono<DataPoint> process(DataPoint dp) {
        if (wal == null) {
            // WAL未启用，直接返回
            return Mono.just(dp);
        }
        
        // 持久化，但失败不影响数据流
        return wal.append(dp)
            .thenReturn(dp)
            .onErrorResume(e -> {
                logger.warn("WAL append failed: {}", e.getMessage());
                return Mono.just(dp);  // 继续处理
            });
    }
}
```

### 实施步骤

**Day 1-2: Extension接口**
- [ ] 定义`IExtension`接口
- [ ] 实现`WalExtension`
- [ ] 单元测试生命周期

**Day 3-4: Processor集成**
- [ ] 实现`PersistenceProcessor`
- [ ] 支持可选WAL依赖
- [ ] 集成测试

**验收**:
- [ ] 无WAL时系统正常运行
- [ ] WAL失败不影响数据流
- [ ] 支持优雅降级

### 预期收益

- ✅ **解耦**: WAL不耦合核心流程
- ✅ **可选**: 根据环境启用/禁用
- ✅ **弹性**: WAL失败不影响主流程
- ✅ **测试**: 易于mock测试

---

## 🔥 优先级P2：指标暴露

### 当前Gateway状态

**问题**: 无法观察内部状态

```java
// ❌ 无内部指标
public class SessionWindower {
    private final ConcurrentHashMap<WindowKey, SessionState> windowContext;
    
    public Mono<Window> computeWindow(DataPoint dp) {
        // 有多少活跃窗口？
        // 创建/合并了多少次？
        // 性能如何？
    }
}
```

### OTel Collector实现

**设计**: 暴露Prometheus指标

```go
// processor/sessionprocessor/metrics.go
type Processor struct {
    sessionsCreated  prometheus.Counter
    sessionsMerged   prometheus.Counter
    activeSessions   prometheus.Gauge
}

func (p *Processor) Observe(metrics) {
    // 记录指标
    p.sessionsCreated.Inc()
    p.activeSessions.Set(float64(p.activeCount))
}
```

### 借鉴方案

#### 第1步：定义指标类

```java
// src/main/java/com/otel/gateway/app/SessionWindowMetrics.java
package com.otel.gateway.app;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

@Component
public class SessionWindowMetrics {
    
    private final Counter sessionsCreated;
    private final Counter sessionsMerged;
    private final Counter sessionsExpired;
    private final Gauge activeSessions;
    private final Counter processingTime;
    
    public SessionWindowMetrics(MeterRegistry registry) {
        this.sessionsCreated = Counter.builder("gateway.window.sessions.created")
            .description("Number of sessions created")
            .register(registry);
        
        this.sessionsMerged = Counter.builder("gateway.window.sessions.merged")
            .description("Number of sessions merged")
            .register(registry);
        
        this.sessionsExpired = Counter.builder("gateway.window.sessions.expired")
            .description("Number of sessions expired")
            .register(registry);
        
        this.activeSessions = Gauge.builder("gateway.window.sessions.active", 
                this, SessionWindowMetrics::getActiveSessionCount)
            .description("Number of active sessions")
            .register(registry);
        
        this.processingTime = Counter.builder("gateway.window.processing.time.ms")
            .description("Processing time in milliseconds")
            .register(registry);
    }
    
    private volatile int activeSessionCount = 0;
    
    public void recordSessionCreated() {
        sessionsCreated.increment();
        activeSessionCount++;
    }
    
    public void recordSessionMerged() {
        sessionsMerged.increment();
    }
    
    public void recordSessionExpired() {
        sessionsExpired.increment();
        activeSessionCount--;
    }
    
    public void recordProcessingTime(long millis) {
        processingTime.increment(millis);
    }
    
    public int getActiveSessionCount() {
        return activeSessionCount;
    }
}
```

#### 第2步：集成到SessionWindower

```java
// src/main/java/com/otel/gateway/app/window/SessionWindower.java
public class SessionWindower implements IWindower {
    
    private final SessionWindowMetrics metrics;
    
    public SessionWindower(Duration gap, Duration maxDuration, 
                          SessionWindowMetrics metrics) {
        this.gap = gap;
        this.maxDuration = maxDuration;
        this.metrics = metrics;
    }
    
    @Override
    public Mono<Window> computeWindow(DataPoint dp) {
        long start = System.currentTimeMillis();
        
        return doComputeWindow(dp)
            .doOnNext(window -> {
                if (window.isNewSession()) {
                    metrics.recordSessionCreated();
                } else if (window.isMerged()) {
                    metrics.recordSessionMerged();
                }
                
                long elapsed = System.currentTimeMillis() - start;
                metrics.recordProcessingTime(elapsed);
            });
    }
}
```

### 实施步骤

**Day 1: 指标定义**
- [ ] 定义`SessionWindowMetrics`
- [ ] 配置Micrometer
- [ ] 单元测试

**Day 2: 集成**
- [ ] 集成到`SessionWindower`
- [ ] 集成到其他组件
- [ ] 验证指标暴露

**验收**:
- [ ] 访问`/actuator/prometheus`看到指标
- [ ] Grafana仪表盘可视化
- [ ] 文档更新

### 预期收益

- ✅ **可观测性**: 实时了解内部状态
- ✅ **调试**: 快速定位问题
- ✅ **性能**: 监控性能指标
- ✅ **告警**: 基于指标告警

---

## 🔥 优先级P3：Connector机制

### 当前Gateway状态

**问题**: 无信号转换能力

```java
// ❌ 无Traces↔Metrics转换
```

### OTel Collector实现

**设计**: Connector支持信号间转换

```go
// connector/traces2metrics/connector.go
type TracesToMetrics struct {
    next consumer.Metrics
}

func (c *TracesToMetrics) ConsumeTraces(ctx, td) error {
    // 转换Traces → Metrics
    md := c.convert(td)
    return c.next.ConsumeMetrics(ctx, md)
}
```

### 借鉴方案

#### 窗口→指标转换

```java
// src/main/java/com/otel/gateway/app/connector/WindowToMetricsConnector.java
package com.otel.gateway.app.connector;

import com.otel.gateway.domain.model.Window;
import com.otel.gateway.domain.model.Metric;
import com.otel.gateway.app.processor.IProcessor;
import reactor.core.publisher.Mono;

public class WindowToMetricsConnector implements IProcessor<Window> {
    
    private final IExporter<Metric> metricsExporter;
    
    public WindowToMetricsConnector(IExporter<Metric> metricsExporter) {
        this.metricsExporter = metricsExporter;
    }
    
    @Override
    public Mono<Window> process(Window window) {
        // 转换窗口为指标
        Metric metric = Metric.builder()
            .name("session.window.duration")
            .value(window.getDuration().toMillis())
            .attributes(window.getAttributes())
            .build();
        
        // 导出指标，但继续处理窗口
        return metricsExporter.export(metric)
            .thenReturn(window);
    }
}
```

### 实施步骤

**Day 1-2: Connector实现**
- [ ] 实现`WindowToMetricsConnector`
- [ ] 定义Metric模型
- [ ] 单元测试

**Day 3-4: 集成**
- [ ] 集成到Processor链
- [ ] 集成测试
- [ ] 文档

**验收**:
- [ ] 窗口自动生成指标
- [ ] 支持多种转换策略
- [ ] 文档完整

### 预期收益

- ✅ **多信号**: 支持Traces、Metrics
- ✅ **转换**: 自动生成指标
- ✅ **灵活**: 可配置转换规则

---

## 📊 实施优先级总结

### Phase 1: 核心架构 (Week 1-2)

**目标**: 建立灵活的Processor链式架构

1. ✅ **Processor链式模式** (3天)
   - 定义`IProcessor<T>`接口
   - 实现`ProcessorChain<T>`
   - 重构`SessionWindower`
   - 更新`WindowEngineApp`

2. ✅ **稳定性分级** (1天)
   - 定义`StabilityLevel`枚举
   - 实现`@ComponentStability`注解
   - 文档更新

3. ✅ **指标暴露** (2天)
   - 定义`SessionWindowMetrics`
   - 集成到核心组件
   - 配置Prometheus

### Phase 2: 性能优化 (Week 3-4)

**目标**: 提升吞吐量和效率

4. ✅ **批处理机制** (5天)
   - 实现`BatchProcessor<T>`
   - JMH基准测试
   - 性能调优

5. ✅ **配置驱动** (7天)
   - 定义配置模型
   - 实现`ProcessorFactory`
   - 集成测试

### Phase 3: 高级特性 (Week 5-6)

**目标**: 增强可扩展性和可观测性

6. ✅ **WAL Extension** (4天)
   - 定义`IExtension`接口
   - 实现`WalExtension`
   - 可选依赖集成

7. ✅ **Connector机制** (5天)
   - 实现`WindowToMetricsConnector`
   - 支持信号转换
   - 集成测试

---

## 🎯 立即行动

### 本周任务 (Day 1-3)

**Day 1: Processor接口定义**
```bash
# 创建接口
mkdir -p src/main/java/com/otel/gateway/app/processor
touch src/main/java/com/otel/gateway/app/processor/IProcessor.java
touch src/main/java/com/otel/gateway/app/processor/ProcessorChain.java

# 单元测试
mkdir -p src/test/java/com/otel/gateway/app/processor
touch src/test/java/com/otel/gateway/app/processor/ProcessorChainTest.java
```

**Day 2: 重构SessionWindower**
```bash
# 创建Processor版本
touch src/main/java/com/otel/gateway/app/processor/SessionWindowProcessor.java
touch src/test/java/com/otel/gateway/app/processor/SessionWindowProcessorTest.java

# 验证现有测试
mvn test -Dtest=SessionWindowerTest
```

**Day 3: 更新WindowEngineApp**
```bash
# 修改使用Processor链
# src/main/java/com/otel/gateway/app/window/WindowEngineApp.java

# 集成测试
mvn test -Dtest=WindowEngineAppTest
```

### 验收标准

**Week 1结束**:
- [ ] 所有现有测试通过
- [ ] 新增Processor接口测试通过
- [ ] 性能无明显下降（<5%）
- [ ] 文档更新（AGENTS.md）

**Week 2结束**:
- [ ] 批处理机制实现
- [ ] JMH基准测试显示吞吐提升≥2倍
- [ ] 配置驱动组装完成

**Week 4结束**:
- [ ] 所有P0和P1功能完成
- [ ] 生产可用（Stable级别）
- [ ] 完整文档

---

## 📚 参考资源

### 详细分析
- [OpenTelemetry Collector 架构深度分析](./OPENTELEMETRY_COLLECTOR_ANALYSIS.md)

### 相关技能
- [cola-architecture](../skill/cola-architecture.md) - COLA架构分层
- [test-driven-development](../skill/test-driven-development.md) - TDD实践

### 官方文档
- [OTel Collector 官方文档](https://opentelemetry.io/docs/collector/)
- [组件开发指南](https://opentelemetry.io/docs/collector/creating-a-processor/)

---

*文档版本: 1.0*  
*最后更新: 2026-02-14*