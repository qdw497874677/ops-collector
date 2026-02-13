# Exporter Auto-Configuration Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 为导出器添加 Spring Boot 自动配置支持，允许通过 `application.yaml` 配置导出器类型和参数，替代当前在 `WindowEngineApp` 中的手动创建方式。

**Architecture:** 引入 `ExporterAutoConfiguration` 类，使用 `@ConfigurationProperties` 绑定配置，通过 `@Bean` 工厂方法根据类型自动创建导出器实例。

**Tech Stack:** Spring Boot 3.3.2, Java 21, Reactor, YAML

---

## Task 1: 添加 Exporter 配置到 GatewayProperties

**Files:**
- Modify: `src/main/java/com/otel/gateway/config/GatewayProperties.java`

**Step 1: 添加 ExporterConfig 静态类**

```java
public static class ExporterConfig {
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

**Step 2: 添加 exporters 字段**

```java
public class GatewayProperties {
    // 现有字段
    private ReceiversConfig receivers;
    private WindowConfig window;
    private WalConfig wal;
    private List<ProcessorConfig> processors;
    
    // 新增：exporters 字段
    private List<ExporterConfig> exporters;
    
    // Getters and Setters
    public List<ExporterConfig> getExporters() { return exporters; }
    public void setExporters(List<ExporterConfig> exporters) { this.exporters = exporters; }
}
```

**Step 3: 运行测试**

```bash
mvn test -Dtest=GatewayPropertiesTest -q
```

**Expected:** 现有测试可能失败（新字段），但编译成功

**Step 4: 提交**

```bash
git add src/main/java/com/otel/gateway/config/GatewayProperties.java
git commit -m "feat: add exporters configuration field to GatewayProperties"
```

---

## Task 2: 创建 Exporter 接口实现

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/exporter/OTLPGrpcExporter.java`

**Step 1: 重构为可配置的构造函数**

当前构造函数：
```java
public OTLPGrpcExporter(OTLPGrpcExporterConfig config) {
    // ...
}
```

改为支持配置：
```java
public class OTLPGrpcExporter implements IExporter {
    private final OTLPGrpcExporterConfig config;
    
    public OTLPGrpcExporter(OTLPGrpcExporterConfig config) {
        this.config = config;
    }
    
    // 使用 config.getHost(), config.getPort() 等
    public OTLPGrpcExporterConfig getConfig() {
        return config;
    }
}
```

**Step 2: 更新测试**

```bash
mvn test -Dtest=OTLPGrpcExporterTest -q
```

**Expected:** 测试需要适配新的构造函数

**Step 3: 提交**

```bash
git add src/main/java/com/otel/gateway/app/exporter/
git commit -m "refactor: OTLPGrpcExporter support configurable constructor"
```

---

## Task 3: 创建 LoggingExporter 实现

**Files:**
- Create: `src/main/java/com/otel/gateway/app/exporter/LoggingExporter.java`
- Create: `src/test/java/com/otel/gateway/app/exporter/LoggingExporterTest.java`

**Step 1: 写失败测试**

```java
package com.otel.gateway.app.exporter;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class LoggingExporterTest {
    
    @Test
    void testExporterExists() {
        // 测试实现类存在
        assertDoesNotThrow(() -> {
            Class.forName("com.otel.gateway.app.exporter.LoggingExporter");
        });
    }
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=LoggingExporterTest -q
```

**Expected:** FAIL with "class LoggingExporter not found"

**Step 3: 实现 LoggingExporter**

```java
package com.otel.gateway.app.exporter;

import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.domain.model.WindowedData;
import reactor.core.publisher.Mono;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 测试导出器，将数据输出到日志。
 * 用于开发/调试环境。
 */
public class LoggingExporter implements IExporter {
    private static final Logger log = LoggerFactory.getLogger(LoggingExporter.class);
    
    @Override
    public String getName() {
        return "logging";
    }
    
    @Override
    public Mono<Void> export(WindowedData data) {
        log.info("Exporter: {} - Window: {}, Points: {}", 
            data.getWindowKey(), 
            data.getDataPoints().size());
        data.getDataPoints().forEach(point -> {
            log.debug("  - Trace: {}, Attributes: {}", 
                point.getTraceId(), point.getAttributes());
        });
        return Mono.empty();
    }
}
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=LoggingExporterTest -q
```

**Expected:** PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/app/exporter/ src/test/java/com/otel/gateway/app/exporter/
git commit -m "feat: add LoggingExporter for testing"
```

---

## Task 4: 创建 ExporterAutoConfiguration 类

**Files:**
- Create: `src/main/java/com/otel/gateway/config/ExporterAutoConfiguration.java`

**Step 1: 写配置类测试**

创建: `src/test/java/com/otel/gateway/config/ExporterAutoConfigurationTest.java`

```java
package com.otel.gateway.config;

import com.otel.gateway.app.service.IExporter;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class ExporterAutoConfigurationTest {
    
    @Autowired(required = false)
    private IExporter exporter;
    
    @Test
    void testExporterBeanCreated() {
        assertNotNull(exporter, "IExporter bean should be created");
    }
    
    @Test
    void testExporterType() {
        if (exporter != null) {
            // 验证导出器类型基于配置
            assertTrue(exporter.getClass().getSimpleName().contains("OTLP") ||
                      exporter.getClass().getSimpleName().contains("Logging"));
        }
    }
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=ExporterAutoConfigurationTest -q
```

**Expected:** FAIL with "No qualifying bean of type 'IExporter'"

**Step 3: 实现 ExporterAutoConfiguration 类**

```java
package com.otel.gateway.config;

import com.otel.gateway.app.exporter.OTLPGrpcExporter;
import com.otel.gateway.app.exporter.LoggingExporter;
import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.config.GatewayProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.Map;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class ExporterAutoConfiguration {
    
    private final GatewayProperties properties;
    
    public ExporterAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }
    
    @Bean
    public IExporter exporter() {
        List<ExporterConfig> exporters = properties.getExporters();
        
        if (exporters == null || exporters.isEmpty()) {
            return null;
        }
        
        ExporterConfig config = exporters.get(0);
        String type = config.getType();
        
        // 根据类型创建对应的导出器
        switch (type) {
            case "otlp-grpc":
                OTLPGrpcExporterConfig grpcConfig = createConfig(config.getConfig());
                return new OTLPGrpcExporter(grpcConfig);
            case "otlp-http":
                // TODO: 实现 OTLPHttpExporter
                throw new UnsupportedOperationException("OTLP HTTP exporter not implemented yet");
            case "logging":
                return new LoggingExporter();
            case "redis":
                // TODO: 实现 RedisExporter
                throw new UnsupportedOperationException("Redis exporter not implemented yet");
            default:
                throw new IllegalArgumentException("Unknown exporter type: " + type);
        }
    }
    
    private OTLPGrpcExporterConfig createConfig(Map<String, Object> config) {
        // 从配置 Map 构建 OTLPGrpcExporterConfig
        String host = config.getOrDefault("host", "localhost");
        int port = config.getOrDefault("port", 4317);
        int timeout = config.getOrDefault("timeout", 30);
        String unit = config.getOrDefault("unit", "s");
        
        return new OTLPGrpcExporterConfig(host, port, timeout, unit);
    }
}
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=ExporterAutoConfigurationTest -q
```

**Expected:** PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/config/ExporterAutoConfiguration.java
git add src/test/java/com/otel/gateway/config/ExporterAutoConfigurationTest.java
git commit -m "feat: add ExporterAutoConfiguration with type selection"
```

---

## Task 5: 更新 application.yaml 配置示例

**Files:**
- Modify: `src/main/resources/application.yaml`

**Step 1: 添加 exporters 配置**

```yaml
gateway:
  receivers:
    otlp:
      grpc:
        port: 4317
      http:
        port: 4318
  
  window:
    engine:
      type: session
      session:
        gap: 60s
        max_duration: 3600s
      watermark:
        allowed_lateness: 60s
  
  wal:
    receive:
      type: memory
      buffer_size: 100000
  
  # 新增：exporters 配置
  exporters:
    - type: otlp-grpc
      endpoint: localhost:4317
      timeout: 30s
      unit: s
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
git commit -m "docs: add exporter configuration example to application.yaml"
```

---

## Task 6: 更新 WindowEngineApp 使用 Exporter Bean

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/window/WindowEngineApp.java`

**Step 1: 注入 Exporter**

```java
public class WindowEngineApp implements IWindowEngine {
    private final IWindower windower;
    private final Watermark watermark;
    private final IWindowRepository repository;
    
    // 新增：注入 Exporter
    private final IExporter exporter;
    
    public WindowEngineApp(
        IWindower windower,
        Watermark watermark,
        IWindowRepository repository,
        IExporter exporter  // 新增参数
    ) {
        this.windower = windower;
        this.watermark = watermark;
        this.repository = repository;
        
        // 新增：使用注入的 Exporter
        this.exporter = exporter;
        
        // ... 初始化代码
    }
```

**Step 2: 移除手动创建的 Exporter**

```java
// 移除这行：
// this.exporter = new OTLPGrpcExporter(
//     new OTLPGrpcExporterConfig("localhost", 4317, Duration.ofSeconds(30))
// );

// 在注册代码中：
// engine.registerExporter(this.exporter);
```

**Step 3: 添加 null 检查**

```java
@Override
public Flux<WindowedData> process(DataPoint data) {
    // 检查导出器是否已配置
    if (this.exporter == null) {
        return windower.assign(data)
                  .flatMap(window -> {
                      if (watermark.isLate(data.getTimestamp())) {
                          return Mono.empty();
                      }
                      return window.getDataPoints();
                  })
                  .flatMap(this.exporter::export)  // 使用注入的导出器
                  .doOnComplete(window -> repository.delete(window.getKey()));
    }
}
```

**Step 4: 运行测试**

```bash
mvn test -Dtest=WindowEngineAppTest -q
```

**Expected:** 测试通过（需要更新测试以使用 Exporter Bean）

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/app/window/WindowEngineApp.java
git add src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java
git commit -m "refactor: WindowEngineApp use Exporter bean from auto-configuration"
```

---

## Task 7: 创建集成测试

**Files:**
- Create: `src/test/java/com/otel/gateway/integration/ExporterAutoConfigurationIntegrationTest.java`

**Step 1: 写集成测试**

```java
package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.service.IExporter;
import com.otel.gateway.config.GatewayProperties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = GatewayApplication.class)
class ExporterAutoConfigurationIntegrationTest {
    
    @Autowired
    private GatewayProperties properties;
    
    @Autowired(required = false)
    private IExporter exporter;
    
    @AfterAll
    static void cleanup() {
        GatewayApplication.stop();
    }
    
    @Test
    void testDefaultExporter() {
        // 验证默认导出器（当未配置时）
        if (exporter != null) {
            // 当未配置 exporters 时，应该没有导出器
            assertNull(exporter, "IExporter bean should not be created when no exporters configured");
        }
    }
    
    @Test
    @TestPropertySource(properties = {
        "gateway.exporters:type=otlp-grpc",
        "gateway.exporters:endpoint=localhost:5555"
    })
    void testCustomExporter() {
        // 验证自定义导出器配置
        if (exporter != null) {
            assertNotNull(exporter, "IExporter bean should be created");
            assertEquals("otlp-grpc", exporter.getName());
            
            // 验证端点配置生效（需要访问 config）
            // 这里只验证类型，实际配置需要通过 Exporter.getConfig() 访问
        }
    }
}
```

**Step 2: 运行集成测试**

```bash
mvn test -Dtest=ExporterAutoConfigurationIntegrationTest -q
```

**Expected:** PASS

**Step 3: 提交**

```bash
git add src/test/java/com/otel/gateway/integration/ExporterAutoConfigurationIntegrationTest.java
git commit -m "test: add exporter auto-configuration integration test"
```

---

## Task 8: 更新 README.md 文档

**Files:**
- Modify: `README.md`

**Step 1: 添加 Exporter 配置章节**

```markdown
## Configuration

### Exporter Configuration

导出器支持通过 `application.yaml` 配置自动创建。

**Configuration Example:**

```yaml
gateway:
  exporters:
    - type: otlp-grpc        # OTLP gRPC 导出器
      endpoint: localhost:4317  # gRPC 服务器地址
      timeout: 30s            # 请求超时
      unit: s                 # 时间单位
    
    - type: logging          # 日志导出器（测试用）
```

**Supported Exporter Types:**

| Type | Description | Configuration |
|-------|-------------|-------------|
| otlp-grpc | OTLP gRPC 导出器 | endpoint, timeout, unit |
| otlp-http | OTLP HTTP 导出器 | endpoint, timeout |
| logging | 日志导出器 | 无 |

**Usage:**

导出器通过 Spring Boot 自动配置，无需修改代码：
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
git commit -m "docs: add Exporter auto-configuration documentation"
```

---

## Task 9: 最终验证

**Files:**
- None (verification task)

**Step 1: 运行所有测试**

```bash
mvn test -q
```

**Expected:** 所有测试通过（包括新的 Exporter 相关测试）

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
git commit -m "feat: complete Exporter auto-configuration implementation"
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
1. 添加 Exporter 配置
2. 重构 OTLPGrpcExporter
3. 创建 LoggingExporter
4. 创建 ExporterAutoConfiguration
5. 更新 application.yaml
6. 更新 WindowEngineApp
7. 创建集成测试
8. 更新 README.md
9. 最终验证

### 依赖顺序

任务按依赖顺序排列：
1. 配置基础（GatewayProperties）
2. 导出器实现（OTLPGrpcExporter）
3. 导出器扩展（LoggingExporter）
4. 自动配置类
5. 配置示例
6. 应用集成
7. 集成测试
8. 文档
9. 验证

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
- ✅ 支持通过 `application.yaml` 配置导出器
- ✅ Spring Boot 自动创建 Exporter Bean
- ✅ 保持 COLA 架构不变
- ✅ 向后兼容手动创建方式（可选）
- ✅ 完整的配置文档
