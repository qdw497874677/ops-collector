# Spring Boot Configuration Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task.

**Goal:** 添加Spring Boot配置支持，使`config/application.yaml`配置文件能够被实际读取和使用，替代当前的手动组装方式。

**Architecture:** 引入Spring Boot自动配置机制，使用`@ConfigurationProperties`绑定YAML配置，通过`@Bean`工厂方法创建组件，保持COLA架构分层不变。

**Tech Stack:** Spring Boot 3.x, SnakeYAML, Spring Cloud Context, Java 21

---

## Task 1: 添加Spring Boot依赖到pom.xml

**Files:**
- Modify: `pom.xml`

**Step 1: 添加Spring Boot BOM和依赖**

```xml
<properties>
    <!-- 现有属性 -->
    <spring-boot.version>3.3.2</spring-boot.version>
</properties>

<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-dependencies</artifactId>
            <version>${spring-boot.version}</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <!-- Spring Boot Starter -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter</artifactId>
    </dependency>
    
    <!-- 配置处理器 -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-configuration-processor</artifactId>
        <optional>true</optional>
    </dependency>
    
    <!-- 验证器 -->
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-validation</artifactId>
    </dependency>
</dependencies>
```

**Step 2: 验证依赖**

运行: `mvn dependency:tree | grep spring-boot`
Expected: 输出包含spring-boot-starter

**Step 3: 编译验证**

运行: `mvn compile -q`
Expected: 编译成功，无错误

**Step 4: 提交**

```bash
git add pom.xml
git commit -m "feat: add Spring Boot 3.3.2 dependencies"
```

---

## Task 2: 创建GatewayProperties配置类

**Files:**
- Create: `src/main/java/com/otel/gateway/config/GatewayProperties.java`

**Step 1: 写配置类测试**

创建: `src/test/java/com/otel/gateway/config/GatewayPropertiesTest.java`

```java
package com.otel.gateway.config;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class GatewayPropertiesTest {
    
    @Autowired(required = false)
    private GatewayProperties properties;
    
    @Test
    void testPropertiesLoaded() {
        assertNotNull(properties, "GatewayProperties should be loaded");
    }
    
    @Test
    void testReceiverConfiguration() {
        if (properties != null && properties.getReceivers() != null) {
            assertNotNull(properties.getReceivers().getOtlp(), 
                "OTLP receiver config should exist");
            assertEquals(4317, properties.getReceivers().getOtlp().getGrpc().getPort());
        }
    }
}
```

**Step 2: 运行测试验证失败**

运行: `mvn test -Dtest=GatewayPropertiesTest -q`
Expected: FAIL with "class GatewayProperties not found"

**Step 3: 实现GatewayProperties类**

```java
package com.otel.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import java.util.List;

@Component
@ConfigurationProperties(prefix = "gateway")
public class GatewayProperties {
    
    private ReceiversConfig receivers;
    private WindowConfig window;
    private WalConfig wal;
    private List<ProcessorConfig> processors;
    private List<ExporterConfig> exporters;
    
    // Getters and Setters
    public ReceiversConfig getReceivers() { return receivers; }
    public void setReceivers(ReceiversConfig receivers) { this.receivers = receivers; }
    
    public WindowConfig getWindow() { return window; }
    public void setWindow(WindowConfig window) { this.window = window; }
    
    public WalConfig getWal() { return wal; }
    public void setWal(WalConfig wal) { this.wal = wal; }
    
    public List<ProcessorConfig> getProcessors() { return processors; }
    public void setProcessors(List<ProcessorConfig> processors) { this.processors = processors; }
    
    public List<ExporterConfig> getExporters() { return exporters; }
    public void setExporters(List<ExporterConfig> exporters) { this.exporters = exporters; }
    
    // 内部配置类
    public static class ReceiversConfig {
        private OtlpConfig otlp;
        // getters/setters
        public OtlpConfig getOtlp() { return otlp; }
        public void setOtlp(OtlpConfig otlp) { this.otlp = otlp; }
    }
    
    public static class OtlpConfig {
        private GrpcConfig grpc;
        private HttpConfig http;
        // getters/setters
        public GrpcConfig getGrpc() { return grpc; }
        public void setGrpc(GrpcConfig grpc) { this.grpc = grpc; }
        public HttpConfig getHttp() { return http; }
        public void setHttp(HttpConfig http) { this.http = http; }
    }
    
    public static class GrpcConfig {
        private int port = 4317;
        // getter/setter
        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }
    }
    
    public static class HttpConfig {
        private int port = 4318;
        // getter/setter
        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }
    }
    
    public static class WindowConfig {
        private WindowEngineConfig engine;
        // getters/setters
        public WindowEngineConfig getEngine() { return engine; }
        public void setEngine(WindowEngineConfig engine) { this.engine = engine; }
    }
    
    public static class WindowEngineConfig {
        private String type = "session";
        private SessionConfig session;
        private WatermarkConfig watermark;
        // getters/setters
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public SessionConfig getSession() { return session; }
        public void setSession(SessionConfig session) { this.session = session; }
        public WatermarkConfig getWatermark() { return watermark; }
        public void setWatermark(WatermarkConfig watermark) { this.watermark = watermark; }
    }
    
    public static class SessionConfig {
        private String gap = "60s";
        private String maxDuration = "3600s";
        // getters/setters
        public String getGap() { return gap; }
        public void setGap(String gap) { this.gap = gap; }
        public String getMaxDuration() { return maxDuration; }
        public void setMaxDuration(String maxDuration) { this.maxDuration = maxDuration; }
    }
    
    public static class WatermarkConfig {
        private String allowedLateness = "60s";
        // getter/setter
        public String getAllowedLateness() { return allowedLateness; }
        public void setAllowedLateness(String allowedLateness) { this.allowedLateness = allowedLateness; }
    }
    
    public static class WalConfig {
        private ReceiveConfig receive;
        // getter/setter
        public ReceiveConfig getReceive() { return receive; }
        public void setReceive(ReceiveConfig receive) { this.receive = receive; }
    }
    
    public static class ReceiveConfig {
        private String type = "memory";
        private int bufferSize = 100000;
        // getters/setters
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public int getBufferSize() { return bufferSize; }
        public void setBufferSize(int bufferSize) { this.bufferSize = bufferSize; }
    }
    
    public static class ProcessorConfig {
        private String type;
        private String name;
        // getters/setters
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
    }
    
    public static class ExporterConfig {
        private String type;
        private String endpoint;
        // getters/setters
        public String getType() { return type; }
        public void setType(String type) { this.type = type; }
        public String getEndpoint() { return endpoint; }
        public void setEndpoint(String endpoint) { this.endpoint = endpoint; }
    }
}
```

**Step 4: 运行测试验证通过**

运行: `mvn test -Dtest=GatewayPropertiesTest -q`
Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/config/GatewayProperties.java
git add src/test/java/com/otel/gateway/config/GatewayPropertiesTest.java
git commit -m "feat: add GatewayProperties with @ConfigurationProperties"
```

---

## Task 3: 创建主应用类GatewayApplication

**Files:**
- Create: `src/main/java/com/otel/gateway/GatewayApplication.java`
- Move: `config/application.yaml` -> `src/main/resources/application.yaml`

**Step 1: 写应用启动测试**

创建: `src/test/java/com/otel/gateway/GatewayApplicationTest.java`

```java
package com.otel.gateway;

import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import static org.junit.jupiter.api.Assertions.*;

class GatewayApplicationTest {
    
    @Test
    void testApplicationStarts() {
        // 验证应用能够启动（不抛出异常）
        assertDoesNotThrow(() -> {
            new SpringApplicationBuilder(GatewayApplication.class)
                .properties("spring.main.web-application-type=none")
                .run();
        });
    }
}
```

**Step 2: 移动配置文件到正确位置**

运行: 
```bash
mkdir -p src/main/resources
mv config/application.yaml src/main/resources/
```

**Step 3: 运行测试验证失败**

运行: `mvn test -Dtest=GatewayApplicationTest -q`
Expected: FAIL with "class GatewayApplication not found"

**Step 4: 实现GatewayApplication类**

```java
package com.otel.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;

@SpringBootApplication
public class GatewayApplication {
    
    private static ConfigurableApplicationContext context;
    
    public static void main(String[] args) {
        context = SpringApplication.run(GatewayApplication.class, args);
    }
    
    public static void stop() {
        if (context != null) {
            SpringApplication.exit(context, () -> 0);
        }
    }
}
```

**Step 5: 运行测试验证通过**

运行: `mvn test -Dtest=GatewayApplicationTest -q`
Expected: PASS

**Step 6: 提交**

```bash
git add src/main/java/com/otel/gateway/GatewayApplication.java
git add src/test/java/com/otel/gateway/GatewayApplicationTest.java
git add src/main/resources/application.yaml
git rm config/application.yaml
git commit -m "feat: add Spring Boot application class and move config"
```

---

## Task 4: 创建WindowAutoConfiguration自动配置类

**Files:**
- Create: `src/main/java/com/otel/gateway/config/WindowAutoConfiguration.java`

**Step 1: 写配置类测试**

创建: `src/test/java/com/otel/gateway/config/WindowAutoConfigurationTest.java`

```java
package com.otel.gateway.config;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.Watermark;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;

@SpringBootTest
class WindowAutoConfigurationTest {
    
    @Autowired(required = false)
    private IWindower windower;
    
    @Autowired(required = false)
    private Watermark watermark;
    
    @Test
    void testWindowerBeanCreated() {
        assertNotNull(windower, "IWindower bean should be created");
    }
    
    @Test
    void testWatermarkBeanCreated() {
        assertNotNull(watermark, "Watermark bean should be created");
    }
}
```

**Step 2: 运行测试验证失败**

运行: `mvn test -Dtest=WindowAutoConfigurationTest -q`
Expected: FAIL with "No qualifying bean of type 'IWindower'"

**Step 3: 实现WindowAutoConfiguration类**

```java
package com.otel.gateway.config;

import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.app.window.SessionWindower;
import com.otel.gateway.app.window.Watermark;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class WindowAutoConfiguration {
    
    private final GatewayProperties properties;
    
    public WindowAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }
    
    @Bean
    public Watermark watermark() {
        var allowedLateness = Duration.parse(
            properties.getWindow().getEngine().getWatermark().getAllowedLateness()
        );
        return new Watermark(allowedLateness);
    }
    
    @Bean
    public IWindower sessionWindower(Watermark watermark) {
        var sessionConfig = properties.getWindow().getEngine().getSession();
        var gap = Duration.parse(sessionConfig.getGap());
        var maxDuration = Duration.parse(sessionConfig.getMaxDuration());
        
        return new SessionWindower(gap, maxDuration);
    }
}
```

**Step 4: 运行测试验证通过**

运行: `mvn test -Dtest=WindowAutoConfigurationTest -q`
Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/config/WindowAutoConfiguration.java
git add src/test/java/com/otel/gateway/config/WindowAutoConfigurationTest.java
git commit -m "feat: add WindowAutoConfiguration with @Bean factory methods"
```

---

## Task 5: 更新SessionWindower支持配置参数

**Files:**
- Modify: `src/main/java/com/otel/gateway/app/window/SessionWindower.java`

**Step 1: 更新构造函数**

找到现有构造函数：
```java
// 当前可能有默认构造函数
public SessionWindower() {
    this.gap = Duration.ofSeconds(60);
    this.maxDuration = Duration.ofSeconds(3600);
}
```

修改为支持参数：
```java
public SessionWindower(Duration gap, Duration maxDuration) {
    this.gap = gap;
    this.maxDuration = maxDuration;
}
```

**Step 2: 更新现有测试以适配新构造函数**

修改: `src/test/java/com/otel/gateway/app/window/SessionWindowerTest.java`

找到使用默认构造函数的测试，更新为：
```java
// 原来
SessionWindower windower = new SessionWindower();

// 修改为
SessionWindower windower = new SessionWindower(
    Duration.ofSeconds(60), 
    Duration.ofSeconds(3600)
);
```

**Step 3: 验证测试**

运行: `mvn test -Dtest=SessionWindowerTest -q`
Expected: 所有测试通过

**Step 4: 提交**

```bash
git add src/main/java/com/otel/gateway/app/window/SessionWindower.java
git add src/test/java/com/otel/gateway/app/window/SessionWindowerTest.java
git commit -m "refactor: SessionWindower accept gap and maxDuration parameters"
```

---

## Task 6: 创建WALAutoConfiguration自动配置类

**Files:**
- Create: `src/main/java/com/otel/gateway/config/WalAutoConfiguration.java`

**Step 1: 写配置类测试**

创建: `src/test/java/com/otel/gateway/config/WalAutoConfigurationTest.java`

```java
package com.otel.gateway.config;

import com.otel.gateway.infra.wal.IWAL;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class WalAutoConfigurationTest {
    
    @Autowired(required = false)
    private IWAL wal;
    
    @Test
    void testWalBeanCreated() {
        assertNotNull(wal, "IWAL bean should be created");
    }
    
    @Test
    void testWalType() {
        if (wal != null) {
            // 根据配置验证类型
            assertTrue(wal.getClass().getSimpleName().contains("MemoryWAL") ||
                      wal.getClass().getSimpleName().contains("RedisWAL"));
        }
    }
}
```

**Step 2: 运行测试验证失败**

运行: `mvn test -Dtest=WalAutoConfigurationTest -q`
Expected: FAIL with "No qualifying bean of type 'IWAL'"

**Step 3: 实现WALAutoConfiguration类**

```java
package com.otel.gateway.config;

import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.MemoryWAL;
import com.otel.gateway.infra.wal.RedisWAL;
import com.otel.gateway.infra.wal.WALConfig;
import com.otel.gateway.infra.wal.WALFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(GatewayProperties.class)
public class WalAutoConfiguration {
    
    private final GatewayProperties properties;
    
    public WalAutoConfiguration(GatewayProperties properties) {
        this.properties = properties;
    }
    
    @Bean
    public IWAL wal() {
        var type = properties.getWal().getReceive().getType();
        var config = buildWALConfig();
        
        return WALFactory.create(
            "memory".equalsIgnoreCase(type) ? WALFactory.WALType.MEMORY : WALFactory.WALType.REDIS,
            config
        );
    }
    
    private WALConfig buildWALConfig() {
        return new WALConfig(
            properties.getWal().getReceive().getBufferSize()
        );
    }
}
```

**Step 4: 运行测试验证通过**

运行: `mvn test -Dtest=WalAutoConfigurationTest -q`
Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/config/WalAutoConfiguration.java
git add src/test/java/com/otel/gateway/config/WalAutoConfigurationTest.java
git commit -m "feat: add WalAutoConfiguration with type selection from config"
```

---

## Task 7: 创建集成测试验证端到端配置加载

**Files:**
- Create: `src/test/java/com/otel/gateway/integration/SpringConfigurationIntegrationTest.java`

**Step 1: 写集成测试**

```java
package com.otel.gateway.integration;

import com.otel.gateway.GatewayApplication;
import com.otel.gateway.app.window.IWindower;
import com.otel.gateway.config.GatewayProperties;
import com.otel.gateway.infra.wal.IWAL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;

@SpringBootTest(classes = GatewayApplication.class)
class SpringConfigurationIntegrationTest {
    
    @Autowired
    private GatewayProperties properties;
    
    @Autowired(required = false)
    private IWindower windower;
    
    @Autowired(required = false)
    private IWAL wal;
    
    @AfterAll
    static void cleanup() {
        GatewayApplication.stop();
    }
    
    @Test
    void testPropertiesLoaded() {
        assertNotNull(properties, "Properties should be loaded");
        assertNotNull(properties.getReceivers(), "Receivers config should exist");
        assertEquals(4317, properties.getReceivers().getOtlp().getGrpc().getPort());
        assertEquals(4318, properties.getReceivers().getOtlp().getHttp().getPort());
    }
    
    @Test
    void testWindowConfiguration() {
        if (windower != null) {
            // 验证窗口器已根据配置创建
            assertNotNull(properties.getWindow(), "Window config should exist");
            assertEquals("session", properties.getWindow().getEngine().getType());
        }
    }
    
    @Test
    void testWalConfiguration() {
        if (wal != null) {
            // 验证WAL已根据配置创建
            assertNotNull(properties.getWal(), "WAL config should exist");
            assertEquals("memory", properties.getWal().getReceive().getType());
        }
    }
}
```

**Step 2: 运行集成测试**

运行: `mvn test -Dtest=SpringConfigurationIntegrationTest -q`
Expected: PASS

**Step 3: 提交**

```bash
git add src/test/java/com/otel/gateway/integration/SpringConfigurationIntegrationTest.java
git commit -m "test: add Spring configuration integration test"
```

---

## Task 8: 更新README文档

**Files:**
- Modify: `README.md`

**Step 1: 添加Spring Boot配置章节**

在README.md中添加：

```markdown
## Configuration

The gateway uses Spring Boot for configuration management.

### Application Configuration

Configuration is loaded from `src/main/resources/application.yaml`:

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
```

### Running with Configuration

```bash
# Build
mvn clean package

# Run with default configuration
java -jar target/gateway-1.0.0.jar

# Run with custom configuration
java -jar target/gateway-1.0.0.jar --spring.config.location=/path/to/config/
```

### Configuration Properties

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| gateway.receivers.otlp.grpc.port | int | 4317 | OTLP gRPC port |
| gateway.receivers.otlp.http.port | int | 4318 | OTLP HTTP port |
| gateway.window.engine.session.gap | Duration | 60s | Session gap |
| gateway.window.engine.session.max_duration | Duration | 3600s | Max session duration |
| gateway.wal.receive.type | String | memory | WAL type (memory/redis) |
| gateway.wal.receive.buffer_size | int | 100000 | WAL buffer size |
```

**Step 2: 更新开发指南章节**

添加：
```markdown
## Development

### Adding New Configuration

1. Add property to `GatewayProperties.java`
2. Update `application.yaml` with default value
3. Use `@ConfigurationProperties` binding
4. Test configuration loading with unit tests

### Auto-Configuration

The gateway uses Spring Boot auto-configuration:
- `WindowAutoConfiguration`: Creates window engine beans
- `WalAutoConfiguration`: Creates WAL beans
- Add new `@Configuration` classes for additional components
```

**Step 3: 提交**

```bash
git add README.md
git commit -m "docs: add Spring Boot configuration documentation"
```

---

## Task 9: 最终验证所有测试

**Files:**
- None (verification task)

**Step 1: 运行所有测试**

运行: `mvn test -q`
Expected: 所有测试通过（包括新配置测试）

**Step 2: 检查配置绑定**

运行: `mvn clean compile spring-boot:run -Dspring-boot.run.arguments=--spring.main.web-application-type=none &`
然后按Ctrl+C停止

Expected: 应用启动无错误，配置正确加载

**Step 3: 验证YAML配置生效**

创建测试配置 `src/test/resources/application-test.yaml`:
```yaml
gateway:
  receivers:
    otlp:
      grpc:
        port: 9999
```

运行: `mvn test -Dspring.profiles.active=test -Dtest=GatewayPropertiesTest -q`
Expected: 测试能够读取自定义端口9999

**Step 4: 最终提交**

```bash
git status
git add -A
git commit -m "feat: complete Spring Boot configuration implementation"
```

---

## 执行策略

### TDD工作流

每个任务遵循严格TDD流程：
1. **Red**: 写失败的测试
2. **Green**: 实现最小代码让测试通过
3. **Refactor**: 重构代码质量
4. **Commit**: 提交代码

### 频繁提交

每个任务独立提交，共9次提交：
1. Spring Boot依赖
2. GatewayProperties
3. GatewayApplication
4. WindowAutoConfiguration
5. SessionWindower重构
6. WalAutoConfiguration
7. 集成测试
8. 文档更新
9. 最终验证

### 依赖顺序

任务按依赖顺序排列：
1. 基础设施（依赖、配置类）
2. 自动配置（Window、WAL）
3. 组件适配（SessionWindower）
4. 集成测试和文档

---

## 附录

### 相关技能

- **cola-architecture**: COLA架构分层原则
- **test-driven-development**: TDD最佳实践

### 验收检查清单

- [ ] 所有新测试通过
- [ ] 所有现有测试仍然通过
- [ ] 配置文件能正确加载
- [ ] Spring Boot应用能正常启动
- [ ] 文档已更新

### 预期结果

完成后：
- ✅ 支持通过`application.yaml`配置所有组件
- ✅ Spring Boot自动配置创建Bean
- ✅ 保持COLA架构不变
- ✅ 向后兼容手动组装方式
- ✅ 完整的配置文档
