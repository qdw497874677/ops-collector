# AI Agent工作指南

> 为OpenTelemetry Gateway项目中的AI智能体（Cursor、Copilot、Claude等）提供高效工作指导

---

## 📋 快速参考

### 🎯 项目信息
- **路径**: `/root/workspace/ops`
- **语言**: Java 17
- **框架**: Spring Boot 3.3.2, Reactor 3.6.7
- **架构**: COLA（Clean Object-Oriented and Layered Architecture）
- **构建工具**: Maven 3.9.8

### 🔧 核心命令速查

```bash
# 构建
mvn clean compile              # 完整编译
mvn clean package              # 打包jar

# 测试（重点）
mvn test                           # 运行所有测试
mvn test -Dtest=ClassName            # 运行单个类的所有测试
mvn test -Dtest=ClassName#method    # 运行单个测试方法
mvn test -Dtest=*IntegrationTest   # 运行所有集成测试
mvn test -Dtest=SessionWindowerTest -q  # 静默模式

# 代码质量
mvn checkstyle:check               # 检查代码风格
mvn spotless:apply                # 自动格式化代码
mvn spotless:check                 # 检查格式（不修改）

# 运行
java -jar target/gateway-1.0.0.jar
```

### 📂 核心目录结构

```
src/main/java/com/otel/gateway/
├── adapter/      # Adapter层 - OTLP接收器
├── app/          # Application层 - 处理器、窗口引擎
├── config/       # Configuration层 - Spring自动配置
├── domain/       # Domain层 - 领域模型、仓储接口
└── infra/        # Infrastructure层 - WAL实现

src/test/java/com/otel/gateway/
├── integration/  # 集成测试
└── jmh/          # JMH性能测试
```

---

## 💎 代码规范

### 命名约定

| 类型 | 约定 | 示例 |
|------|--------|--------|
| **类名** | PascalCase | `SessionWindower`, `WindowEngineApp` |
| **方法名** | camelCase | `processDataPoint`, `mergeWindows` |
| **常量** | UPPER_SNAKE_CASE | `DEFAULT_BUFFER_SIZE`, `MAX_DURATION` |
| **变量名** | camelCase | `sessionGap`, `mergedPoints` |
| **包名** | 小写点分隔 | `com.otel.gateway.app.window` |

### 导入顺序

**必须遵循以下顺序**（使用Spotless自动管理）：

1. 静态导入（单独一行）
2. 项目内部包
3. 第三方库（按字母排序）
4. Java标准库

**示例**：
```java
import static io.opentelemetry.proto.trace.v1.ResourceSpans.newBuilder;

import com.otel.gateway.app.service.IWindowEngine;
import com.otel.gateway.domain.model.DataPoint;

import io.grpc.Server;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import reactor.core.publisher.Flux;

import java.io.IOException;
import java.util.List;
```

### 代码格式化

**自动格式化**：
```bash
mvn spotless:apply    # 提交前必须运行
```

**手动格式规则**：
- **缩进**: 4空格（禁止Tab）
- **行宽**: 最大120字符
- **空行**: 方法之间1个空行，类之间2个空行
- **左大括号**: 不换行
- **右大括号**: 新行

### 类型规范

**集合必须声明接口类型**：
```java
// ✅ 正确
List<DataPoint> points = new ArrayList<>();
Map<String, Attribute> attributes = new HashMap<>();

// ❌ 错误
ArrayList<DataPoint> points = new ArrayList<>();
HashMap<String, Attribute> attributes = new HashMap<>();
```

**不可变集合**：
```java
// Domain层 getter返回不可变视图
public List<DataPoint> getDataPoints() {
    return Collections.unmodifiableList(dataPoints);
}
```

### 错误处理

**原则**：明确、可追溯、不吞并异常

```java
// ✅ 正确
try {
    byte[] data = Base64.getDecoder().decode(traceData);
    return new String(data, StandardCharsets.UTF_8);
} catch (IllegalArgumentException e) {
    logger.error("Invalid base64 trace data: {}", e.getMessage());
    throw new MetricInvalidException("Invalid trace data", e);
}

// ❌ 错误
try {
    byte[] data = Base64.getDecoder().decode(traceData);
} catch (Exception e) {
    // 不记录、不处理
}
```

**异步错误处理**：
```java
// Reactor流
dataPoint.flatMap(dp -> windowEngine.process(dp))
    .onErrorResume(e -> {
        logger.error("Processing failed for traceId: {}", dp.getTraceId(), e);
        return Mono.empty(); // 跳过失败点，继续流
    });
```

### 线程安全

**共享状态保护**：
```java
// ✅ 使用ConcurrentHashMap
private final ConcurrentHashMap<WindowKey, SessionState> windowContext = new ConcurrentHashMap<>();

// ✅ 使用CopyOnWriteArrayList（读多写少）
private final List<WindowObserver> observers = new CopyOnWriteArrayList<>();

// ❌ 避免synchronized方法（影响吞吐）
public synchronized Window merge(Window w1, Window w2) { ... }
```

**不可变对象**：
- Domain层所有字段`final`
- 使用`withXxx()`方法返回新实例
- 无setter方法

### 日志规范

**日志级别**：
```java
logger.debug("Processing data point: {}", dp);        // 调试信息
logger.info("Window merged: {}", mergedWindow);        // 重要事件
logger.warn("Session gap exceeded: {}", gap);          // 警告
logger.error("Failed to decode trace: {}", e.getMessage(), e); // 错误+堆栈
```

**禁止**：
```java
// ❌ 不要输出到控制台
System.out.println("Debug info");

// ❌ 不要使用printStackTrace
e.printStackTrace();
```

---

## 🏗️ COLA架构原则

### 四层依赖

```
Adapter → App → Domain → Infrastructure
   ↓        ↓       ↓          ↓
```

**规则**：
- **Adapter** 可以依赖 App、Domain接口
- **App** 可以依赖 Domain接口、Infrastructure实现
- **Domain** 只依赖Java标准库，不依赖框架
- **Infrastructure** 实现Domain定义的接口

**示例**：
```java
// ✅ 正确 - App层依赖Domain接口
public class WindowEngineApp implements IWindowEngine {
    private final IWindower windower;           // 接口
    private final IWindowRepository repository; // 接口
}

// ❌ 错误 - 直接依赖Domain实现
public class WindowEngineApp implements IWindowEngine {
    private final SessionWindower windower; // 实现类 - 违反依赖倒置
}
```

### 值对象设计

**Builder模式**：
```java
public class DataPoint {
    private final Map<String, Attribute> attributes;
    private final long timestamp;
    private final String traceId;

    private DataPoint(Builder builder) {
        this.attributes = Collections.unmodifiableMap(new HashMap<>(builder.attributes));
        this.timestamp = builder.timestamp;
        this.traceId = builder.traceId;
    }

    public static class Builder {
        private Map<String, Attribute> attributes = new HashMap<>();
        private long timestamp;
        private String traceId;

        public Builder withTraceId(String traceId) {
            this.traceId = traceId;
            return this;
        }

        public DataPoint build() {
            return new DataPoint(this);
        }
    }
}
```

**with方法**：
```java
// 返回新实例，不修改当前实例
public Window withAddedDataPoint(DataPoint dataPoint) {
    List<DataPoint> newPoints = new ArrayList<>(this.dataPoints);
    newPoints.add(dataPoint);
    return new Window(this.key, this.startTime, newPoints);
}
```

---

## 🔗 Processor Chain Pattern

Gateway使用Processor链式模式处理数据点：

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

---

## ✅ 质量检查清单

### 提交前必做

```bash
# 1. 格式化代码
mvn spotless:apply

# 2. 运行相关测试
mvn test -Dtest=YourClassName

# 3. 检查代码风格（可选，CI会检查）
mvn checkstyle:check

# 4. 提交
git add src/main/java/... src/test/java/...
git commit -m "feat: description"
```

### 检查项

- [ ] 无编译警告（`mvn clean compile`查看）
- [ ] 新功能有测试覆盖（单元+集成）
- [ ] 测试通过（100%相关测试）
- [ ] 遵循命名约定
- [ ] Domain对象不可变
- [ ] 日志使用SLF4J，不用System.out
- [ ] 异常处理正确（不吞并）

---

## 🧪 测试策略

### 单元测试

**命名**：`类名Test`
```java
class SessionWindowerTest {
    @Test
    @DisplayName("merge() should combine two windows")
    void mergeShouldCombineTwoWindows() { ... }
}
```

**Mock使用**：
```java
@ExtendWith(MockitoExtension.class)
class WindowEngineAppTest {
    @Mock
    private IWindower windower;

    @Test
    void processShouldCallWindower() {
        when(windower.computeWindow(any())).thenReturn(Mono.empty());
        // test
        verify(windower).computeWindow(any());
    }
}
```

### 集成测试

**命名**：以`IntegrationTest`结尾
```java
@SpringBootTest
class ProcessorAutoConfigurationIntegrationTest {
    @Autowired
    private ApplicationContext context;

    @Test
    void shouldLoadProcessorBean() {
        IProcessor processor = context.getBean(IProcessor.class);
        assertNotNull(processor);
    }
}
```

**测试环境**：
- SQLite测试：使用内存数据库（无需Docker）
- Redis测试：需要Testcontainers（环境配置跳过）

---

## 🚀 快速开始

### 新功能开发流程

1. **理解需求** → 阅读相关文档、代码
2. **写失败测试** → TDD Red
3. **实现最小代码** → 让测试通过（Green）
4. **重构优化** → 改进代码质量
5. **验证测试** → 运行相关测试
6. **提交** → 遵循commit规范

### Commit规范

```bash
# 格式
<type>(<scope>): <subject>

# 类型
feat: 新功能
fix: Bug修复
refactor: 重构
test: 测试
docs: 文档
perf: 性能优化
style: 代码风格

# 示例
feat(window): add session gap timeout
fix(processor): handle null in filter chain
refactor(domain): make Window immutable
test(adapter): add HTTP receiver integration test
```

---

## 🐛 常见问题

### 编译错误

```
[ERROR] cannot find symbol: IWindowRepository
```
**解决**：
1. 检查import是否正确（`import com.otel.gateway.domain.repository.IWindowRepository;`）
2. 确认在`pom.xml`中（应该作为项目内部类，不需要依赖）

### 测试失败

```
[FAILURE] testConcurrentDataPoint failed
Expected: 100 data points
Actual: 98 data points
```
**解决**：
1. 并发测试：增加`Thread.sleep(100)`等待异步完成
2. 检查测试数据：确认DataPoint构建正确

### Spring Boot启动失败

```
***************************
APPLICATION FAILED TO START
***************************
Description:
Parameter 0 of constructor in ... required a bean of type ... that could not be found.
```
**解决**：
1. 检查`@Autowired`字段是否都有`@Bean`创建
2. 查看`ProcessorAutoConfiguration`、`ExporterAutoConfiguration`是否正确配置

---

## 📚 核心类快速定位

| 类名 | 路径 | 验证命令 |
|-------|-------|-----------|
| SessionWindower | `app/window/SessionWindower.java` | `mvn test -Dtest=SessionWindowerTest` |
| WindowEngineApp | `app/window/WindowEngineApp.java` | `mvn test -Dtest=WindowEngineAppTest` |
| IWindowEngine | `app/window/IWindowEngine.java` | 查看JavaDoc |
| Window | `domain/model/Window.java` | `mvn test -Dtest=WindowTest` |
| DataPoint | `domain/model/DataPoint.java` | `mvn test -Dtest=DataPointTest` |
| ProcessorAutoConfiguration | `config/ProcessorAutoConfiguration.java` | `mvn test -Dtest=ProcessorAutoConfigurationTest` |

---

## 💡 总结

作为AI智能体，你的核心职责：

1. **遵循COLA架构** - 理解四层结构和依赖方向
2. **遵守代码规范** - 命名、格式、类型安全
3. **TDD开发** - 先写测试，再实现代码
4. **保证质量** - 线程安全、不可变性、错误处理
5. **验证后提交** - 运行测试、格式化、检查代码风格

**关键**：不猜测、不假设。查看代码、运行命令、基于证据工作。

---

## ⚠️ 重要约束（新增）

### Spring 框架限制

| 注解 | 限制 | 原因 |
|------|------|------|
| `@Configuration` | 不能是 final | CGLIB 代理 |
| `@ConfigurationProperties` | 不能是 final | Bean 代理 |
| `@SpringBootApplication` | 不能是 final | CGLIB 代理 |
| `@SpringBootApplication` | 需要公共构造函数 | 反射实例化 |

```java
// ❌ 错误
public final class ProcessorAutoConfiguration { }

// ✅ 正确
public class ProcessorAutoConfiguration { }
```

### Checkstyle 常量命名

```java
// ✅ 正确 - 静态常量大写
private static final Logger LOGGER = LoggerFactory.getLogger(Xxx.class);
private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

// ❌ 错误 - 小写命名
private static final Logger logger = ...;
```

### 资源管理最佳实践

```java
// ✅ 正确 - 使用连接池
try (StatefulRedisConnection<String, byte[]> conn = connectionPool.borrowObject()) {
    // 使用连接，try-with-resources 自动归还
}

// ❌ 错误 - 每次新建连接（资源泄漏）
try (StatefulRedisConnection<byte[], byte[]> conn = redisClient.connect(...)) {
    // 每次创建新连接，导致资源泄漏！
}
```

### 性能优化：去重检查

```java
// ❌ 错误 - O(n) 复杂度
context.getDataPoints().stream()
    .anyMatch(dp -> dp.getTimestamp() == data.getTimestamp());

// ✅ 正确 - O(1) 复杂度
private final ConcurrentHashMap<WindowKey, Set<String>> deduplication;

String key = data.getTimestamp() + ":" + data.getAttributes().hashCode();
Set<String> set = deduplication.computeIfAbsent(windowKey, k -> ConcurrentHashMap.newKeySet());
if (!set.add(key)) {
    return true; // 已存在
}
// 记得在窗口关闭时清理：deduplication.remove(windowKey);
```

### Docker 依赖测试

部分测试需要 Docker 环境（Testcontainers）：
- `PartitionManagerTest`
- `RedisInstanceRegistryTest`
- `WalAutoConfigurationTest`

无 Docker 环境时跳过：
```bash
mvn test -Dtest="!*PartitionManagerTest,!*RedisInstanceRegistryTest,!*WalAutoConfigurationTest"
```

---

## 🎯 代码质量优先级

### P0 - 立即修复
- 架构违规（半初始化对象、依赖倒置违反）
- 资源泄漏（连接未释放、文件未关闭）
- 线程安全（竞态条件、内存泄漏）
- 性能问题（O(n²) → O(1)）

### P1 - 本周修复
- 代码规范（Checkstyle 违规）
- 缺失文档（package-info, Javadoc）
- 命名规范（常量、参数 final）

### P2 - 下个迭代
- 代码重复（DRY 原则）
- 魔法数字（提取常量）
- 异常处理（简化、明确）

**原则**：功能正确性 > 代码美观性 > 架构健康 > 规范合规

