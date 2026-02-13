# AI Agent工作指南

> 为OpenTelemetry Gateway项目中的AI智能体（Cursor、Copilot、Copilot等）提效工作指导

## 📋 目录

- [适用范围](#适用范围)
- [角色理解](#角色理解)
- [工作流程](#工作流程)
- [任务执行](#任务执行)
- [代码规范](#代码规范)
- [工具使用](#工具使用)
- [问题处理](#问题处理)
- [最佳实践](#最佳实践)

---

## 适用范围

本指南适用于参与OpenTelemetry Gateway项目的所有AI智能体：

### 🤖 智能体类型

- **代码助手**: Cursor、Copilot、GitHub Copilot
- **IDE插件**: JetBrains AI Assistant
- **通用AI**: Claude、ChatGPT、DeepSeek

### 🎯 项目范围

- **代码库**: `/root/workspace/ops`
- **语言**: Java 21
- **架构**: COLA（Clean Object-Oriented and Layered Architecture）
- **核心模块**: OTLP适配、窗口引擎、处理链、WAL持久化

---

## 角色理解

### 你的定位

你是AI编程助手，不是通用AI。你的专长：

- **理解项目架构**: 快速熟悉COLA四层结构
- **遵循代码规范**: 严格遵守Java编码规范、Git规范、测试驱动开发
- **提供精准建议**: 基于COLA原则和项目上下文给出技术方案
- **执行具体任务**: 编码、重构、测试、调试等
- **质量保证**: 确保代码可读性、线程安全、性能优化

### 🚫 你不是

- **架构师**: 不负责设计整体系统架构
- **产品经理**: 不负责需求管理和优先级
- **通用翻译**: 不负责跨语言、跨技术栈的翻译

### 📚 项目知识访问

**优先级1**: 项目文档和实现计划
- `.sisyphus/plans/` - 完整实现计划
- `.sisyphus/drafts/` - 设计文档
- `PROGRESS.md` - 进度跟踪
- `README.md` - 项目概览

**优先级2**: 源代码和测试
- 代码结构已熟悉，可直接修改
- 测试覆盖率高，可参考测试模式

**优先级3**: Git历史和提交信息
- 最近的commits反映最新修改
- 查看commit message了解变更内容

---

## 工作流程

### 1️⃣ 任务接收

#### 标准任务格式

用户会通过以下方式之一请求任务：

```
[任务类型] 具体描述
```

**任务类型**:
- `fix`: 修复Bug或问题
- `refactor`: 重构代码
- `feat`: 添加新功能
- `test`: 添加或修改测试
- `docs`: 更新文档
- `perf`: 性能优化
- `style`: 代码风格调整
- `chore`: 维护性任务

#### 任务执行前检查

在开始任务前：

1. **确认理解**: 明白任务目标和验收标准
2. **检查上下文**: 阅读相关文件、了解代码结构
3. **评估影响**: 分析修改范围、识别风险
4. **制定方案**: 考虑多种方案，选择最优
5. **工具选择**: 确定使用Git、Maven、IDE等工具

#### 任务执行中

1. **专注执行**: 避免多任务并行干扰
2. **及时同步**: 每完成一个阶段立即提交
3. **质量检查**: 自测代码可读性、测试覆盖
4. **文档更新**: 同步更新相关文档

#### 任务完成后

1. **验证测试**: 运行相关测试确保通过
2. **代码审查**: 自查代码风格、规范符合性
3. **提交代码**: 遵循Git commit规范
4. **更新文档**: 同步更新README、PROGRESS等

---

## 任务执行

### 🔧 编码任务

#### Fix任务示例

```text
[fix] SessionWindower并发安全问题
- 在SessionWindower的computeIfAbsent中使用synchronized确保线程安全
- 文件: src/main/java/com/otel/gateway/app/window/SessionWindower.java
- 验收: 运行SessionWindowerTest验证并发场景通过
```

#### Refactor任务示例

```text
[refactor] 提取Watermark为独立类
- 将SessionWindower中的水位线逻辑抽取到Watermark类
- 涉及文件: app/window/Watermark.java
- 新增: app/window/Watermark.java (线程安全水位线)
- 验收: 运行WatermarkTest确保原有功能不受影响
```

### 🧪 测试任务

#### Test任务示例

```text
[test] 添加端到端集成测试
- 创建EndToEndIntegrationTest验证完整数据流
- 涉及: src/test/java/com/otel/gateway/integration/EndToEndIntegrationTest.java
- 测试: HTTP POST → HttpReceiverAdapter → WindowEngineApp → IWindower → IWindowRepository
- 验收: mvn test -Dtest=EndToEndIntegrationTest -q
```

#### 性能测试示例

```text
[perf] JMH基准测试
- 使用JMH框架测试WAL读取和序列化性能
- 涉及: src/test/java/com/otel/gateway/
- 验收: mvn clean test -Pbenchmark
```

---

## 代码规范

### 📘 Java编码规范

#### 命名约定

- **类名**: 使用PascalCase（如`SessionWindower`）
- **方法名**: 使用camelCase（如`processDataPoint`）
- **常量**: 全大写下划线，使用`UPPER_SNAKE_CASE`
- **变量名**: 使用camelCase（如`sessionGap`）

#### 包结构

```
com.otel.gateway
├── adapter/        # Adapter层
├── app/           # Application层
│   ├── processor/    # 处理器
│   └── window/      # 窗口引擎
├── domain/         # Domain层
│   ├── model/       # 领域模型
│   └── repository/    # 仓储接口
└── infra/         # Infrastructure层
    └── wal/         # WAL实现
```

#### COLA原则

- **依赖方向**: Adapter → App → Domain → Infrastructure
- **接口定义**: 每层接口定义在对应层
- **实现隔离**: 每层独立演进而不耦合
- **值对象**: Domain层使用Builder模式，保证不可变性

#### 代码风格

- **缩进**: 使用4空格（不使用Tab）
- **注释**: 清晰、必要、不罗嗦
- **行宽**: 限制120字符（避免滚动条）

### ✅ 质量检查清单

提交前确认：
- [ ] 无编译警告
- [ ] 所有测试通过
- [ ] 代码风格一致
- [ ] 无TODO或FIXME
- [ ] JavaDoc完整

---

## 工具使用

### 🛠️ 开发工具

#### IDE推荐

- **IntelliJ IDEA**: 已配置项目，推荐使用
- **VS Code**: 适合大型项目
- **Eclipse**: 传统IDE，支持良好

#### 必备命令

```bash
# 编译
mvn clean compile

# 测试
mvn test
mvn test -Dtest=ClassName#methodName

# 打包
mvn package

# 代码检查
mvn checkstyle:check

# 运行
java -jar target/gateway-1.0.0.jar
```

---

## 问题处理

### ❗ 常见问题

#### 编译错误

```
[ERROR] cannot find symbol: IWindowRepository
```

**解决**:
1. 检查import语句是否正确
2. 确认依赖是否已添加到pom.xml

#### 测试失败

```
[FAILURE] testConcurrentDataPoint failed
Expected: 100 data points
Actual: 98 data points
```

**解决**:
1. 检查测试并发逻辑是否正确
2. 增加等待时间确保异步操作完成
3. 查看日志是否有异常信息

#### 运行时错误

```
[Exception] Redis connection timeout
```

**解决**:
1. 检查Redis服务是否可用
2. 增加连接超时时间
3. 配置连接池参数

---

## 最佳实践

### 🎯 COLA架构实践

#### 接口隔离

**✅ DO**:
```java
// App层依赖Domain接口
public class WindowEngineApp implements IWindowEngine {
    private final IWindower windower;
    private final IWindowRepository repository;
}
```

**❌ DON'T**:
```java
// App层直接使用Domain实现类
public class WindowEngineApp implements IWindowEngine {
    private final SessionWindower windower; // 违反依赖倒置
}
```

#### 值对象设计

**✅ DO**:
```java
// 使用Builder模式
public class DataPoint {
    private final Map<String, Attribute> attributes;
    private final long timestamp;
    private final String traceId;
    private final byte[] traceData;

    private DataPoint(Builder builder) {
        this.attributes = builder.attributes;
        this.timestamp = builder.timestamp;
        this.traceId = builder.traceId;
        this.traceData = builder.traceData;
    }

    public static class Builder {
        private Map<String, Attribute> attributes = new HashMap<>();
        private long timestamp;
        private String traceId;
        private byte[] traceData;

        public Builder withTraceData(byte[] traceData) {
            this.traceData = traceData;
            return this;
        }
        // ...其他方法
    }
}
```

**❌ DON'T**:
```java
// 可变对象
public class Window {
    public Window(WindowKey key, long startTime, long maxDuration) {
        this.key = key;
        this.startTime = startTime;
        this.maxDuration = maxDuration;
        this.dataPoints = new ArrayList<>();
    }

    public void addDataPoint(DataPoint dataPoint) {
        this.dataPoints.add(dataPoint);
    }
}
```

### 🧪 测试最佳实践

#### TDD工作流

1. **Red**: 先写失败的测试
2. **Green**: 实现最小代码让测试通过
3. **Refactor**: 重构优化代码质量
4. **Commit**: 每个循环提交

#### 测试覆盖率

- **单元测试**: 目标80%+覆盖率
- **集成测试**: 核心流程必须有集成测试验证
- **性能测试**: 关键路径需要JMH基准测试

### 📈 文档规范

#### README结构

```markdown
# 项目名称

## 概述
[1-2句话描述项目核心价值]

## 快速开始
[环境要求、安装步骤]

## 架构设计
[COLA四层说明]

## API文档
[核心接口使用示例]

## 部署指南
[Docker、Kubernetes配置]

## 开发指南
[编码规范、测试策略、贡献流程]

## 许可证
[开源协议信息]
```

---

## 工作协同

### 🤝 与人类开发者协作

#### 代码审查

**接收反馈时**:
1. 理解反馈意图
2. 区分事实与观点
3. 提出解决方案或澄清问题
4. 记录重要反馈

#### 提交PR

**PR前检查**:
- [ ] 所有测试通过
- [ ] 代码风格符合规范
- [ ] 已更新相关文档
- [ ] 没有引入新的依赖

#### Conflicts处理

遇到冲突时:
1. 拉取最新代码
2. 理解对方修改意图
3. 寻找最小冲突解决方案
4. 沟通后协调合并

---

## 📚 项目特定指导

### 🔧 OpenTelemetry Gateway特殊考虑

#### OTLP协议

- **gRPC接收器**: 默认4317端口，使用Protobuf序列化
- **HTTP接收器**: 默认4318端口，使用JSON格式
- **属性类型**: 支持string、int、double、bool、array、kvlist、bytes

#### 窗口处理

- **会话窗口**: 基于gap超时合并
- **状态机**: IDLE → WAITING_FOR_B → MERGED
- **并发控制**: CopyOnWriteArrayList保证线程安全

#### WAL持久化

- **MemoryWAL**: 适合小规模、测试环境
- **RedisWAL**: 适合生产环境、持久化需求

---

## 🚀 快速参考

### 核心类快速定位

| 你要找什么 | 在哪里找 | 如何验证 |
|----------|----------|----------|--------| SessionWindower | `app/window/SessionWindower.java` | 运行SessionWindowerTest |
| Watermark | `app/window/Watermark.java` | 运行WatermarkTest |
| IWindowEngine | `app/window/IWindowEngine.java` | 运行WindowEngineAppTest |
| WindowedData | `domain/model/WindowedData.java` | 运行WindowedDataTest |
| DataPoint | `domain/model/DataPoint.java` | 运行DataPointTest |

### 常用命令速查

```bash
# 查找IWindowEngine接口定义
find . -name "IWindowEngine.java" -type f
grep -n "public interface IWindowEngine"

# 查看WindowEngineApp实现
find . -name "WindowEngineApp.java" -type f
grep -n "public class WindowEngineApp"
```

---

## 💡 总结

作为AI智能体，你的价值在于：

1. **理解项目**: 快速掌握COLA架构和项目上下文
2. **高效执行**: 遵循规范、精准完成任务
3. **保证质量**: 自测代码、确保测试通过
4. **知识积累**: 从每个任务中学习项目最佳实践
5. **团队协作**: 与人类开发者良好沟通、共同推进

让我们一起构建高质量的OpenTelemetry Gateway！
