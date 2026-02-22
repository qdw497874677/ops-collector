# AI Agent 工作指南

## 项目信息
- **语言**: Java 17
- **框架**: Spring Boot 3.3.2, Reactor 3.6.7
- **架构**: COLA（Clean Object-Oriented and Layered Architecture）
- **构建**: Maven 3.9.8

## 核心命令

```bash
# 构建
mvn clean compile                    # 编译
mvn clean package                    # 打包

# 测试
mvn test                             # 全部测试
mvn test -Dtest=ClassName            # 单个类
mvn test -Dtest=ClassName#method     # 单个方法

# 代码质量
mvn checkstyle:check                 # 风格检查
mvn spotless:apply                   # 自动格式化

# 跳过Docker测试
mvn test -Dtest="!*PartitionManagerTest,!*RedisInstanceRegistryTest,!*WalAutoConfigurationTest"
```

## 目录结构

```
src/main/java/com/otel/gateway/
├── adapter/      # Adapter层 - OTLP接收器
├── app/          # Application层 - 处理器、窗口引擎
├── config/       # Configuration层 - Spring配置
├── domain/       # Domain层 - 领域模型（纯Java）
└── infra/        # Infrastructure层 - WAL实现
```

## 代码规范

### 命名约定
| 类型 | 约定 | 示例 |
|------|------|------|
| 类名 | PascalCase | `SessionWindower` |
| 方法名 | camelCase | `processDataPoint` |
| 常量 | UPPER_SNAKE_CASE | `DEFAULT_BUFFER_SIZE` |

### 导入顺序
1. 静态导入
2. 项目内部包
3. 第三方库
4. Java标准库

### 类型规范
```java
// ✅ 使用接口类型
List<DataPoint> points = new ArrayList<>();

// ❌ 使用实现类型
ArrayList<DataPoint> points = new ArrayList<>();
```

### 常量命名
```java
// ✅ 正确
private static final Logger LOGGER = LoggerFactory.getLogger(Xxx.class);

// ❌ 错误
private static final Logger logger = ...;
```

## COLA 架构

### 依赖方向
```
Adapter → App → Domain ← Infrastructure
```

### 规则
- **Domain**: 纯Java，无框架依赖，字段final
- **App**: 依赖Domain接口，不依赖实现
- **Infrastructure**: 实现Domain接口

## 重要约束

### Spring 限制
| 注解 | 限制 | 原因 |
|------|------|------|
| `@Configuration` | 不能是 final | CGLIB代理 |
| `@SpringBootApplication` | 不能是 final | CGLIB代理 |

### 资源管理
```java
// ✅ 使用连接池
try (var conn = connectionPool.borrowObject()) { }

// ❌ 每次新建连接
try (var conn = redisClient.connect()) { }
```

### 性能优化
```java
// ❌ O(n) 复杂度
list.stream().anyMatch(...)

// ✅ O(1) 复杂度
Set<String> set = ConcurrentHashMap.newKeySet();
set.add(key);  // 返回false表示已存在
```

## 提交规范

```bash
<type>(<scope>): <subject>

# 类型: feat, fix, refactor, test, docs, perf, style
# 示例
feat(window): add session gap timeout
fix(processor): handle null in filter chain
```

## 质量优先级

| 级别 | 内容 |
|------|------|
| **P0** | 架构违规、资源泄漏、线程安全、性能问题 |
| **P1** | Checkstyle违规、缺失文档、命名规范 |
| **P2** | 代码重复、魔法数字、异常处理 |

**原则**: 功能正确性 > 代码美观性 > 规范合规

## 提交前检查

```bash
mvn spotless:apply          # 1. 格式化
mvn test -Dtest=YourClass   # 2. 运行测试
mvn checkstyle:check        # 3. 风格检查
git commit -m "..."         # 4. 提交
```

## 常见问题

### Spring启动失败
```
@Configuration class may not be final
```
**解决**: 移除类的 `final` 修饰符

### Docker测试失败
```
Could not find a valid Docker environment
```
**解决**: 环境限制，跳过Docker依赖测试

### Checkstyle违规
```bash
mvn spotless:apply    # 自动修复格式
mvn checkstyle:check  # 检查剩余问题
```
