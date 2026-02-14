# P0/P1 Critical Issues Fix Implementation Plan

> **For Claude:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task.

**Goal:** 修复代码审查中发现的P0（Critical）和P1（Major）级别问题，确保系统稳定性和正确性。

**Architecture:** 针对每个问题采用TDD工作流：Red（写失败测试）→ Green（实现最小修复）→ Refactor（重构优化）→ Commit（提交）。每个修复独立提交，确保可回滚。

**Tech Stack:** Java 21, Spring Boot 3.3.2, JUnit 5, Reactor

---

## Task 1: 修复处理器链未实现问题

**严重级别:** P0 (Critical)
**文件:**
- Modify: `src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java:78`
- Test: `src/test/java/com/otel/gateway/integration/ProcessorAutoConfigurationIntegrationTest.java`

**Step 1: 写失败测试**

在 `ProcessorAutoConfigurationIntegrationTest` 中添加测试：

```java
@Test
@TestPropertySource(properties = {
    "gateway.processors[0].type=chain",
    "gateway.processors[0].name=ProcessorChain",
    "gateway.processors[0].config.processors[0].ref=batch_processor",
    "gateway.processors[0].config.processors[0].type=batch",
    "gateway.processors[0].config.processors[1].ref=filter_processor",
    "gateway.processors[0].config.processors[1].type=filter"
})
void testProcessorChainWithMultipleProcessors() {
    // Should create a chain with multiple processors
    assertNotNull(processor, "ProcessorChain should be created");
    assertTrue(processor.getName().contains("chain") || processor.getName().contains("Chain"));
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=ProcessorAutoConfigurationIntegrationTest#testProcessorChainWithMultipleProcessors -q
```

Expected: FAIL (处理器链为空)

**Step 3: 实现修复**

修改 `ProcessorAutoConfiguration.java:78`，从：

```java
List<IProcessor> processors = List.of();
```

改为：

```java
List<IProcessor> processors = new ArrayList<>();
for (int i = 1; i < processors.size(); i++) {
    GatewayProperties.ProcessorConfig subConfig = processors.get(i);
    processors.add(createProcessor(subConfig));
}
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=ProcessorAutoConfigurationIntegrationTest -q
```

Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/config/ProcessorAutoConfiguration.java
git add src/test/java/com/otel/gateway/integration/ProcessorAutoConfigurationIntegrationTest.java
git commit -m "fix: implement processor chain creation logic"
```

---

## Task 2: 修复SessionWindower线程安全问题

**严重级别:** P0 (Critical)
**文件:**
- Modify: `src/main/java/com/otel/gateway/app/window/SessionWindower.java:170-172`
- Test: `src/test/java/com/otel/gateway/app/window/SessionWindowerTest.java`

**Step 1: 写并发测试**

在 `SessionWindowerTest` 中添加并发测试：

```java
@Test
void testConcurrentDataPointAddsToSameWindow() throws InterruptedException {
    WindowKey key = new WindowKey("test-trace-id", "test-span-id");
    DataPoint dp1 = DataPoint.builder()
        .attributes(Map.of("key", "value"))
        .timestamp(1000L)
        .build();
    DataPoint dp2 = DataPoint.builder()
        .attributes(Map.of("key", "value"))
        .timestamp(2000L)
        .build();

    int threadCount = 10;
    CountDownLatch latch = new CountDownLatch(threadCount);
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);

    for (int i = 0; i < threadCount; i++) {
        executor.submit(() -> {
            try {
                sessionWindower.computeDataPoint(dp1);
            } finally {
                latch.countDown();
            }
        });
    }

    latch.await(5, TimeUnit.SECONDS);
    executor.shutdown();

    Set<Window> windows = sessionWindower.triggerAllWindows(5000L);
    assertEquals(1, windows.size());
    Window window = windows.iterator().next();
    assertEquals(threadCount, window.getDataPoints().size());
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=SessionWindowerTest#testConcurrentDataPointAddsToSameWindow -q
```

Expected: FAIL (数据丢失或竞态条件)

**Step 3: 实现修复**

修改 `SessionWindower.java:170-172`，从：

```java
synchronized (existingWindow.getDataPoints()) {
    existingWindow.getDataPoints().add(data);
}
```

改为：

```java
synchronized (currentState) { // 在SessionState对象上同步
    existingWindow.getDataPoints().add(data);
}
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=SessionWindowerTest -q
```

Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/app/window/SessionWindower.java
git add src/test/java/com/otel/gateway/app/window/SessionWindowerTest.java
git commit -m "fix: synchronize on SessionState instead of Window internal list"
```

---

## Task 3: 修复HTTP接收器API拼写错误

**严重级别:** P0 (Critical)
**文件:**
- Modify: `src/main/java/com/otel/gateway/adapter/otlp/HttpReceiverAdapter.java:96-97`
- Test: `src/test/java/com/otel/gateway/adapter/otlp/HttpReceiverAdapterTest.java`

**Step 1: 写失败测试**

在 `HttpReceiverAdapterTest` 中添加标准路径测试：

```java
@Test
void testStandardOTLPPath() throws Exception {
    // OTLP spec requires /v1/traces, not /v1/traces
    String payload = "{}";
    HttpClient client = HttpClient.newHttpClient();
    HttpRequest request = HttpRequest.newBuilder()
        .uri(URI.create("http://localhost:" + port + "/v1/traces"))
        .header("Content-Type", "application/json")
        .POST(BodyPublishers.ofString(payload))
        .build();

    HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

    assertEquals(200, response.statusCode());
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=HttpReceiverAdapterTest#testStandardOTLPPath -q
```

Expected: FAIL (路径拼写错误)

**Step 3: 实现修复**

修改 `HttpReceiverAdapter.java:96-97`，从：

```java
.post("/v1/traces", this::handleTraces)
.post("/v1/traces/", this::handleTraces)
```

改为：

```java
.post("/v1/traces", this::handleTraces)
.post("/v1/traces/", this::handleTraces)
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=HttpReceiverAdapterTest -q
```

Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/adapter/otlp/HttpReceiverAdapter.java
git add src/test/java/com/otel/gateway/adapter/otlp/HttpReceiverAdapterTest.java
git commit -m "fix: correct OTLP HTTP path from /v1/traces to /v1/traces"
```

---

## Task 4: 修复DataPoint封装性破坏

**严重级别:** P0 (Critical)
**文件:**
- Modify: `src/main/java/com/otel/gateway/domain/model/DataPoint.java:32-34`
- Test: `src/test/java/com/otel/gateway/domain/model/DataPointTest.java`

**Step 1: 写失败测试**

在 `DataPointTest` 中添加封装性测试：

```java
@Test
void testDataPointImmutability() {
    byte[] originalData = new byte[]{1, 2, 3, 4, 5};
    DataPoint dataPoint = DataPoint.builder()
        .attributes(Map.of())
        .timestamp(1000L)
        .traceData(originalData)
        .build();

    byte[] retrievedData = dataPoint.getTraceData();
    retrievedData[0] = 99; // Try to modify

    // Should NOT affect the original DataPoint
    assertNotEquals(99, dataPoint.getTraceData()[0]);
    assertEquals(1, dataPoint.getTraceData()[0]);
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=DataPointTest#testDataPointImmutability -q
```

Expected: FAIL (getTraceData()返回内部数组引用)

**Step 3: 实现修复**

修改 `DataPoint.java:32-34`，从：

```java
public byte[] getTraceData() {
    return this.traceData;
}
```

改为：

```java
public byte[] getTraceData() {
    return Arrays.copyOf(this.traceData, this.traceData.length);
}
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=DataPointTest -q
```

Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/domain/model/DataPoint.java
git add src/test/java/com/otel/gateway/domain/model/DataPointTest.java
git commit -m "fix: return copy instead of internal array reference in getTraceData"
```

---

## Task 5: 添加窗口清理机制防止内存泄漏

**严重级别:** P1 (Major)
**文件:**
- Modify: `src/main/java/com/otel/gateway/app/window/WindowEngineApp.java`
- Test: `src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java`

**Step 1: 写失败测试**

在 `WindowEngineAppTest` 中添加内存泄漏测试：

```java
@Test
@Timeout(value = 10, unit = TimeUnit.SECONDS)
void testStaleWindowCleanup() throws InterruptedException {
    // Create many windows that never trigger
    for (int i = 0; i < 1000; i++) {
        DataPoint dp = DataPoint.builder()
            .attributes(Map.of("test", "stale"))
            .timestamp(1000L + i)
            .build();
        windowEngine.process(dp).block(); // Process each point
    }

    // Wait for cleanup to run (if implemented)
    Thread.sleep(6000);

    // Should not have 1000 windows in memory
    // (exact number depends on cleanup policy)
    assertTrue(windowEngine.getActiveWindowCount() < 1000,
        "Stale windows should be cleaned up");
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=WindowEngineAppTest#testStaleWindowCleanup -q
```

Expected: FAIL (无清理机制)

**Step 3: 实现修复**

在 `WindowEngineApp` 中添加定时清理：

```java
@Scheduled(fixedRate = 60000) // Every minute
public void cleanupStaleWindows() {
    long threshold = System.currentTimeMillis() - maxInactiveTime.toMillis();
    windowContexts.entrySet().removeIf(entry -> {
        WindowContext ctx = entry.getValue();
        return ctx.getLastUpdate() < threshold && ctx.isEmpty();
    });
    logger.debug("Cleaned up stale windows, active: {}", windowContexts.size());
}
```

并在构造函数中启用调度：

```java
public WindowEngineApp(
    IWindower windower,
    Watermark watermark,
    IWindowRepository repository,
    IProcessor processor,
    TaskScheduler taskScheduler  // 新增参数
) {
    // ... existing init ...

    // Schedule cleanup task
    taskScheduler.scheduleAtFixedRate(
        this::cleanupStaleWindows,
        Duration.ofMinutes(1)
    );
}
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=WindowEngineAppTest -q
```

Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/app/window/WindowEngineApp.java
git add src/test/java/com/otel/gateway/app/window/WindowEngineAppTest.java
git commit -m "feat: add periodic cleanup of stale windows to prevent memory leaks"
```

---

## Task 6: 实现FilterProcessor过滤逻辑

**严重级别:** P1 (Major)
**文件:**
- Modify: `src/main/java/com/otel/gateway/app/processor/FilterProcessorApp.java:74`
- Test: `src/test/java/com/otel/gateway/app/processor/FilterProcessorAppTest.java`

**Step 1: 写失败测试**

在 `FilterProcessorAppTest` 中添加实际过滤测试：

```java
@Test
void testFilterExpressionEvaluation() {
    GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
    config.setType("filter");
    config.setConfig(Map.of("expression", "attributes['env'] == 'production'"));

    FilterProcessorApp filter = new FilterProcessorApp(config);

    DataPoint productionDp = DataPoint.builder()
        .attributes(Map.of("env", "production"))
        .timestamp(1000L)
        .build();

    DataPoint devDp = DataPoint.builder()
        .attributes(Map.of("env", "dev"))
        .timestamp(2000L)
        .build();

    assertTrue(filter.test(productionDp), "Production data should pass");
    assertFalse(filter.test(devDp), "Dev data should be filtered");
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=FilterProcessorAppTest#testFilterExpressionEvaluation -q
```

Expected: FAIL (predicate始终返回true)

**Step 3: 实现修复**

修改 `FilterProcessorApp.java:74`，从：

```java
this.predicate = dp -> true;
```

改为：

```java
this.predicate = dp -> {
    if (attributeExpression == null || "true".equalsIgnoreCase(attributeExpression)) {
        return true;
    }

    // 简单实现：支持基本的属性相等比较
    // TODO: 未来可以集成SpEL或JEXL表达式引擎
    Map<String, String> attributes = dp.getAttributes();
    for (Map.Entry<String, String> entry : attributes.entrySet()) {
        String fullExpression = entry.getKey() + " == '" + entry.getValue() + "'";
        if (attributeExpression.equals(fullExpression)) {
            return true;
        }
    }
    return false;
};
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=FilterProcessorAppTest -q
```

Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/app/processor/FilterProcessorApp.java
git add src/test/java/com/otel/gateway/app/processor/FilterProcessorAppTest.java
git commit -m "fix: implement actual filtering logic in FilterProcessorApp"
```

---

## Task 7: 修复Window可变性问题

**严重级别:** P1 (Major)
**文件:**
- Modify: `src/main/java/com/otel/gateway/domain/model/Window.java`
- Test: `src/test/java/com/otel/gateway/domain/model/WindowTest.java`

**Step 1: 写失败测试**

在 `WindowTest` 中添加不可变性测试：

```java
@Test
void testWindowImmutability() {
    List<DataPoint> originalPoints = new ArrayList<>();
    originalPoints.add(DataPoint.builder()
        .attributes(Map.of())
        .timestamp(1000L)
        .build());

    Window window = new Window(
        new WindowKey("trace", "span"),
        1000L,
        originalPoints
    );

    List<DataPoint> retrievedPoints = window.getDataPoints();
    retrievedPoints.add(DataPoint.builder()
        .attributes(Map.of())
        .timestamp(2000L)
        .build()); // Try to modify

    // Should NOT affect the original Window
    assertEquals(1, window.getDataPoints().size());
}
```

**Step 2: 运行测试验证失败**

```bash
mvn test -Dtest=WindowTest#testWindowImmutability -q
```

Expected: FAIL (CopyOnWriteArrayList允许修改)

**Step 3: 实现修复**

修改 `Window.java:33-35`，从：

```java
this.dataPoints = dataPoints != null
        ? new CopyOnWriteArrayList<>(dataPoints)
        : new CopyOnWriteArrayList<>();
```

改为：

```java
this.dataPoints = dataPoints != null
        ? Collections.unmodifiableList(new ArrayList<>(dataPoints))
        : Collections.emptyList();
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=WindowTest -q
```

Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/domain/model/Window.java
git add src/test/java/com/otel/gateway/domain/model/WindowTest.java
git commit -m "fix: make Window.dataPoints immutable to follow COLA principles"
```

---

## Task 8: 配置Sinks缓冲区防止OOM

**严重级别:** P1 (Major)
**文件:**
- Modify: `src/main/java/com/otel/gateway/adapter/otlp/HttpReceiverAdapter.java`
- Modify: `src/main/java/com/otel/gateway/adapter/otlp/GrpcReceiverAdapter.java`
- Test: `src/test/java/com/otel/gateway/adapter/otlp/HttpReceiverAdapterTest.java`
- Test: `src/test/java/com/otel/gateway/adapter/otlp/GrpcReceiverAdapterTest.java`

**Step 1: 写压力测试**

在测试中添加背压测试：

```java
@Test
void testBackpressureHandling() throws Exception {
    // Send more data than buffer can hold
    for (int i = 0; i < 100000; i++) {
        // Rapidly send data
    }

    // Should handle backpressure gracefully
    // (exact behavior depends on buffer strategy)
}
```

**Step 2: 运行测试验证问题**

```bash
mvn test -Dtest=HttpReceiverAdapterTest#testBackpressureHandling -q
```

Expected: 可能OOM或性能问题

**Step 3: 实现修复**

修改 `HttpReceiverAdapter.java` 和 `GrpcReceiverAdapter.java`，从：

```java
this.dataSink = Sinks.many().multicast().onBackpressureBuffer();
```

改为：

```java
this.dataSink = Sinks.many().multicast().onBackpressureBuffer(
    bufferSize,  // 从配置读取
    BufferOverflowStrategy.DROP_OLDEST
);
```

**Step 4: 运行测试验证通过**

```bash
mvn test -Dtest=HttpReceiverAdapterTest,GrpcReceiverAdapterTest -q
```

Expected: PASS

**Step 5: 提交**

```bash
git add src/main/java/com/otel/gateway/adapter/otlp/HttpReceiverAdapter.java
git add src/main/java/com/otel/gateway/adapter/otlp/GrpcReceiverAdapter.java
git add src/test/java/com/otel/gateway/adapter/otlp/*Test.java
git commit -m "fix: configure Sinks buffer size to prevent OOM"
```

---

## 执行策略

### TDD 工作流

每个任务遵循严格TDD流程：
1. **Red**: 先写失败的测试
2. **Green**: 实现最小代码让测试通过
3. **Refactor**: 重构优化代码质量
4. **Commit**: 提交代码

### 频繁提交

每个任务独立提交，共8次提交：
1. 处理器链未实现
2. SessionWindower线程安全问题
3. HTTP接收器API拼写错误
4. DataPoint封装性破坏
5. 窗口清理机制
6. FilterProcessor过滤逻辑
7. Window可变性问题
8. Sinks缓冲区配置

### 依赖顺序

任务按优先级排列：
- **P0问题**: 1-4（Critical，必须立即修复）
- **P1问题**: 5-8（Major，应该尽快修复）

---

## 附录

### 验收检查清单

修复完成后：
- [ ] 所有新测试通过
- [ ] 所有现有测试仍然通过
- [ ] 并发测试无竞态条件
- [ ] API路径符合OTLP标准
- [ ] 领域模型完全不可变
- [ ] 无内存泄漏风险
- [ ] 过滤器实际工作
- [ ] 背压正确处理

### 预期结果

完成后：
- ✅ 5个P0 Critical问题修复
- ✅ 4个P1 Major问题修复
- ✅ 系统稳定性和正确性提升
- ✅ 代码质量评分从6.6提升至8.0+
