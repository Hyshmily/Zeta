[← 返回首页](../README.zh.md) · [English](EXTENSIONS.md) · [← API](API.zh.md) · [配置](CONFIG.zh.md) · [监控](MONITOR.zh.md) · [部署](DEPLOY.zh.md)

# Zeta 扩展点与 SPI 指南

用于观测热度租约与同步终态、替换默认热度/同步策略、定制 L1 Caffeine 表、接入自定义 Worker 服务发现以及编写确定性应用测试的扩展指南。核心读写动词、加载器、模式策略与声明式注解请参见 [API 与注解指南](API.zh.md)。

## 1. 扩展点总览

| 扩展点                                  | Bean 基数与顺序                        | 执行线程                                                                     | 典型场景                                                                                               |
| --------------------------------------- | -------------------------------------- | ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `HeatListener`                          | 多 Bean（`@Order`）                    | 按 Key 有序的决策分发线程；被动结束回调在 Caffeine 维护线程                  | 指标采集、审计日志、业务侧热度状态跟踪                                                                 |
| `SyncListener`                          | 多 Bean（`@Order`）                    | 有序分发线程（非加载钩子）；`zetaPeerRefreshExecutor`（对端 `REFRESH` 结果） | 同步延迟与降级原因监控告警                                                                             |
| `ZetaErrorListener`                     | 多 Bean（`@Order`）                    | 失败任务所在线程（未注册 Bean 时默认打 `WARN` 日志）                         | 将执行器/调度器/刷新器的未捕获异常汇总到指标或告警平台                                                 |
| `HeatPolicy`                            | 单 Bean（`@ConditionalOnMissingBean`） | 按 Key 有序的决策分发线程                                                    | 自定义 `HOT`/`COOL` 下的预热、立即 `renew()` 与保活续期                                                |
| `SyncPolicy`                            | 单 Bean（`@ConditionalOnMissingBean`） | 有序分发线程（`admit`）；`zetaPeerRefreshExecutor`（`settle`）               | 对对端 `REFRESH`/`INVALIDATE`/清空事件做过滤、降级或脱敏                                               |
| `ZetaCacheCustomizer`                   | 多 Bean（`@Order`）                    | 应用上下文启动期（在 `zeta.cache.max-size` 兜底之前）                        | 按权重驱逐（`maximumWeight`）、移除监听、自定义时钟/线程池                                             |
| `WorkerDiscovery`                       | 单 Bean（`@ConditionalOnMissingBean`） | 传输层调度线程 / 推送回调线程                                                | 非 Spring Cloud 场景接入原生 Nacos、Consul 或 EndpointSlice                                            |
| `KeyDecoder`                            | 可选 Bean（或无参构造具体类）          | 后台预热 / 重载线程                                                          | 为多参数 `@ZetaCached` / `KeyPolicyRegistry` 模板自定义反向解码（见 [API §5](API.zh.md#5-声明式注解)） |
| `ZetaTestClock` / `ZetaWorkerContainer` | 测试工具（非 Spring Bean）             | 调用方测试线程                                                               | 确定性虚拟时钟单元测试与 Testcontainers Worker 集成测试                                                |

---

## 2. 事件监听器（HeatListener、SyncListener、ZetaErrorListener）

可同时注册任意数量的监听器 `@Bean`（通过 `@Order` 控制顺序）。框架会隔离单个监听器抛出的异常，不会中断其余监听器或按 Key 保序的分发线程。

```java
@Configuration
public class ZetaObserverConfiguration {

  @Bean
  HeatListener heatLifecycleMonitor(MeterRegistry meters) {
    ConcurrentHashMap<String, DecisionStamp> active = new ConcurrentHashMap<>();
    return new HeatListener() {
      @Override
      public void onHot(HotEvent event) {
        active.put(event.key(), event.stamp());
        if (event.newlyHot() && !event.fromSnapshot() && event.inPrefix("flash:")) {
          meters.counter("flash.hot.promotions").increment();
        }
      }

      @Override
      public void onCool(CoolEvent event) {
        // 按 stamp 精确匹配移除，防止异步到达的被动结束回调误删新租约
        active.remove(event.key(), event.stamp());
      }
    };
  }

  @Bean
  SyncListener syncAuditHook(MeterRegistry meters) {
    return new SyncListener() {
      @Override
      public void afterRefreshDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {
        meters.counter("zeta.app.sync.degraded", "reason", reason.name(), "effect", effect.name()).increment();
      }
    };
  }

  @Bean
  ZetaErrorListener backgroundErrorHook(MeterRegistry meters) {
    return (context, error) ->
      meters.counter("zeta.task.errors", "context", context, "type", error.getClass().getSimpleName()).increment();
  }
}
```

### 回调触发速查表

| 接口                | 回调方法                                      | 触发条件、载荷与枚举值                                                                                                                                                                                                                |
| ------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HeatListener`      | `onHot(HotEvent)`                             | 有效 `HOT` 热度租约授予（`lease()`、`key()`、`stamp()`、`newlyHot()`、`fromSnapshot()`、`inPrefix()`、`stripPrefix()`；重复续租或存活延续时 `newlyHot()` 为 `false`）。                                                               |
| `HeatListener`      | `onCool(CoolEvent)`                           | 活跃 `HOT` 热度租约终止（`lease()`、`key()`、`stamp()`、`reason()`、`fromSnapshot()`、`inPrefix()`、`stripPrefix()`；`HeatLease.EndReason`：`COOL`、`INCARNATION_DEAD`、`EVICTED`）。纯 `COOL` 墓碑写入不触发本回调。                 |
| `HeatListener`      | `onSkipped(WorkerDecision, SkipReason)`       | `HOT` / `COOL` 在应用前被拒（`SkipReason`：`VERSION_STALE`、仅 `COOL` 的 `GHOST_COOL`、`SUPERSEDED`、`INCARNATION_DEAD`）。`WorkerDecision` 暴露 `key()`、`stamp()`、`kind()`、`isHot()`、`isCool()`、`inPrefix()`、`stripPrefix()`。 |
| `SyncListener`      | `afterRefresh(SyncEvent, EntryView)`          | 对端 `REFRESH` 回源成功并写入 L1。                                                                                                                                                                                                    |
| `SyncListener`      | `afterRefreshDegraded(event, reason, effect)` | 对端 `REFRESH` 降级为本地失效（`DegradeReason`：`NO_LOADER`、`EMPTY`、`DECLINED`、`POLICY_INVALIDATED`、`NOT_PREWARMABLE`、`SATURATED`、`BREAKER_OPEN`、`TIMEOUT`、`FAILED`；`DegradeEffect`：`REMOVED`、`SOFT_EXPIRED`）。           |
| `SyncListener`      | `afterInvalidate(SyncEvent)`                  | 对端 `INVALIDATE` 已在本地生效。                                                                                                                                                                                                      |
| `SyncListener`      | `afterClear(List<SyncEvent>, int)`            | 批量清空合并扫描完成（传入实际生效的清空事件列表与受影响条目数）。                                                                                                                                                                    |
| `SyncListener`      | `onSkipped(SyncEvent, SkipReason)`            | 同步事件未产生 L1 变更（`SkipReason`：`VERSION_STALE`、`INVALIDATION_TOMBSTONE`、`SUPERSEDED`、`POLICY_REJECTED`、`POLICY_FAILED`）。                                                                                                 |
| `ZetaErrorListener` | `onError(String context, Throwable error)`    | Zeta 执行器、调度器、有序分发器或后台刷新器出现未捕获异常（多 Bean 按 `@Order` 依次派发；抛异常的监听器记 `ERROR` 并将原异常挂为 suppressed）。                                                                                       |

**常见陷阱**：

- **被动 `HeatListener.onCool` 可能与新 `onHot` 乱序**：决策驱动的回调按 Key 应用序执行（替换死亡租约时会先触发旧 `onCool` 再触发新 `onHot`），而被动结束（`EVICTED` 或惰性 `INCARNATION_DEAD`）异步运行在 Caffeine 维护线程。移除状态前务必核对 `event.stamp()`，且不要在该回调内阻塞。
- **重连重复计数**：在 `HotEvent` 与 `CoolEvent` 中检查 `event.fromSnapshot()`，以区分建连快照对账与实时状态跃迁。
- **Worker 最多一次广播**：丢失的 `COOL` 不会重放，涉及安全关键的业务状态请自带独立超时兜底。
- **对端 `REFRESH` 线程归属**：对端 `REFRESH` 的 `afterRefresh`、`afterRefreshDegraded` 与加载后 `onSkipped` 运行在 `zetaPeerRefreshExecutor`（触发拒收降级时不回调）；其余非加载钩子运行在有序分发线程。
- **`ZetaErrorListener`**：必须快速、线程安全、非阻塞且不抛异常。
- **与 `SubscriptionMode.AUTO` 的交互**：当 `zeta.cluster.subscriptions` 与 `KeyPolicyRegistry.subscribe(...)` 均为空时，只要注册了任意 `HeatListener`、`SyncListener`、非默认 `HeatPolicy`（非 `HeatPolicy.DEFAULT` / `HeatPolicy.defaults()`）或非默认 `SyncPolicy`（非 `SyncPolicy.defaults()`），App 都会以 `WILDCARD`（`"*"`）模式启动订阅，避免回调静默漏收事件。显式声明订阅前缀即可将自定义监听器与策略纳入窄范围定向推送。

见[设计决策：热度平面](design/heat-and-counting.md#heat-plane)、[对端 REFRESH 隔离与错误处理](design/sync-and-versioning.md#peer-refresh-isolation-and-error-handling)与[故障行为](design/api-and-runtime.md#failure-behaviour)。

---

## 3. 自定义热度策略（HeatPolicy）

注册单个 `@Bean HeatPolicy` 即可替换默认热度动作（`@ConditionalOnMissingBean`；`HeatPolicy.DEFAULT` / `HeatPolicy.defaults()` 是 `SubscriptionMode.AUTO` 识别的默认单例哨兵）。框架依然负责租约排序、Epoch/版本守卫与监听器派发；策略收到密封的 `HotContext` / `CoolContext`，共享只读 `HeatContext` 查询（`key()`、`decision()`、`fromSnapshot()`、`inPrefix()`、`stripPrefix()`、`entry()`、`hasLiveEntry()`、`isLocalHot()`、`isClusterHot()`、`isHot()`、`isKeepWarmArmed()`、`policy()`）。

```java
@Bean
HeatPolicy customHeatPolicy(FlashSaleLoader flashSaleLoader) {
  return new HeatPolicy() {
    @Override
    public void onHot(HotContext context) {
      if (!context.newlyHot()) {
        return; // 忽略已有活跃租约上的重复续租广播
      }
      EntryView entry = context.entry();
      if (entry != null && entry.isLive()) {
        Duration remaining = entry.remainingHard();
        if (entry.isSoftExpired() || (remaining != null && remaining.toMillis() < 3_000L)) {
          context.renew();
        }
        context.armKeepWarm();
        return;
      }
      if (context.fromSnapshot()) {
        return; // 避免重连快照触发全量冷预热风暴
      }
      if (context.stripPrefix("flash:") != null) {
        context.prewarm(() -> flashSaleLoader.load(context.key()));
        return;
      }
      context
        .prewarmAndArmKeepWarm()
        .thenAccept((res) ->
          log.debug("key={} outcome={} armed={}", context.key(), res.outcome(), res.keepWarmArmed())
        );
    }

    @Override
    public void onCool(CoolContext context) {
      context.cancelKeepWarmIfCold();
      HeatLease ended = context.endedLease();
      if (ended != null) {
        auditCool(context.key(), ended.age(), context.endReason());
      }
    }
  };
}
```

**常见陷阱**：

- 切勿在 `onHot` / `onCool` 中执行阻塞 I/O——它们运行在按 Key 有序的决策分发线程上。`prewarm(...)` / `renew(...)` / `prewarmAndArmKeepWarm()` 返回异步 `CompletionStage`，回调在加载线程执行（`armKeepWarm()` 可在任意线程安全调用）。
- 默认 `HeatPolicy` 将 `prewarm()` 与 `armKeepWarm()` 分离，确保冷预热条目在真实读取发生前不会消耗续期预算；`prewarmAndArmKeepWarm()` 会先检查驻留态，因此在 `prewarm = OFF, keepWarm = ANY` 下依然能为已有驻留条目开启保活续期。
- 纯 `COOL` 墓碑写入（本机从未持有租约）也会进入 `onCool`——扣减活跃状态前请判断 `context.endedLease() != null`。`HotContext.replacedLease()` 仅在接管已死亡 Worker 代际的租约时非空。
- 上下文对象不暴露任何写句柄，不会改写 TTL 或记录访问计数。

见 [CONTEXT.md — HeatContext / HeatLease](../CONTEXT.md#data-plane) 与[设计决策：热度平面](design/heat-and-counting.md#heat-plane)。

---

## 4. 自定义同步准入与裁决（SyncPolicy）

注册单个 `@Bean SyncPolicy` 即可替换默认透传策略（`@ConditionalOnMissingBean`）。`admit(Context)` 在加载对端 `REFRESH`（或执行失效/清空）前运行；`settle(Context, Object)` 在对端 `REFRESH` 回源完成后执行，作为 L1 写入裁决钩子。`Context` 暴露 `event()`、`key()`、`affectsPrefix()`、`stripPrefix()`、`entry()`、`hasLiveEntry()`、`isLocalHot()`、`isClusterHot()`、`isHot()`、`isKeepWarmArmed()` 与 `policy()`（整表 `INVALIDATE_ALL` 时为 `null`）。

```java
@Bean
SyncPolicy customSyncPolicy() {
  return new SyncPolicy() {
    @Override
    public Admission admit(Context context) {
      SyncEvent event = context.event();
      if (event.isClear()) {
        return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
      }
      if (event.isRefresh() && event.affectsPrefix("orders:")) {
        return Admission.INVALIDATE; // 拒绝跨节点回源，改为按版本本地失效
      }
      return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
    }

    @Override
    public ValueAction settle(Context context, Object resolvedValue) {
      if (resolvedValue instanceof User user) {
        if (user.deletedAt() != null) {
          return ValueAction.INVALIDATE;
        }
        if (!user.isComplete() && context.hasLiveEntry()) {
          return ValueAction.SKIP;
        }
        return ValueAction.apply(user.masked());
      }
      return ValueAction.apply(resolvedValue);
    }
  };
}
```

### `SyncPolicy.Admission` 语义对照

| 准入决策     | `REFRESH`                                        | `INVALIDATE`                          | `INVALIDATE_ALL` / `INVALIDATE_PREFIX`     |
| ------------ | ------------------------------------------------ | ------------------------------------- | ------------------------------------------ |
| `PROCEED`    | 触发回源，完成后交由 `settle` 裁决               | 按版本驱逐本地条目                    | 记录清空水位并参与合并扫描                 |
| `INVALIDATE` | 跳过回源，降级为本地失效（`POLICY_INVALIDATED`） | 同 `PROCEED`                          | 同 `PROCEED`                               |
| `SKIP`       | 保持本地条目不变（`POLICY_REJECTED`）            | 保持本地条目不变（`POLICY_REJECTED`） | 该条 clear 不参与扫描（`POLICY_REJECTED`） |

### `SyncPolicy.ValueAction` 语义对照

| 值裁决                   | 生效行为                                                                       |
| ------------------------ | ------------------------------------------------------------------------------ |
| `ValueAction.apply(val)` | 按事件版本写入，写入前复检版本、失效墓碑与 `isCacheable`；被拒绝时降级为失效。 |
| `ValueAction.INVALIDATE` | 丢弃回源值，按版本本地失效（`POLICY_INVALIDATED`）。                           |
| `ValueAction.SKIP`       | 保持本地驻留条目不变（`POLICY_REJECTED`）。                                    |

**常见陷阱**：

- 对于清空事件（`INVALIDATE_ALL` / `INVALIDATE_PREFIX`），`context.entry()` 恒为 `null`；请使用 `event.affectsPrefix(...)` 安全判断单 Key、前缀清空与整表清空的重叠关系。
- `admit` / `settle` 返回 `null` 或抛异常时，框架记录日志并上报 `SyncListener.SkipReason.POLICY_FAILED`，不会击垮分发线程。
- `EntryView.value()` 是只读共享引用——切勿原地修改。

见[设计决策：同步策略 API 与事件模型](design/sync-and-versioning.md#sync-policy-api-and-event-model)与[帧类型、优先级与清空语义](design/sync-and-versioning.md#wire-types-priority-and-clear-semantics)。

---

## 5. 定制 L1 Caffeine（ZetaCacheCustomizer 与 ZetaCacheBuilder）

注册一个或多个 `@Bean ZetaCacheCustomizer`（在 Zeta 应用 `zeta.cache.max-size` 兜底之前按 `@Order` 依次执行），在不暴露内部条目类型的前提下挂载 Caffeine 扩展点：

- `maximumWeight(long, ToIntBiFunction<String, Object>)` — 切换为按权重驱逐并覆盖 `zeta.cache.max-size`（最大总权重 `>= 1`；返回负权重抛 `IllegalArgumentException`）。
- `removalListener(RemovalListener<String, EntryView>)` / `evictionListener(RemovalListener<String, EntryView>)` — 接收不可变 `EntryView` 快照。
- `scheduler(Scheduler)`、`executor(Executor)`、`ticker(Ticker)`。

```java
@Bean
ZetaCacheCustomizer weightedCacheCustomizer() {
  return (builder) ->
    builder
      .maximumWeight(64L * 1024 * 1024, (key, value) -> value instanceof byte[] bytes ? bytes.length : 1024)
      .evictionListener((key, entry, cause) -> log.debug("evicted key={} cause={}", key, cause));
}
```

**常见陷阱**：

- 所有定制器合计最多调用一次 `maximumWeight(...)`（重复调用抛出 `IllegalStateException`）。
- 启用按权重驱逐后，Micrometer 自动绑定 `zeta.cache.weight`，App `/actuator/zeta` 追加 `local.weightedSize` 与 `local.maximumWeight`（见 [MONITOR §2](MONITOR.zh.md#2-app-诊断actuatorzeta) 与 [§4.1](MONITOR.zh.md#41-app-指标)）。
- `recordStats()` 与可变过期策略由 Zeta 托管，不可替换。

见 [CONFIG §3](CONFIG.zh.md#3-l1-缓存ttl-与后台预热及主动刷新)与[设计决策：缓存表](design/cache-engine.md#cache-table)。

---

## 6. 自定义 Worker 服务发现（WorkerDiscovery SPI）

在 Spring Cloud `DiscoveryClient` 之外的注册体系（原生 Nacos SDK、Consul 客户端、Kubernetes EndpointSlice Watch）中，注册 `@Bean WorkerDiscovery`（`zeta` 内零外部依赖）。注册后无需填写 `zeta.workers` 即可自动激活集群模式与 gRPC 传输（除非显式设置 `zeta.cluster.enabled=false` 或 `zeta.worker.enabled=true`）。

```java
@Bean
WorkerDiscovery customWorkerDiscovery(RegistryClient client) {
  return new WorkerDiscovery() {
    @Override
    public List<WorkerEndpoint> resolve() {
      try {
        return client
          .healthyWorkers()
          .stream()
          .map((w) -> new WorkerEndpoint(w.host(), w.grpcPort()))
          .toList();
      } catch (Exception e) {
        return List.of(); // 瞬时故障返回空列表，保留既有活跃连接
      }
    }

    @Override
    public boolean isDynamic() {
      return true; // 静态列表返回 false 以跳过周期轮询
    }

    @Override
    public AutoCloseable subscribe(Runnable onChange) {
      return client.watch("zeta-worker", onChange); // 停机时自动关闭
    }
  };
}
```

**常见陷阱**：

- `resolve()` 必须轻量且非阻塞；查询异常时返回 `List.of()` 而非抛出（空列表不会断开已有连接）。
- `WorkerEndpoint(host, port)` 会对 `host` 执行 trim 并校验非空与端口范围 `[1, 65535]`。
- **Worker 池分组过滤（`zeta.group`）**：保持 `WorkerEndpoint(host, port)` 精简（每个 `Zeta` 实例只对接一个 Worker 池）。`DiscoveryClientWorkerDiscovery` 通过 `?group=<name>&group-meta=zeta.group` 过滤实例（期望组为 `"default"` 时匹配缺失/空白 `group-meta` 或 `"default"`；非默认组要求精确匹配）。自定义 `WorkerDiscovery` 应仅返回归属本 App `zeta.group` 的 Worker；Worker 端也会在 `startCall` 对 `x-zeta-group-bin` 执行快速失败校验（不匹配返回 `PERMISSION_DENIED`）。
- App 必须直连**每一台**在线 Worker（`N×M` 全网格）——严禁把 Worker 放在单一 L4/L7 VIP 代理之后，否则同 Key 计数会被拆散到不同滑动窗口。

Nacos / Consul / Eureka 完整配置、Spring Cloud `discovery://` 与自定义 Worker 打包见[部署指南 §4](DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)及[设计决策：服务发现、重连与帧边界](design/transport-and-reporting.md#discovery-reconnects-and-wire-bounds)。

---

## 7. 应用测试工具（ZetaTestClock 与 ZetaWorkerContainer）

- **`ZetaTestClock`**（`io.github.hyshmily.zeta.ZetaTestClock`，位于 `zeta`）：确定性 `AutoCloseable` 虚拟时钟兼 Caffeine `Ticker`，无需 `Thread.sleep` 即可编写 TTL/过期单测。务必配合 try-with-resources 使用，以便 `close()` 恢复真实时间。
- **`ZetaWorkerContainer`**（`io.github.hyshmily.zeta.transport.grpc.testing.ZetaWorkerContainer`，`zeta-transport-grpc` 可选 Testcontainers 支持）：启动 `ghcr.io/hyshmily/zeta-worker:2.0.0`，暴露 `9090` / `8080` 并等待 `/actuator/health/readiness` 返回 HTTP `200`。

```java
// 1. 确定性 TTL 与过期测试（零 sleep）
// 在 Caffeine 构建 L1 表前将 ZetaTestClock 注册为 Bean；Spring 在关闭时自动调用 AutoCloseable.close()
@TestConfiguration
static class TestClockConfig {

  @Bean(destroyMethod = "close")
  ZetaTestClock zetaTestClock() {
    return ZetaTestClock.fixed();
  }

  @Bean
  ZetaCacheCustomizer testClockCustomizer(ZetaTestClock clock) {
    return clock.customizer();
  }
}

// 在测试方法中注入 ZetaTestClock 与 Zeta（独立单测也可配合 ApplicationContextRunner 使用 try-with-resources）
zeta.put("items:1", "v1", PutPolicy.hardTtl(Duration.ofSeconds(30)));

clock.advance(Duration.ofSeconds(31));

assertThat(zeta.getIfPresent("items:1")).isNull();

// 2. 基于 Testcontainers 启动真实 Worker 容器（JUnit 5）
try (
  ZetaWorkerContainer worker = new ZetaWorkerContainer()
    .withAppName("order-service")
    .withGroup("orders")
    .withAuthToken("test-token")
    .withRulesFile(Path.of("src/test/resources/worker-rules.yml"))
) {
  worker.start();
  String endpoint = worker.workerEndpoint(); // host:mapped9090
  String mgmtUrl = worker.managementBaseUrl(); // http://host:mapped8080
}
```

Zeta 自身的五层测试注解、`testing/testkit` 辅助工具（`VirtualClock`、`RaceGate`、`RecordingExecutor`、`Await`）以及 CI 验证 Profile 请参见[测试指南](TESTING.md)。
