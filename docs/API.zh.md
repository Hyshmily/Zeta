[← 返回首页](../README.zh.md) · [English](API.md) · [扩展点](EXTENSIONS.zh.md) · [配置](CONFIG.zh.md) · [监控](MONITOR.zh.md) · [部署](DEPLOY.zh.md)

# Zeta API 与注解指南

编程式 `Zeta` 门面、策略选项、数据加载器、模式级预热与保活策略（Warm Policy），以及声明式注解（`@ZetaCached`、`@ZetaPut`、`@ZetaInvalidate`）的完整使用手册。事件监听、自定义热度/同步策略、Caffeine 定制与自定义服务发现请参见[扩展点与 SPI 指南](EXTENSIONS.zh.md)。

## 1. 核心契约：Key、TTL 与 Null 语义

- **扁平业务 Key，无隐式信封**：你传入什么 `String`（如 `"users:42"`、`"app:v1:orders:9"`、`"home_banner"`），框架就按原文存储、按原文匹配 `KeyPattern`、按原文传给 `CacheLoader` / `SyncEvent` / `HeatLease`，并按原文交由 Worker 规则评估。前缀片段务必以分隔符结尾（`"users:"`，而非 `"users"`），避免前缀清空或模式匹配误伤 `"users_audit:1"`。见 [CONTEXT.md — Business Key](../CONTEXT.md#core-concepts) 与[设计决策：身份、边界与公开类型](design/api-and-runtime.md#identity-boundaries-and-public-types)。
- **单一 TTL 归属**：条目的硬/软有效期仅在创建时决定：
  - 显式 `put` / `@ZetaPut` 通过 `PutPolicy` 声明；
  - 隐式回填（读穿透未命中、缺失 Key 的 `refresh`、预热、冷节点对端 `REFRESH`）优先取声明该方法的 `@ZetaCached` 静态 TTL，其次取该 Key 模式的 `Ttl` 契约，最后回退到全局 `zeta.cache.hard-ttl`（软窗口关闭）；
  - 读操作**不接受任何 TTL**，热度状态也绝不改写条目 TTL。见[设计决策：TTL 模型](design/cache-engine.md#ttl-model)。
- **TTL 声明词汇表**：在注解与策略的毫秒声明中，`0` 表示继承模式/全局默认值，`-1` 表示关闭软过期（`hardTtl` 拒绝 `-1`），`Long.MAX_VALUE`（`hardTtl` 上对应 `"permanent"`）表示永不过期。有限压缩 TTL 上限为 `2^31 - 1` 秒（`2147483647000` ms，约 68 年）。公开的 `Duration` 工厂方法拒绝 `< 1ms` 的值（含 `Duration.ZERO`），避免亚毫秒被静默当成“继承”。
- **Null 与参数校验**：`null` 与 `Optional.empty()` 永不缓存。非法 Key（null/空白）、负 TTL（软过期 `-1` 除外）、非正计数、负 `localTopKeys(limit)`、非法 `KeyPattern` 与 `maximumWeight < 1` 抛出 `IllegalArgumentException`；必填回调、值、集合或 `Class<V>` 为 null 时抛出 `NullPointerException`。批量方法采用**全有或全无**校验，并按首次出现顺序去重。

---

## 2. 编程式门面（Zeta）

注入 `Zeta` Bean（Spring Bean 名称 `zeta`，默认实现 `DefaultZeta`）。全部方法均为线程安全。见[设计决策：核心动词、预热与探测](design/api-and-runtime.md#core-verbs-warming-and-probes)。

### 方法分组与子视图

| 分组                     | 方法                                                                                                                                                                  | 核心语义                                                                                                                                   |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| 读取（读穿透）           | `get(key, loader/supplier/Class[, GetPolicy])`、`getAll(keys, batchLoader/Class[, GetPolicy])`                                                                        | 经 `SingleFlight`（单飞合并）合并未命中；`Class<V>` 重载使用模式 Loader，缺失抛 `IllegalStateException`，类型不符抛 `ClassCastException`。 |
| 读取（无 Loader 缓存读） | `getIfPresent(key[, Class])`、`getAllPresent(keys[, Class])`                                                                                                          | 仅命中新鲜 L1 条目；计命中/未命中并参与热点检测；绝不回源或刷新。                                                                          |
| 探测（静默）             | `peek(key[, Class])`、`peekEntry(key)`、`peekAll(keys[, Class])`、`peekAllEntries(keys)`                                                                              | 无回源、无刷新、无统计与热点检测副作用；硬过期条目会被驱逐，软过期条目原样返回。                                                           |
| 写入                     | `put(key, val[, PutPolicy])`、`putAll(entries[, PutPolicy])`                                                                                                          | 默认同步广播无业务值失效帧；处于活跃事务中默认延迟至 `afterCommit`，除非开启 `immediate`。                                                 |
| 失效                     | `invalidate(key[, InvalidatePolicy])`、`invalidateAll(keys[, InvalidatePolicy])`、`invalidatePrefix(prefix[, InvalidatePolicy])`、`clearAll([InvalidatePolicy])`      | 默认 `Scope.BOTH` + 事务延迟提交；清空类操作使用版本水位拦截在途回填。                                                                     |
| 刷新（仅更新值）         | `refresh(key, supplier/loader[, RefreshPolicy])`、`refresh(key[, RefreshPolicy])`、`refreshAll(map/keys+batchLoader/keys[, RefreshPolicy])`                           | 保留驻留条目原有的硬/软时长声明；默认仅本机生效。                                                                                          |
| 计数打标（委托）         | `tag(key[, count])`、`tagAll(map/keys)`                                                                                                                               | 委托给 `detector().tag*(..., TagMode.RECORD)`。                                                                                            |
| 异步（`zeta.async()`）   | `get`、`getAll`、`refresh`（均含带/不带策略重载）                                                                                                                     | 非阻塞 `CompletionStage` 接口，与同步调用共享 `SingleFlight`。                                                                             |
| 检测（`detector()`）     | `tag`/`tagAll`（`TagMode`）、`isClusterHealthy()`、`aliveWorkers()`、`isLocalHot(key)`、`isClusterHot(key)`、`isHot(key)`、`clusterLease(key)`、`localTopKeys(limit)` | 热度查询均为只读操作，绝不阻塞等待集群 I/O。                                                                                               |
| 预热（`warm()`）         | `prewarm`/`prewarmAll`、`renew`/`renewAll`、`resolve(key)`、`resolvePattern(pattern)`、`defaultPolicy()`、`isEnabled()`、`isKeepWarmArmed(key)`                       | 异步、仅本机生效、不记录访问计数，通过 `WarmOutcome` 返回结果而不抛拒绝异常。                                                              |
| 统计（`stats()`）        | `ZetaCacheStats(hitCount, missCount, evictionCount, estimatedSize)` 及 `requestCount()`、`hitRate()`、`missRate()`                                                    | 进程生命周期累计命中/未命中/驱逐计数与实时预估容量。                                                                                       |
| 逃生口（`unsafe()`）     | `entries()`、`cleanUp()`、`forgetDedup(String...)`                                                                                                                    | 只读快照（`EntryView`）、手动触发 Caffeine 维护、以及清理在途去重记录。                                                                    |

### 读穿透、无 Loader 缓存读与静默探测

```java
// 读穿透（默认 GetPolicy：SOFT_REFRESH、report=true、callerRuns=false）
User user = zeta.get("users:42", () -> userRepo.findById(42L));

// 走模式 Loader 的读穿透（L1 未命中且无对应 Loader 时抛 IllegalStateException）
User loaded = zeta.get("users:42", User.class);

// 无 Loader 缓存读（Cache-Aside）：仅命中新鲜条目，计命中/未命中并参与热点检测
User cached = zeta.getIfPresent("users:42", User.class);

if (cached == null) {
  cached = userRepo.findById(42L);
  if (cached != null) {
    zeta.put("users:42", cached);
  }
}

// 静默诊断探测：不回源、不刷新、不计数、不上报
EntryView view = zeta.peekEntry("users:42");

if (EntryView.isLive(view) && view.isStale()) {
  log.debug("stale version={} remainingHard={}", view.dataVersion(), view.remainingHard());
}
```

> [!WARNING]
> 切勿在业务请求路径使用 `peek` / `peekEntry`——它既不计请求统计也不喂给热点检测，只走 `peek` 的热点 Key 会在高流量下被错误冷却。同样不要在同一请求内 `getIfPresent()` 返回 `null` 后紧接着再调 `get()`，否则同一未命中会被计两次。

`EntryView` 暴露 `value()`（直接引用，视作只读）、`valueAs(Class<V>)`、`dataVersion()`、`isSoftExpired()`、`isHardExpired()`、`hasSoftTtl()`、`isLive()`（以及空安全的静态方法 `EntryView.isLive(view)`）、`isFresh()`、`isStale()`、`isPermanent()`、`remainingHard()` 与 `remainingSoft()`（永久或关闭软过期时返回 `null`）。见[设计决策：读路径](design/cache-engine.md#read-path)与[过期与刷新](design/cache-engine.md#expiry-and-refresh)。

### 策略选项与异常语义

所有策略类均为不可变对象，常用组合复用单例；派生修改统一使用 `with*`（无 `set*`）。传入 `null` 等价于使用对应方法的 `defaults()`。

| 类型               | 常用工厂与访问器                                                                                                                                                                                                                                        | 默认值与语义                                                                                                                                                                                             |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GetPolicy`        | `defaults()`、`revalidate()`、`returnStale()`、`noReport()`、`callerRuns()`、`withStalePolicy(StalePolicy)`、`withReport(boolean)`、`withCallerRunsLoader(boolean)`                                                                                     | `StalePolicy.SOFT_REFRESH`、`report = true`、`callerRuns = false`。默认在加载池执行（支持超时中断）；开启 `callerRuns()` 则留在调用线程。                                                                |
| `PutPolicy`        | `defaults()`、`localOnly()`、`immediate()`、`of(Ttl)`、`hardTtl(Duration)`、`permanent([Duration])`、`withTtl(Ttl)`、`withTtl(Duration, Duration)`、`withHardTtl`、`withPermanentHardTtl`、`withSoftTtl`、`disableSoftTtl`、`withSync`、`withImmediate` | `sync = true`、`immediate = false`，继承模式/全局 TTL。广播无业务值 `INVALIDATE`（`putAll` 为 `INVALIDATE_BATCH`）；`putAll` **不保证跨 Key 原子性**（按 4096 版本块取号；单帧上限 1000 条 / 128 KiB）。 |
| `InvalidatePolicy` | `defaults()`、`localOnly()`、`remoteOnly()`、`immediate()`、`immediate(Scope)`、`withScope(Scope)`、`withImmediate(boolean)`；`Scope`：`LOCAL`、`REMOTE`、`BOTH`（`remote()`）                                                                          | `Scope.BOTH`、`immediate = false`。在活跃 Spring 事务中，失效（含 `Scope.REMOTE`）默认延迟至 `afterCommit`，除非设置 `immediate = true`。                                                                |
| `RefreshPolicy`    | `defaults()`、`synced()`、`immediate()`、`syncedImmediate()`、`withSync(boolean)`、`withImmediate(boolean)`                                                                                                                                             | `sync = false`（仅本机）、`immediate = false`。`synced()` 在回源成功后广播 `REFRESH`；返回 `null` 或被拒收时保持驻留条目不动。                                                                           |
| `Ttl`              | `of(Duration)`、`of(Duration, @Nullable Duration)`、`permanent()`、`permanent(@Nullable Duration)`、`hardTtl()`、`softTtl()`、`hardTtlMs()`、`softTtlMs()`、`isPermanent()`、`hasSoftTtl()`                                                             | 解析后的寿命基线。`Ttl.of(hard)` 会显式关闭软过期（而 `PutPolicy.hardTtl(hard)` 则继承原有软窗口）。                                                                                                     |

**抑制 vs 空结果 vs 失败**：Loader 返回 `null` 属于空读（不缓存）。被保护机制拦截的加载在存在未硬过期旧值时回退返回旧值，否则抛出 `ZetaSuppressedException`（携带 `key()` 与 `reason()`：`BREAKER_OPEN`、`TIMEOUT` 或 `SATURATED`）。Loader 抛出异常时同样优先返回未硬过期旧值，否则原样抛出原始异常——绝不会伪装成 `null`。见[设计决策：写路径](design/cache-engine.md#write-path)、[失效](design/cache-engine.md#invalidation)与[选项、SPI 与准入](design/api-and-runtime.md#options-spis-and-admission)。

### 非阻塞异步接口（`zeta.async()`）

`Zeta.Async` 返回 `CompletionStage` 而不阻塞调用线程：新鲜 L1 命中直接同步完成无线程切换，`SOFT_REFRESH` 下的软过期命中立即返回旧值并触发后台刷新，未命中则与同步/异步调用方共同在 `SingleFlight` 内合并。

```java
// 单 Key 异步读穿透
CompletionStage<User> userStage = zeta.async().get("users:42", () -> userClient.fetchAsync(42L), GetPolicy.defaults());

// 批量异步读穿透（未命中 Key 按熔断器分片各调用一次）
CompletionStage<Map<String, User>> usersStage = zeta
  .async()
  .getAll(List.of("users:1", "users:2"), (shardKeys) -> userClient.fetchBatchAsync(shardKeys));

// 仅更新值的异步刷新（保留驻留条目的既有硬/软时长）
CompletionStage<User> refreshed = zeta
  .async()
  .refresh("users:42", () -> userClient.fetchAsync(42L), RefreshPolicy.synced());
```

### 检测、预热、统计与维护视图

- **`zeta.detector()`**：对存储在 L1 之外的 Key 使用 `TagMode.RECORD`（共享 `WaveCounter`）、`DETECT_ONLY`（直写本地 Sketch）或 `REPORT_ONLY`（直报 Worker）。`isClusterHealthy()` / `aliveWorkers()` 读取 `HealthView`；`isLocalHot`、`isClusterHot`、`isHot`、`clusterLease(key)` 仅做只读热度探测；`localTopKeys(limit)` 返回 `List<TopKey>`（`(String key, long count)`）。
- **`zeta.warm()`**：主动异步预热（Prewarm）或保活续期（Keep-Warm），返回 `CompletionStage<WarmOutcome>`（`prewarmAll` / `renewAll` 返回不可变保序 `Map<String, WarmOutcome>`）。显式调用 `prewarm(key)` 因点名目标 Key 而忽略模式的 `prewarm` 触发器，但仍遵循 `zeta.warm.enabled`、Loader 存在性与驻留状态。`resolve(key)` / `resolvePattern(pattern)` / `defaultPolicy()` 返回不含 Loader 引用的 `KeyPolicyView`（`matchedPattern`、`ttl`、`prewarm`、`keepWarm`、`hasLoader`、`hasBatchLoader`、`warmEnabled`、`prewarmSource`、`keepWarmSource`，其中 `Source` 枚举值为 `YAML_OVERRIDE`、`PROGRAMMATIC`、`GLOBAL`）。
- **`WarmOutcome`**（13 个终态，归入 6 个互斥 `Category`）：
  - `APPLIED`：`STORED`（`isApplied() == true`、`isResident() == true`）。
  - `NOOP`：`ALREADY_RESIDENT`（`isResident() == true`）、`ABSENT_OR_EXPIRED`。
  - `REFUSED`（`isRefusedByPolicy() == true`）：`DISABLED`、`NO_LOADER`、`TRIGGER_REJECTED`。
  - `UNAVAILABLE`：`SATURATED`（`isSuppressed()`）、`BREAKER_OPEN`（`isSuppressed()`）。
  - `SUPERSEDED`：`SUPERSEDED`。
  - `NOT_STORED`：`EMPTY`、`DECLINED`、`TIMEOUT`（同时满足 `isSuppressed()` **与** `isFailure()`）、`FAILED`（`isFailure()`）。
    指标打标请优先使用 `outcome.category()`，避免 `TIMEOUT` 被重复计数。
- **`zeta.unsafe()`**：`entries()` 返回只读 `EntryView` 快照；`cleanUp()` 手动执行待处理的 Caffeine 维护；`forgetDedup(keys...)` 在带外变更后作废对应的在途 `SingleFlight`。

---

## 3. 数据加载器（CacheLoader 与 BatchCacheLoader）

`io.github.hyshmily.zeta.CacheLoader<V>` 与 `io.github.hyshmily.zeta.BatchCacheLoader<V>` 均为 `@FunctionalInterface`，简单场景可直接传入 Lambda、方法引用或 `Supplier`。

| 方法                                                                       | 调用时机                                                                                                                                                                                         | 默认行为                  |
| -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------- |
| `CacheLoader.load(String)` / `BatchCacheLoader.loadBatch(Set<String>)`     | 前台读未命中时调用（`loadBatch` 按熔断器分片接收不可变非空 Key 集合）。                                                                                                                          | 抽象方法                  |
| `CacheLoader.reload(String)` / `BatchCacheLoader.reloadBatch(Set<String>)` | 后台软刷新、保活续期（Keep-Warm）、`refresh`/`refreshAll`、预热及对端 `REFRESH`。`refreshAll(keys, batchLoader)` 整批调用一次 `reloadBatch`；`getAll`/`prewarmAll`/`renewAll` 按熔断器分片调用。 | 委托 `load` / `loadBatch` |
| `isCacheable(String, V)`                                                   | 写入 L1 前对加载器获取的非 `null` 值做逐 Key 准入判断（`null` 不回调本方法；显式 `put` 从不调用本方法）。                                                                                        | 返回 `true`               |

**静态工厂**（按语义区分命名，避免 Lambda 重载歧义）：

- `CacheLoader`：`admitting(load, BiPredicate)` / `admitting(load, Predicate)`、`reloading(load, reload)` / `reloading(load, reload, Predicate)` / `reloading(load, reload, BiPredicate)`、`supplying(Supplier)` / `supplying(Supplier, Predicate)`。
- `BatchCacheLoader`：`admitting(loadBatch, BiPredicate)` / `admitting(loadBatch, Predicate)`、`reloading(loadBatch, reloadBatch)` / `reloading(loadBatch, reloadBatch, Predicate)` / `reloading(loadBatch, reloadBatch, BiPredicate)`。

```java
// 区分前台 load（开启 callerRuns() 时可访问调用方事务/安全上下文）与无状态后台 reload
CacheLoader<User> userLoader = CacheLoader.reloading(
  (key) -> userRepo.findByKeyInTx(key),
  (key) -> userReadOnlyRepo.findSnapshotByKey(key), // 返回 null 跳过替换，旧条目继续服务
  (key, user) -> user.isActive() && !user.isPlaceholder()
);

User user = zeta.get("users:42", userLoader, GetPolicy.defaults().callerRuns());

// 批量加载器：未命中按熔断器分片分组；缺失或值为 null 的条目视为未命中
BatchCacheLoader<User> batchLoader = BatchCacheLoader.admitting(
  (keys) -> userRepo.findAllByKeys(keys),
  (key, user) -> user.isActive()
);

Map<String, User> users = zeta.getAll(List.of("users:1", "users:2", "orders:9"), batchLoader);
```

**不同 Loader 注册状态下的框架行为**

| 框架组件                                          | 该 Key 模式已注册 Loader（或命中 `fallbackLoader`）                    | 均未注册 Loader                                                                                             |
| ------------------------------------------------- | ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `HeatPolicy` 预热                                 | 异步加载缺失值并为已驻留条目开启保活续期；建连快照仅开启保活续期       | 跳过预热；`HOT` 仍正常触发 `HeatListener`                                                                   |
| `SyncReceiver`（对端 `REFRESH`）                  | 异步回源并按版本更新 L1                                                | 降级为按版本本地失效（存在活跃驻留条目或允许冷预热时记 `NO_LOADER`；若缺失/不可预热则记 `NOT_PREWARMABLE`） |
| `SyncPolicy.settle`（对端 `REFRESH` L1 写入裁决） | 回源完成后调用，可变换、保留或失效结果（变换后重新校验 `isCacheable`） | 不进入此步骤（因无 Loader 已在上一步降级为本地失效）                                                        |

**常见陷阱**：

- `isCacheable` 在提交写入的线程上执行——务必保持轻量、无副作用、非阻塞且线程安全；抛出异常会被视作拒绝写入（`false`）。
- 切勿在 Loader 内部重入同一 Key 的 `get` / `getAll`：同线程自重入会立即抛出 `IllegalStateException`。
- 使用 `getAll` + `callerRuns()` 时，若处于活跃读写事务中，该批量调用会隔离执行（不与其他调用共享 Follower，也不写入 L1）。
- `reload` / `reloadBatch` 返回 `null` 或遗漏某 Key 时会保留现有驻留条目，而不会把可用值刷成未命中。

见[设计决策：读路径](design/cache-engine.md#read-path)、[重载守卫与 SingleFlight 集成](design/cache-engine.md#reload-guard-and-singleflight-integration)与[选项、SPI 与准入](design/api-and-runtime.md#options-spis-and-admission)。

---

## 4. 模式策略与后台预热（ZetaKeyPolicyConfigurer）

通过一个或多个 `@Bean ZetaKeyPolicyConfigurer`（按 `@Order` 执行）按 Key 模式声明 TTL 基线、后台 Loader、熔断器分片以及预热/保活触发器，也可在可逆读方法上用 `@ZetaCached(pattern = ...)` 绑定 Loader。所有声明在启动期合并并冻结为不可变快照。

**解析优先级**（冻结时一次性展开）：

- Key 匹配：`EXACT` 模式 > 最高优先级非精确规则（`leadingLiteral.length()` 降序 → `TEMPLATE` 优先于 `PREFIX` → `totalLiteralLength` 降序 → `slotCount` 降序 → `canonical` 升序）> 全局默认。
- 维度覆盖：`zeta.warm.overrides`（仅触发器）> 编程式注册（`ZetaKeyPolicyConfigurer` / `@ZetaCached(pattern = ...)`）> 最近父前缀/模板（`PREFIX` → `TEMPLATE` → `EXACT`）> 全局 `zeta.*` 默认值。

| 注册方法                                                         | Loader 接收参数                    | 说明                                                                                                                                                                                                                           |
| ---------------------------------------------------------------- | ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `registry.pattern(pattern, r -> ...)`                            | —                                  | 精确 Key（`"home_banner"`）、复合模板（`"catalog:{0}:{1}"` / `"users:{id}:profile"`）或尾部 `*` 前缀（`"users:*"`）；`"users:{id}"` 会折叠为 `"users:*"`。空白、裸 `"*"`、中间含 `"*"`、缺少前导字面量及相邻槽位在启动期拒绝。 |
| `r.loader(CacheLoader<?>)` / `r.loader(Supplier<?>)`             | 业务 Key 原文 / 无参（`Supplier`） | 全量 Key（`"users:42"`）原样透传；`Supplier` 忽略 Key。支持 `EXACT`、`PREFIX` 与 `TEMPLATE`。                                                                                                                                  |
| `r.suffixLoader(CacheLoader<?>)`                                 | 剥离前缀后的后缀（`"42"`）         | 仅用于 `PREFIX` 模式；`load`、`reload` 与 `isCacheable` 均接收后缀。                                                                                                                                                           |
| `r.suffixLoader(parser, loader)`                                 | 解析后的领域 `<ID>`                | 仅用于 `PREFIX` 模式；非法后缀（parser 返回 `null` 或抛异常）直接返回 `null`，不调用 `loader`。                                                                                                                                |
| `r.batchLoader(BatchCacheLoader<?>)`                             | 业务 Key 原文集合                  | 支持 `EXACT`、`PREFIX` 与 `TEMPLATE`；未声明单 Key Loader 时自动适配给单 Key 操作复用。                                                                                                                                        |
| `r.suffixBatchLoader(BatchCacheLoader<?>)`                       | 剥离前缀后的后缀集合               | 仅用于 `PREFIX` 模式；将返回 Map 中的后缀自动拼回完整业务 Key。                                                                                                                                                                |
| `r.suffixBatchLoader(parser, loader)`                            | `Set<ID>`                          | 仅用于 `PREFIX` 模式；静默跳过非法后缀；若全部解析失败则不调用 `loader`。                                                                                                                                                      |
| `r.templateLoader(Class<A>, Function<A, ?>)`                     | 解码后的槽位 `A`                   | 单槽 `TEMPLATE`（`"users:{id}:profile"`）或 `PREFIX`（`"users:*"` / 折叠后的 `"users:{id}"`）；启动期执行规范编解码校验。                                                                                                      |
| `r.templateLoader(Class<A>, Class<B>, BiFunction<A, B, ?>)`      | 解码后的槽位 `(A, B)`              | 双槽 `TEMPLATE`；启动期执行双向夹逼（Meet-in-the-Middle）歧义证明与规范往返校验。                                                                                                                                              |
| `r.templateLoader(List<Class<?>>, Function<Object[], ?>)`        | 解码后的 `Object[]`（元素非空）    | 任意元数 `TEMPLATE` 或单槽 `PREFIX`；执行相同的启动期歧义与规范往返校验，无需额外函数式接口类型。                                                                                                                              |
| `r.decodedLoader(KeyDecoder, Function<@Nullable Object[], ?>)`   | `KeyDecoder.decode` 返回的数组     | `PREFIX` 或 `TEMPLATE` 上的任意元数 / 自定义拆分（如多 `String` Key）。                                                                                                                                                        |
| `r.ttl(Ttl)` / `r.ttl(hard[, soft])` / `r.ttlPermanent([soft])`  | —                                  | **同时**声明硬/软 TTL（`soft` 传 `null` 表示关闭，而非继承）。                                                                                                                                                                 |
| `r.hardTtl(Duration)` / `r.hardTtlPermanent()`                   | —                                  | 仅声明硬 TTL；软窗口仍继承父前缀或默认值。                                                                                                                                                                                     |
| `r.softTtl(Duration)` / `r.disableSoftTtl()`                     | —                                  | 仅声明或关闭软窗口；硬 TTL 仍继承父前缀或默认值。                                                                                                                                                                              |
| `r.prewarm(trigger)` / `r.keepWarm(trigger)` / `r.warm(trigger)` | —                                  | `HeatTrigger`：`OFF`（默认）、`LOCAL`、`CLUSTER`、`ANY`。                                                                                                                                                                      |
| `r.disableWarm()`                                                | —                                  | 显式将两个触发器均设为 `OFF`（可否决从父前缀继承的活跃触发器）。                                                                                                                                                               |
| `registry.fallbackLoader(loader)` / `fallbackBatchLoader(batch)` | 业务 Key 原文                      | 全局兜底 Loader，仅命中未匹配任何模式的 Key；每种最多注册一个。                                                                                                                                                                |
| `registry.subscribe(String...)`                                  | —                                  | 显式声明下行推送的字面量前缀（如 `"orders:"`）或裸 `"*"` 通配；拒绝内嵌 `'*'`（如 `"orders:*"`）。显式声明后可将自定义监听器/策略纳入窄范围订阅。                                                                              |

```java
@Configuration
public class WarmConfiguration {

  @Bean
  ZetaKeyPolicyConfigurer warmConfig(
    UserRepository userRepo,
    OrderRepository orderRepo,
    BannerRepository bannerRepo,
    GenericSource fallbackSource
  ) {
    return (registry) -> {
      registry.pattern("users:*", (rule) ->
        rule
          .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
          .prewarm(HeatTrigger.CLUSTER)
          .keepWarm(HeatTrigger.ANY)
          .loader(CacheLoader.admitting(userRepo::findByCacheKey, (k, u) -> u.isActive()))
      );

      // 更窄前缀覆盖硬 TTL 并关闭软窗口；继续继承父前缀的 Loader 与触发器
      registry.pattern("users:vip:*", (rule) -> rule.hardTtl(Duration.ofMinutes(30)).disableSoftTtl());

      // 带类型的后缀解析器：非法 ID 直接返回 null，不穿透仓库
      registry.pattern("orders:*", (rule) ->
        rule.suffixLoader(Long::valueOf, orderRepo::findById).warm(HeatTrigger.ANY)
      );

      // 复合扁平 Key 模板：启动期证明无歧义并解码为 (Long, Integer)
      registry.pattern("catalog:{0}:{1}", (rule) ->
        rule.templateLoader(Long.class, Integer.class, catalogRepo::findPage).warm(HeatTrigger.CLUSTER)
      );

      // 自定义 KeyDecoder 逃生口：支持多个无界 String 槽位
      registry.pattern("tenants:{tenant}:{slug}", (rule) ->
        rule.decodedLoader(tenantSlugDecoder, contentRepo::findByTenantAndSlug).warm(HeatTrigger.CLUSTER)
      );

      registry.pattern("home_banner", (rule) ->
        rule.ttlPermanent(Duration.ofSeconds(30)).loader(bannerRepo::loadCurrent).warm(HeatTrigger.CLUSTER)
      );

      // 动态多租户兜底（批量兜底同时自动适配单 Key 调用）
      registry.fallbackBatchLoader(fallbackSource::loadBatch);

      // 可选：显式声明下行推送订阅范围（字面量前缀或裸 "*"；勿传 "orders:*"）
      registry.subscribe("users:", "orders:", "catalog:", "tenants:", "home_banner");
    };
  }
}
```

**前缀定向下行推送（`SubscriptionMode`）**：在集群模式下，每个 App 在 `DOWNLINK` 请求中发送 `PrefixSubscription`（运行期扩围时经 `UPLINK` 发送增量更新），使 Worker 仅向匹配会话（及 `WILDCARD` 会话）推送按 Key 归属的 `HOT`/`COOL` 决策、`HOT` 快照与同步帧。通过 `zeta.cluster.subscription-mode`（默认 `AUTO`，可选 `STRICT`、`ALL`）与 `zeta.cluster.subscriptions` 控制行为（见 [CONFIG §1](CONFIG.zh.md#1-部署激活与租户身份)）：`AUTO` 在边界可证时收敛为已声明/显式前缀，遇到未覆盖的 Key、前缀、写入、失效或 `REPORT_ONLY`/潮汐访问时永久升级为 `"*"`（若存在自定义监听器/策略且未显式声明订阅，或存在兜底 Loader、无界动态注解或无窄前缀集合，则直接以 `"*"` 启动，见 [EXTENSIONS §2](EXTENSIONS.zh.md#2-事件监听器heatlistenersynclistenerzetaerrorlistener)）；`STRICT` 仅接收已声明/显式前缀，遇到未覆盖 Key 或前缀仅告警一次且不升级；`ALL` 始终订阅 `"*"`。

**常见陷阱**：

- 框架**不会**自动拾取独立的 `@Bean CacheLoader<Object>`——请通过 `ZetaKeyPolicyConfigurer` 或 `@ZetaCached(pattern = ...)` 注册。
- 仅注册 Loader 时，`prewarm` 与 `keepWarm` 默认仍为 `OFF`；配置 `softTtl` 也不会自动开启 `keepWarm`。
- 同一维度单一归属：同一模式注册两个 Loader 或两条冲突的 TTL 声明会在启动期失败；在同一 builder 上混用 `ttl(...)` 与 `hardTtl(...)` / `softTtl(...)` 同样会被拒绝。
- 任何非 `OFF` 触发器若解析不到 Loader，会在启动期失败；`zeta.warm.overrides` 未匹配到任何已声明模式或父前缀时同样失败。

见[设计决策：模式策略解析与后台预热](design/annotations-and-warming.md#key-policy-resolution-and-background-warming)与 [CONFIG §3](CONFIG.zh.md#3-l1-缓存ttl-与后台预热及主动刷新)。

---

## 5. 声明式注解

由 `ZetaAnnotationAutoConfiguration` 自动装配（无需 `@EnableCaching`）。每个方法只允许使用一族动词：`@ZetaCached` 单独使用，一个或多个 `@ZetaPut`（可搭配 `@ZetaInvalidate`），或一个或多个 `@ZetaInvalidate` 单独使用。

| 注解              | 作用目标                 | 核心属性                                                                                                                                                                                                                                                 |
| ----------------- | ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@ZetaCached`     | 方法、注解类型           | `key`（`pattern` 提供模板/精确 Key 时可为空）、`keyPrefix`、`pattern`、`decoder`（`KeyDecoder.None`）、`condition`、`unless`、`hardTtl`、`softTtl`、`report`（`true`）、`prewarm`（`INHERIT`）、`keepWarm`（`INHERIT`）、`stalePolicy`（`SOFT_REFRESH`） |
| `@ZetaPut`        | 方法、注解类型（可重复） | `key`（必填）、`keyPrefix`、`condition`、`unless`、`hardTtl`、`softTtl`、`sync`（`true`）、`immediate`（`false`）                                                                                                                                        |
| `@ZetaInvalidate` | 方法、注解类型（可重复） | `key` / `keys` / `clearPrefix` 严格三选一；`keyPrefix`、`condition`、`beforeInvocation`（`false`）、`immediate`（`false`）、`scope`（`Scope.BOTH`）                                                                                                      |

### `@ZetaCached`

- **四种合法的 `key`/`pattern` 组合**（其余组合均在启动期失败；框架不再自动推导 SpEL `pattern`）：
  1. **仅前台缓存**：填写 `key`（可选 `keyPrefix`），`pattern = ""`，`decoder = KeyDecoder.None.class`，`prewarm` / `keepWarm = INHERIT`。
  2. **统一模板 / 精确自预热（推荐）**：仅填 `pattern`（如 `"home_banner"`、`"users:{id}"`、`"users:{id}:profile"`、`"catalog:{categoryId}:{page}"` 或位置占位 `"catalog:{0}:{1}"`），`key = ""`，`keyPrefix = ""`，`decoder = KeyDecoder.None.class`。一份声明同时生成零 SpEL 格式化器、经过证明的双向夹逼反向解码器与路由 `KeyPattern`。
  3. **模板前向 + 自定义 `KeyDecoder`**：`pattern = "orders:{tenant}:{orderId}"`，`key = ""`，`decoder = TenantOrderDecoder.class`。保留零 SpEL 格式化与模板路由，由 `KeyDecoder` 负责反向拆分（如多 `String` 槽位）。
  4. **SpEL 前向 + `KeyDecoder`**：`key = "'search:' + #req.tenant + '/' + #req.query"`，`pattern = "search:*"`（或匿名模板 `"search:{}:{}"` / `"search:{0}:{1}"`），`decoder = SearchKeyDecoder.class`。此时 `pattern` 仅作路由，不绑定方法参数。
- `key` 为 SpEL（支持 `#p0`/`#a0`、编译保留的参数名、`#root.methodName`/`args`/`target`/`targetClass`、`@beanName`、`T(...)`）。每个 `OpPlus` 节点至少含一个已证 `String` 操作数且不含 `#result` / `#root` 的拼接链会编译为零 SpEL 格式化器（`CompiledExpression.ConcatTemplate`）。`keyPrefix` 为纯字面量文本（支持 `${...}` 占位符，不支持 SpEL；`key` 为空时拒绝），按原文前置拼接，不会把 `null` 拼成裸前缀。
- `hardTtl`、`softTtl`、`pattern` 与 `keyPrefix` 在启动期一次性解析 `${...}` 占位符。TTL 支持可读时长（`"500ms"`、`"30s"`、`"5m"`、`"1h"`、`"7d"`、`"PT5M"`）、关键字（`hardTtl` 为 `"permanent"`、`softTtl` 为 `"off"`）、整数毫秒或启动期可求值的无调用态 SpEL（依赖调用参数的动态 TTL 在 `@ZetaCached` 上会被拒绝）。
- 支持的返回类型：同步返回值、`Optional<T>`（拆包存入 L1，`Optional.empty()` 不缓存）、`CompletionStage` / `CompletableFuture` 以及可选 Reactor `Mono`。`void` / `Void`、裸 `Future`、`Stream`、`Flux` 及其他 `Publisher` 在启动期直接拒绝。**启用 `pattern` 自预热的方法不支持异步返回类型（`CompletionStage` / `Mono`）。**
- **模板可逆性与规范化标识**：支持的可逆标量为 `String`、8 种基本类型/包装类、`BigInteger`、`BigDecimal`、`UUID`（定长 36）、`LocalDate`、`LocalTime`、`LocalDateTime`、`Instant`、`Duration`，以及非空且满足 `toString().equals(name())` 的枚举。自动模板要求前导字面量非空、内部静态分隔符非空、不含 `*`、槽位与 `0..paramCount-1` 一一对应，并通过双向夹逼（Meet-in-the-Middle）锚字符证明（定长 `UUID`/`char` 可安全跨越任意分隔符；任意位置至多允许一个无界 `String`（或左右扫描汇合处的一个与分隔符重叠的槽位）；`LocalTime`/`LocalDateTime` 禁止紧邻 `:`）。前向格式化对 `null`、容器或空白值快速失败（`char`/`Character` 允许 `' '`）；反向解码强制校验 `String.valueOf(decoded).equals(slice)`。单槽 `"users:{id}"` 折叠为 `PREFIX("users:*")`，多槽参数名规范化为 `"catalog:{0}:{1}"`，因此重命名 Java 参数不会破坏 YAML 覆盖。
- **预热方法上的 `condition` 与 `KeyDecoder`**：仅引用方法参数的纯净 `condition`（不含 `#root` 与 `@bean`；因后台加载无调用方上下文，勿通过 `T(...)` 读取请求态 `ThreadLocal`）允许搭配 `pattern`，后台加载时基于解码出的 `args[]` 求值（为 `false` 时返回 `null`）；`unless` 仅允许 `#result` 与 `@bean`。`KeyDecoder`（`@FunctionalInterface`：`@Nullable Object @Nullable [] decode(String key)`）在 `AnnotatedWarmLoader.bindAll()` 阶段从唯一 Spring Bean 或非内部具体类无参构造解析（代理阶段绝不实例化）。返回 `null` 视为干净未命中（`DEBUG` 日志）；数组长度不符、基本类型为 `null` 或元素类型不匹配抛出 `IllegalStateException`。
- `prewarm` / `keepWarm` 使用 `WarmTrigger`（`INHERIT` 将归属留给 Configurer/YAML/全局默认值；`OFF` 显式否决）；非 `INHERIT` 时必须显式指定 `pattern`。

```java
@Service
public class CatalogService {

  // 统一多参数模板：零 SpEL 格式化、自动 prewarm/keepWarm 反向解码，YAML 覆盖键规范化为 "catalog:{0}:{1}"
  @ZetaCached(
    pattern = "catalog:{categoryId}:{page}",
    hardTtl = "${app.cache.catalog-ttl:2m}",
    softTtl = "30s",
    prewarm = WarmTrigger.CLUSTER,
    keepWarm = WarmTrigger.ANY
  )
  public PageResult<Product> listProducts(Long categoryId, int page) {
    return productRepo.findByCategory(categoryId, page);
  }

  // 自定义 KeyDecoder 逃生口：支持两个无界 String 槽位
  @ZetaCached(
    pattern = "orders:{tenant}:{orderId}",
    decoder = TenantOrderDecoder.class,
    hardTtl = "5m",
    prewarm = WarmTrigger.CLUSTER
  )
  public Order findOrder(String tenant, String orderId) {
    return orderRepo.find(tenant, orderId);
  }

  @ZetaCached(
    key = "'orders:' + #orderId",
    condition = "#orderId != null && !#bypass",
    unless = "#result.status == 'PENDING'",
    softTtl = "10s",
    hardTtl = "1m"
  )
  public Order getOrder(String orderId, boolean bypass) {
    return orderRepo.findById(orderId);
  }

  @ZetaCached(pattern = "home_banner", prewarm = WarmTrigger.CLUSTER, keepWarm = WarmTrigger.ANY)
  public Banner getHomeBanner() {
    return bannerRepo.load();
  }
}
```

### `@ZetaPut`

支持重复声明（`@ZetaPuts`），按声明顺序更新主 Key 与二级索引。引用 `#result` 的 `key` 在方法体返回后求值；不依赖 `#result` 的 `key` 在方法体执行前校验。TTL SpEL 可引用 `#result` 并总在写入时刻求值（方法返回非空且未被 `unless` 否决后）。每个 `@ZetaPut.condition` **仅门控自身这次写入**——同方法的其他 `@ZetaPut` 与配套 `@ZetaInvalidate` 仍独立执行。

```java
@Service
public class AccountWriteService {

  // 依赖 #result 的 key 解析为 null 时跳过写入（务必使用 keyPrefix，而非 "'accounts:' + #result.id"）；
  // unless 仅针对非 null 结果否决；写入/后置失效的瞬态异常上报至 ZetaErrorListener（保留方法返回值）
  @ZetaPut(
    key = "#result.id",
    keyPrefix = "accounts:",
    unless = "#result.status != 'ACTIVE'",
    hardTtl = "#result.isVip() ? '1h' : '10m'",
    softTtl = "30s",
    sync = true
  )
  @ZetaInvalidate(clearPrefix = "'accounts:list:'")
  public Account createAccount(AccountDraft draft) {
    return accountRepo.insert(draft);
  }

  @ZetaPut(
    key = "#token",
    keyPrefix = "sessions:",
    condition = "#token != null",
    sync = false,
    hardTtl = "30m",
    softTtl = "off"
  )
  public Optional<UserSession> refreshLocalSession(String token) {
    return sessionClient.fetch(token);
  }
}
```

### `@ZetaInvalidate`

支持重复声明（`@ZetaInvalidates`）。`key`、`keys`（数组或 `Iterable`，单次去重上限 **1024 个元素**）与 `clearPrefix` 严格三选一互斥。`keyPrefix` 可搭配 `key` 或 `keys`，与 `clearPrefix` 混用会被拒绝。`beforeInvocation = true` 在方法体前执行、禁止引用 `#result` 且隐含 `immediate = true`；仅设置 `immediate = true` 时保留后置顺序，但跳过事务 `afterCommit` 延迟。

```java
@Service
public class InventoryWriteService {

  @ZetaInvalidate(key = "#skuId", keyPrefix = "inventory:", beforeInvocation = true)
  public void deductStock(Long skuId, int quantity) {
    inventoryRepo.decrease(skuId, quantity);
  }

  @ZetaInvalidate(keys = "#skuIds", keyPrefix = "inventory:", condition = "#skuIds != null")
  public void deleteAll(List<Long> skuIds) {
    inventoryRepo.deleteAll(skuIds);
  }

  // 仅后置失效中引用 #result 的 key 允许通过安全导航返回 null 并跳过删除（务必用 keyPrefix，避免拼出 "config:null"）；
  // 不引用 #result 的 key 若在需要执行失效时解析为 null，将抛出 IllegalStateException
  @ZetaInvalidate(
    key = "#result?.configKey",
    keyPrefix = "config:",
    condition = "#result != null && #result.published",
    scope = InvalidatePolicy.Scope.REMOTE
  )
  public ConfigItem updateConfig(ConfigUpdateForm form) {
    return configRepo.update(form);
  }
}
```

### 组合注解（`@AliasFor`）

可使用 Spring `@AliasFor` 封装领域专属缓存注解：

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@ZetaCached(hardTtl = "1h", softTtl = "off")
public @interface DictCached {
  @AliasFor(annotation = ZetaCached.class, attribute = "key")
  String key() default "'dict:' + #code";
}
```

### 常见陷阱与启动校验

- **脱离调用栈的反射刷新**：后台软刷新与 `@ZetaCached(pattern = ...)` Loader 直接通过反射调用解包后的目标对象——绕过事务、方法安全与请求态切面（仅代理可见时的回退路径会带着绕过缓存读标记重入其余切面）。请勿在依赖调用态切面的方法上配置 `softTtl` 或 `pattern`；使用 `pattern` 时禁止 `condition` 引用 `#root`/`@bean`（纯参数 `condition` 会在后台加载中对解码后的 `args[]` 求值）以及依赖调用态的 `unless`。
- **标量与容器 Key 规则**：`String` 原文使用；其他非 null 标量走 `String.valueOf`（`42L` 与 `42` 会碰撞）。数组、`Collection` 与 `Map` 作为顶层 Key 会抛出 `IllegalStateException`。
- **`'prefix:' + #result?.prop` 会拼接出 `"prefix:null"`**：`'prefix:' + #arg` 的空值拦截快速路径仅适用于不含 `#result` 与 `#root` 的拼接及裸参数槽位。在 `#result` 表达式中请改用 `key = "#result?.prop", keyPrefix = "prefix:"`（`keyPrefix` 不会拼到 `null` 上）。
- **`REVALIDATE` 必须搭配软窗口**：`@ZetaCached(stalePolicy = StalePolicy.REVALIDATE, softTtl = "off")`（或 `"-1"`）会在启动期失败。
- **代理边界与快速失败扫描**：同类自调用绕过 AOP 代理；无接口的具体类 `final` 方法无法被 CGLIB 拦截。执行计划在代理创建阶段（含 JDK 动态代理）即完成扫描与校验，非法 SpEL、未知参数名、重复冲突动词或越界 TTL 会在启动期直接失败。

见[设计决策：动词模型与刷新绕过](design/annotations-and-warming.md#verb-model-and-refresh-bypass)、[Key 字符串化与 SpEL 守卫](design/annotations-and-warming.md#key-stringification-and-spel-guards)、[注解读路径](design/annotations-and-warming.md#annotation-reads)与[注解属性](design/annotations-and-warming.md#annotation-attributes)。
