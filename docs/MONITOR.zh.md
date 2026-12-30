[← 返回首页](../README.zh.md) · [English](MONITOR.md) · [API](API.zh.md) · [扩展点](EXTENSIONS.zh.md) · [配置](CONFIG.zh.md) · [部署](DEPLOY.zh.md)

# Zeta 监控指南

Zeta 提供两套互补的可观测能力：

- **Spring Boot Actuator 诊断端点（`/actuator/zeta`）**：在 App（`ZetaEndpoint`，只读）与 Worker（`ZetaWorkerEndpoint`，提供只读诊断并支持鉴权 `POST` 操作：`/actuator/zeta`、`/actuator/zeta/rules` 与 `/actuator/zeta/snapshot`）上统一的排障端点。
- **Micrometer 指标**：规范化 Prometheus/Grafana 指标命名（无 `.total` 后缀），完整提供描述、基础单位，并在未采样时上报 `Double.NaN`。

## 目录

- [1. 端点暴露与健康探针](#1-端点暴露与健康探针)
- [2. App 诊断：`/actuator/zeta`](#2-app-诊断actuatorzeta)
- [3. Worker 诊断：`/actuator/zeta`](#3-worker-诊断actuatorzeta)
- [4. Micrometer 指标参考](#4-micrometer-指标参考)

---

## 1. 端点暴露与健康探针

- **App**：引入 `spring-boot-starter-actuator` 并暴露 `health,zeta`（配合 `micrometer-registry-prometheus` 可追加 `prometheus`）。
- **Worker**：内置 `application.yml` 默认暴露 `health,prometheus`；在 `management.endpoints.web.exposure.include` 中追加 `zeta` 即可启用 `/actuator/zeta`。

```yaml
management:
  server:
    port: 8081 # 建议与业务端口隔离
  endpoints:
    web:
      exposure:
        include: health,zeta,prometheus
```

> [!NOTE]
> `zeta.monitor.redact-keys` 默认为 `true`，诊断端点会将业务 Key 脱敏为进程内 HMAC 令牌（`k#…(len=N)`）。脱敏不能替代访问控制：生产环境仍需通过内网端口隔离、Kubernetes `NetworkPolicy` 或 Spring Security 保护管理端点（见 [SECURITY.md](../SECURITY.md)）。

### Worker 双探针

- **`/actuator/health/liveness`**：仅检查进程存活（`livenessState,ping`），避免短暂网络抖动触发容器重启（重启会清空内存窗口并抬高 Epoch）。
- **`/actuator/health/readiness`**：反映上下文就绪状态，在加入预热 `WARMING` 期保持 `200 UP`（`ACCEPTING_TRAFFIC`），确保 Headless Service 将预热 Pod 暴露给 App 以接收双写上报。gRPC 端口在启动期绑定，绑定失败直接终止进程；停机期 `WorkerGracefulShutdown` 会先将就绪状态置为 `REFUSING_TRAFFIC`、广播 draining 心跳、执行尽力而为的停机快照导出（从等待中扣除导出耗时），并在等待完 `zeta.worker.shutdown-drain-delay` 后再排空 gRPC。

### 端点总览

| 端点路径                      | 方法   | 所属进程 | 核心用途                                                                                                                                                             | 关联配置                                       |
| ----------------------------- | ------ | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `/actuator/zeta`              | `GET`  | App      | 本地缓存命中统计、Top-K 排行、上报队列、集群健康、哈希环与同步状态                                                                                                   | [CONFIG §8](CONFIG.zh.md#8-决策监听同步与诊断) |
| `/actuator/zeta?key=…`        | `GET`  | App      | 单 Key 哈希环路由归属与本地诊断视图（空白 `key` 返回 HTTP `400`）                                                                                                    | [CONFIG §8](CONFIG.zh.md#8-决策监听同步与诊断) |
| `/actuator/zeta`              | `GET`  | Worker   | Worker 身份、会话数、检测窗口、`rulesHash`、重载次数/文件路径、名额、`windowTotal` 与规则统计（多租户模式无 `?app=` 时返回 `tenants` 汇总信封）                      | [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)  |
| `/actuator/zeta?app=…&key=…`  | `GET`  | Worker   | 单 Key 滑动窗口状态（多租户模式用 `app` 选择租户；`nextCheckInMs` 在 `Long.MAX_VALUE` 时为 `null`，未处于热态时计时与版本字段为 `null`；空白 `key` 返回 HTTP `400`） | [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)  |
| `/actuator/zeta?candidates=N` | `GET`  | Worker   | 可选 `approachingHot` 预览（`N` 取值 `[1, 200]`；遵守 `zeta.monitor.redact-keys` 脱敏；多租户模式须附带 `?app=`）                                                    | [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)  |
| `/actuator/zeta`              | `POST` | Worker   | 从规则文件同步热更新规则与 auth-tokens（多租户模式可选 `app`；`auth-tokens` 非空时校验令牌）                                                                         | [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)  |
| `/actuator/zeta/shadow`       | `GET`  | Worker   | 活跃与影子规则实时差异对比（`app`、可选 `ruleId`、可选 `limit` 范围 `[1, 200]`，样本 Key 脱敏）                                                                      | [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)  |
| `/actuator/zeta/rules`        | `POST` | Worker   | 鉴权内存规则变更（`action`：`upsert`、`promote`、`discard`；置 `runtimeOverride=true`、`persisted=false`）                                                           | [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)  |
| `/actuator/zeta/snapshot`     | `GET`  | Worker   | 脱敏快照元数据与当前/最近回放进度（绝不输出原始未脱敏 Key；多租户模式可选 `app`）                                                                                    | [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)  |
| `/actuator/zeta/snapshot`     | `POST` | Worker   | 鉴权执行快照 `export`、`import`、`replay` 或 `cancel`（`auth-tokens` 非空时校验令牌；`export` 传 `includeEntries=true` 返回可移植 JSON）                             | [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)  |

---

## 2. App 诊断：`/actuator/zeta`

```bash
APP=http://localhost:8080

# 运行时摘要（local.topKeys 最多返回 100 条）
curl -s "$APP/actuator/zeta" | jq

# 单 Key 诊断视图与哈希环路由查询（空白 ?key= 返回 HTTP 400）
curl -s "$APP/actuator/zeta?key=users:42" | jq
```

<details>
<summary><strong>示例 JSON 响应</strong>（<code>GET /actuator/zeta</code>）</summary>

```jsonc
{
  "appName": "order-service",
  "group": "default",
  "instanceId": "order-service-1",
  "nodeId": 412,
  "local": {
    "cacheSize": 87,
    "cacheHits": 150210,
    "cacheMisses": 8182,
    "cacheHitRate": 0.9483,
    "topKSize": 64,
    "topKCount": 158392,
    "topKeys": [{ "key": "k#9f2c1ab7d4e0(len=8)", "count": 1523 }],
    "policyRules": 4,
    "keepWarmArmed": 12,
    "circuitBreakerOpenShards": 0,
  },
  "report": {
    "enabled": true,
    "queueDepth": 0,
    "dropped": 0,
    "publishFailed": 0,
    "pendingKeys": 0,
  },
  "cluster": {
    "health": "healthy",
    "aliveWorkers": 3,
    "warmingWorkers": 0,
    "drainingWorkers": 0,
    "msSinceLastAnyHeartbeat": 420,
    "ringNodes": ["worker-0", "worker-1", "worker-2"],
    "warmingNodes": [],
    "leases": 5,
    "coolDispatchRejections": 0,
    "subscription": {
      "mode": "AUTO",
      "wildcard": true,
      "prefixes": [],
      "escalated": false,
    },
  },
}
```

</details>

| 字段分组  | 关键字段                                                                                                                                                                                   | 说明                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 身份信息  | `appName`、`group`、`instanceId`、`nodeId`                                                                                                                                                 | 租户名、Worker 池分组名、进程实例 ID 与 10 位时间戳节点 ID。                                                                                                                                                                                                                                                                                                                                                                          |
| `local`   | `cacheSize`、`cacheHits`、`cacheMisses`、`cacheHitRate`、`weightedSize`、`maximumWeight`、`topKSize`、`topKCount`、`topKeys`、`policyRules`、`keepWarmArmed`、`circuitBreakerOpenShards`   | `weightedSize` 与 `maximumWeight` 仅在 [`ZetaCacheCustomizer`](EXTENSIONS.zh.md#5-定制-l1-caffeinezetacachecustomizer-与-zetacachebuilder) 配置了 `maximumWeight` 时出现；`topKeys` 上限 100 条（`{key, count}`）；`topKCount` 为衰减后的追踪访问量（非单调累加）；`cacheHits`、`cacheMisses`、`cacheHitRate` 与 `cacheSize` 取自 `HotKeyCache` 请求级统计（与 `zeta.stats()` 一致，仅在缺少 `HotKeyCache` 时回退至 Caffeine 统计）。 |
| `report`  | `enabled`、`queueDepth`、`dropped`、`publishFailed`、`pendingKeys`                                                                                                                         | 上报派发器启动后出现 `queueDepth`、`dropped` 与 `publishFailed`；`pendingKeys` 来自 `AccessCounter`。                                                                                                                                                                                                                                                                                                                                 |
| `cluster` | `health`、`aliveWorkers`、`warmingWorkers`、`drainingWorkers`、`msSinceLastAnyHeartbeat`、`ringNodes`、`warmingNodes`、`leases`、`coolDispatchRejections`、`subscription`                  | `msSinceLastAnyHeartbeat` 在收到首帧心跳前为 `-1`；`ringNodes` 列出 `ACTIVE ∪ WARMING`，`warmingNodes` 列出预热子集；`subscription`（`{mode, wildcard, prefixes, escalated}`；开启 `zeta.monitor.redact-keys=true` 时脱敏 `prefixes`）仅在任一集群平面激活时出现。                                                                                                                                                                    |
| `?key=`   | `key`、`resident`、`fresh`、`stale`、`remainingHardMs`、`remainingSoftMs`、`dataVersion`、`localHot`、`clusterHot`、`clusterLease`、`keepWarmArmed`、`policy`、`ringOwner`、`warmingOwner` | `clusterLease` 为 `{nodeId, epoch, version}` 或 `null`；`warmingOwner` 为 `ringOwner` 顺时针之前的预热目标或 `null`；`policy` 为 `{matchedPattern, prewarm, prewarmSource, keepWarm, keepWarmSource, hasLoader, hasBatchLoader, warmEnabled, shard}`（模板模式中 `matchedPattern` 返回规范化骨架，如 `"catalog:{0}:{1}"`）或 `null`；`zeta.monitor.redact-keys=true` 时脱敏回显，空白 `key` 返回 HTTP `400`。                         |

---

## 3. Worker 诊断：`/actuator/zeta`

在 Worker 管理端点白名单中暴露 `zeta`（`management.endpoints.web.exposure.include: health,prometheus,zeta`）。

```bash
WORKER=http://worker:8080

# Worker 摘要（含 identity、sessions、detection、hot、detector、cooling、rules；
# 多租户模式省略 ?app= 时返回 {identity, tenants: {<app>: ...}}）
curl -s "$WORKER/actuator/zeta" | jq

# 选择租户并预览前 20 个逼近热点的非热 Key（范围 1..200；遵守 redact-keys 脱敏）
curl -s "$WORKER/actuator/zeta?app=orders&candidates=20" | jq

# 单 Key 滑动窗口查询（空白 ?key= 返回 HTTP 400；多租户模式附带 &app=<tenant>）
curl -s "$WORKER/actuator/zeta?key=users:42" | jq

# 手动触发规则文件同步热更新（仅 auth-tokens 为空时可省略 token；多租户模式附带 app）
curl -s -X POST -H "Content-Type: application/json" \
  -d '{"token":"<active-auth-token>"}' "$WORKER/actuator/zeta" | jq
```

<details>
<summary><strong>示例 JSON 响应</strong>（<code>GET /actuator/zeta</code>）</summary>

```jsonc
{
  "lifecycle": {
    "state": "ACTIVE",
    "warmupDurationMs": 2000,
    "warmupRemainingMs": 0,
  },
  "identity": {
    "appName": "order-service",
    "group": "default",
    "nodeId": "zeta-worker-0",
    "epoch": 1766621991000,
  },
  "sessions": {
    "active": 4,
    "opened": 6,
    "dropped": 0,
    "buckets": 1,
    "wildcardSessions": 4,
    "prefixSessions": 0,
  },
  "detection": {
    "window": "1000ms/8",
    "minHotCount": 100,
    "rulesHash": "1f2a3b4c5d6e7f80",
    "rulesReloads": 2,
    "rulesFile": "/etc/zeta/application.yml",
    "runtimeOverride": false,
  },
  "hot": {
    "active": 1234,
    "rejected": 12,
  },
  "shadow": {
    "rules": 1,
    "active": 18,
    "capacity": 10000,
    "rejected": 0,
  },
  "detector": {
    "activeWindows": 4321,
    "rejectedNewKeys": 7,
    "capacityEvictions": 3,
    "windowTotal": 184220,
  },
  "cooling": {
    "scheduled": 900,
  },
  "rules": [
    {
      "id": "users-prefix",
      "mode": "ACTIVE",
      "effectiveHotQps": 2000,
      "hotShare": null,
      "surgeRatio": null,
      "windowTotal": null,
      "shadowActive": null,
      "matches": 12034,
      "promotions": 10,
      "aborts": 2,
      "cools": 8,
    },
  ],
}
```

</details>

| 字段                           | 诊断意义                                                                                                                                                                                                                                                                                                                                                                                              |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `lifecycle`                    | 每租户生命周期 `{state, warmupDurationMs, warmupRemainingMs}`（多租户汇总根节点输出跨租户最小 ordinal 的聚合 `state`）。                                                                                                                                                                                                                                                                              |
| `identity`                     | Worker `nodeId`、当前单调 `epoch`、`group`（池分组名，单租户与多租户信封均包含）与 `appName`（多租户汇总信封未传 `?app=` 时顶层 `identity` 省略 `appName`，各租户摘要位于 `tenants.<app>` 下）。                                                                                                                                                                                                      |
| `sessions`                     | 租户活跃下行 App 会话数、累计建立会话数、丢弃帧数、`buckets`（活跃 `SubscriptionBucket` 数）、`wildcardSessions` 与 `prefixSessions`。                                                                                                                                                                                                                                                                |
| `detection.rulesHash`          | 规则指纹；热更新或 ConfigMap 滚动后用于核对各副本是否一致。                                                                                                                                                                                                                                                                                                                                           |
| `detection.rulesReloads`       | 启动以来因规则指纹变化而生效的热更新累计次数。                                                                                                                                                                                                                                                                                                                                                        |
| `detection.rulesFile`          | 当前监听的 YAML 规则文件路径；未配置时为 `null`。                                                                                                                                                                                                                                                                                                                                                     |
| `detection.runtimeOverride`    | 当前规则快照是否包含未落盘的 `/actuator/zeta/rules` 变更；下次文件重载时即使 `rulesHash` 相同也会清零。                                                                                                                                                                                                                                                                                               |
| `hot.active` / `rejected`      | 当前活跃 `HOT` 名额数与满员拒绝数（`zeta.worker.max-hot-keys`）。                                                                                                                                                                                                                                                                                                                                     |
| `shadow.*`                     | 影子规则数、当前影子热点 Key 数、名额上限（`zeta.worker.max-hot-keys`）与满员拒绝数。                                                                                                                                                                                                                                                                                                                 |
| `detector.*`                   | 当前滑动窗口数、容量拒绝数、容量驱逐数（`zeta.worker.max-tracked-keys`）与租户级活跃窗口访问总量（`windowTotal`）。                                                                                                                                                                                                                                                                                   |
| `rules[]`                      | 按规则统计的 `mode`（`ACTIVE`/`SHADOW`）、`effectiveHotQps`、可选 `hotShare`、可选 `surgeRatio`、`windowTotal`（仅 `hot-share` 规则填充）、`shadowActive`（仅 `SHADOW` 规则填充）、`matches`、`promotions`、`aborts` 与 `cools`。                                                                                                                                                                     |
| `?candidates=<N>`              | 可选预览（范围 `1..200`，越界返回 HTTP `400`），返回按 `windowSum / hotCount` 排序的非热 Key 列表 `approachingHot`（`{key, rule, windowSum, hotCount, ratio}`），遵守 `zeta.monitor.redact-keys` 脱敏。                                                                                                                                                                                               |
| `?key=`                        | 返回 `key`、`hot`、`replayHold`、`rule`、`shadowHot`、`shadowRule`、`windowSum`、`promotedForMs`、`belowForMs`、`nextCheckInMs` 与 `promotedVersion`（非热态时计时/版本字段为 `null`，未低于冷却带或处于回放保持期时 `belowForMs` 为 `null`，`nextCheckAt == Long.MAX_VALUE` 时 `nextCheckInMs` 为 `null`）；遵守脱敏配置；多租户模式须附带 `?app=<tenant>`。                                         |
| `GET /actuator/zeta/shadow`    | 返回汇总与按影子规则划分的活跃/影子差异（`bothHotCount`、`shadowOnlyCount`、`activeOnlyCount`、脱敏 `shadowOnlySample`、`activeOnlySample`）。支持可选 `app`、`ruleId` 与 `limit`（`1..200`，默认 `20`）。                                                                                                                                                                                            |
| `GET /actuator/zeta/snapshot`  | 返回脱敏快照配置、文件元数据、`lastExport`、`replayActive`、`replayQueued`、`replayHolding` 与 `lastReplay`（绝不返回未脱敏业务 Key）。                                                                                                                                                                                                                                                               |
| `POST /actuator/zeta/snapshot` | 鉴权执行 `export`、`import`、`replay` 或 `cancel`：标量操作传顶层字段（`export` 支持 `includeEntries`，`cancel` 不接收 `payload`）；`import` 与 `replay` 传可选 JSON 字符串 `payload`（上限 `4 MiB` UTF-8 字节；因 Spring Boot Actuator Web MVC 按 `Map<String, String>` 绑定请求体）。常量时间校验 `auth-tokens`，非法动作/结构、未授权、缺 `app`、快照过期、无活跃会话或并发回放均返回 HTTP `400`。 |
| `POST /actuator/zeta`          | 执行 `RuleReloader.reload()` 并返回 `{appName, reloaded, rulesHash, rulesCount, reloads}`；当规则、`auth-tokens` 或 `allowed-client-identities` 发生变更时 `reloaded` 为 `true`（`reloads` / `rulesReloads` 仅统计规则集变更次数）；常量时间校验 `auth-tokens`，未配置/未授权/缺 `app`/非法返回 `400`。                                                                                               |
| `POST /actuator/zeta/rules`    | 鉴权内存规则变更，支持 `action`（`upsert`、`promote`、`discard`）、可选 `app` 与可选 `token`。`upsert` 接收 JSON 对象字符串 `payload`（上限 `4 MiB` UTF-8 字节；`mode` 默认 `SHADOW`，拒绝 `ACTIVE` 与覆盖已有 `ACTIVE` 规则 ID）；`promote` 接收顶层 `ruleId` 与可选 `replaceMatchingActive`（默认 `true`）；`discard` 接收顶层 `ruleId`（拒绝 `ACTIVE`）。返回 `persisted: false`。                 |

---

## 4. Micrometer 指标参考

所有指标均附带描述与基础单位，不含 `.total` 后缀（Prometheus 导出时自动为 Counter 追加 `_total`），未采样 Gauge 上报 `Double.NaN` 而非 `-1`。

### 4.1 App 指标

| 指标名                                | 类型            | 标签                        | 基础单位  | 含义                                                                                                             |
| ------------------------------------- | --------------- | --------------------------- | --------- | ---------------------------------------------------------------------------------------------------------------- |
| `zeta.cache.requests`                 | FunctionCounter | `result=hit\|miss`          | requests  | 按命中/未命中划分的 L1 请求级访问计数（与 `zeta.stats()` 一致，仅在缺少 `HotKeyCache` 时回退至 Caffeine 统计）。 |
| `zeta.cache.size`                     | Gauge           | —                           | entries   | L1 Caffeine 表预估条目数。                                                                                       |
| `zeta.cache.weight`                   | Gauge           | —                           | weight    | L1 缓存当前总权重（Prometheus：`zeta_cache_weight`；仅按权重驱逐时注册）。                                       |
| `zeta.cache.evictions`                | FunctionCounter | —                           | evictions | 因容量、权重或过期触发的 L1 驱逐数（不含显式失效）。                                                             |
| `zeta.topk.size`                      | Gauge           | —                           | keys      | 本地 HeavyKeeper Top-K 当前条目数。                                                                              |
| `zeta.topk.count`                     | Gauge           | —                           | requests  | 衰减后的本地追踪访问量（随流量回落下降）。                                                                       |
| `zeta.heat.leases`                    | Gauge           | —                           | leases    | `HeatDirectory` 中当前活跃的集群 `HOT` 租约数。                                                                  |
| `zeta.warm.keepwarm.armed`            | Gauge           | —                           | tasks     | 当前处于激活状态的 `KeepWarm` 周期数。                                                                           |
| `zeta.circuitbreaker.open.shards`     | Gauge           | —                           | shards    | 当前处于 `OPEN` 状态的模式分片熔断器数。                                                                         |
| `zeta.load.timeouts`                  | FunctionCounter | —                           | timeouts  | 超过 `zeta.load.timeout` 的前台 Leader 回源次数。                                                                |
| `zeta.refresh.permits.available`      | Gauge           | —                           | permits   | 后台重载并发限流器当前可用许可数。                                                                               |
| `zeta.cluster.healthy`                | Gauge           | —                           | state     | 存活 Worker 数满足 `zeta.cluster.min-alive-workers` 时为 `1`，否则为 `0`。                                       |
| `zeta.cluster.workers.alive`          | Gauge           | —                           | workers   | `HealthView` 当前判定的存活 Worker 数。                                                                          |
| `zeta.cluster.workers.warming`        | Gauge           | —                           | workers   | 当前处于 `WARMING` 状态的存活 Worker 数。                                                                        |
| `zeta.cluster.workers.draining`       | Gauge           | —                           | workers   | 当前处于 `DRAINING` 状态的存活 Worker 数。                                                                       |
| `zeta.decision.cool.rejected`         | FunctionCounter | —                           | decisions | 有序分发器拒收并内联撤销的 `COOL` 决策数。                                                                       |
| `zeta.decision.epoch.regress.skipped` | FunctionCounter | —                           | decisions | 因同 `nodeId` 的 Epoch 回退而跳过的决策数。                                                                      |
| `zeta.sync.refresh.dropped`           | FunctionCounter | —                           | messages  | 因缓冲或执行器压力丢弃的出站 `REFRESH` 同步刷新提示数。                                                          |
| `zeta.reporter.queue.depth`           | Gauge           | —                           | batches   | 待发送上报批次数（启动前为 `Double.NaN`）。                                                                      |
| `zeta.reporter.dropped`               | FunctionCounter | —                           | batches   | 派发前丢弃的上报批次数（饱和、停机或健康门限拦截）。                                                             |
| `zeta.reporter.publish.failed`        | FunctionCounter | —                           | batches   | `ReportSink.publish(...)` 返回 `false` 的上报批次数。                                                            |
| `zeta.reporter.pending.keys`          | Gauge           | —                           | keys      | 访问计数器中等待下一拍冲刷的 Key 数。                                                                            |
| `zeta.reporter.queue.expired`         | FunctionCounter | `reason=dead_worker\|stale` | batches   | 因目标 Worker 宕机或滞留超时而过期的上报批次数。                                                                 |
| `zeta.reporter.dual.keys`             | FunctionCounter | —                           | keys      | 在活跃主节点之外双写上报至预热影子 Worker 的 Key 计数。                                                          |

### 4.2 Worker 指标

所有 Worker Micrometer 指标在单租户与多租户模式下均携带 `app=<tenant>` 标签。开箱即用的 Prometheus 告警规则与 Grafana 仪表盘位于 [prometheus-alerts.yaml](../deploy/observability/prometheus-alerts.yaml) 与 [grafana-dashboard.json](../deploy/observability/grafana-dashboard.json)；其中冷却延迟 P95 面板依赖 `zeta_worker_cooling_lateness_seconds_bucket`，需在 Worker 上开启 `management.metrics.distribution.percentiles-histogram.zeta.worker.cooling.lateness=true`。

| 指标名                                   | 类型            | 标签                                                                                                | 基础单位    | 含义                                                                                                        |
| ---------------------------------------- | --------------- | --------------------------------------------------------------------------------------------------- | ----------- | ----------------------------------------------------------------------------------------------------------- |
| `zeta.worker.decisions`                  | FunctionCounter | `app=<tenant>`, `kind=hot\|cool`, `outcome=sent\|undelivered\|dropped\|elided\|superseded\|expired` | decisions   | Worker 出站决策结果计数（送达、未送达、丢弃、折叠、覆盖、过期）。                                           |
| `zeta.worker.broadcast.queue.depth`      | Gauge           | `app=<tenant>`, `kind=hot\|cool`                                                                    | decisions   | `HOT` / `COOL` 出站广播队列当前深度。                                                                       |
| `zeta.worker.reports.dropped`            | FunctionCounter | `app=<tenant>`, `reason=epoch\|disabled`                                                            | reports     | 因 Epoch 不匹配或关闭检测而丢弃的上报批次/条目数。                                                          |
| `zeta.worker.reports.window.total`       | Gauge           | `app=<tenant>`                                                                                      | reports     | 当前活跃滑动窗口内该租户的有效上报访问总量（Prometheus：`zeta_worker_reports_window_total_reports`）。      |
| `zeta.worker.window.tracked.keys`        | Gauge           | `app=<tenant>`                                                                                      | keys        | 滑动窗口表当前跟踪的 Key 数。                                                                               |
| `zeta.worker.window.evictions`           | FunctionCounter | `app=<tenant>`, `reason=stale\|capacity`                                                            | keys        | 因空闲保留到期或 `max-tracked-keys` 容量回收的窗口条目数。                                                  |
| `zeta.worker.window.capacity.rejections` | FunctionCounter | `app=<tenant>`                                                                                      | admissions  | 因达到 `max-tracked-keys` 而被拒绝的新 Key 准入次数。                                                       |
| `zeta.worker.hot.active`                 | Gauge           | `app=<tenant>`                                                                                      | keys        | 当前持有活跃 `HOT` 名额的 Key 数。                                                                          |
| `zeta.worker.hot.capacity`               | Gauge           | `app=<tenant>`                                                                                      | seats       | 配置的 `HOT` 名额上限（`zeta.worker.max-hot-keys`）。                                                       |
| `zeta.worker.hot.capacity.rejected`      | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | 因达到 `zeta.worker.max-hot-keys` 被拒的晋升次数。                                                          |
| `zeta.worker.hot.aborted`                | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | `HOT` 决策未送达并已归还名额的晋升次数。                                                                    |
| `zeta.worker.cooling.scheduled`          | Gauge           | `app=<tenant>`                                                                                      | checks      | 当前挂在时间轮中的冷却检查数。                                                                              |
| `zeta.worker.cooling.lateness`           | Timer           | `app=<tenant>`                                                                                      | —           | 到期冷却检查的处理延迟（按毫秒记录；Prometheus 导出为 `_seconds_*`）。                                      |
| `zeta.worker.cooling.recheck`            | FunctionCounter | `app=<tenant>`                                                                                      | checks      | `LOW_QPS` 复查时窗口仍高于冷却阈值的次数。                                                                  |
| `zeta.worker.cooling.reason`             | FunctionCounter | `app=<tenant>`, `reason=low_qps\|expire\|replay_expire`                                             | cools       | 按触发原因划分的冷却次数（`low_qps` 驻留、固定 `expire` 或未转正的 `replay_expire`）。                      |
| `zeta.worker.snapshot.exports`           | FunctionCounter | `app=<tenant>`, `outcome=ok\|empty\|failed`                                                         | exports     | 有机快照导出尝试次数（空集合自动导出不会覆盖旧快照文件）。                                                  |
| `zeta.worker.snapshot.entries`           | Gauge           | `app=<tenant>`                                                                                      | entries     | 最近一次成功导出的有机快照条目数（首次成功前为 `Double.NaN`）。                                             |
| `zeta.worker.replay.promoted`            | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | 晋升进入 `REPLAY_HOLD` 的 Key 数。                                                                          |
| `zeta.worker.replay.graduated`           | FunctionCounter | `app=<tenant>`                                                                                      | graduations | 从回放保持期无缝转正为正常有机跟踪的 Key 数。                                                               |
| `zeta.worker.replay.skipped`             | FunctionCounter | `app=<tenant>`, `reason=already_hot\|unowned\|filtered\|unsubscribed\|capacity\|stale`              | keys        | 因已热、分片不归属、模式过滤、无匹配订阅者、容量/上限或快照过期而跳过的回放 Key 数。                        |
| `zeta.worker.replay.queued`              | Gauge           | `app=<tenant>`                                                                                      | keys        | 当前活跃平滑回放中剩余待发送的 Key 数（空闲时为 `0`）。                                                     |
| `zeta.worker.replay.holding`             | Gauge           | `app=<tenant>`                                                                                      | keys        | 当前仍处于 `REPLAY_HOLD` 状态的活跃 `HOT` 名额数。                                                          |
| `zeta.worker.rule.matched`               | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | reports     | 达到规则晋升阈值的上报次数。                                                                                |
| `zeta.worker.rule.promoted`              | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | promotions  | 归属该规则的累计 `HOT` 晋升次数。                                                                           |
| `zeta.worker.rule.cooled`                | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | cools       | 归属该规则的累计冷却次数。                                                                                  |
| `zeta.worker.rule.aborts`                | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | aborts      | 因无 App 收到 `HOT` 决策而撤销并归还名额的次数。                                                            |
| `zeta.worker.rule.window.total`          | Gauge           | `app=<tenant>`, `rule=<id>`                                                                         | reports     | 当前活跃滑动窗口内 `hot-share` 规则的匹配流量总量（Prometheus：`zeta_worker_rule_window_total_reports`）。  |
| `zeta.worker.shadow.active`              | Gauge           | `app=<tenant>`, `rule=<id>`                                                                         | keys        | 当前被 `SHADOW` 规则标记为影子热点的 Key 数（下线或转正时解绑）。                                           |
| `zeta.worker.shadow.matched`             | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | reports     | 达到 `SHADOW` 规则晋升阈值的上报次数（下线或转正时解绑）。                                                  |
| `zeta.worker.shadow.promoted`            | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | promotions  | 归属该 `SHADOW` 规则的累计影子晋升次数（下线或转正时解绑）。                                                |
| `zeta.worker.shadow.cooled`              | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | cools       | 归属该 `SHADOW` 规则的累计影子冷却次数（下线或转正时解绑）。                                                |
| `zeta.worker.shadow.window.total`        | Gauge           | `app=<tenant>`, `rule=<id>`                                                                         | reports     | 当前活跃滑动窗口内 `SHADOW` `hot-share` 规则的匹配流量总量（与活跃 `zeta.worker.rule.window.total` 隔离）。 |
| `zeta.worker.shadow.capacity.rejected`   | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | 因影子名额满员（`zeta.worker.max-hot-keys`）被拒的影子晋升次数。                                            |
| `zeta.worker.report.eval`                | Timer           | `app=<tenant>`                                                                                      | —           | 单批上报评估耗时（不含传输排队等待，按纳秒记录；Prometheus 导出为 `_seconds_*`）。                          |
| `zeta.worker.sessions.active`            | Gauge           | `app=<tenant>`                                                                                      | sessions    | 当前连接到该 Worker 的活跃下行 App gRPC 会话数。                                                            |
| `zeta.worker.sessions.opened`            | FunctionCounter | `app=<tenant>`                                                                                      | sessions    | Worker 启动以来建立的下行会话总数。                                                                         |
| `zeta.worker.sessions.dropped`           | FunctionCounter | `app=<tenant>`                                                                                      | frames      | 因会话出站控制队列或同步队列满/关闭丢弃的帧数。                                                             |
| `zeta.worker.lifecycle.state`            | Gauge           | `app=<tenant>`                                                                                      | —           | Worker 生命周期状态（`0=WARMING`、`1=ACTIVE`、`2=DRAINING`）。                                              |
| `zeta.worker.warmup.promoted`            | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | 预热完成激活扫描期间晋升的 Key 数。                                                                         |
