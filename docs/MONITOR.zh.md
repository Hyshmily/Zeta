[← 返回首页](../README.zh.md) · [← 配置参考](CONFIG.zh.md)

# Zeta 监控指南

Zeta 提供两套互补的可观测能力：

- **Spring Boot Actuator 诊断端点**：排障时实时查看本地 Top-K、集群健康状态、哈希环路由及 Worker 规则命中详情。
- **Micrometer 指标**：对接 Prometheus / Grafana 构建监控大盘与告警规则。

## 目录

- [1. 端点暴露与健康探针](#1-端点暴露与健康探针)
- [2. 应用运行时诊断：`/actuator/hotkey`](#2-应用运行时诊断actuatorhotkey)
- [3. 哈希环巡检：`/actuator/hotkeyring`](#3-哈希环巡检actuatorhotkeyring)
- [4. Worker 检测诊断：`/actuator/hotkey-worker`](#4-worker-检测诊断actuatorhotkey-worker)
- [5. Micrometer 指标参考](#5-micrometer-指标参考)

---

## 1. 端点暴露与健康探针

### 前置依赖

- **诊断端点**：引入 `spring-boot-starter-actuator`。
- **监控指标**：引入 `micrometer-core` 及对应后端注册表（如 `micrometer-registry-prometheus`）。环境中缺少 `MeterRegistry` 时，Worker 会静默以无指标模式运行，不影响启动。官方 Worker 镜像已内置 `micrometer-registry-prometheus`，默认仅暴露 `health`，在 `management.endpoints.web.exposure.include` 中加入 `prometheus` 即可抓取（`worker/kubernetes.yaml` 已预配）。

Zeta 的诊断端点均为标准 Actuator `@Endpoint` / `@WebEndpoint` Bean，统一受 `management.*` 体系管控（管理端口、暴露白名单及 Spring Security 访问控制）。

### 暴露配置示例

**App 进程配置**：

```yaml
management:
  server:
    port: 8081 # 建议与业务端口隔离，仅对内网开放
  endpoints:
    web:
      exposure:
        include: health,hotkey,hotkeyring
```

**Worker 进程配置**（官方发行包默认仅暴露 `health`）：

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health # 如需抓取指标或开启检测视图，按需追加 prometheus,hotkeyworker
      # 可选：不配则默认访问 /actuator/hotkeyworker；配置后映射为 /actuator/hotkey-worker
      # path-mapping:
      #   hotkeyworker: hotkey-worker
  endpoint:
    health:
      probes:
        enabled: true
      group:
        liveness:
          include: livenessState,ping
        readiness:
          include: readinessState
```

> [!NOTE]
> 诊断端点默认输出真实业务 Key、流量计数与节点地址。如需隐藏明文 Key，设置 `zeta.monitor.redact-keys=true`，端点会将其脱敏为进程内 HMAC 令牌（如 `k#9f2c1ab7d4e0(len=13)`）。无论是否脱敏，生产环境都应通过独立管理端口（`management.server.port` 配合内网 / NetworkPolicy 隔离）或 Spring Security（在 `SecurityFilterChain` 中使用 `EndpointRequest.to("hotkey", "hotkeyring", "hotkeyworker")` 鉴权）加以保护；Spring Boot Actuator 不支持 `management.endpoint.<id>.roles` 写法。

### Worker 双探针设计

Worker 将健康检查拆分为两个职责独立的探针：

- **Liveness（`/actuator/health/liveness`）**：仅包含 `livenessState,ping`，不检查外部网络依赖，防止短暂传输抖动触发容器重启（重启会清空内存滑动窗口并抬高 Epoch）。官方 Docker 镜像的 `HEALTHCHECK` 默认探测此路径。
- **Readiness（`/actuator/health/readiness`）**：反映 Spring 上下文就绪状态。gRPC 流端口在上下文启动阶段完成绑定，绑定失败直接终止进程，因此就绪的 Worker 必然已具备接收流的能力。Kubernetes 探针与负载均衡器应探测此路径，而非聚合的 `/actuator/health`。

### 端点总览

| 端点路径                                                       | 方法  | 所属进程 | 注册条件                                                                                            | 核心用途                                    | 关联配置                                                |
| -------------------------------------------------------------- | ----- | -------- | --------------------------------------------------------------------------------------------------- | ------------------------------------------- | ------------------------------------------------------- |
| `/actuator/hotkey`                                             | `GET` | App      | `zeta.worker.enabled=false`（默认）+ Actuator（各子区块按对应组件是否装配动态出现）                 | 检测、L1 缓存、上报、集群健康与同步实时快照 | [CONFIG §6](CONFIG.zh.md#6-上报节拍与队列)              |
| `/actuator/hotkeyring`                                         | `GET` | App      | `zeta.worker.enabled=false`（默认）+ `zeta.local.consistent-hashing.enabled=true`（默认）+ Actuator | 一致性哈希环拓扑与单 Key 路由归属查询       | [CONFIG §8](CONFIG.zh.md#8-worker-监听心跳与哈希环)     |
| `/actuator/hotkeyworker`（或映射为 `/actuator/hotkey-worker`） | `GET` | Worker   | Worker 模式 + Actuator + 显式暴露 `hotkeyworker`（`path-mapping` 可选）                             | 检测规则摘要、HOT 名额状态与单 Key 窗口诊断 | [CONFIG §11](CONFIG.zh.md#11-worker-热点检测规则与冷却) |

---

## 2. 应用运行时诊断：`/actuator/hotkey`

线上出现 Key 异常变热/变冷、上报积压或缓存读到旧数据时，优先查此端点定位。

### 2.1 常用查询命令

```bash
# 按 App 实际管理端口替换（同机联调时注意勿与 Worker 的 8080 冲突）
APP=http://localhost:8080

# 获取完整诊断快照（topK 默认最多返回 100 条）
curl -s "$APP/actuator/hotkey" | jq

# 指定 Top-K 返回条数（默认 100，上限 1000；大于 1000 会静默截断为 1000，小于 1 返回 400 Bad Request）
curl -s "$APP/actuator/hotkey?limit=20" | jq

# 仅提取核心排障字段
curl -s "$APP/actuator/hotkey" | jq '{
  health: .worker.health,
  heartbeatAgeMs: .worker.msSinceLastAnyHeartbeat,
  hotKeys: [.local.topK[].key],
  reportDepth: .local.reportQueueDepth,
  reportDropped: .local.reportQueueFullCount
}'
```

### 2.2 响应示例

以下为所有平面均启用时的完整结构；未启用的组件对应的区块或字段会自动省略（见 §2.4）。

```jsonc
{
  "instanceId": "a1b2c3d4", // zeta.local.instance-id（或其自动派生值）
  "nodeId": 412, // 10 位版本戳节点 ID（0..1023）
  "jvmId": 7263819201938475, // 进程级随机 JVM 标识
  "local": {
    "topK": [{ "key": "cache:shop:17", "count": 1523 }], // 本地 HeavyKeeper 排行；开启脱敏时为令牌
    "totalRequests": 158392,
    "cacheSize": 87, // L1 缓存预估条目数
    "inFlightSize": 3, // 当前在途回源 Loader 数
    "reportQueueDepth": 0,
    "reportQueueFullCount": 0,
    "reportPublishFailedCount": 0,
    "reportPendingKeys": 0, // 共享访问计数器中待上报的 Key 数
    "refreshPoolAvailable": 16,
    "versionClockSkewMillis": 12,
  },
  "worker": {
    "health": "healthy",
    "msSinceLastAnyHeartbeat": 420, // -1 表示启动至今尚未收到心跳
    "foreignAppDrops": 0,
    "lastForeignApp": "appB", // 仅发生跨租户拦截后出现
    "coolDispatchRejections": 0,
  },
  "sync": {
    "foreignAppDrops": 0,
    "lastForeignApp": "appB", // 仅发生跨租户拦截后出现
    "dispatchRejections": 0,
    "nodeIdCollisions": 0,
  },
}
```

### 2.3 字段详解

**实例身份**

| 字段         | 说明                                                                       | 关联配置                            |
| ------------ | -------------------------------------------------------------------------- | ----------------------------------- |
| `instanceId` | 用于会话命名与版本戳派生的实例标识，随 `zeta.local.instance-id` 变化。     | [§1](CONFIG.zh.md#1-部署与租户身份) |
| `nodeId`     | 10 位 `dataVersion` 节点 ID（`0..1023`），显式指定或由 `instanceId` 派生。 | [§1](CONFIG.zh.md#1-部署与租户身份) |
| `jvmId`      | 进程级随机标识，每次重启重新生成。                                         | —                                   |

**`local`：本地检测、缓存与回源**

| 字段            | 说明                                                                                    | 关联配置                                             |
| --------------- | --------------------------------------------------------------------------------------- | ---------------------------------------------------- |
| `topK[]`        | 当前本地热点排行（按频次降序），每项为 `{"key": ..., "count": ...}`，受 `?limit` 限制。 | [§2](CONFIG.zh.md#2-本地热点检测heavykeeper-topk)    |
| `totalRequests` | 经衰减后的本地追踪访问量；流量回落时会随之下降，**不是**单调累计值。                    | [§2](CONFIG.zh.md#2-本地热点检测heavykeeper-topk)    |
| `cacheSize`     | 全局 L1 Caffeine 表的预估条目数。                                                       | [§3](CONFIG.zh.md#3-l1-缓存ttl-与后台预热及主动刷新) |
| `inFlightSize`  | 当前正在执行回源的 Loader 数（非 SingleFlight 去重表容量）。                            | [§4](CONFIG.zh.md#4-回源加载线程池与刷新)            |

**`local`：上报管线**

| 字段                       | 说明                                                                                                                                                                                                                                            | 关联配置                            |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| `reportQueueDepth`         | 上报分发队列中待发送的批次数；持续攀升说明发送速率落后于产生速率。                                                                                                                                                                              | [§6](CONFIG.zh.md#6-上报节拍与队列) |
| `reportQueueFullCount`     | 累计未能入队的批次数（含入队超时、队列满、停机撤回或健康检查失败）。                                                                                                                                                                            | [§6](CONFIG.zh.md#6-上报节拍与队列) |
| `reportPublishFailedCount` | 累计 `ReportSink.publish(...)` 返回 `false` 的批次数（未连接或链路缺失、流控/背压窗口关闭、帧超限，或传输层捕获到的运行时失败），而非 `KeyReporterImpl` 抛出的异常。若队列仍有余量而该值上升，瓶颈通常在传输链路/背压或帧大小限制而非本地队列。 | [§6](CONFIG.zh.md#6-上报节拍与队列) |
| `reportPendingKeys`        | 暂存在共享访问计数器中、等待下一拍冲刷的 Key 数量。                                                                                                                                                                                             | [§6](CONFIG.zh.md#6-上报节拍与队列) |

**`local`：刷新与时钟偏移**

| 字段                     | 说明                                                                                                                                                                    | 关联配置                                  |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `refreshPoolAvailable`   | 后台刷新信号量当前可用许可数；降至 `0` 说明软过期刷新已进入排队。                                                                                                       | [§4](CONFIG.zh.md#4-回源加载线程池与刷新) |
| `versionClockSkewMillis` | 最新已知版本戳（本地时钟或观测到的对端戳，含在 60 s 保留窗口 `REFUSED_PEER_RETENTION_MS` 内超限被拒的离群值）领先本地物理时间的毫秒数；持续增长说明节点间存在时钟漂移。 | [§1](CONFIG.zh.md#1-部署与租户身份)       |

**`worker`：集群健康与决策隔离**

| 字段                      | 说明                                                                                                                                                                                                                           | 关联配置                                     |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------- |
| `health`                  | 存活 Worker 数满足 `min-alive-workers` 阈值时为 `healthy`，否则为 `unhealthy`。                                                                                                                                                | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |
| `msSinceLastAnyHeartbeat` | 距最近一次收到任意 Worker 心跳的毫秒数；`-1` 表示从未收到。                                                                                                                                                                    | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |
| `foreignAppDrops`         | 因帧内 `appName` 与本应用租户不匹配而拦截的热点决策（`TAG_DECISION`）与 `HOT` 快照（`TAG_HOT_SNAPSHOT`）累计数。                                                                                                               | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |
| `lastForeignApp`          | 最近一次被拦截的外来 `appName`（仅发生过拦截时出现）。                                                                                                                                                                         | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |
| `coolDispatchRejections`  | 有序分发器拒收的 COOL 决策数（单 Key 队列满或已关闭）。被拒 COOL 会由消费线程就地兜底吊销租约并取消主动刷新（不触发 `HotKeyHandler.onCool` 与 `HotKeyListener.onCool`），被拒 `HOT` 决策则直接丢弃；持续增长表明分发器已饱和。 | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |

**`sync`：多节点同步诊断**

| 字段                 | 说明                                                                                                                                                                                                                                                                                                                               | 关联配置                                                                  |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| `foreignAppDrops`    | 因 `appName` 不匹配而丢弃的同步消息累计数。                                                                                                                                                                                                                                                                                        | [§9](CONFIG.zh.md#9-多节点缓存同步)                                       |
| `lastForeignApp`     | 最近一次外来同步发送方的 `appName`（仅发生过拦截时出现）。                                                                                                                                                                                                                                                                         | [§9](CONFIG.zh.md#9-多节点缓存同步)                                       |
| `dispatchRejections` | 有序分发器拒收、转由消费线程就地兜底执行本地失效/清理（不触发 `SyncHook`）的同步消息数；持续增长表明同步分发器饱和。                                                                                                                                                                                                               | [§9](CONFIG.zh.md#9-多节点缓存同步)                                       |
| `nodeIdCollisions`   | 收到与本实例 `dataVersion` 节点 ID 相同的对端消息数。内存内自愈避让会无条件执行（即使显式固定了 `zeta.local.node-id` 也会在当前进程内避让，但重启后会再次冲突）；仅当未配置 `node-id` 且显式配置了 `instance-id` 时才会持久化至 `state-dir`（自动派生的 `instance-id` 从不落盘）。该值持续增长说明存在静态 ID 冲突或集群持续变动。 | [§1](CONFIG.zh.md#1-部署与租户身份) / [§9](CONFIG.zh.md#9-多节点缓存同步) |

### 2.4 按需展示条件

| 字段 / 区块                                                                  | 展示前提                                                                                       |
| ---------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `local`                                                                      | 至少装配了一个产生 `local.*` 字段的 App 侧组件（`zeta.worker.enabled=true` 时不注册本端点）    |
| `local.topK`、`local.totalRequests`                                          | App 侧 HeavyKeeper 已启用（`zeta.worker.enabled=false`）                                       |
| `local.cacheSize` / `local.inFlightSize`                                     | L1 缓存 / SingleFlight 已装配                                                                  |
| `local.reportQueueDepth`、`reportQueueFullCount`、`reportPublishFailedCount` | 上报器已装配（`zeta.report.enabled=true` + 存在 gRPC 传输模块 + 非 Worker 模式）且分发器已启动 |
| `local.reportPendingKeys`                                                    | 存在共享访问计数器（无计数器时回退读取上报器自身计数）                                         |
| `local.refreshPoolAvailable`                                                 | 后台刷新器已装配                                                                               |
| `local.versionClockSkewMillis`                                               | `StampClock` 已装配（非 Worker 门面上下文默认存在）                                            |
| `worker.health`、`worker.msSinceLastAnyHeartbeat`                            | `HealthView` 存在（App 侧默认装配）                                                            |
| `worker.foreignAppDrops`、`lastForeignApp`、`coolDispatchRejections`         | `zeta.worker-listener.enabled=true`                                                            |
| `sync.*`                                                                     | `zeta.sync.enabled=true` 且同步监听器已装配                                                    |

---

## 3. 哈希环巡检：`/actuator/hotkeyring`

怀疑某个 Key 路由到了错误的 Worker、Worker 重启后路由未刷新，或想确认 `min-alive-workers` 降级状态时，直接查询此端点。

每次查询都会结合最新 `HealthView` 实时重建哈希环视图，无需人工造流量即可直接验证故障节点摘除结果。

- **开关说明**：受 `zeta.local.consistent-hashing.enabled`（默认 `true`）控制，仅决定是否注册该巡检端点，不影响实际路由。
- **脱敏回显**：开启 `zeta.monitor.redact-keys=true` 时，`/actuator/hotkeyring/{key}` 仍按路径中的原始 Key 计算路由归属，仅将响应中回显的 `key` 字段替换为 HMAC 脱敏令牌。
- **错误状态码**：
  - 上报平面（及哈希环）未装配时，返回 **HTTP 503 Service Unavailable**（空对象 `{}`）。
  - 单 Key 路由查询的路径段为空或空白字符串时，返回 **HTTP 400 Bad Request**。

### 请求与响应示例

```bash
APP=http://localhost:8080

# 1. 查看当前活跃 Worker 拓扑
curl -s "$APP/actuator/hotkeyring" | jq

# 2. 查询指定 Key 归属的 Worker 节点
curl -s "$APP/actuator/hotkeyring/cache:shop:17" | jq

# 3. 含 '/' 的 Key 直接拼接为后续路径段即可
curl -s "$APP/actuator/hotkeyring/api/v1/product:42" | jq
```

拓扑响应：

```json
{
  "nodes": ["worker-1", "worker-2", "worker-3"]
}
```

单 Key 路由响应（无存活 Worker 时 `nodeId` 为 `null`）：

```json
{
  "key": "cache:shop:17",
  "nodeId": "worker-2"
}
```

---

## 4. Worker 检测诊断：`/actuator/hotkey-worker`

该端点为**只读视图**，在 Worker 中放行 `hotkeyworker` 后即可访问（默认路径 `/actuator/hotkeyworker`；按 §1 配置 `path-mapping` 后可通过 `/actuator/hotkey-worker` 访问）。

### 4.1 全局检测摘要

```bash
WORKER=http://worker:8080
# 未配置 path-mapping 时将路径替换为 /actuator/hotkeyworker
curl -s "$WORKER/actuator/hotkey-worker" | jq
```

```json
{
  "detection": {
    "window": "992ms/16",
    "minHotCount": 100,
    "rulesHash": "1f2a3b4c5d6e7f80"
  },
  "hot": {
    "active": 1234,
    "rejected": 12
  },
  "cooling": {
    "scheduled": 900
  },
  "rules": [
    {
      "id": "user-prefix",
      "effectiveHotQps": 200,
      "matches": 12034,
      "promotions": 10,
      "aborts": 2,
      "cools": 8
    }
  ]
}
```

| 字段                                      | 诊断意义                                                                                                   |
| ----------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| `detection.window`                        | 实际生效窗口时长与对齐分片数（非原始配置值）。                                                             |
| `detection.rulesHash`                     | 生效规则指纹；用于快速核对多台 Worker 的规则配置是否一致。                                                 |
| `detection.minHotCount`                   | 默认规则及非 `exact` 规则的最低晋升阈值（`exact` 规则走独立直查索引，先于此下界判断）。                    |
| `hot.active` / `rejected`                 | 当前活跃 HOT 名额数与满员拒绝数；`active` 贴近上限且 `rejected` 持续增长时，应调大 `max-active-hot-keys`。 |
| `cooling.scheduled`                       | 冷却时间轮中当前排期的检查任务数；正常应接近 `hot.active`，显著偏高说明冷却消费落后。                      |
| `rules[].effectiveHotQps`                 | 按实际生效窗口反算的有效晋升 QPS（受取整影响可能与配置值相差 1）。                                         |
| `rules[].matches`                         | 窗口累计访问达到该规则 `hotCount` 的上报次数。                                                             |
| `rules[].promotions` / `aborts` / `cools` | 归属该规则的累计 HOT 晋升次数、未送达任何 App 而撤销归还名额的次数，以及完成冷却的次数。                   |

### 4.2 单 Key 窗口状态

```bash
curl -s "$WORKER/actuator/hotkey-worker?key=user:42" | jq
```

```json
{
  "key": "user:42",
  "hot": true,
  "rule": "user-prefix",
  "windowSum": 230,
  "promotedForMs": 720000,
  "belowForMs": null,
  "nextCheckInMs": 800,
  "promotedVersion": 9182
}
```

- **脱敏查询**：开启 `zeta.monitor.redact-keys=true` 时，查询参数仍传原始 Key，响应回显的 `key` 字段会替换为脱敏令牌。
- **非热 Key**：`hot` 为 `false` 时，`promotedForMs`、`belowForMs`、`nextCheckInMs`、`promotedVersion` 均为 `null`。
- **时间字段语义**：`promotedForMs` 在两种策略下均表示已持续 HOT 的毫秒数；`belowForMs` 仅在 `COOL_FOR_LOW_QPS` 且当前窗口低于冷却阈值时有值，`COOL_FOR_EXPIRE` 下恒为 `null`。
- **`nextCheckInMs` 为负数**：表示本次冷却检查已到期但尚未被时间轮消费（或等待修复扫描接管），属于滞后时长的直观读数，不代表错误。

---

## 5. Micrometer 指标参考

指标按模块分侧注册：

- **common 模块（`ZetaMicrometerAutoConfiguration`）**：非 Worker 模式下注册 App 侧指标、L1 Caffeine 指标与决策监听计数。
- **worker 模块（`WorkerAutoConfiguration`）**：注册 Worker 检测、广播及传输会话（`zeta.worker.sessions.*`）全部指标。
- **特例**：`zeta.worker.alive` 由 common 模块基于 `HealthView` 注册，暴露在 App 侧，用于直接观测集群存活状态。

所有指标均按组件装配状态按需注册；抓取结果中未出现某项指标，说明当前进程未启用对应能力。

### 5.1 常用查询与 Prometheus 映射

```bash
APP=http://localhost:8080

# 列出进程内所有 zeta.* 指标
curl -s "$APP/actuator/metrics" | jq -r '.names[] | select(startswith("zeta."))'

# 查看单个指标
curl -s "$APP/actuator/metrics/zeta.reporter.queue.depth" | jq '{name, measurements}'

# 查看带标签的 Caffeine L1 指标（注意前缀为 cache.*）
curl -s "$APP/actuator/metrics/cache.gets?tag=cache:zeta.l1&tag=result:hit" | jq '.measurements'

# Prometheus 抓取格式（需引入 micrometer-registry-prometheus）
curl -s "$APP/actuator/prometheus" | grep -E '^(zeta_|cache_)'
```

> [!TIP]
> 在 Prometheus 导出格式中，`.` 自动转为 `_`；`Counter` / `FunctionCounter` 自动追加 `_total` 后缀（如 `zeta.worker.decisions.hot` → `zeta_worker_decisions_hot_total`），**名称本身已以 `.total` 结尾的指标不会重复追加**；`Timer` 导出为 `_seconds_count`、`_seconds_sum` 与 `_seconds_max` 三条序列。

### 5.2 L1 缓存（`cache.*`，标签 `cache=zeta.l1`）

沿用 Micrometer 标准 `cache.*` 命名空间，而非 `zeta.l1.*`。L1 底层使用普通 `Cache`（经 SingleFlight 回源），不注册 `LoadingCache` 专属的 `cache.load` 与 `cache.load.duration`。Zeta 默认开启 `recordStats()`；若业务自定义替换了 Cache Bean 且未开启统计，将仅暴露 `cache.size`。

| 指标名                  | 类型            | 标签                                 | 含义                                                                                                                                                                                                                  |
| ----------------------- | --------------- | ------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `cache.gets`            | FunctionCounter | `cache=zeta.l1`, `result=hit`/`miss` | 按命中结果统计的读取次数                                                                                                                                                                                              |
| `cache.puts`            | FunctionCounter | `cache=zeta.l1`                      | Micrometer 将 `cache.puts` 绑定到 Caffeine 的 `CacheStats.loadCount()`；因 `zeta.l1` 的所有写入均通过 `asMap().compute(...)`（`SingleFlight`/`EntryMutations`）而非 Caffeine 的 `get(key, loader)` 进入，该值恒为 `0` |
| `cache.evictions`       | FunctionCounter | `cache=zeta.l1`                      | 因容量、过期或引用回收触发的驱逐数（不含显式失效）                                                                                                                                                                    |
| `cache.eviction.weight` | FunctionCounter | `cache=zeta.l1`                      | 驱逐条目权重                                                                                                                                                                                                          |
| `cache.size`            | Gauge           | `cache=zeta.l1`                      | 当前预估条目数                                                                                                                                                                                                        |

### 5.3 本地检测、去重与熔断

| 指标名                                      | 类型            | 标签         | 含义                                                                                                        |
| ------------------------------------------- | --------------- | ------------ | ----------------------------------------------------------------------------------------------------------- |
| `zeta.topk.size`                            | Gauge           | `type=local` | 当前本地 Top-K 条目数                                                                                       |
| `zeta.topk.count`                           | Gauge           | `type=local` | 经衰减后的本地追踪访问量（随流量回落而下降）                                                                |
| `zeta.expelled.queue.size`                  | Gauge           | —            | 被挤出 Top-K 的 Key 暂存队列积压数                                                                          |
| `zeta.singleflight.inflight`                | Gauge           | —            | 当前在途回源 Loader 数                                                                                      |
| `zeta.stall.source.degraded.stopped`        | Gauge           | —            | 当**任意按前缀分片的熔断器**处于 `OPEN` 或 `HALF_OPEN` 状态时为 `1`（回源快速失败或限制探测，优先返回旧值） |
| `zeta.stall.source.degraded.timeouts.total` | FunctionCounter | —            | 触发单次加载超时的 Leader 回源累计数                                                                        |

### 5.4 上报与自适应调谐

| 指标名                                    | 类型            | 含义                                                                                                                                                           |
| ----------------------------------------- | --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.reporter.queue.depth`               | Gauge           | 上报分发队列当前待发批次数（未启动时为 `-1`）                                                                                                                  |
| `zeta.reporter.queue.dropped.total`       | FunctionCounter | 因队满、停机撤回或健康检查失败丢弃的累计批次数                                                                                                                 |
| `zeta.reporter.publish.failed.total`      | FunctionCounter | 累计 `ReportSink.publish(...)` 返回 `false` 的批次数（未连接或链路缺失、流控/背压窗口关闭、帧超限或传输层捕获的运行时失败），而非 `KeyReporterImpl` 抛出的异常 |
| `zeta.reporter.queue.expired.dead.total`  | FunctionCounter | 因目标 Worker 宕机而过期的批次数                                                                                                                               |
| `zeta.reporter.queue.expired.stale.total` | FunctionCounter | 在队列中滞留超过 5 秒而过期的批次数                                                                                                                            |
| `zeta.reporter.pending.keys`              | Gauge           | 共享访问计数器中缓冲的待上报 Key 数                                                                                                                            |
| `zeta.reporter.feedloop.interval`         | Gauge           | 自适应调谐基准间隔（ms）；`shadow` 模式下输出建议值（仅 `tuning != off` 时注册）                                                                               |
| `zeta.reporter.feedloop.score`            | Gauge           | 调谐得分（基点 bp，`10000` 表示正中目标批大小；仅 `tuning != off` 时注册，首次冲刷采样前为 `-1`）                                                              |
| `zeta.reporter.feedloop.batch`            | Gauge           | 按当前评估间隔投影的单批 Key 数量（仅 `tuning != off` 时注册，首次冲刷采样前为 `-1`）                                                                          |

### 5.5 刷新、时钟偏移、多节点同步与决策监听

| 指标名                                          | 类型            | 含义                                                                                                             |
| ----------------------------------------------- | --------------- | ---------------------------------------------------------------------------------------------------------------- |
| `zeta.expire.refresh.available`                 | Gauge           | 后台刷新信号量当前可用许可数                                                                                     |
| `zeta.version.clock.skew`                       | Gauge           | 最新已知版本戳（含在 60 s 保留窗口 `REFUSED_PEER_RETENTION_MS` 内超限被拒的对端戳）领先本地物理时间的毫秒数      |
| `zeta.stall.broadcast.storm.stopped.total`      | FunctionCounter | 因缓冲队列饱和、发送线程池拒收或传输错误而丢失的 `REFRESH` 广播数                                                |
| `zeta.sync.invalidate.dropped.total`            | FunctionCounter | 发布失败或返回 `false` 的 `INVALIDATE` 族消息数（发送线程池拒收会自动回退调用线程执行；按消息条数计，非 Key 数） |
| `zeta.sync.send.failed.total`                   | FunctionCounter | 同步面传输发布失败累计数（建议与 `zeta.sync.invalidate.dropped.total` 联合监控）                                 |
| `zeta.sync.dispatch.rejected.total`             | FunctionCounter | 有序同步分发器拒收、转由消费线程就地兜底执行的消息数                                                             |
| `zeta.sync.nodeid.collision.total`              | FunctionCounter | 与本节点 `dataVersion` 节点 ID 冲突的入站消息数                                                                  |
| `zeta.worker.decision.cool.rejected.total`      | FunctionCounter | App 有序分发器拒收并由消费线程就地吊销租约且不触发回调的 COOL 决策数（存在 `WorkerListener` 时注册）             |
| `zeta.worker.decision.epoch.regress.skip.total` | FunctionCounter | 因同 `nodeId` 的 Epoch 回退而跳过的决策数（存在 `WorkerListener` 时注册）                                        |

### 5.6 Worker 检测与广播面

> [!NOTE]
> 除 `zeta.worker.alive` 暴露在 **App 侧**外，本节其余指标均暴露在 **Worker 进程**中。

| 指标名                                                | 类型                             | 含义                                                                                                                                                                                                |
| ----------------------------------------------------- | -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.alive`                                   | Gauge                            | **（App 侧指标）** 集群心跳健康时为 `1`，由 App 侧 `HealthView` 暴露                                                                                                                                |
| `zeta.worker.detector.keys`                           | Gauge                            | 当前持有活跃滑动窗口的 Key 数量                                                                                                                                                                     |
| `zeta.worker.detector.capacity.evictions`             | FunctionCounter                  | 触发 `max-tracked-keys` 上限采样时实际回收的空闲窗口数                                                                                                                                              |
| `zeta.worker.detector.capacity.rejections`            | FunctionCounter                  | 达到 `max-tracked-keys` 上限时拒收的新 Key 次数（含 50 ms 饱和窗口内、未抢到采样锁或采样未回收到空闲窗口的拒绝）                                                                                    |
| `zeta.worker.hot.active`                              | Gauge                            | 当前持有 HOT 名额的 Key 数                                                                                                                                                                          |
| `zeta.worker.hot.capacity`                            | Gauge                            | HOT 名额上限（`detection.limits.max-active-hot-keys`）                                                                                                                                              |
| `zeta.worker.hot.rejected`                            | FunctionCounter                  | 因名额已满被拒绝的晋升次数                                                                                                                                                                          |
| `zeta.worker.hot.aborted`                             | Counter                          | 因 HOT 决策未送达任何 App 而撤销晋升并归还名额的次数（含发布失败、无接收会话、队满、过期、停机；被新版本覆盖不计入）                                                                                |
| `zeta.worker.decisions.hot` / `.cool`                 | Counter                          | 至少被一个 App 会话接收的 HOT / COOL 决策数                                                                                                                                                         |
| `zeta.worker.decisions.undelivered`                   | Counter（tag `type=hot`/`cool`） | 传输层未送达任何会话的决策数（无 App 连接或所有会话队列均满），集群状态未变更                                                                                                                       |
| `zeta.worker.decisions.dropped`                       | Counter（tag `type=hot`/`cool`） | 进入投递但未达传输层的决策数（发布失败、队满、drain 异常或停机）                                                                                                                                    |
| `zeta.worker.decisions.elided`                        | Counter（tag `type=hot`/`cool`） | 内存层直接折叠的无变化决策数（同版本在途去重、已接受版本重放，以及同时适用于 `HOT` 与 `COOL` 的 100 ms 同类型去抖；超出 100 ms 去抖窗口后，新的 `COOL` 不会仅因上次已确认线状态为 `COOL` 而被折叠） |
| `zeta.worker.decisions.superseded`                    | Counter（tag `type=hot`/`cool`） | 发送前被更新版本覆盖，或对应 HOT 晋升已失效而被淘汰的旧决策数                                                                                                                                       |
| `zeta.worker.decisions.expired`                       | Counter（tag `type=hot`/`cool`） | 排队超过 `max-decision-age-ms` 而过期丢弃的决策数                                                                                                                                                   |
| `zeta.worker.broadcast.hot.depth` / `.cool.depth`     | Gauge                            | HOT / COOL 待发队列当前深度                                                                                                                                                                         |
| `zeta.worker.cooling.scheduled`                       | Gauge                            | 冷却时间轮中当前排期的检查任务数                                                                                                                                                                    |
| `zeta.worker.cooling.lateness`                        | Timer                            | 时间轮触发到期冷却检查的处理延迟                                                                                                                                                                    |
| `zeta.worker.cooling.recheck`                         | Counter                          | `LOW_QPS` 复核时窗口访问量仍高于等于冷却阈值的次数（`EXPIRE` 策略不计入）                                                                                                                           |
| `zeta.worker.cooling.reason`                          | Counter（tag `reason`）          | 按冷却原因统计的次数，预注册两条序列：`low_qps` 与 `expire`                                                                                                                                         |
| `zeta.worker.rule.matches` / `.promotions` / `.cools` | FunctionCounter（tag `rule`）    | 按规则统计的达标上报、晋升与冷却次数（启动期随不可变规则集预注册）                                                                                                                                  |
| `zeta.worker.reports.epoch.dropped`                   | Counter                          | 被代际围栏拦截丢弃的上报批次数                                                                                                                                                                      |
| `zeta.worker.reports.stale.dropped`                   | Counter                          | 被可选陈旧过滤器丢弃的上报批次数                                                                                                                                                                    |
| `zeta.worker.detection.disabled.dropped`              | Counter                          | `detection.enabled=false` 时跳过的上报条数                                                                                                                                                          |
| `zeta.worker.report.eval`                             | Timer                            | 单批上报评估耗时（单调时钟纳秒精度；全为非法条目的空批次不计入）                                                                                                                                    |
| `zeta.worker.sessions.active`                         | Gauge                            | 当前在该 Worker 上持有活跃下行会话的 App 实例数                                                                                                                                                     |
| `zeta.worker.sessions.opened.total`                   | FunctionCounter                  | Worker 启动以来建立的下行会话总数（含重连顶替旧会话）                                                                                                                                               |
| `zeta.worker.sessions.dropped.total`                  | FunctionCounter                  | 因会话控制队列或同步队列满/已关闭而丢弃的帧数                                                                                                                                                       |
