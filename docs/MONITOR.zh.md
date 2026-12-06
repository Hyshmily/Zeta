[← 返回首页](../README.zh.md) · [← 配置参考](CONFIG.zh.md)

# Zeta 监控指南

Zeta 提供两套互补的可观测能力：

- **Spring Boot Actuator 诊断端点**：适合排障时实时查看 Top-K、集群健康、哈希环路由及 Worker 规则命中详情。
- **Micrometer 指标**：适合接入 Prometheus / Grafana 构建大盘与告警规则。

---

## 1. 端点暴露与健康探针

### 前置依赖

- **端点**：引入 `spring-boot-starter-actuator`。
- **指标**：引入 `micrometer-core` 及对应监控后端注册表（如 `micrometer-registry-prometheus`）。若环境中不存在 `MeterRegistry`，Worker 会静默以无指标模式运行，不会影响启动。Worker 镜像已内置 `micrometer-registry-prometheus`，但包内配置只暴露 `health`；把 `prometheus` 加入 `management.endpoints.web.exposure.include` 即可抓取（`worker/kubernetes.yaml` 已如此配置）。

Zeta 的诊断端点均为标准 Actuator `@Endpoint` / `@WebEndpoint` Bean，受 `management.*` 体系统一管控（端口、暴露白名单、Spring Security 角色鉴权）。

### 暴露配置示例

```yaml
# App 进程配置
management:
  endpoints:
    web:
      exposure:
        include: health,hotkey,hotkeyring
  endpoint:
    hotkey:
      roles: ADMIN                # 仅在引入 Spring Security 时生效
    hotkeyring:
      roles: ADMIN

# Worker 进程配置（官方发行包默认仅暴露 health）
management:
  endpoints:
    web:
      exposure:
        include: health
  endpoint:
    health:
      probes:
        enabled: true
      group:
        liveness:
          include: livenessState,ping
        readiness:
          include: readinessState

# 如需开启 Worker 只读检测视图，将上方 include 改为 health,hotkeyworker，并追加映射与权限：
# management:
#   endpoints:
#     web:
#       path-mapping:
#         hotkeyworker: hotkey-worker
#   endpoint:
#     hotkeyworker:
#       roles: ADMIN
```

> [!NOTE]
> 端点默认返回真实业务 Key、流量与拓扑地址。如需隐藏 Key，设置 `zeta.monitor.redact-keys=true`，Key 将渲染为进程内令牌（如 `k#9f2c1ab7d4e0(len=13)`）。无论是否脱敏，都应将端点放在独立管理端口或 Spring Security（`management.endpoint.hotkey.roles=ADMIN`）之后。

### Worker 双探针设计

Worker 将健康检查拆分为两个职责清晰的探针：

- **Liveness（`/actuator/health/liveness`）**：仅包含 `livenessState,ping`，刻意不检查外部网络依赖。避免短暂传输抖动触发容器重启（重启会清空内存滑动窗口并抬高 Epoch）。官方 Docker 镜像的 `HEALTHCHECK` 默认探测此路径。
- **Readiness（`/actuator/health/readiness`）**：反映 Spring 上下文就绪状态。gRPC 流端口在上下文 refresh 阶段绑定，端口绑定失败会直接终止启动，因此就绪的 Worker 必然已具备接收流的能力。Kubernetes 编排器与负载均衡器应探测此路径，而非聚合的 `/actuator/health`。

### 端点总览

| 端点路径                  | 方法  | 所属进程 | 注册条件                                                        | 核心用途                                | 关联配置                                                |
| ------------------------- | ----- | -------- | --------------------------------------------------------------- | --------------------------------------- | ------------------------------------------------------- |
| `/actuator/hotkey`        | `GET` | App      | 存在 Actuator（各子区块按组件是否存在动态出现）                 | 检测、L1 缓存、上报、健康与同步实时快照 | [CONFIG §6](CONFIG.zh.md#6-上报节拍与队列)              |
| `/actuator/hotkeyring`    | `GET` | App      | `zeta.local.consistent-hashing.enabled=true`（默认）+ Actuator  | 一致性哈希环拓扑查询与单 Key 路由归属   | [CONFIG §8](CONFIG.zh.md#8-worker-监听心跳与哈希环)     |
| `/actuator/hotkey-worker` | `GET` | Worker   | Worker 模式 + Actuator + 显式暴露 `hotkeyworker` 并配置路径映射 | 检测规则摘要、名额状态与单 Key 窗口诊断 | [CONFIG §11](CONFIG.zh.md#11-worker-热点检测规则与冷却) |

---

## 2. 应用运行时诊断：`/actuator/hotkey`

当线上出现 Key 异常变热/变冷、上报积压或缓存读到陈旧数据时，优先调用此端点排查。

### 2.1 常用查询命令

```bash
APP=http://localhost:8080

# 获取完整诊断快照（topK 默认最多返回 100 条）
curl -s "$APP/actuator/hotkey" | jq

# 指定 TopK 返回条数（有效范围 1..1000；小于 1 返回 400 Bad Request）
curl -s "$APP/actuator/hotkey?limit=20" | jq

# 仅提取核心告警字段
curl -s "$APP/actuator/hotkey" | jq '{
  health: .worker.health,
  heartbeatAgeMs: .worker.msSinceLastAnyHeartbeat,
  hotKeys: [.local.topK[].key],
  reportDepth: .local.reportQueueDepth,
  reportDropped: .local.reportQueueFullCount
}'
```

### 2.2 响应示例

以下为全平面均已启用时的完整响应结构；未启用的组件对应的区块或字段会自动省略（见 §2.4）。

```jsonc
{
  "instanceId": "a1b2c3d4", // zeta.local.instance-id（或其自动派生值）
  "nodeId": 412, // 10 位 dataVersion 节点 ID（0..1023）
  "jvmId": 7263819201938475, // 进程级随机 JVM 标识
  "local": {
    "topK": [{ "key": "cache:shop:17", "count": 1523 }], // 本地 HeavyKeeper 排行；redact-keys=true 时为令牌
    "totalRequests": 158392,
    "cacheSize": 87, // L1 缓存预估条目数
    "inFlightSize": 3, // 当前正在执行回源的加载器数
    "reportQueueDepth": 0,
    "reportQueueFullCount": 0,
    "reportPublishFailedCount": 0,
    "reportPendingKeys": 0, // 共享访问计数器中待上报的 Key 数
    "refreshPoolAvailable": 16,
    "versionClockSkewMillis": 12,
  },
  "worker": {
    "health": "healthy",
    "msSinceLastAnyHeartbeat": 1234, // -1 表示启动至今从未收到心跳
    "foreignAppDrops": 0,
    "lastForeignApp": "appB", // 仅在发生跨租户丢弃后出现
    "coolDispatchRejections": 0,
  },
  "sync": {
    "foreignAppDrops": 0,
    "lastForeignApp": "appB", // 仅在发生跨租户丢弃后出现
    "dispatchRejections": 0,
    "nodeIdCollisions": 0,
  },
}
```

### 2.3 字段详解

**实例身份**

| 字段         | 说明                                                                        | 关联配置                            |
| ------------ | --------------------------------------------------------------------------- | ----------------------------------- |
| `instanceId` | 用于会话命名与版本戳派生的实例标识，随 `zeta.local.instance-id` 变化。      | [§1](CONFIG.zh.md#1-部署与租户身份) |
| `nodeId`     | 10 位 `dataVersion` 节点标识（`0..1023`），显式指定或由 `instanceId` 派生。 | [§1](CONFIG.zh.md#1-部署与租户身份) |
| `jvmId`      | 进程级随机标识，每次重启重新生成。                                          | —                                   |

**`local`：本地检测、缓存与回源**

| 字段            | 说明                                                                                    | 关联配置                                          |
| --------------- | --------------------------------------------------------------------------------------- | ------------------------------------------------- |
| `topK[]`        | 当前本地热点排行（按频次降序），每项为 `{"key": ..., "count": ...}`，受 `?limit` 限制。 | [§2](CONFIG.zh.md#2-本地热点检测heavykeeper-topk) |
| `totalRequests` | 经衰减调整后的本地追踪访问量；流量回落时会随之下降，**不是**单调累计值。                | [§2](CONFIG.zh.md#2-本地热点检测heavykeeper-topk) |
| `cacheSize`     | 单张 L1 Caffeine 表的预估条目数。                                                       | [§3](CONFIG.zh.md#3-l1-缓存ttl-与后台预热)        |
| `inFlightSize`  | 当前正在执行回源的 Loader 数量（注意：不是 SingleFlight 去重表的总容量）。              | [§4](CONFIG.zh.md#4-回源加载线程池与刷新)         |

**`local`：上报管线**

| 字段                       | 说明                                                                                                             | 关联配置                            |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| `reportQueueDepth`         | 上报分发队列中等待发送的批次数；持续攀升说明发送速度落后于产生速度。                                             | [§6](CONFIG.zh.md#6-上报节拍与队列) |
| `reportQueueFullCount`     | 累计未被分发器接收的批次数（包含入队超时、队列持续满、停机撤回或健康探针失败）。                                 | [§6](CONFIG.zh.md#6-上报节拍与队列) |
| `reportPublishFailedCount` | 累计调用传输层发送抛异常的批次数（网络错误、超时等）。若队列有余量但该值上升，说明瓶颈在网络连接而非本地上报器。 | [§6](CONFIG.zh.md#6-上报节拍与队列) |
| `reportPendingKeys`        | 当前缓存在共享访问计数器中、等待下一拍潮汐冲刷的 Key 数量。                                                      | [§6](CONFIG.zh.md#6-上报节拍与队列) |

**`local`：刷新与时钟偏移**

| 字段                     | 说明                                                                                                                   | 关联配置                                  |
| ------------------------ | ---------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `refreshPoolAvailable`   | 后台刷新限流器当前可用许可数；降至 `0` 表示软过期刷新已进入排队。                                                      | [§4](CONFIG.zh.md#4-回源加载线程池与刷新) |
| `versionClockSkewMillis` | 最新已知版本戳（本地时钟或观测到的对端戳，含被拒收的离群值）领先本地物理时间的毫秒数；持续增长说明节点间存在时钟漂移。 | [§1](CONFIG.zh.md#1-部署与租户身份)       |

**`worker`：集群健康与决策隔离**

| 字段                      | 说明                                                                                                                              | 关联配置                                     |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- |
| `health`                  | 心跳视图满足 `min-alive-workers` 阈值时为 `healthy`，否则为 `unhealthy`。                                                         | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |
| `msSinceLastAnyHeartbeat` | 距最近一次收到任意 Worker 心跳经过的毫秒数；`-1` 表示从未收到。                                                                   | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |
| `foreignAppDrops`         | 因二进制帧内 `appName` 与本应用租户不匹配而丢弃的 `TAG_DECISION` 与 `TAG_HOT_SNAPSHOT` 帧累计数。                                    | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |
| `lastForeignApp`          | 最近一次被拦截的外来 `appName`（仅发生过丢弃时返回）。                                                                            | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |
| `coolDispatchRejections`  | 有序分发器拒收的 COOL 决策数（单 Key 队列满或已关闭）。被拒的 COOL 会在消费线程就地补执行，不丢数据，但持续增长表明分发器已饱和。 | [§8](CONFIG.zh.md#8-worker-监听心跳与哈希环) |

**`sync`：多节点同步诊断**

| 字段                 | 说明                                                                                                         | 关联配置                            |
| -------------------- | ------------------------------------------------------------------------------------------------------------ | ----------------------------------- |
| `foreignAppDrops`    | 因 `appName` 不匹配而丢弃的同步消息累计数。                                                                  | [§9](CONFIG.zh.md#9-多节点缓存同步) |
| `lastForeignApp`     | 最近一次外来同步发送方的 `appName`（仅发生过丢弃时返回）。                                                   | [§9](CONFIG.zh.md#9-多节点缓存同步) |
| `dispatchRejections` | 有序分发器拒收并由消费线程无 Hook 兜底执行的同步消息数；持续增长表明同步分发器饱和。                         | [§9](CONFIG.zh.md#9-多节点缓存同步) |
| `nodeIdCollisions`   | 收到与本实例共享相同 `dataVersion` 节点 ID 的对端消息数；持续增长说明需显式配置唯一的 `zeta.local.node-id`。 | [§9](CONFIG.zh.md#9-多节点缓存同步) |

### 2.4 按需展示条件

| 字段 / 区块                                                                  | 展示前提                                                                         |
| ---------------------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `local`                                                                      | 至少存在一个 App 侧组件（纯 Worker 进程不返回此区块）                            |
| `local.topK`、`local.totalRequests`                                          | App 侧 HeavyKeeper 已启用（`zeta.worker.enabled=false`）                         |
| `local.cacheSize` / `local.inFlightSize`                                     | L1 缓存 / SingleFlight 已装配                                                    |
| `local.reportQueueDepth`、`reportQueueFullCount`、`reportPublishFailedCount` | 上报器已装配（`zeta.report.enabled=true` + 存在 gRPC 传输模块 + 非 Worker 模式） |
| `local.reportPendingKeys`                                                    | 存在共享访问计数器（无计数器时回退读取上报器自身计数）                           |
| `local.refreshPoolAvailable`                                                 | 后台刷新器已装配                                                                 |
| `worker.health`、`worker.msSinceLastAnyHeartbeat`                            | `HealthView` 存在（App 侧始终存在）                                              |
| `worker.foreignAppDrops`、`lastForeignApp`、`coolDispatchRejections`         | `zeta.worker-listener.enabled=true`                                              |
| `sync.*`                                                                     | `zeta.sync.enabled=true` 且同步监听器已装配                                      |

---

## 3. 哈希环巡检：`/actuator/hotkeyring`

当怀疑某 Key 上报落到错误的 Worker、Worker 重启后路由未刷新或触发了 `min-alive-workers` 降级时，可通过此端点实时检查哈希环。

端点在响应前会主动结合 `HealthView` 重建哈希环，因此无需人工构造测试流量即可直接观测故障摘除结果。

- **开关说明**：受 `zeta.local.consistent-hashing.enabled`（默认 `true`）控制，仅影响端点本身，不影响实际路由。
- **错误状态码**：
  - 上报平面（及哈希环）未装配时，返回 **HTTP 503 Service Unavailable**（响应体为空对象 `{}`）。
  - 查询单 Key 路由时若路径段为空或空白字符串，返回 **HTTP 400 Bad Request**。

### 请求与响应示例

```bash
APP=http://localhost:8080

# 1. 查看当前活跃 Worker 拓扑列表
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

该端点为**只读视图**，需在 Worker 进程中显式将 `hotkeyworker` 加入暴露列表并配置 `path-mapping` 后生效。

### 4.1 全局检测摘要

```bash
WORKER=http://worker:8080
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

| 字段                      | 诊断意义                                                                                                       |
| ------------------------- | -------------------------------------------------------------------------------------------------------------- |
| `detection.window`        | 实际生效窗口与对齐分片数（而非原始配置值）。                                                                   |
| `detection.rulesHash`     | 生效规则文本指纹；可用于快速比对多台 Worker 的规则配置是否一致。                                               |
| `detection.minHotCount`   | 默认规则及非 `exact` 规则的晋升下界（`exact` 规则走独立直查索引，先于此下界判断）。                            |
| `hot.active` / `rejected` | 当前活跃 HOT 名额数与满员拒绝数；`active` 贴近上限且 `rejected` 持续增长时，说明需调大 `max-active-hot-keys`。 |
| `cooling.scheduled`       | 冷却时间轮中当前挂载的检查任务数；正常应贴近 `hot.active`，显著偏高说明冷却消费落后。                          |
| `rules[].effectiveHotQps` | 由窗口计数阈值按实际生效窗口反算出的有效 QPS（受取整影响可能与配置值相差 1）。                                 |
| `rules[].matches`         | 窗口和达到该规则 `hotCount` 的累计上报次数。                                                                   |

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

- **脱敏 Key**：开启 `zeta.monitor.redact-keys=true` 时响应回显的 `key` 为脱敏令牌，实际查询仍使用请求参数传入的原始 Key。
- **非热 Key**：当 `hot` 为 `false` 时，`promotedForMs`、`belowForMs`、`nextCheckInMs`、`promotedVersion` 均为 `null`。
- **双时间字段设计**：`promotedForMs` 在两种冷却策略下均表示“已持续 HOT 的毫秒数”；`belowForMs` 仅在 `COOL_FOR_LOW_QPS` 且当前窗口低于冷却带时有值，`COOL_FOR_EXPIRE` 恒为 `null`。
- **`nextCheckInMs` 为负数**：表示冷却检查已到期但尚未被时间轮消费（或等待修复扫描接管），属于“已逾期时长”的直观读数，并非异常。

---

## 5. Micrometer 指标参考

指标按模块分别注册：

- **common 模块（`ZetaMicrometerAutoConfiguration`）**：在非 Worker 模式下注册 App 侧指标、L1 Caffeine 指标与决策监听计数。
- **worker 模块（`WorkerAutoConfiguration`）**：注册 Worker 检测面全部指标。
- **特例**：`zeta.worker.alive` 由 common 模块从 `HealthView` 注册，因此在 App 侧可直接读取集群存活状态。

每个指标均按对应组件是否装配条件注册，抓取结果中缺少某指标即表明当前进程未启用该平面。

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
> 在 Prometheus 导出格式中，点号 `.` 会自动替换为下划线 `_`，Counter 会自动追加 `_total` 后缀（例如 `zeta.worker.decisions.hot` → `zeta_worker_decisions_hot_total`）。

### 5.2 L1 缓存（`cache.*`，标签 `cache=zeta.l1`）

沿用 Micrometer 标准 `cache.*` 命名空间，而非 `zeta.l1.*`。由于 L1 底层为普通 `Cache`（经 SingleFlight 加载），不注册 `LoadingCache` 专属的 `cache.load` 与 `cache.load.duration`。Zeta 默认开启 `recordStats()`；若业务替换了自定义 Cache Bean 且未开启统计，将仅暴露 `cache.size`。

| 指标名                  | 类型            | 标签                                 | 含义                                               |
| ----------------------- | --------------- | ------------------------------------ | -------------------------------------------------- |
| `cache.gets`            | FunctionCounter | `cache=zeta.l1`, `result=hit`/`miss` | 按命中结果统计的读取次数                           |
| `cache.puts`            | FunctionCounter | `cache=zeta.l1`                      | 写入条目数                                         |
| `cache.evictions`       | FunctionCounter | `cache=zeta.l1`                      | 因容量、过期或引用回收触发的驱逐数（不含显式失效） |
| `cache.eviction.weight` | FunctionCounter | `cache=zeta.l1`                      | 驱逐条目权重                                       |
| `cache.size`            | Gauge           | `cache=zeta.l1`                      | 当前预估条目数                                     |

### 5.3 本地检测、去重与熔断

| 指标名                                      | 类型            | 标签         | 含义                                               |
| ------------------------------------------- | --------------- | ------------ | -------------------------------------------------- |
| `zeta.topk.size`                            | Gauge           | `type=local` | 当前本地 Top-K 条目数                              |
| `zeta.topk.count`                           | Gauge           | `type=local` | 经衰减调整后的本地追踪访问量（随流量回落而下降）   |
| `zeta.expelled.queue.size`                  | Gauge           | —            | 被挤出 Top-K 的 Key 暂存队列积压数                 |
| `zeta.singleflight.inflight`                | Gauge           | —            | 当前正在执行的回源 Loader 数                       |
| `zeta.stall.source.degraded.stopped`        | Gauge           | —            | 熔断器打开时为 `1`（回源快速失败，优先返回陈旧值） |
| `zeta.stall.source.degraded.timeouts.total` | FunctionCounter | —            | 触发单次加载超时的 Leader 回源累计数               |

### 5.4 上报与自适应调谐

| 指标名                                     | 类型            | 含义                                                                                                                 |
| ------------------------------------------ | --------------- | -------------------------------------------------------------------------------------------------------------------- |
| `zeta.reporter.queue.depth`                | Gauge           | 上报分发队列当前等待批次数（未启动时为 `-1`）                                                                        |
| `zeta.reporter.queue.dropped.total`        | FunctionCounter | 因队满、停机撤回或健康探针失败丢弃的累计批次数                                                                       |
| `zeta.reporter.publish.failed.total`       | FunctionCounter | 传输层发布抛异常的累计批次数                                                                                         |
| `zeta.reporter.queue.expired.dead.total`   | FunctionCounter | 因目标 Worker 已宕机而过期的批次数                                                                                   |
| `zeta.reporter.queue.expired.stale.total`  | FunctionCounter | 在队列中滞留超过 5 秒而过期的批次数                                                                                  |
| `zeta.reporter.pending.keys`               | Gauge           | 共享访问计数器中缓冲的待上报 Key 数                                                                                  |
| `zeta.reporter.feedloop.interval`          | Gauge           | 自适应调谐基准间隔（ms）；`shadow` 模式下展示建议值（仅 `tuning != off` 时注册）                                     |
| `zeta.reporter.feedloop.score`             | Gauge           | 调谐得分（基点 bp，`10000` 表示正中目标批大小）                                                                      |
| `zeta.reporter.feedloop.batch`             | Gauge           | 按当前评估间隔投影的单批 Key 数量                                                                                    |
| `zeta.stall.broadcast.storm.stopped.total` | FunctionCounter | 因待发区饱和、发送线程池拒收或传输错误而丢失的刷新广播数                                                             |
| `zeta.sync.invalidate.dropped.total`       | FunctionCounter | 发布失败或返回 `false` 的 `INVALIDATE` 族消息数（发送线程池拒收会自动回退到调用线程执行；按消息条数计数，非 Key 数） |

### 5.5 刷新、时钟偏移与多节点同步

| 指标名                                          | 类型            | 含义                                                                             |
| ----------------------------------------------- | --------------- | -------------------------------------------------------------------------------- |
| `zeta.expire.refresh.available`                 | Gauge           | 后台刷新限流器当前可用许可数                                                     |
| `zeta.version.clock.skew`                       | Gauge           | 最新已知版本戳（含 60s 内被拒的对端戳）领先本地物理时间的毫秒数                  |
| `zeta.sync.send.failed.total`                   | FunctionCounter | 同步面传输发布失败累计数（建议与 `zeta.sync.invalidate.dropped.total` 联合监控） |
| `zeta.sync.dispatch.rejected.total`             | FunctionCounter | 有序同步分发器拒收并由消费线程兜底执行的消息数                                   |
| `zeta.sync.nodeid.collision.total`              | FunctionCounter | 对端与本节点 `dataVersion` 节点 ID 冲突的入站消息数                              |
| `zeta.worker.decision.cool.rejected.total`      | FunctionCounter | App 有序分发器拒收并就地补执行的 COOL 决策数（存在 `WorkerListener` 时注册）     |
| `zeta.worker.decision.epoch.regress.skip.total` | FunctionCounter | 因同 `nodeId` 的 Epoch 回退而跳过的决策数（存在 `WorkerListener` 时注册）        |

### 5.6 Worker 检测与广播面

| 指标名                                                | 类型                          | 含义                                                                                                                                             |
| ----------------------------------------------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.worker.alive`                                   | Gauge                         | 集群心跳健康时为 `1`（由 App 侧读取）                                                                                                            |
| `zeta.worker.detector.keys`                           | Gauge                         | 当前持有活跃滑动窗口的 Key 数量                                                                                                                  |
| `zeta.worker.detector.capacity.evictions`             | FunctionCounter               | 在 `max-tracked-keys` 上限触发采样时实际回收的空闲窗口数                                                                                         |
| `zeta.worker.detector.capacity.rejections`            | FunctionCounter               | 在 `max-tracked-keys` 上限被拒绝的新 Key 准入数（含 50ms 饱和窗口期内、争抢采样锁失败或采样未回收到空闲窗口的拒绝）                              |
| `zeta.worker.hot.active`                              | Gauge                         | 当前持有 HOT 名额的 Key 数                                                                                                                       |
| `zeta.worker.hot.capacity`                            | Gauge                         | HOT 名额总容量（`detection.limits.max-active-hot-keys`）                                                                                         |
| `zeta.worker.hot.rejected`                            | FunctionCounter               | 因名额已满被拒绝的晋升次数                                                                                                                       |
| `zeta.worker.hot.aborted`                             | Counter                       | 因 HOT 决策从未送达任何 App 而被撤销的晋升次数（发布失败、无接收会话、队满、过期、停机；名额已归还）。被更新版本取代（superseded）不会触发该计数 |
| `zeta.worker.decisions.hot` / `.cool`                 | Counter                       | 至少被一个 App 会话接收的 HOT / COOL 决策数                                                                                                      |
| `zeta.worker.decisions.undelivered`                   | Counter（tag `type`）         | 传输层未送达任何会话的决策数（无 App 连接或所有会话队列已满），集群状态未改变                                                                    |
| `zeta.worker.decisions.dropped`                       | Counter（tag `type`）         | 进入投递但未达传输层的决策数（发布失败、队列满、drain 异常或停机）                                                                               |
| `zeta.worker.decisions.elided`                        | Counter（tag `type`）         | 内存省略的无变化决策数（100ms 同类型去抖或已接受版本重放；新 COOL 不会被省略）                                                                   |
| `zeta.worker.decisions.superseded`                    | Counter（tag `type`）         | 被更新版本取代、或注册表已不再持有该 HOT 晋升而淘汰的旧决策数                                                                                    |
| `zeta.worker.decisions.expired`                       | Counter（tag `type`）         | 排队超过 `max-decision-age-ms` 而过期丢弃的决策数                                                                                                |
| `zeta.worker.broadcast.hot.depth` / `.cool.depth`     | Gauge                         | HOT / COOL 待发队列当前深度                                                                                                                      |
| `zeta.worker.cooling.scheduled`                       | Gauge                         | 冷却时间轮中当前挂载的检查任务数                                                                                                                 |
| `zeta.worker.cooling.lateness`                        | Timer                         | 时间轮触发的到期冷却检查的处理延迟                                                                                                               |
| `zeta.worker.cooling.recheck`                         | Counter                       | `LOW_QPS` 复核时窗口仍高于等于冷却带的次数（`EXPIRE` 策略不计入）                                                                                |
| `zeta.worker.cooling.reason`                          | Counter（tag `reason`）       | 按触发原因统计的冷却次数，预注册两条序列：`low_qps` 与 `expire`                                                                                  |
| `zeta.worker.rule.matches` / `.promotions` / `.cools` | FunctionCounter（tag `rule`） | 按规则统计的达标上报、晋升与冷却次数（启动期随不可变规则集一次性预注册）                                                                         |
| `zeta.worker.reports.epoch.dropped`                   | Counter                       | 被代际围栏拦截丢弃的上报批次数                                                                                                                   |
| `zeta.worker.reports.stale.dropped`                   | Counter                       | 被可选陈旧过滤器丢弃的上报批次数                                                                                                                 |
| `zeta.worker.detection.disabled.dropped`              | Counter                       | `detection.enabled=false` 时跳过的上报条数                                                                                                       |
| `zeta.worker.report.eval`                             | Timer                         | 单批上报评估耗时（单调时钟纳秒精度；全畸形未进入管线的批次不采样）                                                                               |
| `zeta.worker.sessions.active`                         | Gauge                         | 当前在该 Worker 上持有活跃下行会话的 App 实例数                                                                                                  |
| `zeta.worker.sessions.opened.total`                   | FunctionCounter               | 该 Worker 启动以来建立的下行会话总数（含顶替旧会话的重连）                                                                                       |
| `zeta.worker.sessions.dropped.total`                  | FunctionCounter               | 因会话控制队列或同步队列已满/已关闭而丢弃的帧数                                                                                                  |
