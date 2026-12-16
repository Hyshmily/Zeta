[← 返回首页](../README.zh.md) · [监控指南 →](MONITOR.zh.md)

# Zeta 配置参考

Zeta 的全部配置均位于 `zeta.*` 配置树下，按部署角色分为三组：

- **两端共享**：`zeta.app-name`（租户隔离标识）、`zeta.transport.*`（gRPC 流传输）、`zeta.monitor.*`（诊断脱敏）
- **App 侧常用**：`zeta.local.*`、`zeta.report.*`、`zeta.worker-listener.*`、`zeta.sync.*`、`zeta.scheduling.*`
- **Worker 侧常用**：`zeta.worker.*`

> [!NOTE]
> **配置生效时机**：`hard-ttl-ms`、`soft-ttl-ms`、`ttl-jitter-ratio`、`warm.enabled`、`warm.keep-warm.{max-tasks,min-window-ms,lead-max-ms}` 以及熔断运行时开关与阈值（`enabled`、`fail-threshold`、`request-volume-threshold`、`single-test-interval-ms`、`half-open-max-probes`、`consecutive-success-threshold`、`log-enabled`）支持运行时动态读取；构造期/启动期固化参数——`refresh-max-pools`、`refresh-timeout-ms`、`warm.{prewarm,keep-warm}.trigger`、`warm.overrides`、熔断结构与过滤字段（`window-time-ms`、`window-buckets`、`exclude-exceptions`、`include-exceptions`、`max-prefixes`）、Sketch 尺寸、线程池大小、队列容量、Worker 检测规则与窗口几何——仅在 Bean 初始化时生效并固化，启动阶段会执行完整性校验。

## 目录

- [1. 部署与租户身份](#1-部署与租户身份)
- [2. 本地热点检测（HeavyKeeper TopK）](#2-本地热点检测heavykeeper-topk)
- [3. L1 缓存、TTL 与后台预热及主动刷新](#3-l1-缓存ttl-与后台预热及主动刷新)
- [4. 回源加载、线程池与刷新](#4-回源加载线程池与刷新)
- [5. 熔断保护（Circuit Breaker）](#5-熔断保护circuit-breaker)
- [6. 上报节拍与队列](#6-上报节拍与队列)
- [7. gRPC 流传输与服务发现](#7-grpc-流传输与服务发现)
- [8. Worker 监听、心跳与哈希环](#8-worker-监听心跳与哈希环)
- [9. 多节点缓存同步](#9-多节点缓存同步)
- [10. Worker 基础与广播控制](#10-worker-基础与广播控制)
- [11. Worker 热点检测规则与冷却](#11-worker-热点检测规则与冷却)
- [12. 共享调度线程池](#12-共享调度线程池)

---

## 1. 部署与租户身份

`zeta.app-name` 是全链路唯一的租户隔离标识：Worker 端每次调用的握手元数据校验、决策帧与同步帧内的 `appName` 字段、App 端对每条入站帧的校验以及 Worker 端上报归属校验均依赖它，因此 **App 与 Worker 必须配置完全一致的值**。

`zeta.worker.enabled` 决定当前进程以 App 模式还是纯 Worker 模式启动；`zeta.worker-listener.enabled` 仅控制 App 是否消费 Worker 下发的 `HOT`/`COOL` 决策与 `HOT` 快照——心跳直接由下行通道写入 `HealthView`，上报链路也不受该开关影响。

**App 侧基础配置**：

```yaml
zeta:
  app-name: order-service # 默认 default，生产务必改为业务唯一名
  local:
    instance-id: ${HOSTNAME} # 每副本唯一；默认 node-id 由此派生
  report:
    enabled: true
  worker-listener:
    enabled: true # 部署了 Worker 集群时必须开启
```

**Worker 侧基础配置**：

```yaml
zeta:
  app-name: order-service # 必须与 App 侧 zeta.app-name 一致
  worker:
    enabled: true
    node-id: worker-1
    epoch-file: /data/zeta/epoch # 必须挂载跨重启持久化卷
```

| 配置项                                  | 默认值    | 校验与说明                                                                                                                                                                                                                        |
| --------------------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.app-name`                         | `default` | 非空，需匹配 `^[A-Za-z0-9_-]+$`。每套 Worker 集群仅服务单个 `app-name`，不同业务应用请各自独立命名并连接独立 Worker 集群；沿用默认值 `default` 会丧失跨应用误连保护，启动时打印 WARN。                                            |
| `zeta.local.instance-id`                | `""`      | 实例标识，用于会话命名与默认 `node-id` 派生。留空时自动生成 `<server.port / SERVER_PORT / instance>-<HOSTNAME / local>-<8 位随机十六进制>`，避免同机多实例或同 JVM 多上下文冲突。                                                 |
| `zeta.local.node-id`                    | 未设置    | 10 位版本戳节点 ID（`0..1023`）。未显式配置时按 `instance-id` 的 CRC32 稳定派生。多实例集群建议显式分配唯一值，尤其是超过 10 位空间的生日界（约 38 个实例）之后，派生碰撞属于常态；运行时自愈只作用于当前进程，重启会派生回原值。 |
| `zeta.local.clock-max-forward-drift-ms` | `60000`   | `>= 0`。对端版本戳允许领先本地物理时间的最大毫秒数。超限版本戳不会抬高本地逻辑时钟（防止异常时钟污染全集群），但消息本身仍会正常应用；`0` 表示仅接受不晚于本地当前时间的版本戳。                                                  |
| `zeta.worker.enabled`                   | `false`   | `true` 启用纯 Worker 模式：不会注册 App 侧组件（`Zeta` 门面、L1 缓存、上报与同步平面），Worker 进程内无法注入 `Zeta` Bean。                                                                                                       |
| `zeta.worker-listener.enabled`          | `false`   | `true` 启用 `HOT`/`COOL` 决策与建连 `HOT` 快照消费。心跳、Worker 存活感知与上报路由独立装配，关闭它只停用决策驱动的预热与主动刷新。                                                                                               |
| `zeta.monitor.redact-keys`              | `false`   | `true` 时 Actuator 诊断端点将业务 Key 脱敏为进程内 HMAC 令牌（`k#…(len=N)`），单进程内稳定且不可离线反推；端点本身仍需独立的访问控制。                                                                                            |

---

## 2. 本地热点检测（HeavyKeeper TopK）

App 侧基于 HeavyKeeper（Count-Min Sketch 变体）维护本地 Top-K 排行。进入 Top-K 的 Key 即视为**本地热（Local-Hot）**，供本地预热/主动刷新（触发源包含 `LOCAL` 或 `ANY` 时）及可观测指标使用。

> [!TIP]
> 本地 Top-K **从不改写业务声明的 TTL**，仅作为轻量级本地热度信号；全集群权威的 `HOT`/`COOL` 租约由 Worker 统一判定。

```yaml
zeta:
  local:
    top-k: 100
    width: 50000 # 初始化时向上对齐至 2 的幂（实际为 65,536）
    depth: 5
    decay: 0.92
    min-count: 10
    sketch-window-count: 4
    expelled-queue-capacity: 10000
```

| 配置项                               | 默认值  | 校验与说明                                                                                                                      |
| ------------------------------------ | ------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.top-k`                   | `100`   | `>= 1`。本地 Top-K 排行容量。                                                                                                   |
| `zeta.local.width`                   | `50000` | `1..200000`。Sketch 宽度；初始化时向上对齐至最近的 2 的幂（默认实际为 65,536）以支持位掩码寻址。                                |
| `zeta.local.depth`                   | `5`     | `1..10`。Sketch 深度（哈希函数个数）。本地仅做快速启发式估算，默认 5 层即可。                                                   |
| `zeta.local.decay`                   | `0.92`  | `(0.0, 1.0]`。冲突衰减概率底数：哈希碰撞时以 `decay^count` 的概率将占用计数减 1。值越大衰减越快，值越小越倾向保护已有高频 Key。 |
| `zeta.local.min-count`               | `10`    | `>= 1`。Key 进入本地 Top-K 的最低访问计数门槛。                                                                                 |
| `zeta.local.sketch-window-count`     | `4`     | `2..10`。每个桶的环形滑动窗口数（初始化时向上对齐至 2 的幂），用于平滑热点切换。                                                |
| `zeta.local.expelled-queue-capacity` | `10000` | `>= 1`。被挤出 Top-K 的 Key 暂存队列容量，防止热点剧烈漂移时内存无界增长。                                                      |

---

## 3. L1 缓存、TTL 与后台预热及主动刷新

所有 Key 共享同一张 Caffeine 表，`cache.max-size` 即整个进程的 L1 容量上限。每个条目只遵循一套明确的 TTL 语义：

- **硬 TTL（Hard TTL）**：Caffeine 的真实淘汰边界，到期后不可再服务。
- **软 TTL（Soft TTL）**：Stale-While-Revalidate 窗口，到期后先返回旧值，同时在后台异步刷新。
- **单向随机抖动**：`ttl-jitter-ratio` 严格采用**单向提前（Subtractive）**策略——默认最多提前 5% 过期、绝不延后，避免大批条目集中失效。

```yaml
zeta:
  local:
    cache:
      max-size: 100000
      tombstone-maximum-size: 10000
      tombstone-ttl-seconds: 600
    hard-ttl-ms: 300000 # 默认 5 分钟
    soft-ttl-ms: 0 # 默认关闭软过期后台刷新
    ttl-jitter-ratio: 0.05 # 单向提前抖动，最多提前 5%
    warm:
      enabled: true
      max-cluster-leases: 50000
      cool-tombstone-ms: 60000
      prewarm:
        trigger: OFF
      keep-warm:
        trigger: OFF
        max-tasks: 100000
        min-window-ms: 2000
        lead-max-ms: 30000
      # 按已声明（或可继承）的 Key 模式覆盖触发源示例：
      # overrides:
      #   "users:vip:*": { prewarm: OFF }
      #   "home_banner": { keep-warm: LOCAL }
```

### L1 与 TTL 配置

| 配置项                                    | 默认值             | 校验与说明                                                                                                                                                                          |
| ----------------------------------------- | ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.cache.max-size`               | `100000`           | `>= 1`。全局 L1 缓存最大条目数，进程内所有 Key 共享。                                                                                                                               |
| `zeta.local.cache.tombstone-maximum-size` | `10000`            | `>= 1`。按 Key 失效墓碑的容量上限，用于防止旧回源“反复活”，同时限制大规模失效时的内存开销。                                                                                         |
| `zeta.local.cache.tombstone-ttl-seconds`  | `600`              | `>= 1`。失效墓碑保留时长（秒），覆盖单次在途回源耗时即可。                                                                                                                          |
| `zeta.local.hard-ttl-ms`                  | `300000`（5 分钟） | `0` 回退至内置默认值 `300000`；负数在绑定期直接失败，因为硬 TTL 没有“禁用”状态。有限正值上限为 `2147483647000` ms；永不过期需显式配置 `Long.MAX_VALUE`（`9223372036854775807`）。   |
| `zeta.local.soft-ttl-ms`                  | `0`（关闭）        | `0` 继承本值，而本值默认为 `0`（即关闭）；`-1` 显式关闭该窗口。有限正值上限为 `2147483647000` ms；`Long.MAX_VALUE` 表示永不变旧。因后台刷新脱离原调用方事务与安全上下文，默认关闭。 |
| `zeta.local.ttl-jitter-ratio`             | `0.05`             | `[0.0, 1.0]`。单向提前抖动比例，随机偏移落在 `[-(ttl * ratio), 0]` 内，绝不延长过期时间；`0` 表示关闭。                                                                             |

### 预热（Prewarm）与主动刷新（Keep-Warm）配置

| 配置项                                    | 默认值   | 校验与说明                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ----------------------------------------- | -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.warm.enabled`                 | `true`   | 后台预热与主动刷新总开关。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `zeta.local.warm.max-cluster-leases`      | `50000`  | `>= 1`。`HeatDirectory` 维护的集群热度租约与 `COOL` 墓碑总上限。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.local.warm.cool-tombstone-ms`       | `60000`  | `>= 1000`。`COOL` 墓碑保留时长，用于拦截网络迟到的低版本 `HOT` 决策。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `zeta.local.warm.prewarm.trigger`         | `OFF`    | 缺值冷预热触发源：`OFF` / `LOCAL` / `CLUSTER` / `ANY`。注册 Loader 不会自动开启预热，需在全局或按 Key 模式（`zeta.local.warm.overrides`）显式指定。                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `zeta.local.warm.keep-warm.trigger`       | `OFF`    | 驻留条目主动刷新触发源：`OFF` / `LOCAL` / `CLUSTER` / `ANY`。与 `soft-ttl-ms` 相互独立，仅配置硬 TTL 的模式同样可启用主动刷新。                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.local.warm.keep-warm.max-tasks`     | `100000` | `>= 1`。最大待排期主动刷新任务数，超出部分直接丢弃。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `zeta.local.warm.keep-warm.min-window-ms` | `2000`   | `>= 1`。按条目的声明 TTL 窗口判定（优先评估声明的 `softTtlMs`，当 `softTtlMs < min-window-ms` 或软过期截止时间已过时回退到声明的 `hardTtlMs`），窗口短于此阈值时跳过后台主动刷新。                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.local.warm.keep-warm.lead-max-ms`   | `30000`  | `>= 1`。到期前最大提前主动刷新时长；实际提前量同时不超过剩余窗口的 1/4。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `zeta.local.warm.overrides`               | `{}`     | 运维期按 **Key 模式** 覆盖 `prewarm` / `keep-warm` 触发源：精确业务 Key（`"home_banner"`）或带尾部 `*` 的业务 Key 前缀（`"users:*"`）。所写模式必须通过 `ZetaWarmConfigurer` 或 `@ZetaCached(warmPattern = ...)` 声明过、被更宽的已声明前缀覆盖，或仍可由部署级 `fallbackLoader` 兜底；仅承载触发源，不承载 TTL 与 Loader。若覆盖键填写非法模式（空白、裸 `*` 或 `*` 出现在末尾之外）、命名了无人覆盖且无兜底 Loader 的模式，或任一启用 `prewarm` / `keep-warm` 的模式没有 Loader，均会直接阻断启动（TTL 会向父前缀或 `zeta.local.hard-ttl-ms` / `soft-ttl-ms` 继承）。 |

---

## 4. 回源加载、线程池与刷新

读未命中时，`SingleFlight` 将同一 Key 的并发回源合并为单次执行，`in-flight-timeout-seconds` 限制单次加载耗时（不含排队等待）。Zeta 内部拆分了刷新扇出池、可中断加载池（`load-executor`）与广播发送池（`send-executor`），后两者默认继承共享线程池参数，可按慢数据源或同步吞吐独立扩缩。

```yaml
zeta:
  local:
    in-flight-max-size: 50000
    in-flight-ttl-seconds: 5
    in-flight-timeout-seconds: 3
    executor-core-pool-size: 8
    executor-max-pool-size: 32
    executor-queue-capacity: 2000
    executor-rejection: abort
    load-executor-core-pool-size: 0 # 0 = 继承 executor-core-pool-size
    load-executor-max-pool-size: 0 # 0 = 继承 executor-max-pool-size
    load-executor-queue-capacity: 0 # 0 = 继承 executor-queue-capacity
    send-executor-core-pool-size: 0 # 0 = 继承 executor-core-pool-size
    send-executor-max-pool-size: 0 # 0 = 继承 executor-max-pool-size
    send-executor-queue-capacity: 0 # 0 = 继承 executor-queue-capacity
    refresh-max-pools: 0 # 0 = 有效加载池最大线程数的一半（至少为 1）
    refresh-timeout-ms: 30000
```

| 配置项                                 | 默认值      | 校验与说明                                                                                                                                                                                                                                                                                                                                                                           |
| -------------------------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.local.in-flight-max-size`        | `50000`     | `>= 1`。SingleFlight 并发去重表容量上限。                                                                                                                                                                                                                                                                                                                                            |
| `zeta.local.in-flight-ttl-seconds`     | `5`         | `>= 1`。去重条目保留时长，建议高于下游最慢数据源响应时间；实际生效值取 `max(in-flight-ttl-seconds, timeout + 1)`。                                                                                                                                                                                                                                                                   |
| `zeta.local.in-flight-timeout-seconds` | `3`         | `>= 1`。单次加载执行超时（秒）。超时时优先降级返回未硬过期的旧值，否则抛出 `ZetaSuppressedException`（`Reason.TIMEOUT`）。                                                                                                                                                                                                                                                           |
| `zeta.local.executor-core-pool-size`   | `8`         | `>= 1`。刷新扇出池及两个专用池的默认核心线程数。                                                                                                                                                                                                                                                                                                                                     |
| `zeta.local.executor-max-pool-size`    | `32`        | 必须 `>= executor-core-pool-size`。默认最大线程数。                                                                                                                                                                                                                                                                                                                                  |
| `zeta.local.executor-queue-capacity`   | `2000`      | `>= 1`。默认队列容量。                                                                                                                                                                                                                                                                                                                                                               |
| `zeta.local.executor-rejection`        | `abort`     | `abort`（抛出拒绝异常）或 `caller-runs`（由提交线程执行）。**仅作用于刷新扇出池**；加载池与发送池固定为 `abort`，加载池拒收时优先降级返回未硬过期的旧值，否则抛出 `ZetaSuppressedException`（`Reason.EXECUTOR_SATURATED`）。                                                                                                                                                         |
| `zeta.local.load-executor-*`           | `0`（继承） | `core-pool-size` / `max-pool-size` / `queue-capacity`。独立调整慢数据源加载池，不影响广播发送；`load-executor-queue-capacity` 同时由 `peerRefreshExecutor` 继承，且 `load-executor-max-pool-size` 用于派生并上限钳制 `effectiveRefreshMaxPools()`；有效 `max` 须 `>=` 有效 `core`。                                                                                                  |
| `zeta.local.send-executor-*`           | `0`（继承） | `core-pool-size` / `max-pool-size` / `queue-capacity`。广播发送专用池覆盖参数；有效 `max` 须 `>=` 有效 `core`。                                                                                                                                                                                                                                                                      |
| `zeta.local.refresh-max-pools`         | `0`（自动） | `>= 0`。后台重载最大并发数：同时作为 `DefaultBackgroundRefresher` 的共享并发信号量（覆盖软过期后台刷新、主动刷新及预热许可）以及 `peerRefreshExecutor` 的核心/最大线程数。`0` 取有效加载池最大线程数的一半（至少为 1）；超出加载池上限时自动收敛，防止后台刷新饿死前台读未命中。                                                                                                     |
| `zeta.local.refresh-timeout-ms`        | `30000`     | `>= 1`。单次后台重载的执行预算，覆盖软过期后台刷新、主动刷新（Keep-Warm）与对端 `REFRESH`。三条路径均在超时时中断加载，但**仅对端 `REFRESH` 会降级为本地失效**；软过期后台刷新超时仅关闭软过期重试窗口（驻留条目在硬过期前仍可服务），主动刷新超时则将本轮周期标记为 `EXHAUSTED` 并保持驻留条目与各过期时间不变。执行期间持续占用刷新许可与该 Key 的去重位，建议小于业务最短硬 TTL。 |

---

## 5. 熔断保护（Circuit Breaker）

熔断器挂在 `SingleFlight` 回源路径上，按该 Key 命中的模式独立分片统计与熔断（分片取精确模式，其次最长匹配前缀，均未命中则落共享 `_default` 桶），防止单个下游数据源故障拖垮全局。分片熔断打开后，新的回源请求会直接被抑制：读路径优先返回仍在硬有效期内的陈旧条目；无可用旧值时直接抛出 `ZetaSuppressedException`（`Reason.BREAKER_OPEN`），不伪装成缓存未命中。

开启熔断会改变读路径的失败语义，因此**默认关闭**，建议在下游易发生超时雪崩时按需启用。

```yaml
zeta:
  local:
    circuit-breaker:
      enabled: true
      window-time-ms: 10000
      window-buckets: 10
      fail-threshold: 0.5
      request-volume-threshold: 20
      single-test-interval-ms: 5000
      half-open-max-probes: 3
      consecutive-success-threshold: 3
      max-prefixes: 64
      exclude-exceptions:
        - java.lang.IllegalArgumentException
```

| 配置项                                                     | 默认值  | 校验与说明                                                                                                                                  |
| ---------------------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.circuit-breaker.enabled`                       | `false` | 是否启用滑动窗口熔断器。                                                                                                                    |
| `zeta.local.circuit-breaker.window-time-ms`                | `10000` | `1..1099511758848`（`Long.MAX_VALUE / 8388607`）且 `>= window-buckets`。滑动统计窗口总时长（由请求流量驱动推进，无后台轮转线程）。          |
| `zeta.local.circuit-breaker.window-buckets`                | `10`    | `1..8388607`（`2^23 - 1`）。窗口分桶数（每桶至少 1 ms）。                                                                                   |
| `zeta.local.circuit-breaker.fail-threshold`                | `0.5`   | `[0.0, 1.0]`。失败率阈值，超过即触发熔断打开。                                                                                              |
| `zeta.local.circuit-breaker.request-volume-threshold`      | `20`    | `>= 0`。窗口内触发失败率评估所需的最小请求量。                                                                                              |
| `zeta.local.circuit-breaker.single-test-interval-ms`       | `5000`  | `>= 1`。半开探针间隔，同时作为 `HALF_OPEN` 无进展兜底超时（防止挂死的探针永久卡住半开状态）。                                               |
| `zeta.local.circuit-breaker.half-open-max-probes`          | `3`     | `>= 1`。半开状态允许的最大并发探针数，超出直接拒绝。                                                                                        |
| `zeta.local.circuit-breaker.consecutive-success-threshold` | `3`     | `>= 1`。半开状态需连续成功多少次才恢复关闭，避免偶发成功引起抖动。                                                                          |
| `zeta.local.circuit-breaker.log-enabled`                   | `true`  | 是否打印 `OPEN` / `HALF_OPEN` / `CLOSED` 状态切换日志。                                                                                     |
| `zeta.local.circuit-breaker.exclude-exceptions`            | `[]`    | 不计入失败的异常全类名列表（命中异常本身或其 `cause` 按成功计数，优先级高于 `include-exceptions`）。                                        |
| `zeta.local.circuit-breaker.include-exceptions`            | `[]`    | 仅列表中的异常计入失败；留空表示全部异常均计入。无法加载的类名不匹配任何异常。                                                              |
| `zeta.local.circuit-breaker.max-prefixes`                  | `64`    | `>= 1`。最大活跃熔断分片数，按策略注册表为该 Key 解析出的模式计数（精确 Key、最长匹配前缀，或共享 `_default` 桶），确保单数据源故障不外溢。 |

---

## 6. 上报节拍与队列

App 读路径先将访问计数汇总在共享计数器中，再按“潮汐（Tide）”节拍批量上报给 Worker。

### 自适应上报节拍（Feed Loop）

`zeta.local.report-interval-tuning` 控制上报周期采用固定值，还是随流量密度自动调谐：

| 模式             | 行为说明                                                                                  |
| ---------------- | ----------------------------------------------------------------------------------------- |
| `off`            | 关闭调谐，固定按 `report-interval-ms` 上报；`min-ms` / `max-ms` / `target-batch` 不生效。 |
| `shadow`（默认） | 后台正常计算目标间隔并通过 `zeta.reporter.feedloop.*` 暴露建议值，但不实际改写上报周期。  |
| `on`             | 每次冲刷（含空窗口）实时应用计算出的间隔，并钳制在 `[min-ms, max-ms]` 区间内。            |

**动态调谐示例**（100–800 ms 自适应，适配 Worker 1s 窗口）：

```yaml
zeta:
  report:
    enabled: true
  local:
    report-interval-ms: 200 # 初始种子值（超出 [min, max] 自动钳制）
    report-interval-min-ms: 100
    report-interval-max-ms: 800 # 空闲最坏首报延迟 2 × 800 = 1600ms，仍小于 2 个 Worker 窗口
    report-interval-target-batch: 512
    report-interval-tuning: on
    queue-capacity: 1024
    queue-offer-timeout-ms: 100
    consumer-count: 0 # 0 = max(4, CPU 核心数 / 2)
```

> [!NOTE]
> 未启用上报器（`zeta.report.enabled=false` 或缺少传输依赖）时，共享计数器按 `detect-interval-ms` 直接将计数送入本地 HeavyKeeper，跳过网络上报。纯 Worker 模式（`zeta.worker.enabled=true`）会跳过 `ZetaAutoConfiguration`，不创建 `AccessCounter`、`HeavyKeeper` 与 `HotKeyDetector` Bean。

| 配置项                                    | 默认值   | 校验与说明                                                                                                                                                               |
| ----------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.report.enabled`                     | `false`  | 是否开启 App → Worker 访问计数上报。默认关闭，仅接入 Worker 集群的 App 按需开启。                                                                                        |
| `zeta.local.report-interval-ms`           | `50`     | `>= 1`。上报基准周期（`on` 模式下作为初始种子）；受 WaveCounter 50 ms 节拍下限约束，低于 50 ms 仍按 50 ms 执行。                                                         |
| `zeta.local.detect-interval-ms`           | `500`    | `>= 1`。两次本地 Sketch 摄入的最大间隔；未接入上报器时直接驱动 `WaveCounter` 并兼作潮汐基准周期，此时受 `WaveCounter` 50 ms 调度下限约束（低于 50 ms 仍按 50 ms 执行）。 |
| `zeta.local.report-interval-tuning`       | `shadow` | `off` / `shadow` / `on`，见上表。                                                                                                                                        |
| `zeta.local.report-interval-target-batch` | `512`    | `>= 1`。调谐器单批目标 Key 数：批稀疏时拉长间隔，批稠密时缩短间隔。                                                                                                      |
| `zeta.local.report-interval-min-ms`       | `50`     | `>= 1`。调谐间隔下界（受 50 ms 节拍限制，低于 50 ms 等效 50 ms）。                                                                                                       |
| `zeta.local.report-interval-max-ms`       | `1000`   | `>= 1`，`shadow`/`on` 下须 `>= min-ms`。调谐间隔上界，同时决定新热点的首报延迟上界（有流量时至多 `max-ms`，空闲时至多 `2 × max-ms`）。                                   |
| `zeta.local.queue-capacity`               | `1024`   | `>= 1`。上报分发队列容量（单位：批次）。队列满是上报侧唯一背压，排队超过 5 秒的陈旧批次在出队时直接丢弃不重试；Worker 较多、单拍扇出大时可适当调大。                     |
| `zeta.local.queue-offer-timeout-ms`       | `100`    | `>= 1`。单次 flush 共享的入队等待预算（ms）。共享截止时间耗尽后，本次冲刷的剩余批次切换为非阻塞 `offer`（若队列已有空位仍可入队，仅在队列仍满时丢弃）。                  |
| `zeta.local.consumer-count`               | `0`      | `>= 0`。上报发送消费线程数；`0` 自动取 `max(4, availableProcessors / 2)`。                                                                                               |

---

## 7. gRPC 流传输与服务发现

每个 App 实例与每台 Worker 间维护一条**持久化 gRPC 连接**，承载上下行两条单向 HTTP/2 流：**上行流**（App → Worker，承载上报与缓存同步帧）和**下行流**（Worker → App，承载热点决策、心跳、中转同步帧与建连 `HOT` 快照）。帧标签定义：`report=1`、`sync=2`、`decision=3`、`heartbeat=4`、`hot_snapshot=5`。

- **服务发现模式**：默认 `discovery: dns`，定时解析 Kubernetes Headless Service 的 SRV 记录（目标主机名首段即 `node-id`），Worker 扩缩容无需改 App；非 K8s 环境切换为 `discovery: static` 并显式列出 `workers[]`。两种模式下均保持**每台 Worker 一条直连通道**（保障 Key 路由确定性），不经由负载均衡池转发。
- **双出队优先级与背压隔离**：Worker 为每个会话隔离维护**控制队列**（决策、心跳、`HOT` 快照，受 `outbound-queue` 帧数约束）和**同步队列**（同时受 `outbound-queue` 帧数与 `outbound-queue-bytes` 字节数约束），且始终优先排空控制队列。单会话超限直接丢弃并计数，慢客户端不会拖垮 Worker 或波及其他健康实例。入方向关闭自动流控，先预取 4 帧、每消费 2 帧补 2 帧，防止突发洪峰压垮执行器。

```yaml
zeta:
  transport:
    port: 9090
    max-inbound-message-bytes: 8388608
    outbound-queue: 256
    outbound-queue-bytes: 1048576
    sync-targets: 1
    flow-control-window: 262144
    keep-alive-time: 30s
    keep-alive-timeout: 10s
    keep-alive-without-calls: true
    discovery: static # 默认 dns；使用 workers[] 时需设为 static
    workers: # 仅 App 侧 static 模式使用
      - node-id: zeta-worker-0
        address: zeta-worker-0.zeta-worker:9090
    # 默认 discovery: dns 模式下使用以下配置（替代 static + workers[]）：
    # dns:
    #   service: zeta-worker.demo.svc.cluster.local
    #   port-name: stream
    #   refresh-interval: 30s
```

| 配置项                                     | 默认值    | 校验与说明                                                                                                                                                                                                                     |
| ------------------------------------------ | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.transport.port`                      | `9090`    | `0..65535`。Worker 流端口；`0` 表示由系统分配临时端口。                                                                                                                                                                        |
| `zeta.transport.max-inbound-message-bytes` | `8388608` | `1024..67108864`。两端允许的最大单帧字节数（默认 8 MiB），需覆盖单批上报或同步帧。超出时 App 侧主动拒发，避免 Worker 重置整条共享流；64 MiB 为编解码器硬上限。                                                                 |
| `zeta.transport.outbound-queue`            | `256`     | `>= 1`。Worker 单会话控制队列与同步队列各自的最大排队帧数，满即丢弃。                                                                                                                                                          |
| `zeta.transport.outbound-queue-bytes`      | `1048576` | `>= 1024`。Worker 单会话同步队列最大载荷字节数（默认 1 MiB），防止同步大帧随实例数放大。                                                                                                                                       |
| `zeta.transport.sync-targets`              | `1`       | `>= 1`。单条同步帧目标**成功接收**的 Worker 连接数（`Math.min(targets, size)`）。`GrpcSyncSink` 最多扫描全部连接并自动绕过拒收连接，仅当 `0` 台 Worker 接收时才判发送失败。全连通拓扑下 `1` 即可，仅在部分连通拓扑下按需调高。 |
| `zeta.transport.flow-control-window`       | `262144`  | `>= 65535`。单流 HTTP/2 流控窗口（默认 256 KiB）；下限即 HTTP/2 默认连接窗口，无法调得更小。                                                                                                                                   |
| `zeta.transport.keep-alive-time`           | `30s`     | `>= 10s`。空闲连接 ping 周期。**两端必须配成相同值**：Worker 会拒绝快于自身周期 3/4 的客户端 ping，否则触发 `GOAWAY too_many_pings`。                                                                                          |
| `zeta.transport.keep-alive-timeout`        | `10s`     | `>= 10ms`。ping 超时后断连重建的阈值；低于 10 ms 会被 grpc-netty 静默抬高，因此启动期直接拒绝。                                                                                                                                |
| `zeta.transport.keep-alive-without-calls`  | `true`    | 无活跃调用时是否继续发送 ping，用于及时发现网络分区后的半开连接。                                                                                                                                                              |
| `zeta.transport.discovery`                 | `dns`     | App 端点发现方式：`dns`（Headless Service SRV 记录）或 `static`（读取 `workers[]`）。                                                                                                                                          |
| `zeta.transport.workers[]`                 | `[]`      | 仅 App 侧 `static` 模式生效。每项包含 `node-id`（须与 Worker `zeta.worker.node-id` 一致）与 `address`（`host:port`，IPv6 加方括号如 `[::1]:9090`）。`static` 模式下拓扑完全由此列表声明，留空将阻断启动。                      |
| `zeta.transport.dns.service`               | `""`      | `discovery: dns` 下必填的 Headless Service 全限定名（如 `zeta-worker.<ns>.svc.cluster.local`），缺失则阻断启动。                                                                                                               |
| `zeta.transport.dns.port-name`             | `stream`  | SRV 记录对应的 Service 端口名称，须与 K8s Service 定义一致。                                                                                                                                                                   |
| `zeta.transport.dns.refresh-interval`      | `30s`     | `>= 1ms`。SRV 记录轮询周期。解析失败或返回空列表时保留现有活跃连接；冷启动尚未发现任何 Worker 时，重试间隔从 1s 指数退避至该值，确保秒级建连。                                                                                 |

---

## 8. Worker 监听、心跳与哈希环

App 通过下行流接收 Worker 广播的 `HOT`/`COOL` 决策、心跳、中转同步帧与 `HOT` 快照，并将心跳汇总到 `HealthView` 中，用于维护上报路由表和判断集群热度租约是否可信。Worker 在握手阶段统一校验租户，App 也会逐帧校验入站 `appName`，因此其他 `app-name` 的 Worker 不会混入本实例哈希环。

```yaml
zeta:
  local:
    consistent-hashing:
      enabled: true
      virtual-nodes: 500
    heartbeat:
      timeout-ms: 10000
      adaptive-timeout: true
      adaptive-floor-ms: 3000
      min-alive-workers: 0
  worker-listener:
    enabled: true
    jitter-ms: 50
    scheduler-pool-size: 4
    max-pending-units: 200000
```

### 决策监听

| 配置项                                     | 默认值   | 校验与说明                                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------ | -------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker-listener.enabled`             | `false`  | 开启 `HOT`/`COOL` 决策与 `HOT` 快照消费。心跳与 `HealthView` 独立装配，该开关只控制决策驱动的预热与主动刷新。                                                                                                                                                                                                                          |
| `zeta.worker-listener.jitter-ms`           | `50`     | `>= 0`。消费 HOT 广播前的最大随机延迟，用于打散集群并发冷预热；`0` 表示立即执行。COOL 属于控制消息，不参与抖动。                                                                                                                                                                                                                       |
| `zeta.worker-listener.scheduler-pool-size` | `4`      | `>= 1`。执行抖动延迟任务的调度线程池大小。                                                                                                                                                                                                                                                                                             |
| `zeta.worker-listener.max-pending-units`   | `200000` | `>= 1`。有序决策分发器的全局待处理上限。实时 `HOT` 决策固定按权重 `1` 计入（并非约 1 KB 载荷单位）；`COOL` 决策、建连 `HOT` 快照及快照撤销通过 `submitControl` 提交并豁免此全局预算。分发器拒收时，实时 `HOT` 与快照 `HOT` 会直接丢弃，而被拒收的 `COOL` 与快照撤销会在 `HeatDirectory` 内联撤销租约并取消主动刷新（不触发用户回调）。 |

### 心跳与存活判定

| 配置项                                   | 默认值  | 校验与说明                                                                                                                                      |
| ---------------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.heartbeat.timeout-ms`        | `10000` | `>= 1`。心跳超时阈值；开启自适应后作为热身窗口与上限值。                                                                                        |
| `zeta.local.heartbeat.adaptive-timeout`  | `true`  | 按单台 Worker 心跳间隔动态计算 Jacobson/Karels 估计（`SRTT + 4×RTTVAR`），钳制在 `[adaptive-floor-ms, timeout-ms]`；设为 `false` 退回固定超时。 |
| `zeta.local.heartbeat.adaptive-floor-ms` | `3000`  | `>= 1`，开启自适应时须 `<= timeout-ms`。建议设为数个心跳周期以上（Worker 默认 1s 一拍），避免单次丢包或短 GC 误判宕机。                         |
| `zeta.local.heartbeat.min-alive-workers` | `0`     | `>= 0`。判定集群健康的最小存活 Worker 数。`0` 自动按 `max(1, ceil(观测总数 / 3))` 计算（如 3 台→1、5 台→2、9 台→3）；正数则作为绝对阈值。       |

### 一致性哈希环

| 配置项                                        | 默认值 | 校验与说明                                                                                                  |
| --------------------------------------------- | ------ | ----------------------------------------------------------------------------------------------------------- |
| `zeta.local.consistent-hashing.enabled`       | `true` | **仅控制是否注册 `/actuator/hotkeyring` 巡检端点**。上报路由始终使用一致性哈希环，设为 `false` 不影响路由。 |
| `zeta.local.consistent-hashing.virtual-nodes` | `500`  | `>= 1`。每台物理 Worker 在哈希环上的虚拟节点数。                                                            |

---

## 9. 多节点缓存同步

开启 `zeta.sync.enabled` 后，`put(..., PutPolicy.synced())`、`refresh(..., RefreshPolicy.synced())`、`invalidate`、`invalidateAll`、`clearPrefix` 与 `clearAll` 会向同 `app-name` 的其余实例广播 `INVALIDATE` 或 `REFRESH` 帧。

- **无载荷同步，兼容永久 TTL**：同步帧只带版本号、不携带业务值——同步写仅通知对端按版本删除旧副本，因此**永久硬 TTL（`Long.MAX_VALUE`）与同步写完全兼容**；`refresh` 则通知对端用自身 Loader 回源更新。
- **缺值 `REFRESH` 规则**：若对端本地原本没有该条目，仅当全局总开关 `zeta.local.warm.enabled=true` 开启、本对端自身热度满足该 Key 模式的 `prewarm` 触发源且具备可用 Loader 时才会冷加载（按模式解析出的 TTL 契约写入，未显式声明时继承父前缀或全局 `zeta.local.hard-ttl-ms` / `soft-ttl-ms` 默认值）；否则自动降级为带版本的 `INVALIDATE`。已有驻留条目则直接继承原有 TTL 策略完成刷新。
- **默认本地生效**：`refresh(key)` / `refresh(key, loader)` 与 `refreshAll(...)` 默认只更新本节点（`RefreshPolicy.defaults()`），显式传入 `RefreshPolicy.synced()`（或 `syncedImmediate()`）才会广播。

```yaml
zeta:
  sync:
    enabled: true
    flush-delay-ms: 50
    dedup-window-seconds: 10
    dedup-max-size: 10000
    jitter-ms: 50
    scheduler-pool-size: 6
    max-pending-units: 50000
```

| 配置项                           | 默认值  | 校验与说明                                                                                                                                                                                                                                                                                               |
| -------------------------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.sync.enabled`              | `false` | 启用跨实例缓存同步（需引入 `zeta-transport-grpc`）。                                                                                                                                                                                                                                                     |
| `zeta.sync.flush-delay-ms`       | `50`    | `>= 0`。`REFRESH` 提示的攒批等待窗口（从首条记录起算且不滑动），合并同 Key 重复刷新；`INVALIDATE` 家族消去缓冲区内的旧版本 `REFRESH` 后立即直发，不受此窗口阻塞。                                                                                                                                        |
| `zeta.sync.dedup-window-seconds` | `10`    | `>= 1`。发送侧去重窗口：版本号未高于近期已发送记录的同 Key `REFRESH`/`INVALIDATE` 将跳过发送（同版本 `INVALIDATE` 仍可覆盖 `REFRESH`）。                                                                                                                                                                 |
| `zeta.sync.dedup-max-size`       | `10000` | `>= 1`。发送侧去重缓存最大条目数。                                                                                                                                                                                                                                                                       |
| `zeta.sync.jitter-ms`            | `50`    | `>= 0`。对端收到广播后首次派发前的随机延迟上限，用于打散 `REFRESH` 回源惊群（仅作用于 `REFRESH`，实际回源交由专用 `peerRefreshExecutor` 执行；`INVALIDATE` 不等待）。                                                                                                                                    |
| `zeta.sync.scheduler-pool-size`  | `6`     | `>= 1`。有序同步派发线程池大小（负责 O(1) 的 `INVALIDATE`/`CLEAR` 执行及 `REFRESH` 抖动调度）。                                                                                                                                                                                                          |
| `zeta.sync.max-pending-units`    | `50000` | `>= 1`。同步分发器全局待处理上限（约 1 KB 载荷/单位）。被拒收的任务不会静默丢弃，而是内联执行 `fallbackEvict`（按版本本地淘汰或记录清理水位并清扫，不触发 `SyncHook`）；`INVALIDATE`、`INVALIDATE_ALL`、`INVALIDATE_PREFIX` 以及拆分为逐键 `INVALIDATE` 控制事件的 `INVALIDATE_BATCH` 均豁免此预算限制。 |

---

## 10. Worker 基础与广播控制

纯 Worker 进程（`zeta.worker.enabled=true`）接收 App 上报、维护滑动窗口并向同租户实例广播 `HOT`/`COOL` 决策。

**部署形态对比**：

| 部署形态    | `zeta.worker.enabled` | 激活组件                                                     |
| ----------- | --------------------- | ------------------------------------------------------------ |
| App 模式    | `false`（默认）       | L1 缓存、本地 TopK、上报器、同步平面、App Actuator 端点      |
| Worker 模式 | `true`                | 仅 Worker 检测与广播平面；App 侧组件（含 `Zeta` 门面）不注册 |

```yaml
zeta:
  app-name: order-service # 必须与 App 侧 zeta.app-name 一致
  worker:
    enabled: true
    node-id: worker-1
    max-tracked-keys: 1000000
    epoch-file: /data/zeta/epoch
    report-consumer:
      staleness-threshold-ms: 0
    broadcast:
      hot-queue-capacity: 10000
      cool-queue-capacity: 10000
      cool-burst: 32
      hot-burst: 8
      max-decision-age-ms: 30000
    heartbeat:
      ping-interval-ms: 1000
```

| 配置项                                               | 默认值                                    | 校验与说明                                                                                                                                                                                                     |
| ---------------------------------------------------- | ----------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.enabled`                                | `false`                                   | 是否以纯 Worker 模式启动。                                                                                                                                                                                     |
| `zeta.worker.node-id`                                | `""`（自动）                              | 稳定的 Worker 节点 ID：`static` 模式下须等于 App 的 `workers[].node-id`，`dns` 模式下须等于 StatefulSet Pod 的 `metadata.name`。解析顺序：本属性 → `INSTANCE_ID` → 每次启动随机生成（会导致 epoch 无法延续）。 |
| `zeta.worker.epoch-file`                             | `${java.io.tmpdir}/zeta-epoch-<workerId>` | 重启代际（Epoch）持久化路径（8 字节二进制 `long`，配合同目录 `.lock` 原子写入）。每次启动取 `max(上次 + 1, 墙钟 × 1000)`，防止时钟回拨或秒级重启导致代际倒退。**生产环境必须挂载持久卷。**                     |
| `zeta.worker.max-tracked-keys`                       | `1000000`                                 | `>= 0`（`0` 表示不限制）。同时跟踪的 distinct Key 软上限，用于防 OOM 保护，详见下方说明。                                                                                                                      |
| `zeta.worker.report-consumer.staleness-threshold-ms` | `0`（关闭）                               | `>= 0`。消费端陈旧报告过滤阈值（跨主机墙钟比对）。仅丢弃正向延迟超限的报告，负年龄（上报端时钟超前）始终放行。                                                                                                 |
| `zeta.worker.broadcast.hot-queue-capacity`           | `10000`                                   | `>= 1`。待发 HOT 队列容量。队满丢弃时自动撤销对应晋升并归还名额（发送失败、过期或停机丢弃同样归还）。                                                                                                          |
| `zeta.worker.broadcast.cool-queue-capacity`          | `10000`                                   | `>= 1`。待发 COOL 队列容量（突发缓冲，名额在入队前已释放）；丢失的 COOL 由 App 硬 TTL 兜底收敛。                                                                                                               |
| `zeta.worker.broadcast.cool-burst`                   | `32`                                      | `>= 1`。单轮 drain 最多发送的 COOL 条数，随后让位给 HOT。令牌桶上限取 `max(max-cool-broadcasts-per-second, cool-burst)`。                                                                                      |
| `zeta.worker.broadcast.hot-burst`                    | `8`                                       | `>= 1`。单轮 drain 最多发送的 HOT 条数，确保 COOL 洪峰不会饿死 HOT。令牌桶上限取 `max(max-hot-broadcasts-per-second, hot-burst)`。                                                                             |
| `zeta.worker.broadcast.max-decision-age-ms`          | `30000`                                   | `1..3600000`（1 ms–1 h）。决策最大排队驻留时长，超时即丢弃（过期 HOT 同步归还名额）。                                                                                                                          |
| `zeta.worker.heartbeat.ping-interval-ms`             | `1000`                                    | `>= 100`。结构化心跳发送周期。                                                                                                                                                                                 |

> [!TIP]
> **`max-tracked-keys` 内存估算与超限保护**：
>
> - **内存估算**：启动期按最坏情况（每个 Key 分配完整环形窗口）估算，公式为 `2 × alignedSlices × 8 B + 96 B`（96 B 计入窗口对象、Map 节点与 Key 字符串）。默认 16 分片下约 **352 B/Key**，`1,000,000` 上限仅窗口表就需约 **336 MiB**；估算值超过最大堆一半时会打印 WARN。实际只命中单个分片的冷 Key 仅占单计数槽，真实内存通常更低。
> - **软上限与采样回收**：窗口表达到上限时，会触发一次小批量采样（最多 32 条）回收超过整窗未访问的空闲窗口。若本次采样回收出空间，当前新 Key 正常准入；若未回收到任何空闲窗口，则进入 **50 ms 饱和窗口**——期间新 Key 不再重复采样、直接拒绝（触发采样的本次请求及未抢到采样锁的并发请求同样拒收，防止高并发洪峰下窗口表失控膨胀）。拒绝仅针对当次上报，后续上报到达时会自动重试。

---

## 11. Worker 热点检测规则与冷却

Worker 检测规则在启动期一次性校验并固化。所有阈值均以 **QPS** 声明，启动时按**实际生效窗口**（`alignedSlices × sliceMs`）换算为窗口计数阈值。例如 `1s / 16` 实际为 `16 × 62 ms = 992 ms`，`hot-qps: 100` 换算为 `ceil(100 × 992 / 1000) = 100`。

- **晋升与冷却策略**：窗口累计访问数达到 `hotCount` 即刻晋升。冷却提供两种模式：
  - `COOL_FOR_LOW_QPS`：窗口和持续严格低于 `cool-qps` 达 `low-qps-for` 后冷却；落在滞回区间（`[coolCount, hotCount)`）内的 Key 保持 HOT，避免阈值边界反复抖动。
  - `COOL_FOR_EXPIRE`：晋升后固定存活 `cool-after` 即冷却，不依赖流量；若依然高热，会在下一批上报中重新晋升（即使个别实例曾漏收 HOT 广播，也能借下轮晋升自愈）。
- **规则匹配优先级**：`priority` 降序 → 匹配类型特异性（`exact` > `prefix` > `regex`）→ 模式长度降序 → 配置声明顺序。Key 晋升时锁定命中的规则；未命中任何规则的 Key 统一落入 `defaults`。

```yaml
zeta:
  worker:
    detection:
      enabled: true
      window:
        duration: 1s
        slices: 16
        retention: 15s
      defaults:
        hot-qps: 1000
        cool:
          strategy: COOL_FOR_LOW_QPS
          cool-qps: 100
          low-qps-for: 30s
      rules:
        - id: user-prefix
          match:
            type: prefix
            key: "user:"
          hot-qps: 200
          cool:
            strategy: COOL_FOR_EXPIRE
            cool-after: 10m
      cooling:
        low-qps-check-interval: 1s
        sweep-interval: 15s
        threads: 2
      limits:
        max-active-hot-keys: 10000
        max-hot-broadcasts-per-second: 500
        max-cool-broadcasts-per-second: 500
```

> [!NOTE]
> **兜底规则采用“全有或全无”机制**：内置默认规则不写死在 `application.yml` 中——否则运维通过外部配置或环境变量切到 `COOL_FOR_EXPIRE` 时，Spring 按叶子键合并会残留内置的 `cool-qps` / `low-qps-for` 导致启动报错。只有当部署侧**完全未配置** `zeta.worker.detection.defaults.*` 时，启动监听器 `WorkerDetectionDefaults` 才会注入内置兜底（`hot-qps: 1000`，低于 `100 QPS` 持续 `30s` 冷却）；一旦设置了该块下的任意键，内置兜底即整块停用，须按所选冷却策略写全对应字段。

| 配置项                                                        | 默认值                                        | 校验与说明                                                                                                                                                                           |
| ------------------------------------------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.worker.detection.enabled`                               | `true`                                        | `false` 时保留上报监听但跳过所有评估并计入 `zeta.worker.detection.disabled.dropped`；关闭时不强制要求配置 `defaults`。                                                               |
| `zeta.worker.detection.window.duration`                       | `1s`                                          | 滑动窗口目标时长；无法被对齐后的分片数整除时启动打印 WARN。                                                                                                                          |
| `zeta.worker.detection.window.slices`                         | `16`                                          | `1..65536`。窗口分片数，启动时向上对齐至 2 的幂。                                                                                                                                    |
| `zeta.worker.detection.window.retention`                      | `15s`                                         | 空闲窗口回收阈值（内存边界），必须 `>=` 实际生效窗口（`alignedSlices × sliceMs`）。                                                                                                  |
| `zeta.worker.detection.defaults.hot-qps`                      | 内置 `1000`（覆写块时必填）                   | 兜底规则的 HOT 阈值。整块省略 `defaults.*` 时走内置兜底；覆写任意子键后整块必填，缺失直接阻断启动。                                                                                  |
| `zeta.worker.detection.defaults.cool.strategy`                | 内置 `COOL_FOR_LOW_QPS`（覆写块时必填）       | `COOL_FOR_LOW_QPS` 或 `COOL_FOR_EXPIRE`；整块省略时走内置兜底，覆写 `defaults` 块时必填。                                                                                            |
| `zeta.worker.detection.defaults.cool.cool-qps`                | 内置 `100`（`LOW_QPS` 覆写必填）              | 冷却阈值上限；换算后的 `coolCount` 必须严格小于 `hotCount`。`EXPIRE` 策略下配置此项会阻断启动。                                                                                      |
| `zeta.worker.detection.defaults.cool.low-qps-for`             | 内置 `30s`（`LOW_QPS` 覆写必填）              | 持续低于冷却阈值的时长，必须 `>=` 实际生效窗口（默认 1s/16 片为 992 ms）。`EXPIRE` 策略下配置此项会阻断启动。                                                                        |
| `zeta.worker.detection.defaults.cool.cool-after`              | `EXPIRE` 必填                                 | 固定热点存续时长，至少 `1s`。`LOW_QPS` 策略下配置此项会阻断启动。                                                                                                                    |
| `zeta.worker.detection.rules[].id`                            | `rule-<1-based-index>`（`rule-1`、`rule-2`…） | 规则稳定标识（用于指标 tag）；须全局唯一，且不可占用保留名 `defaults`。                                                                                                              |
| `zeta.worker.detection.rules[].match.type`                    | 必填                                          | `exact`（`key.equals(pattern)`）、`prefix`（业务 Key 前缀，尾部 `*` 会被剥离，如 `users:*` 解析为 `PREFIX("users:")`）或 `regex`（全串匹配）。`exact` 规则走直查索引，不占匹配缓存。 |
| `zeta.worker.detection.rules[].match.key`                     | 必填                                          | 匹配模式；空串或非法正则直接阻断启动。                                                                                                                                               |
| `zeta.worker.detection.rules[].priority`                      | `0`                                           | 规则优先级，数值越大越优先。                                                                                                                                                         |
| `zeta.worker.detection.rules[].hot-qps` / `.cool.*`           | 必填                                          | 每条规则必须独立写全，**不从 `defaults` 继承**。                                                                                                                                     |
| `zeta.worker.detection.cooling.low-qps-check-interval`        | `1s`                                          | `LOW_QPS` 复核周期，需介于单片时长与配置窗口时长之间；纯 `EXPIRE` 配置忽略此项。                                                                                                     |
| `zeta.worker.detection.cooling.sweep-interval`                | `15s`                                         | `>= 1s`。空闲窗口清理与逾期冷却计时器修复扫描周期。                                                                                                                                  |
| `zeta.worker.detection.cooling.threads`                       | `2`                                           | `1..128`。分片冷却时间轮数量（每轮单线程推进）；非 2 的幂启动时向上对齐并打印 WARN（如 `3 → 4`）。                                                                                   |
| `zeta.worker.detection.limits.max-active-hot-keys`            | `10000`                                       | `>= 1`。HOT 名额上限；满员时拒绝新晋升（`zeta.worker.hot.rejected`），绝不淘汰已有热 Key。                                                                                           |
| `zeta.worker.detection.limits.max-hot-broadcasts-per-second`  | `500`                                         | `>= 1`。HOT 每秒广播令牌桶速率上限。                                                                                                                                                 |
| `zeta.worker.detection.limits.max-cool-broadcasts-per-second` | `500`                                         | `>= 1`。COOL 每秒广播令牌桶速率上限。                                                                                                                                                |

> [!WARNING]
> **启动校验规则汇总**：
>
> - **阻断启动（Error）**：窗口几何非法（`duration < 对齐分片数`、`retention < 生效窗口` 或 `slices` 超出 `1..65536`）、`hot-qps < 1` 或换算后 `hotCount < 1`、`coolCount >= hotCount`、`low-qps-for < 生效窗口`、`low-qps-check-interval` 超出 `[单片时长, 配置窗口]`、策略与冷却字段错配（`EXPIRE` 配 `cool-qps`/`low-qps-for`，或 `LOW_QPS` 配 `cool-after`）、`cool-after < 1s`、`detection.enabled=true` 时 `defaults` 不完整（`detection.enabled=false` 时豁免 `defaults`）、`detection.rules[]` 配置项不完整或非法（即使 `detection.enabled=false` 启动期仍**始终**严格校验）、规则 ID 重复或占用 `defaults`、`match.key` 为空或正则非法、模式为空白、`*` 为裸写或出现在非末尾位置、`sweep-interval < 1s`。
> - **风险告警（Warn）**：`max-active-hot-keys > max-tracked-keys`、窗口表内存估算超最大堆一半、`slices` 对齐后少于 4、`LOW_QPS` 复核速率超 `200,000 × threads`/s、规则有效晋升阈值低于 10 QPS（易受泊松噪声干扰）、冷却阈值与 `hot-qps` 间距不足 10%、`EXPIRE` 刷新速率超 `min(max-hot-broadcasts-per-second, max-cool-broadcasts-per-second)`、`duration` 无法被对齐分片数整除、`threads` 非 2 的幂。

---

## 12. 共享调度线程池

App 侧通过单一共享调度线程池执行周期维护任务（Sketch 衰减、挤出队列清理以及每 5 s 一次的 `cleanUpMaintenance` 维护任务，依次执行 `l1Cache.cleanUp()`、`heatDirectory.cleanUp()` 与 `keepWarm.cleanUp()`）。同类任务不重叠执行，单次异常交由 `ZetaExceptionHandler` 处理，不中断后续调度；未启用后台主动刷新时不占用调度槽位。

```yaml
zeta:
  scheduling:
    enabled: true
  local:
    scheduler-pool-size: 8
```

| 配置项                           | 默认值 | 校验与说明                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| -------------------------------- | ------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.scheduling.enabled`        | `true` | 是否开启 `ZetaSchedulingConfiguration`（同时要求 `@ConditionalOnBean(TopK.class)`）注册的三项周期维护任务：Sketch 衰减（`cleanHotKeys`，20 s）、挤出队列清理（`drainExpelled`，10 s）以及每 5 s 一次的 `cleanUpMaintenance`（执行 `l1Cache.cleanUp()`、`heatDirectory.cleanUp()` 与 `keepWarm.cleanUp()`）。设为 `false` 仅停用这三项维护任务，共享调度池 `hotKeyScheduler`（供 `AccessCounter` / `KeepWarm` 使用）仍会创建，除非业务自行覆盖该 Bean。 |
| `zeta.local.scheduler-pool-size` | `8`    | `>= 1`。App 侧共享调度线程池大小。Worker 使用两个独立的单线程调度器（`workerControlScheduler` 负责心跳、`workerSweepScheduler` 负责修复清扫），不受此配置影响。                                                                                                                                                                                                                                                                                        |
