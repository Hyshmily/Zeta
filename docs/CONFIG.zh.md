[← 返回首页](../README.zh.md) · [监控指南 →](MONITOR.zh.md)

# Zeta 配置参考

Zeta 的全部配置均挂载在 `zeta.*` 前缀下，按部署角色划分如下：

- **两端共享**：`zeta.app-name`（租户隔离标识）、`zeta.transport.*`（gRPC 流传输参数）
- **App 侧常用**：`zeta.local.*`、`zeta.report.*`、`zeta.worker-listener.*`、`zeta.sync.*`
- **Worker 侧常用**：`zeta.worker.*`

> [!NOTE]
> 配置生效时机说明：TTL、刷新与熔断相关配置支持运行时动态读取；构造期参数（Sketch 几何尺寸、线程池大小、队列容量、Worker 检测规则与窗口几何）仅在 Bean 初始化时生效，启动后会做完整性校验。

---

## 1. 部署与租户身份

`zeta.app-name` 是全链路唯一的租户隔离键。Worker 对每次调用握手元数据执行的租户校验、决策与同步帧内的 `appName` 字段、App 对每个入站帧的校验、以及 Worker 侧的上报归属检查均依赖它，因此 **App 与 Worker 必须配置完全一致的值**。

`zeta.worker.enabled` 决定当前进程以 App 模式还是纯 Worker 模式运行；`zeta.worker-listener.enabled` 决定 App 是否消费 Worker 下发的 `HOT`/`COOL` 决策与 `HOT` 快照。心跳由下行分发器直接写入 `HealthView`，与该开关无关；上报链路也不受影响。

**App 侧基础配置**：

```yaml
zeta:
  app-name: order
  local:
    instance-id: ${HOSTNAME} # 每副本唯一；节点 ID 由它派生
  report:
    enabled: true
  worker-listener:
    enabled: true # 部署了 Worker 集群时必须开启
```

**Worker 侧基础配置**：

```yaml
zeta:
  app-name: order
  worker:
    enabled: true
    node-id: worker-1
    epoch-file: /data/zeta/epoch # 必须位于跨重启持久存储上
```

| 配置项                                  | 默认值    | 校验与说明                                                                                                                                                                                    |
| --------------------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.app-name`                         | `default` | 非空，需匹配 `^[A-Za-z0-9_-]+$`。共享同一 Worker 集群的不同应用必须各自设置唯一值；沿用默认值 `default` 会关闭跨应用隔离并在启动时输出 WARN。                                                 |
| `zeta.local.instance-id`                | `""`      | 实例标识，用于会话命名与默认 `node-id` 派生。留空时按应用上下文自动生成 `<server.port / SERVER_PORT / instance>-<HOSTNAME / local>-<8 位随机十六进制>`，避免同机多实例或同 JVM 多上下文冲突。 |
| `zeta.local.node-id`                    | 未设置    | 10 位版本戳节点 ID（`0..1023`）。未设置时取 `instance-id` 的稳定 CRC32。多实例集群建议显式分配唯一值，避免同毫秒版本戳碰撞。                                                                  |
| `zeta.local.clock-max-forward-drift-ms` | `60000`   | `>= 0`。对端版本戳允许领先本地物理时间的最大毫秒数。超限版本戳不会抬高本地逻辑时钟（防止坏时钟污染全集群），但对应消息仍会正常应用；`0` 表示仅接受不晚于本地当前时间的戳。                    |
| `zeta.worker.enabled`                   | `false`   | `true` 启用纯 Worker 模式：App 侧组件（`Zeta` 门面、L1 缓存、上报与同步平面）根本不会被注册，因此 Worker 应用中没有可注入的 `Zeta` Bean。                                                     |
| `zeta.worker-listener.enabled`          | `false`   | `true` 使 App 消费 `HOT`/`COOL` 决策与建连时的 `HOT` 快照。心跳、Worker 存活感知与上报路由均独立装配，关闭它只停用决策驱动的预热/续鲜。                                                        |
| `zeta.monitor.redact-keys`              | `false`   | `true` 时 Actuator 诊断端点将业务 Key 渲染为进程内 HMAC 令牌（`k#…(len=N)`），而非明文。令牌在单进程内稳定、无法离线反推；端点本身仍需独立的访问控制。                                        |

---

## 2. 本地热点检测（HeavyKeeper TopK）

App 侧使用 HeavyKeeper（Count-Min Sketch 变体）维护本地 Top-K 排行。进入 Top-K 的 Key 即成为**本地热（Local-Hot）**，用于驱动本地预热/续鲜（当触发器包含 `LOCAL` 或 `ANY` 时）以及可观测指标。

> [!TIP]
> 本地 Top-K **从不改写业务声明的 TTL**，仅作为轻量级本地热度信号；集群级权威 `HOT`/`COOL` 租约由 Worker 负责判定。

```yaml
zeta:
  local:
    top-k: 100
    width: 50000 # 初始化时向上对齐到 2 的幂（实际为 65,536）
    depth: 5
    decay: 0.92
    min-count: 10
    sketch-window-count: 4
    expelled-queue-capacity: 10000
```

| 配置项                               | 默认值  | 校验与说明                                                                                                              |
| ------------------------------------ | ------- | ----------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.top-k`                   | `100`   | `>= 1`。本地 Top-K 集合容量。                                                                                           |
| `zeta.local.width`                   | `50000` | `1..200000`。Sketch 宽度；Bean 创建时向上对齐至最近的 2 的幂（默认实际为 65,536），以便使用位掩码寻址。                 |
| `zeta.local.depth`                   | `5`     | `1..10`。Sketch 深度（哈希函数个数）。本地只需快速启发式估算，默认 5 层即可。                                           |
| `zeta.local.decay`                   | `0.92`  | `(0.0, 1.0]`。碰撞衰减概率底数：冲突时以 `decay^count` 的概率将占用计数减 1。值越大衰减越快，值越小越保护已有高热计数。 |
| `zeta.local.min-count`               | `10`    | `>= 1`。Key 进入本地 Top-K 所需的最低访问计数。                                                                         |
| `zeta.local.sketch-window-count`     | `4`     | `2..10`。每个桶的环形滑动窗口数（初始化时向上对齐至 2 的幂），用于平滑热点漂移。                                        |
| `zeta.local.expelled-queue-capacity` | `10000` | `>= 1`。被挤出 Top-K 的 Key 暂存队列容量，防止扩容或剧烈波动时内存无界增长。                                            |

---

## 3. L1 缓存、TTL 与后台预热

所有缓存命名空间共享同一张 Caffeine 表，`cache.max-size` 是整张表的进程级容量上限。每个条目仅遵循一套 TTL 声明：

- **硬 TTL（Hard TTL）**：Caffeine 的真实淘汰边界，到期后条目不可再服务。
- **软 TTL（Soft TTL）**：Stale-While-Revalidate 窗口，到期后先返回陈旧值并在后台异步刷新。
- **单向随机抖动**：`ttl-jitter-ratio` 采用**严格单向提前（Subtractive）**偏移，默认最多提前 5% 过期、绝不延后，用于打散集中失效风暴。

```yaml
zeta:
  local:
    cache:
      max-size: 100000
      tombstone-maximum-size: 10000
      tombstone-ttl-seconds: 600
    hard-ttl-ms: 300000 # 默认 5 分钟
    soft-ttl-ms: 0 # 默认关闭后台软刷新
    ttl-jitter-ratio: 0.05 # 单向提前抖动，最多提前 5%
    key-format: TYPED
    key-formats: {} # 按命名空间覆盖，例如 {products: PLAIN}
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
```

### L1 与 TTL 配置

| 配置项                                    | 默认值             | 校验与说明                                                                                                                                                                   |
| ----------------------------------------- | ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.cache.max-size`               | `100000`           | `>= 1`。全局 L1 缓存最大条目数，所有命名空间共享。                                                                                                                           |
| `zeta.local.cache.tombstone-maximum-size` | `10000`            | `>= 1`。按 Key 失效墓碑的最大容量，用于防旧回源覆盖（反复活）并限制大规模失效时的内存占用。                                                                                  |
| `zeta.local.cache.tombstone-ttl-seconds`  | `600`              | `>= 1`。失效墓碑保留时长（秒），只需覆盖单次在途回源耗时即可。                                                                                                               |
| `zeta.local.hard-ttl-ms`                  | `300000`（5 分钟） | `0` 与 `-1` 均回退至内置默认值 `300000`；有限正值上限为 `2147483647000` ms；永不过期请显式配置 `Long.MAX_VALUE`（`9223372036854775807`）。                                   |
| `zeta.local.soft-ttl-ms`                  | `0`（关闭）        | `0` 与 `-1` 表示关闭后台软刷新；有限正值上限为 `2147483647000` ms；`Long.MAX_VALUE` 表示永不变旧。默认关闭，因为后台刷新脱离原调用方事务/安全上下文。                        |
| `zeta.local.ttl-jitter-ratio`             | `0.05`             | `[0.0, 1.0]`。单向提前抖动比例，随机偏移落在 `[-(ttl * ratio), 0]` 区间内，绝不延长过期时间；`0` 表示关闭。                                                                  |
| `zeta.local.key-format`                   | `TYPED`            | `TYPED`（带类型标签与长度前缀，以 `U+0000` 分隔，防碰撞）或 `PLAIN`（`cache:value`，禁止使用默认多参 Key）。                                                                 |
| `zeta.local.key-formats.<namespace>`      | 空                 | 按命名空间覆盖 Key 格式。命名空间格式只在此声明；注解与 `ZetaWarmConfigurer` 注册只读取它。`PLAIN` 命名空间声明 `selfWarmLoader` 且存在另一个 `@ZetaCached` 方法时启动失败。 |

### 预热（Prewarm）与续鲜（Keep-Warm）配置

| 配置项                                    | 默认值   | 校验与说明                                                                                                                                                             |
| ----------------------------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.warm.enabled`                 | `true`   | 后台预热与续鲜总开关。                                                                                                                                                 |
| `zeta.local.warm.max-cluster-leases`      | `50000`  | `>= 1`。`HeatDirectory` 维护的集群租约与 COOL 墓碑记录上限。                                                                                                           |
| `zeta.local.warm.cool-tombstone-ms`       | `60000`  | `>= 1000`。COOL 墓碑保留时长，用于拒绝网络迟到的低版本 HOT 决策。                                                                                                      |
| `zeta.local.warm.prewarm.trigger`         | `OFF`    | 缺值冷预热触发源：`OFF` / `LOCAL` / `CLUSTER` / `ANY`。注册 Loader 不会自动开启预热，需在命名空间或全局显式指定。                                                      |
| `zeta.local.warm.keep-warm.trigger`       | `OFF`    | 驻留条目续鲜触发源：`OFF` / `LOCAL` / `CLUSTER` / `ANY`。与 `soft-ttl-ms` 完全正交，仅配置硬 TTL 的命名空间同样可启用续鲜。                                            |
| `zeta.local.warm.keep-warm.max-tasks`     | `100000` | `>= 1`。最多排期的续鲜任务数，超出部分直接丢弃。                                                                                                                       |
| `zeta.local.warm.keep-warm.min-window-ms` | `2000`   | `>= 1`。TTL 窗口短于此值时不触发后台续鲜。                                                                                                                             |
| `zeta.local.warm.keep-warm.lead-max-ms`   | `30000`  | `>= 1`。到期前最大提前续鲜时间；实际提前量同时受“剩余窗口 1/4”的上限约束。                                                                                             |
| `zeta.local.warm.overrides`               | `{}`     | 按裸命名空间（注解 `cache` 名或编程式 Key 前缀）覆盖 `prewarm` / `keepWarm` 的运维开关。仅可覆盖触发源，不可覆盖 TTL 与 Loader。配置了未注册的命名空间会导致启动失败。 |

---

## 4. 回源加载、线程池与刷新

读未命中时，`SingleFlight` 将同一 Key 的并发回源合并为单次执行，`in-flight-timeout-seconds` 限制单次加载耗时（不含队列等待）。Zeta 内部维护刷新扇出池、可中断加载池（`load-executor`）与广播发送池（`send-executor`），其中后两者默认继承共享线程池参数，可按需独立扩缩容。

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

| 配置项                                 | 默认值      | 校验与说明                                                                                                                                                                                   |
| -------------------------------------- | ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.in-flight-max-size`        | `50000`     | `>= 1`。SingleFlight 并发去重表最大条目数。                                                                                                                                                  |
| `zeta.local.in-flight-ttl-seconds`     | `5`         | `>= 1`。去重条目保留时长，建议大于下游最慢数据源的响应时间。实际保留期取 `max(in-flight-ttl-seconds, timeout + 1)`。                                                                         |
| `zeta.local.in-flight-timeout-seconds` | `3`         | `>= 1`。单次加载执行超时（秒）。超时后标记为 `SUPPRESSED_TIMEOUT`：若存在硬未过期的陈旧值则降级返回，否则抛出 `ZetaSuppressedException`。                                                    |
| `zeta.local.executor-core-pool-size`   | `8`         | `>= 1`。刷新扇出池及两个专用池的默认核心线程数。                                                                                                                                             |
| `zeta.local.executor-max-pool-size`    | `32`        | 必须 `>= executor-core-pool-size`。默认最大线程数。                                                                                                                                          |
| `zeta.local.executor-queue-capacity`   | `2000`      | `>= 1`。默认队列容量。                                                                                                                                                                       |
| `zeta.local.executor-rejection`        | `abort`     | `abort`（抛拒绝异常）或 `caller-runs`（提交线程执行）。**仅对刷新扇出池生效**；加载池与发送池始终为 `abort`。加载池拒绝时按 `SUPPRESSED_EXECUTOR` 走陈旧兜底或抛 `ZetaSuppressedException`。 |
| `zeta.local.load-executor-*`           | `0`（继承） | `core-pool-size` / `max-pool-size` / `queue-capacity`。调大慢数据源的加载池时不影响广播发送池；有效 `max` 必须 `>=` 有效 `core`。                                                            |
| `zeta.local.send-executor-*`           | `0`（继承） | `core-pool-size` / `max-pool-size` / `queue-capacity`。广播发送专用池覆盖参数；有效 `max` 必须 `>=` 有效 `core`。                                                                            |
| `zeta.local.refresh-max-pools`         | `0`（自动） | `>= 0`。后台软刷新最大并发信号量。`0` 取有效加载池最大线程数的一半（至少为 1）；大于加载池上限时自动收敛至加载池上限，避免后台刷新饿死前台读未命中。                                         |
| `zeta.local.refresh-timeout-ms`        | `30000`     | `>= 1`。单次后台重载的执行预算，覆盖软刷新、硬续期与 peer `REFRESH`。超出预算即中断该次回源并降级为本地失效；期间持续占用刷新许可与该 Key 的去重位，建议设为小于业务最短硬 TTL。             |

---

## 5. 熔断保护（Circuit Breaker）

熔断器在 `SingleFlight` 的回源执行上按命名空间/前缀分片生效（`SingleFlight` 通过 `CircuitBreakerRegistry` 取得分片裁决）。当某个分片熔断打开时，新的回源请求会立即被抑制并记为 `SUPPRESSED_BREAKER`，读路径优先返回仍处于硬有效期的陈旧条目；若无可用陈旧值，则抛出 `ZetaSuppressedException`（不伪装为缓存未命中）。

由于开启熔断会改变读路径失败行为，**默认处于关闭状态**，建议在下游数据源易发生超时雪崩时按需开启。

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

| 配置项                                                     | 默认值  | 校验与说明                                                                                                                                          |
| ---------------------------------------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.circuit-breaker.enabled`                       | `false` | 是否启用滑动窗口熔断器。                                                                                                                            |
| `zeta.local.circuit-breaker.window-time-ms`                | `10000` | `>= 1`，且必须 `>= window-buckets`。滑动统计窗口总时长（由请求流量驱动推进，无后台轮转线程）。                                                      |
| `zeta.local.circuit-breaker.window-buckets`                | `10`    | `>= 1`。窗口分桶数（每桶至少 1ms）。                                                                                                                |
| `zeta.local.circuit-breaker.fail-threshold`                | `0.5`   | `[0.0, 1.0]`。失败率阈值，超过此比例触发熔断打开。                                                                                                  |
| `zeta.local.circuit-breaker.request-volume-threshold`      | `20`    | `>= 0`。窗口内触发失败率评估所需的最小请求量。                                                                                                      |
| `zeta.local.circuit-breaker.single-test-interval-ms`       | `5000`  | `>= 1`。半开探针间隔，同时作为 `HALF_OPEN` 阶段的无进展兜底超时（防止挂死的探针永久卡住半开状态）。                                                 |
| `zeta.local.circuit-breaker.half-open-max-probes`          | `3`     | `>= 1`。半开状态下允许的最大并发探针数，超出直接拒绝。                                                                                              |
| `zeta.local.circuit-breaker.consecutive-success-threshold` | `3`     | `>= 1`。半开状态下连续成功多少次才关闭熔断器，避免偶发成功引起抖动。                                                                                |
| `zeta.local.circuit-breaker.log-enabled`                   | `true`  | 是否打印 `OPEN` / `HALF_OPEN` / `CLOSED` 状态切换日志。                                                                                             |
| `zeta.local.circuit-breaker.exclude-exceptions`            | `[]`    | 不计入失败的异常全类名列表（匹配异常本身或其 `cause` 时按成功计数，优先级高于 `include-exceptions`）。                                              |
| `zeta.local.circuit-breaker.include-exceptions`            | `[]`    | 仅列表中的异常计入失败；留空表示所有异常均计入。无法加载的类名不匹配任何异常。                                                                      |
| `zeta.local.circuit-breaker.max-prefixes`                  | `64`    | `>= 1`。最大活跃熔断分片数（注解 Key 取 `U+0000` 前的命名空间，编程式 Key 取首个 `:` 前的前缀，无前缀共享兜底桶），确保单数据源故障不波及其他业务。 |

---

## 6. 上报节拍与队列

App 读路径将访问计数汇聚在共享计数器中，按“潮汐（Tide）”周期批量上报给 Worker。

### 自适应上报节拍（Feed Loop）

`zeta.local.report-interval-tuning` 控制上报周期是固定值还是根据流量密度动态调谐：

| 模式             | 行为说明                                                                                     |
| ---------------- | -------------------------------------------------------------------------------------------- |
| `off`            | 关闭调谐，固定采用 `report-interval-ms`；`min-ms` / `max-ms` / `target-batch` 不生效。       |
| `shadow`（默认） | 后台正常计算目标间隔并通过 `zeta.reporter.feedloop.*` 指标暴露建议值，但不实际改写上报周期。 |
| `on`             | 每次冲刷（含空窗口）均应用计算出的间隔，并限制在 `[min-ms, max-ms]` 区间内。                 |

**动态调谐示例**（100–800ms 自适应，适配 Worker 1s 窗口）：

```yaml
zeta:
  report:
    enabled: true
  local:
    report-interval-ms: 200 # 初始种子值（超出 [min, max] 会自动钳制）
    report-interval-min-ms: 100
    report-interval-max-ms: 800 # 空闲最坏首报延迟 2 × 800 = 1600ms，仍小于 2 个 Worker 窗口
    report-interval-target-batch: 512
    report-interval-tuning: on
    queue-capacity: 1024
    queue-offer-timeout-ms: 100
    consumer-count: 0 # 0 = max(4, CPU 核心数 / 2)
```

> [!NOTE]
> 当未启用上报器（`zeta.report.enabled=false`、缺少传输依赖或纯 Worker 模式）时，共享计数器会按 `detect-interval-ms` 直接将计数送入本地 HeavyKeeper，跳过网络上报。

| 配置项                                    | 默认值   | 校验与说明                                                                                                                                             |
| ----------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.report.enabled`                     | `false`  | 是否启用 App → Worker 计数上报聚合。默认关闭：需要把计数送给 Worker 集群的 App 才开启。                                                                |
| `zeta.local.report-interval-ms`           | `50`     | `>= 1`。上报基准周期（`on` 模式下为初始种子）；WaveCounter 调度下限为 50ms，低于 50ms 实际仍按 50ms 执行。                                             |
| `zeta.local.detect-interval-ms`           | `500`    | `>= 1`。两次本地 Sketch 摄入的最大间隔；无上报器时兼作潮汐基准周期。                                                                                   |
| `zeta.local.report-interval-tuning`       | `shadow` | `off` / `shadow` / `on`，见上表。                                                                                                                      |
| `zeta.local.report-interval-target-batch` | `512`    | `>= 1`。调谐器的单批目标 Key 数：批稀疏时拉长间隔，批稠密时缩短间隔。                                                                                  |
| `zeta.local.report-interval-min-ms`       | `50`     | `>= 1`。调谐间隔下界（受 WaveCounter 50ms 节拍限制，低于 50ms 等效 50ms）。                                                                            |
| `zeta.local.report-interval-max-ms`       | `1000`   | `>= 1`，`shadow`/`on` 时必须 `>= min-ms`。调谐间隔上界，同时决定新热点的首报延迟上界（有流量时至多 `max-ms`，空闲时至多 `2 × max-ms`）。               |
| `zeta.local.queue-capacity`               | `1024`   | `>= 1`。上报分发队列容量（单位：批次）。队列满是上报侧唯一背压，等待超 5 秒的陈旧批次在出队时直接丢弃不重试；Worker 节点较多、单拍扇出大时可适当调高。 |
| `zeta.local.queue-offer-timeout-ms`       | `100`    | `>= 1`。单次 flush 共享的入队等待超时预算（毫秒），超时后丢弃本次 flush 剩余批次。                                                                     |
| `zeta.local.consumer-count`               | `0`      | `>= 0`。上报消费发送线程数；`0` 自动取 `max(4, availableProcessors / 2)`。                                                                             |

---

## 7. gRPC 流传输与服务发现

每个 App 实例与每台 Worker 之间建立一条**持久化 gRPC 连接**，承载上下行两条单向 HTTP/2 流：**上行流**（上报、缓存同步帧）App→Worker，**下行流**（决策、心跳、中转的同步帧、建连时的 `HOT` 快照）Worker→App。帧标签：`report`=1、`sync`=2、`decision`=3、`heartbeat`=4、`hot_snapshot`=5。

- **服务发现模式**：默认使用 `discovery: dns`，定时解析 Kubernetes Headless Service 的 SRV 记录（目标主机名首段即节点 ID），实现 Worker 扩缩容免配置感知；非 K8s 环境切换为 `discovery: static` 并配置 `workers[]`。无论哪种发现方式，连接模型始终保持**每台 Worker 一条直连通道**（确保 Key 路由确定性），不使用负载均衡连接池。
- **双出队优先级与背压隔离**：Worker 侧每个会话维护**控制队列**（决策、心跳与 `HOT` 快照，受 `outbound-queue` 帧数限制）与**同步队列**（同时受 `outbound-queue` 帧数与 `outbound-queue-bytes` 字节数限制），且始终优先排空控制队列。单会话超限即丢弃并计数，慢客户端不会拖垮 Worker 或阻塞其他健康实例。入方向关闭自动流控，先预取 4 帧、每消费 2 帧再补 2 帧，防止突发洪峰冲垮执行器。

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
```

| 配置项                                     | 默认值    | 校验与说明                                                                                                                                                                                                                           |
| ------------------------------------------ | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.transport.port`                      | `9090`    | `0..65535`。Worker 流端点监听端口；`0` 表示绑定系统临时端口。                                                                                                                                                                        |
| `zeta.transport.max-inbound-message-bytes` | `8388608` | `1024..67108864`。两端接受的最大单帧字节数（默认 8 MiB），需覆盖单批上报或同步帧。超出时 App 侧主动拒发，避免 Worker 重置整条共享流；64 MiB 是帧编解码器自身的硬上限。                                                               |
| `zeta.transport.outbound-queue`            | `256`     | `>= 1`。Worker 单会话控制队列与同步队列各自的最大排队帧数，满即丢弃。                                                                                                                                                                |
| `zeta.transport.outbound-queue-bytes`      | `1048576` | `>= 1024`。Worker 单会话同步队列最大载荷字节数（默认 1 MiB），防止同步大帧按实例数放大。                                                                                                                                             |
| `zeta.transport.sync-targets`              | `1`       | `>= 1`。单条同步帧在判定失败前尝试投递的 Worker 连接数。全连通拓扑下 `1` 即可；仅在部分连通拓扑下按需调高。                                                                                                                          |
| `zeta.transport.flow-control-window`       | `262144`  | `>= 65535`。单条流 HTTP/2 流控窗口大小（默认 256 KiB）。下限是协议默认的连接窗口，单流窗口无法把它调小。                                                                                                                                                                          |
| `zeta.transport.keep-alive-time`           | `30s`     | `>= 10s`。空闲连接 ping 周期。**两端必须设成相同值**：Worker 拒绝快于自身周期 3/4 的客户端 ping，否则触发 `GOAWAY too_many_pings`。                                                                                                  |
| `zeta.transport.keep-alive-timeout`        | `10s`     | `>= 10ms`。ping 未应答多久后断开并重建连接；更小的值会被 grpc-netty 抬到 10ms，因此启动时直接拒绝。                                                                                                                                                                                          |
| `zeta.transport.keep-alive-without-calls`  | `true`    | 无活跃调用时是否继续发送 ping，用于及时识别网络分区后的半开连接。                                                                                                                                                                    |
| `zeta.transport.discovery`                 | `dns`     | App 端点发现方式：`dns`（Headless Service SRV 记录）或 `static`（读取 `workers[]`）。                                                                                                                                                |
| `zeta.transport.workers[]`                 | `[]`      | 仅 App 侧 `static` 模式生效。每项包含 `node-id`（必须等于 Worker 的 `zeta.worker.node-id`）与 `address`（`host:port`，IPv6 需加方括号如 `[::1]:9090`）。`discovery: static` 下列表为空会使启动失败：该模式下的拓扑只由这份列表声明。 |
| `zeta.transport.dns.service`               | `""`      | `discovery: dns` 下必填的 Headless Service 全限定名（如 `zeta-worker.<ns>.svc.cluster.local`），缺失时启动失败。                                                                                                                     |
| `zeta.transport.dns.port-name`             | `stream`  | SRV 记录对应的 Service 端口名称，需与 K8s Service 定义一致。                                                                                                                                                                         |
| `zeta.transport.dns.refresh-interval`      | `30s`     | `>= 1ms`。SRV 记录轮询周期。解析失败或返回空列表时保持现有活跃连接不变。尚未发现任何 Worker 时，重试从 1s 开始翻倍，直到该值，使冷启动在秒级内连上集群。                                                                             |

---

## 8. Worker 监听、心跳与哈希环

App 在下行流接收 Worker 的 `HOT`/`COOL` 决策、心跳、中转的同步帧与 `HOT` 快照，并将心跳汇总到 `HealthView`，用于决定上报路由目标以及集群热度租约是否可信。Worker 在 `startCall` 阶段对两条 RPC 统一校验 App 的租户，App 则校验收到的每个决策与心跳帧内的 `appName`，因此属于其他 `app-name` 的 Worker 不会进入本实例的哈希环。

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

| 配置项                                     | 默认值   | 校验与说明                                                                                                 |
| ------------------------------------------ | -------- | ---------------------------------------------------------------------------------------------------------- |
| `zeta.worker-listener.enabled`             | `false`  | 开启 `HOT`/`COOL` 决策监听与 `HOT` 快照消费。心跳与 `HealthView` 独立装配，该开关只决定是否处理决策驱动的预热/续鲜。                      |
| `zeta.worker-listener.jitter-ms`           | `50`     | `>= 0`。应用 HOT 广播前的最大随机延迟（打散集群冷预热）；`0` 表示立即执行。COOL 属于控制消息，不参与抖动。 |
| `zeta.worker-listener.scheduler-pool-size` | `4`      | `>= 1`。执行抖动延迟任务的调度线程池大小。                                                                 |
| `zeta.worker-listener.max-pending-units`   | `200000` | `>= 1`。有序决策分发器的全局待处理加权上限；超限直接丢弃，最终由硬 TTL 或后续状态转换收敛。                |

### 心跳与存活判定

| 配置项                                   | 默认值  | 校验与说明                                                                                                                                      |
| ---------------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.heartbeat.timeout-ms`        | `10000` | `>= 1`。心跳超时阈值；开启自适应后作为热身窗口与上限值。                                                                                        |
| `zeta.local.heartbeat.adaptive-timeout`  | `true`  | 按单台 Worker 心跳间隔动态计算 Jacobson/Karels 估计（`SRTT + 4×RTTVAR`），钳制在 `[adaptive-floor-ms, timeout-ms]`；`false` 恢复固定超时。      |
| `zeta.local.heartbeat.adaptive-floor-ms` | `3000`  | `>= 1`，开启自适应时必须 `<= timeout-ms`。建议大于数个心跳周期（Worker 默认 1s 一拍），避免单次丢包或短 GC 误判宕机。                           |
| `zeta.local.heartbeat.min-alive-workers` | `0`     | `>= 0`。判定集群健康的最小存活 Worker 数。`0` 自动推导为 `max(1, ceil(观测总数 / 3))`（如 3 台→1 台，5 台→2 台，9 台→3 台）；正数则为绝对阈值。 |

### 一致性哈希环

| 配置项                                        | 默认值 | 校验与说明                                                                                                  |
| --------------------------------------------- | ------ | ----------------------------------------------------------------------------------------------------------- |
| `zeta.local.consistent-hashing.enabled`       | `true` | **仅控制是否注册 `/actuator/hotkeyring` 巡检端点**。上报路由始终使用一致性哈希环，设为 `false` 不影响路由。 |
| `zeta.local.consistent-hashing.virtual-nodes` | `500`  | `>= 1`。每台物理 Worker 在哈希环上的虚拟节点数量。                                                          |

---

## 9. 多节点缓存同步

开启 `zeta.sync.enabled` 后，`put(..., PutPolicy.synced())`、`refresh(..., sync = true)`、`invalidate` 与 `clearAll` 会将 `INVALIDATE` / `REFRESH` 事件广播给同 `app-name` 的其他实例。

- **无载荷同步与永久 TTL 兼容**：同步帧从不携带业务值——同步写仅通知对端按版本删除旧副本，因此**永久硬 TTL（`Long.MAX_VALUE`）与同步写完全兼容**；`refresh` 则通知对端用自身 Loader 回源。
- **缺值 `REFRESH` 规则**：若对端本地原本没有该条目，只有当命名空间 `prewarm` 触发器放行且具备静态 TTL 基线时才会冷加载，否则自动降级为带版本的 `INVALIDATE`。已有常驻条目则直接继承原有 TTL 策略进行刷新。
- **默认行为提示**：`refresh(key, loader)` 与 `refreshAll(loaders)` 默认仅更新本地，传入 `sync = true` 才会广播。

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

| 配置项                           | 默认值  | 校验与说明                                                                                                                                    |
| -------------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.sync.enabled`              | `false` | 启用跨实例缓存同步（需引入 `zeta-transport-grpc`）。                                                                                          |
| `zeta.sync.flush-delay-ms`       | `50`    | `>= 0`。待发送同步记录的聚合窗口（从首条记录起算且不滑动），合并同 Key 连续写入，单条记录最多等待此时长。                                     |
| `zeta.sync.dedup-window-seconds` | `10`    | `>= 1`。发送侧去重窗口：版本未高于该 Key 最近已声明记录的 `REFRESH`/`INVALIDATE` 将跳过发送（同版本 `INVALIDATE` 仍可覆盖 `REFRESH`）。       |
| `zeta.sync.dedup-max-size`       | `10000` | `>= 1`。发送侧去重缓存最大条目数。                                                                                                            |
| `zeta.sync.jitter-ms`            | `50`    | `>= 0`。对端收到广播后首次派发前的随机延迟上限，用于打散 `REFRESH` 回源惊群（仅 `REFRESH` 停驻，实际回源在专用 `peerRefreshExecutor` 执行）。 |
| `zeta.sync.scheduler-pool-size`  | `6`     | `>= 1`。有序同步派发线程池大小（负责 O(1) 的 `INVALIDATE`/`CLEAR` 及抖动停驻）。                                                              |
| `zeta.sync.max-pending-units`    | `50000` | `>= 1`。同步分发器全局待处理上限（约 1KB 载荷/单位），超限直接丢弃；单键与 clear 类 `INVALIDATE` 属于控制消息，豁免此预算限制。               |

---

## 10. Worker 基础与广播控制

纯 Worker 进程（`zeta.worker.enabled=true`）接收 App 上报、维护滑动窗口并广播 `HOT`/`COOL` 决策。

**部署形态对比**：

| 部署形态    | `zeta.worker.enabled` | 激活组件                                                     |
| ----------- | --------------------- | ------------------------------------------------------------ |
| App 模式    | `false`（默认）       | L1 缓存、本地 TopK、上报器、同步平面、App Actuator 端点      |
| Worker 模式 | `true`                | 仅 Worker 检测与广播平面；App 侧组件（含 `Zeta` 门面）不注册 |

```yaml
zeta:
  app-name: order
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

| 配置项                                               | 默认值                                    | 校验与说明                                                                                                                                                                                     |
| ---------------------------------------------------- | ----------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.enabled`                                | `false`                                   | 是否以 Worker 模式启动。                                                                                                                                                                       |
| `zeta.worker.node-id`                                | `""`（自动）                              | 稳定的 Worker 节点 ID，必须与 App 侧 `workers[].node-id` 一致。解析优先级：本属性 → `INSTANCE_ID` → 每次启动随机生成（会导致 epoch 失效）。                                                    |
| `zeta.worker.epoch-file`                             | `${java.io.tmpdir}/zeta-epoch-<workerId>` | 重启代际（Epoch）持久化文件路径（8 字节二进制 `long`，配合同目录 `.lock` 原子更新）。每次启动取 `max(上次 + 1, 墙钟 × 1000)`，防止时钟回拨或极速重启导致代际倒退。**生产环境必须挂载持久卷。** |
| `zeta.worker.max-tracked-keys`                       | `1000000`                                 | `>= 0`（`0` 表示不限制）。同时跟踪的 distinct Key 软上限，防 OOM 保护。详见下方内存与淘汰机制说明。                                                                                            |
| `zeta.worker.report-consumer.staleness-threshold-ms` | `0`（关闭）                               | `>= 0`。消费端陈旧报告过滤阈值（跨主机墙钟比对）。仅丢弃正向延迟超限的报告，负年龄（上报端时钟超前）始终放行。                                                                                 |
| `zeta.worker.broadcast.hot-queue-capacity`           | `10000`                                   | `>= 1`。待发 HOT 队列容量。队满丢弃时自动撤销对应晋升并归还名额（发送失败、过期或停机丢弃同样归还）。                                                                                          |
| `zeta.worker.broadcast.cool-queue-capacity`          | `10000`                                   | `>= 1`。待发 COOL 队列容量（突发缓冲，名额在入队前已释放）。丢失的 COOL 由 App 硬 TTL 兜底收敛。                                                                                               |
| `zeta.worker.broadcast.cool-burst`                   | `32`                                      | `>= 1`。单轮 drain 最多发送的 COOL 条数，随后让位给 HOT。令牌桶上限取 `max(max-cool-broadcasts-per-second, cool-burst)`。                                                                      |
| `zeta.worker.broadcast.hot-burst`                    | `8`                                       | `>= 1`。单轮 drain 最多发送的 HOT 条数，保证 COOL 洪峰不会饿死 HOT。令牌桶上限取 `max(max-hot-broadcasts-per-second, hot-burst)`。                                                             |
| `zeta.worker.broadcast.max-decision-age-ms`          | `30000`                                   | `1..3600000`（1ms–1h）。决策最大排队驻留时长，超时按过期丢弃（过期 HOT 同步归还名额）。                                                                                                        |
| `zeta.worker.heartbeat.ping-interval-ms`             | `1000`                                    | `>= 100`。结构化心跳发送周期。                                                                                                                                                                 |

> [!TIP]
> **`max-tracked-keys` 内存估算与准入机制**：
>
> - **内存开销**：启动期的粗估按最坏情况每 Key 一个环形窗口计算，即 `2 × alignedSlices × 8 B + 96 B`（96 B 覆盖窗口对象、Map 节点与 Key 字符串）。默认 16 分片下为 **352 B/Key**，`1,000,000` 上限仅窗口表就约 **336 MiB**；估算值超过最大堆一半时会打印 WARN。只落在一个分片上的 Key 实际只占一个计数，真实表更小。
> - **软上限**：上限直接与窗口表自身的大小比较。达到上限时由一次采样（最多 32 个条目）回收超过整窗未访问的空闲窗口；若该次采样未找到可回收窗口，则进入 **50 ms 饱和窗口**，此期间到达的新 Key 不再采样、直接拒绝。执行采样的那条准入自身、以及抢锁失败的准入同样被拒绝：否则洪峰持续期间窗口表会以「每个上报线程每次采样一条」的速度增长，正是上限要阻止的无界超限。拒绝是临时的——该 Key 的下一次上报会重试，而采样已回收出空间的准入直接通过。

---

## 11. Worker 热点检测规则与冷却

Worker 的检测配置在启动期一次性校验并固化，所有阈值以 **QPS** 声明，启动时按**实际生效窗口**（`alignedSlices × sliceMs`）换算为窗口计数阈值。例如 `1s / 16` 实际为 `16 × 62ms = 992ms`，`hot-qps: 100` 换算为 `ceil(100 × 992 / 1000) = 100`。

- **晋升与冷却策略**：窗口访问和满足 `windowSum >= hotCount` 即单次观测立即晋升。冷却支持两种策略：
  - `COOL_FOR_LOW_QPS`：窗口和持续严格低于 `cool-qps` 达 `low-qps-for` 后冷却；处于滞回带（`[coolCount, hotCount)`）内的 Key 持续保留名额。
  - `COOL_FOR_EXPIRE`：晋升后固定存活 `cool-after` 即冷却，不依赖流量；若仍保持高热，会在下一批上报中重新晋升（适合需要“丢 HOT 自愈”的场景）。
- **规则匹配优先级**：按 `priority` 降序 → 匹配类型特异性（`exact` > `namespace` > `prefix` > `regex`）→ 模式长度降序 → 配置声明顺序。Key 晋升时绑定当时的规则，未命中任何规则的 Key 由 `defaults` 兜底。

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

> **默认规则不再写进 `application.yml`。** Spring 按叶子键合并配置源，内置的 `cool-qps`/`low-qps-for` 会在运维改用 `COOL_FOR_EXPIRE` 时继续生效并导致启动失败；只靠环境变量的容器也没有办法把它们“取消”。因此 `WorkerDetectionDefaults` 仅在部署侧**完全没有**配置任何 `zeta.worker.detection.defaults.*` 时，以最低优先级注入 `hot-qps: 1000` / `COOL_FOR_LOW_QPS`（`cool-qps: 100`、`low-qps-for: 30s`）。一旦配置了其中任意一个键——完整规则或切换为 `COOL_FOR_EXPIRE`——该块完全归运维所有，由校验器按原样判定。

| 配置项                                                        | 默认值                                        | 校验与说明                                                                                                                                                    |
| ------------------------------------------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.detection.enabled`                               | `true`                                        | `false` 时保留上报监听但跳过所有评估并计入 `zeta.worker.detection.disabled.dropped`；关闭时不强制要求配置 `defaults`。                                        |
| `zeta.worker.detection.window.duration`                       | `1s`                                          | 滑动窗口目标时长；若无法被对齐后的片数整除，启动时打印 WARN。                                                                                                 |
| `zeta.worker.detection.window.slices`                         | `16`                                          | `>= 1`。窗口分片数，启动时向上对齐至 2 的幂。                                                                                                                 |
| `zeta.worker.detection.window.retention`                      | `15s`                                         | 空闲窗口回收阈值（内存边界），必须 `>=` 生效窗口（`alignedSlices × sliceMs`）。                                                                               |
| `zeta.worker.detection.defaults.hot-qps`                      | 必填                                          | 默认规则 HOT 阈值。检测开启时缺失将直接导致启动失败。                                                                                                         |
| `zeta.worker.detection.defaults.cool.strategy`                | 必填                                          | `COOL_FOR_LOW_QPS` 或 `COOL_FOR_EXPIRE`。                                                                                                                     |
| `zeta.worker.detection.defaults.cool.cool-qps`                | `LOW_QPS` 必填                                | 冷却带上限；换算后的 `coolCount` 必须严格小于 `hotCount`。在 `EXPIRE` 策略下配置此项会启动失败。                                                              |
| `zeta.worker.detection.defaults.cool.low-qps-for`             | `LOW_QPS` 必填                                | 持续低于冷却带的时长，必须 `>=` 生效窗口（默认 1s/16 片为 992ms）。                                                                                           |
| `zeta.worker.detection.defaults.cool.cool-after`              | `EXPIRE` 必填                                 | 固定热点存续时长，至少 `1s`。在 `LOW_QPS` 策略下配置此项会启动失败。                                                                                          |
| `zeta.worker.detection.rules[].id`                            | `rule-<1-based-index>`（`rule-1`、`rule-2`…） | 规则稳定标识（用于指标 tag）；必须唯一，且不可使用保留名 `defaults`。                                                                                         |
| `zeta.worker.detection.rules[].match.type`                    | 必填                                          | `exact`、`namespace`（裸缓存名，自动匹配后接 `:` 或 `U+0000` 的 Key）、`prefix`、`regex`（全串匹配）。`exact` 与前置 `namespace` 走直查索引，不占用匹配缓存。 |
| `zeta.worker.detection.rules[].match.key`                     | 必填                                          | 匹配模式；空串或非法正则均会导致启动失败。                                                                                                                    |
| `zeta.worker.detection.rules[].priority`                      | `0`                                           | 规则优先级，数值越大越优先。                                                                                                                                  |
| `zeta.worker.detection.rules[].hot-qps` / `.cool.*`           | 必填                                          | 每条规则必须独立写全，**不从 `defaults` 继承**。                                                                                                              |
| `zeta.worker.detection.cooling.low-qps-check-interval`        | `1s`                                          | `LOW_QPS` 复核周期，需介于单片时长与窗口总时长之间；纯 `EXPIRE` 配置忽略此项。                                                                                |
| `zeta.worker.detection.cooling.sweep-interval`                | `15s`                                         | `>= 1s`。空闲窗口回收与逾期冷却计时器修复扫描周期。                                                                                                           |
| `zeta.worker.detection.cooling.threads`                       | `2`                                           | `1..128`。分片冷却时间轮数量（每轮单线程推进）；非 2 的幂会在启动时向上对齐并打印 WARN（如 `3 → 4`）。                                                        |
| `zeta.worker.detection.limits.max-active-hot-keys`            | `10000`                                       | `>= 1`。HOT 名额上限；满员时拒绝新晋升（`zeta.worker.hot.rejected`），绝不淘汰已有热 Key。                                                                    |
| `zeta.worker.detection.limits.max-hot-broadcasts-per-second`  | `500`                                         | `>= 1`。HOT 每秒广播令牌桶速率上限。                                                                                                                          |
| `zeta.worker.detection.limits.max-cool-broadcasts-per-second` | `500`                                         | `>= 1`。COOL 每秒广播令牌桶速率上限。                                                                                                                         |

> [!WARNING]
> **启动校验规则汇总**：
>
> - **直接阻断启动（Error）**：时间/窗口几何非法（`duration < 对齐分片数`、`retention < 生效窗口`）、`hot-qps < 1` 或换算后 `hotCount < 1`、`coolCount >= hotCount`、`low-qps-for < 生效窗口`、`low-qps-check-interval` 超出 `[单片时长, 配置窗口]`、策略与冷却字段错配（`EXPIRE` 配 `cool-qps`/`low-qps-for`，或 `LOW_QPS` 配 `cool-after`）、`cool-after < 1s`、检测开启时 `defaults` 或任一规则不完整、规则 ID 重复或占用 `defaults`、`match.key` 为空或正则非法、`namespace` 模式含 `:`/`U+0000`、`sweep-interval < 1s`。
> - **启动风险告警（Warn）**：`max-active-hot-keys > max-tracked-keys`、窗口表估算超过最大堆一半、`slices` 对齐后少于 4、`LOW_QPS` 复核速率超过 `200,000 × threads`/s、规则有效晋升阈值低于 10 QPS（易受泊松噪声干扰）、冷却带与 `hot-qps` 相差不足 10%、`EXPIRE` 刷新速率超过 `min(max-hot-broadcasts-per-second, max-cool-broadcasts-per-second)`、`duration` 不能被对齐分片数整除、`threads` 非 2 的幂。

---

## 12. 共享调度线程池

Zeta 在 App 侧使用单一共享调度线程池执行周期维护任务（Sketch 衰减、挤出队列清理、保留期扫描等）。同类任务保证不重叠，单次异常经 `ZetaExceptionHandler` 上报后不会中断后续调度。未开启后台续鲜时不会占用调度槽位。

```yaml
zeta:
  scheduling:
    enabled: true
  local:
    scheduler-pool-size: 8
```

| 配置项                           | 默认值 | 校验与说明                                                                                                                                                                                                                                            |
| -------------------------------- | ------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.scheduling.enabled`        | `true` | 是否开启 `ZetaSchedulingConfiguration` 注册的三项周期维护任务（Sketch 衰减、挤出队列清理、L1 过期清扫）。设为 `false` 仅关闭这三项维护任务；共享调度池 `hotKeyScheduler`（供 `AccessCounter` / `KeepWarm` 使用）仍会创建，除非部署方自行覆盖该 Bean。 |
| `zeta.local.scheduler-pool-size` | `8`    | `>= 1`。App 侧共享调度线程池大小。Worker 控制面使用独立单线程调度器，不受此影响。                                                                                                                                                                     |
