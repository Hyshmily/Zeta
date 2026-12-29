[← 返回首页](../README.zh.md) · [English](CONFIG.md) · [API](API.zh.md) · [扩展点](EXTENSIONS.zh.md) · [监控](MONITOR.zh.md) · [部署](DEPLOY.zh.md)

# Zeta 配置参考

Zeta 的全部配置项均位于 `zeta.*` 命名空间下，按职责分组：

- **两端共享**：`zeta.app-name`、`zeta.group`、`zeta.transport.*`、`zeta.monitor.redact-keys`
- **App 侧**：`zeta.workers`、`zeta.cluster.*`、`zeta.cache.*`、`zeta.load.*`、`zeta.detector.*`、`zeta.warm.*`、`zeta.circuit-breaker.*`、`zeta.report.*`、`zeta.executors.*`、`zeta.sync.*`、`zeta.decision.*`
- **Worker 侧**：`zeta.worker.*`

所有时间/间隔项均使用 Spring Boot `Duration`（如 `50ms`、`5s`、`10m`、`1h` 或 ISO-8601 `PT5M`），所有大小项均使用 `DataSize`（如 `8MB`、`1048576B`）。全局 `zeta.cache.hard-ttl` 额外支持裸毫秒数与 `permanent`。框架无全局软 TTL：软过期窗口仅在显式声明处生效（`@ZetaCached`、`@ZetaPut`、`ZetaKeyPolicyConfigurer`、`PutPolicy`），可通过 `off` / `-1` 关闭。

## 目录

- [1. 部署、激活与租户身份](#1-部署激活与租户身份)
- [2. 本地热点检测（HeavyKeeper TopK）](#2-本地热点检测heavykeeper-topk)
- [3. L1 缓存、TTL 与后台预热及主动刷新](#3-l1-缓存ttl-与后台预热及主动刷新)
- [4. 回源加载、线程池与刷新](#4-回源加载线程池与刷新)
- [5. 熔断保护（Circuit Breaker）](#5-熔断保护circuit-breaker)
- [6. 上报](#6-上报)
- [7. gRPC 流传输、认证与 TLS](#7-grpc-流传输认证与-tls)
- [8. 决策监听、同步与诊断](#8-决策监听同步与诊断)
- [9. Worker 配置与规则](#9-worker-配置与规则)

---

## 1. 部署、激活与租户身份

配置非空的 `zeta.workers` 列表或注册 `@Bean WorkerDiscovery` 即自动激活集群模式（上报、同步、决策与 gRPC 传输）。`zeta.cluster.enabled` 保留作为显式覆盖或总关闭开关（`zeta.worker.enabled=true` 时始终关闭 App 侧集群模式）。

```yaml
zeta:
  app-name: order-service # 默认 default，生产请设为业务唯一名
  group: default # Worker 池分组名（与 app-name 租户隔离正交）
  workers:
    - worker-1:9090
    - worker-2:9090
    # 或 Kubernetes DNS 服务发现（单条 URI）：
    # - dns://zeta-worker
    # - dns://zeta-worker.orders.svc.cluster.local?port=stream
    # 或 Spring Cloud DiscoveryClient 服务发现（单条 URI，需可选依赖 spring-cloud-commons）：
    # - discovery://zeta-worker?port-meta=zeta.grpc.port&group=default&group-meta=zeta.group
  cluster:
    heartbeat-timeout: 10s
    min-alive-workers: 0
    subscription-mode: AUTO
    subscriptions: []
```

| 配置项                           | 默认值    | 校验与说明                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| -------------------------------- | --------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.app-name`                  | `default` | 非空，匹配 `^[A-Za-z0-9_-]+$`。全链路租户隔离标识，App 与 Worker 必须完全一致；保持 `"default"` 时两端启动均会打印 WARN。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `zeta.group`                     | `default` | 非空，匹配 `^[A-Za-z0-9_-]+$`。App 与 Worker 共享的物理 Worker 池分组标识（与 `zeta.app-name` 租户隔离正交）。在 gRPC `startCall` 阶段经 `x-zeta-group-bin` 强制快速失败校验（不匹配返回 `PERMISSION_DENIED`），在限制单池连接数与事件速率的同时保持池内同 Key 唯一 Worker 收敛。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.workers`                   | `[]`      | `List<String>`。支持静态 `"localhost"`、`"worker-1:9090"`、`"[::1]:9090"`，单条 `"dns://zeta-worker"` / `"dns://zeta-worker.ns.svc.cluster.local?port=stream"`（自动展开 `/etc/resolv.conf` search 域并回退 A/AAAA + `:9090`），或单条 `"discovery://<serviceId>[?port-meta=zeta.grpc.port&default-port=9090&group=<name>&group-meta=zeta.group]"`（基于可选依赖 `org.springframework.cloud:spring-cloud-commons` 与 `DiscoveryClient` Bean，监听 `HeartbeatEvent` / `InstanceRegisteredEvent`）。期望组为 `"default"` 时匹配缺失/空白 `group-meta` 或 `"default"`（跳过其他非默认分组）；非 `"default"` 时要求严格精确匹配；若 `?group=` 与 `zeta.group` 冲突则启动失败。混用协议或重复动态 URI 启动失败；非空即自动启用集群模式。详见 [DEPLOY §4](DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)。 |
| `zeta.cluster.enabled`           | 未设置    | `Boolean`。默认 `null` 表示当 `zeta.workers` 非空或已注册 [`WorkerDiscovery`](EXTENSIONS.zh.md#6-自定义-worker-服务发现workerdiscovery-spi) Bean（且 `zeta.worker.enabled` 为 `false`）时自动启用；显式设为 `false` 可强制关闭集群模式。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `zeta.cluster.instance-id`       | `""`      | 会话命名与默认 `node-id` 派生标识；留空时按应用上下文自动生成。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `zeta.cluster.node-id`           | 未设置    | 可选 10 位 `dataVersion` 节点 ID（`0..1023`）；未配置时由 `instance-id` CRC32 派生。显式唯一配置可避免重启后的生日界碰撞。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `zeta.cluster.heartbeat-timeout` | `10s`     | `Duration`（`>= 1ms`）。心跳超时上限。自适应 Jacobson/Karels RTO 常开，内部下限为 `min(3s, heartbeat-timeout)`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `zeta.cluster.min-alive-workers` | `0`       | `isClusterHealthy()` 所需的最小存活 Worker 数。`0` 自动取 `max(1, ceil(N / 3))`，正数作为绝对阈值。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.cluster.subscription-mode` | `AUTO`    | `SubscriptionMode`（`AUTO` / `STRICT` / `ALL`）。控制下行前缀订阅策略（仅在任一集群平面激活时生效）。`AUTO` 在边界可证时收敛为已声明/显式前缀，遇到未覆盖写入、失效或 `REPORT_ONLY`/潮汐 Key 时永久升级为 `"*"`（若未显式声明订阅且存在无界注解、兜底 Loader 或自定义监听器/策略，则以 `"*"` 启动）；`STRICT` 仅接收已声明/显式前缀，遇未覆盖写入仅告警一次且不升级；`ALL` 始终订阅 `"*"`。                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `zeta.cluster.subscriptions`     | `[]`      | `List<String>`（上限 `4096`）。显式下行推送字面量前缀（如 `"orders:"`）或裸 `"*"` 通配；拒绝空白项及内嵌 `'*'`（如 `"orders:*"`）并给出可执行报错。与 `KeyPolicyRegistry.subscribe(...)` 取并集，非空时可将自定义监听器/策略纳入窄范围订阅。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |

---

## 2. 本地热点检测（HeavyKeeper TopK）

App 端维护本地 HeavyKeeper Top-K Sketch。进入 Top-K 的 Key 标记为**本地热（Local-Hot）**，驱动 `LOCAL` / `ANY` 策略预热与观测指标；本地检测从不改写条目 TTL。

```yaml
zeta:
  detector:
    top-k: 100
    min-count: 10
    interval: 500ms
```

| 配置项                    | 默认值  | 校验与说明                                                                                         |
| ------------------------- | ------- | -------------------------------------------------------------------------------------------------- |
| `zeta.detector.top-k`     | `100`   | `>= 1`。本地 Top-K 排行容量。                                                                      |
| `zeta.detector.min-count` | `10`    | `>= 1`。进入本地 Top-K 所需的最低访问计数门槛。                                                    |
| `zeta.detector.interval`  | `500ms` | `Duration`（`>= 1ms`）。共享访问计数器两次 Sketch 摄入的最大间隔；未启用上报器时兼作潮汐基准周期。 |

---

## 3. L1 缓存、TTL 与后台预热及主动刷新

所有 Key 共享同一张 Caffeine L1 表。`zeta.cache.ttl-jitter` 严格执行单向提前随机抖动，只提前、不延后过期时间。

```yaml
zeta:
  cache:
    max-size: 100000
    hard-ttl: 5m
    ttl-jitter: 0.05
  warm:
    enabled: true
    prewarm: OFF
    keep-warm: OFF
    keep-warm-jitter: 0.15
    prewarm-jitter: 0s
    overrides:
      "users:*":
        prewarm: CLUSTER
        keep-warm: ANY
      "catalog:{0}:{1}":
        prewarm: OFF
```

| 配置项                       | 默认值   | 校验与说明                                                                                                                                                                                                                                                                                                                                                       |
| ---------------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.cache.max-size`        | `100000` | `>= 1`。全局单张 L1 Caffeine 表的最大条目数。如需切换为按权重驱逐，注册 `@Bean` [`ZetaCacheCustomizer`](EXTENSIONS.zh.md#5-定制-l1-caffeinezetacachecustomizer-与-zetacachebuilder) 调用 `builder.maximumWeight(long, ToIntBiFunction<String, Object>)`；定制器在 Zeta 应用 `zeta.cache.max-size` 兜底前执行，可覆盖按条数限制而不会在 Caffeine 内冲突。         |
| `zeta.cache.hard-ttl`        | `5m`     | `Duration`、裸毫秒数或 `permanent`。留空解析为 `5m`；有限值须落在 `[1, 2147483647000]` ms（`TtlPolicy.TTL_MAX_MS`）；`off` 与非正值在绑定期直接失败。                                                                                                                                                                                                            |
| `zeta.cache.ttl-jitter`      | `0.05`   | `[0.0, 1.0]`。单向提前抖动比例（偏移落在 `[-(ttl * ratio), 0]`）；`0` 关闭抖动。                                                                                                                                                                                                                                                                                 |
| `zeta.warm.enabled`          | `true`   | 后台预热与保活续期（Keep-Warm）总开关。                                                                                                                                                                                                                                                                                                                          |
| `zeta.warm.prewarm`          | `OFF`    | 全局冷预热触发器（`OFF` / `LOCAL` / `CLUSTER` / `ANY`）。仅注册 Loader 不会自动开启预热。                                                                                                                                                                                                                                                                        |
| `zeta.warm.keep-warm`        | `OFF`    | 全局保活续期（Keep-Warm）触发器（`OFF` / `LOCAL` / `CLUSTER` / `ANY`），与 `softTtl` 相互独立。                                                                                                                                                                                                                                                                  |
| `zeta.warm.keep-warm-jitter` | `0.15`   | 有限值 `[0.0, 0.5]`。在安全提前量之上叠加的单向提前抖动比例，用于打散同时到期的续期任务（钳制 `>= 200ms`）；`0.0` 关闭抖动。                                                                                                                                                                                                                                     |
| `zeta.warm.prewarm-jitter`   | `0s`     | `Duration`（`[0s, 30s]`）。集群触发冷预热在 `zetaScheduler` 上延迟执行的最大随机抖动，用于打散大集群 App 并发回源尖峰。真正执行前会复查开关、驻留、触发器与热度，并在调度拒绝时干净完成返回阶段；`0s` 关闭延迟调度。                                                                                                                                             |
| `zeta.warm.overrides`        | `{}`     | 按精确 Key、复合模板（YAML 中务必加引号，如 `"catalog:{0}:{1}"`）或尾部 `*` 前缀覆盖触发器（仅限 `prewarm` / `keep-warm`）。模板键按骨架规范化（`"catalog:{categoryId}:{page}"`、`"catalog:{0}:{1}"` 与 `"catalog:{}:{}"` 等价，重复声明会在启动期失败）。优先级高于编程式配置与全局默认值。见 [API §4](API.zh.md#4-模式策略与后台预热zetakeypolicyconfigurer)。 |

---

## 4. 回源加载、线程池与刷新

`SingleFlight` 合并并发前台未命中回源；后台重载（软过期刷新、保活续期（Keep-Warm）、对端 `REFRESH`）共享 `refresh-timeout` 与 `refresh-concurrency`。

Zeta 自动探测虚拟线程且不新增 Zeta YAML 开关：当 JVM 支持虚拟线程时，显式设置的 `spring.threads.virtual.enabled` 优先；否则在 JDK 24+（无监视器钉住，JEP 491）上自动启用虚拟线程，JDK 17–23 默认使用平台线程池（`ElasticThreadPool`）。虚拟线程模式（`BoundedVirtualExecutor`）下忽略 `core-pool-size`，由 `max-pool-size` 限制并发执行任务数，`queue-capacity` 限制排队等待任务数。

```yaml
zeta:
  load:
    timeout: 3s
    refresh-timeout: 5s
    refresh-concurrency: 0
  executors:
    core-pool-size: 8
    max-pool-size: 32
    queue-capacity: 2000
```

| 配置项                          | 默认值      | 校验与说明                                                                                                                                                                                                |
| ------------------------------- | ----------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.load.timeout`             | `3s`        | `Duration`（`>= 1ms`）。单次前台回源执行预算（不含排队等待）；超时优先返回未硬过期旧值，否则抛 `ZetaSuppressedException`。                                                                                |
| `zeta.load.refresh-timeout`     | `5s`        | `Duration`（`>= 1ms`）。单次后台重载执行预算，覆盖软刷新、保活续期（Keep-Warm）与对端 `REFRESH`。                                                                                                         |
| `zeta.load.refresh-concurrency` | `0`（自动） | `>= 0`。后台重载与 `zetaPeerRefreshExecutor` 最大并发度；`0` 取有效加载池最大线程数的一半（至少 `1`），正数钳制不超过 `zeta.executors.max-pool-size`。                                                    |
| `zeta.executors.core-pool-size` | `8`         | `>= 1`。`zetaRefreshExecutor` 与 `zetaLoadExecutor` 的平台核心线程数（`zetaSendExecutor` 固定为 `4..16` / 队列 `2000`；`zetaPeerRefreshExecutor` 上下限均为 `refresh-concurrency`）。虚拟线程模式下忽略。 |
| `zeta.executors.max-pool-size`  | `32`        | `>= core-pool-size`。`zetaRefreshExecutor` 与 `zetaLoadExecutor` 的最大线程数（虚拟线程模式下为最大并发任务数），同时用作 `refresh-concurrency` 自动推导上限。                                            |
| `zeta.executors.queue-capacity` | `2000`      | `>= 1`。`zetaRefreshExecutor`、`zetaLoadExecutor` 与 `zetaPeerRefreshExecutor` 的有界等待队列容量，平台线程与虚拟线程模式均生效（`zetaSendExecutor` 固定为 `2000`）。                                     |

---

## 5. 熔断保护（Circuit Breaker）

按解析出的 Key 模式（精确 Key、规范化模板如 `"catalog:{0}:{1}"`、最长匹配前缀或 `_default`）独立分片统计。因启用后会改变未命中失败语义，默认关闭。

```yaml
zeta:
  circuit-breaker:
    enabled: false
    window: 10s
    fail-threshold: 0.5
    min-requests: 20
    open-duration: 5s
    exclude-exceptions: []
    include-exceptions: []
```

| 配置项                                    | 默认值  | 校验与说明                                                                              |
| ----------------------------------------- | ------- | --------------------------------------------------------------------------------------- |
| `zeta.circuit-breaker.enabled`            | `false` | 是否启用挂载在 `SingleFlight` 回源上的模式分片滑动窗口熔断器。                          |
| `zeta.circuit-breaker.window`             | `10s`   | `Duration`（`[10ms, 1099511758848ms]`）。滑动统计窗口总时长（由流量驱动，无后台线程）。 |
| `zeta.circuit-breaker.fail-threshold`     | `0.5`   | `[0.0, 1.0]`。触发分片打开的失败率阈值。                                                |
| `zeta.circuit-breaker.min-requests`       | `20`    | `>= 0`。评估失败率前的窗口最小请求量。                                                  |
| `zeta.circuit-breaker.open-duration`      | `5s`    | `Duration`（`>= 1ms`）。`OPEN` → `HALF_OPEN` 等待时长，兼作半开挂死探针兜底超时。       |
| `zeta.circuit-breaker.exclude-exceptions` | `[]`    | 排除计入失败的 `Throwable` 全类名（优先级高于 `include-exceptions`），启动期校验。      |
| `zeta.circuit-breaker.include-exceptions` | `[]`    | 仅计入失败的 `Throwable` 全类名；留空表示全部异常计入，启动期校验。                     |

---

## 6. 上报

访问计数先在 `WaveCounter` 聚合，再按周期经上行流批量发送至 Worker。

```yaml
zeta:
  report:
    interval: 50ms
```

| 配置项                 | 默认值 | 校验与说明                                                                    |
| ---------------------- | ------ | ----------------------------------------------------------------------------- |
| `zeta.report.enabled`  | 未设置 | `Boolean`。覆盖集群自动激活对上报平面（`App → Worker` 访问计数上报）的开关。  |
| `zeta.report.interval` | `50ms` | `Duration`（`>= 1ms`）。上报基准节拍（受 `WaveCounter` 50 ms 调度下限约束）。 |

---

## 7. gRPC 流传输、认证与 TLS

每个 App 实例与每台 Worker 间维护一条持久化 HTTP/2 连接，承载上行流（`report`、`sync`、运行期增量 `subscribe`）与下行流（初始 `subscribe` 请求；接收 `decision`、`heartbeat`、`hot_snapshot`、中转 `sync`）。

```yaml
zeta:
  transport:
    port: 9090
    batch-linger: 2ms # 仅 Worker 端生效
    max-frame-size: 8MB
    keep-alive-time: 30s
    keep-alive-timeout: 10s
    discovery-refresh: 30s
    auth-tokens: []
    tls:
      enabled: false
      bundle: ""
      reload: true
      cert-chain: ""
      private-key: ""
      trust-cert: ""
      allowed-client-identities: []
```

| 配置项                                         | 默认值  | 校验与说明                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| ---------------------------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.transport.port`                          | `9090`  | `0..65535`。Worker gRPC 监听端口（`0` 随机端口），也是 `zeta.workers` 裸主机名的默认端口。                                                                                                                                                                                                                                                                                                                                                                                   |
| `zeta.transport.batch-linger`                  | `2ms`   | `Duration`（`[0ms, 100ms]`，**仅 Worker 端生效**）。每个 `SubscriptionBucket` 将 `TAG_DECISION` 与 `TAG_SYNC` 合并为 `TAG_BATCH` 的微批等待窗口，满 `32` 帧或 `64 KiB` 立即刷出（`0ms` 关闭等待并立即排出）。`TAG_HEARTBEAT`、`TAG_HOT_SNAPSHOT` 与单会话直发帧始终绕过等待窗口。                                                                                                                                                                                            |
| `zeta.transport.max-frame-size`                | `8MB`   | `DataSize`（`[1024B, 64MB]`）。两端允许的最大单二进制帧大小（编解码硬上限 `64MB`）。                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.transport.keep-alive-time`               | `30s`   | `Duration`（`>= 10s`）。空闲 ping 间隔。Worker 设置 `permitKeepAlive = min(7.5s, 3/4 * keepAlive)`，避免两端未对齐引发 `GOAWAY too_many_pings` 故障。                                                                                                                                                                                                                                                                                                                        |
| `zeta.transport.keep-alive-timeout`            | `10s`   | `Duration`（`>= 10ms`）。ping 确认超时阈值，超时后断连重建。                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `zeta.transport.discovery-refresh`             | `30s`   | `Duration`（`>= 1ms`）。动态 `WorkerDiscovery` 解析器的轮询周期（静态解析器跳过轮询）；解析失败或为空时保留现有活跃连接。                                                                                                                                                                                                                                                                                                                                                    |
| `zeta.transport.auth-tokens`                   | `[]`    | 有序 `List<String>` 共享密钥列表（禁 null/空白项），经 `x-zeta-auth` 传递。App 发送首项；Worker 对全部项执行常量时间扫描（不匹配返回 `UNAUTHENTICATED`）；支持热更新。                                                                                                                                                                                                                                                                                                       |
| `zeta.transport.tls.enabled`                   | `false` | 开启原生 gRPC TLS（基于 JDK SSL provider，支持凭据热轮换）。                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `zeta.transport.tls.bundle`                    | `""`    | 可选 Spring Boot `SslBundles` 名称，订阅 `reload-on-update` 轮换；与 `cert-chain`、`private-key`、`trust-cert` 互斥。                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.transport.tls.reload`                    | `true`  | 通过 `FileWatcher` 监听直配 PEM 文件（兼容 K8s `..data` 软链原子替换）或订阅 SSL Bundle 更新，新握手热切换叶证书与 mTLS CA 根证书；失败保留上一组有效凭据。                                                                                                                                                                                                                                                                                                                  |
| `zeta.transport.tls.cert-chain`                | `""`    | PEM 证书链路径（Worker 未配 `bundle` 且开启 TLS 时必填；App 开启 mTLS 时选填；须与 `private-key` 同时填写或同时留空）。                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.transport.tls.private-key`               | `""`    | 与 `cert-chain` 对应的 PEM 私钥路径（须与 `cert-chain` 同时填写或同时留空）。                                                                                                                                                                                                                                                                                                                                                                                                |
| `zeta.transport.tls.trust-cert`                | `""`    | PEM CA 信任证书路径（App 校验证书；Worker 设置后启用 mTLS 客户端认证）。                                                                                                                                                                                                                                                                                                                                                                                                     |
| `zeta.transport.tls.allowed-client-identities` | `[]`    | 可选 `List<String>`，Worker 在 mTLS 握手校验后执行的客户端证书 SAN/CN 身份白名单（不匹配返回 `PERMISSION_DENIED`，未提供客户端证书返回 `UNAUTHENTICATED`）。支持 `dns:<pattern>`、`uri:<spiffe-or-uri>`、`cn:<value>` 或无前缀 SAN（匹配 DNS/URI/email/IP SAN，仅在证书不含任何 DNS 或 URI SAN 时按 RFC 6125 回退校验 Subject CN）。`dns:` 与无前缀 DNS 条目支持前导单级 `*.` 通配符。未启用 mTLS 时配置非空白名单会在启动期快速失败；支持经 `WorkerConfigReloader` 热更新。 |

---

## 8. 决策监听、同步与诊断

同步帧不携带业务值，仅携带版本戳。`INVALIDATE` 立即直发，`REFRESH` 在 `zeta.sync.flush-delay` 窗口内合批。App 与 Worker 统一暴露 `/actuator/zeta`。

```yaml
zeta:
  sync:
    flush-delay: 50ms
    jitter: 50ms
  decision:
    jitter: 50ms
  monitor:
    redact-keys: true
```

| 配置项                     | 默认值 | 校验与说明                                                                                                           |
| -------------------------- | ------ | -------------------------------------------------------------------------------------------------------------------- |
| `zeta.sync.enabled`        | 未设置 | `Boolean`。覆盖集群自动激活对跨实例缓存同步（`INVALIDATE` / `REFRESH`）的开关。                                      |
| `zeta.sync.flush-delay`    | `50ms` | `Duration`（`>= 0`）。`REFRESH` 提示的非滑动攒批等待窗口。                                                           |
| `zeta.sync.jitter`         | `50ms` | `Duration`（`>= 0`）。对端派发 `REFRESH` 前的最大随机延迟（`INVALIDATE` 不等待）。                                   |
| `zeta.decision.enabled`    | 未设置 | `Boolean`。覆盖集群自动激活对 `HOT` / `COOL` 决策及 `HOT` 快照消费的开关；心跳仍独立写入 `HealthView`。              |
| `zeta.decision.jitter`     | `50ms` | `Duration`（`>= 0`）。应用 `HOT` 广播前的最大随机延迟（`COOL` 不等待）。                                             |
| `zeta.monitor.redact-keys` | `true` | 默认 `true`：`/actuator/zeta` 将业务 Key 脱敏为进程内 HMAC 令牌（`k#…(len=N)`）。见 [MONITOR.zh.md](MONITOR.zh.md)。 |

---

## 9. Worker 配置与规则

独立 Worker 的配置项直接位于 `zeta.worker.*` 下，所有时间项均使用 `Duration`。`zeta.worker.defaults` 支持安全的局部覆盖：未显式填写的字段沿用默认值（`hot-qps: 1000`、`cool-qps: max(1, hot-qps / 10)`、`cool-for: 30s`），也可改配 `cool-after` 使用固定过期冷却。

独立 Worker 的内置默认配置位于 `META-INF/zeta-worker/application.yml`（仅在容器镜像与 `-exec.jar` 中由 `WorkerApplication` 加载），默认设置 `zeta.worker.enabled: true`、`spring.lifecycle.timeout-per-shutdown-phase: 15s` 与 `management.endpoints.web.exposure.include: health,prometheus`。嵌入 `io.github.hyshmily:zeta-worker` 的自定义 Spring Boot 应用需在自身的 `application.yml` 中显式设置 `zeta.worker.enabled: true`（见 [DEPLOY §4](DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)）。

<details>
<summary><strong>完整 Worker <code>application.yml</code> 示例</strong></summary>

```yaml
zeta:
  app-name: order-service
  worker:
    enabled: true
    node-id: worker-1
    epoch-file: /var/lib/zeta/epoch
    rules-file: ""
    max-tracked-keys: 0
    max-hot-keys: 10000
    detection-enabled: true
    window: 1s
    heartbeat-interval: 1s
    shutdown-drain-delay: 0s
    broadcast-rate:
      hot: 5000
      cool: 5000
    defaults:
      hot-qps: 1000
      cool-qps: 100
      cool-for: 30s
    rules:
      - id: users-prefix
        match: "users:*"
        priority: 10
        hot-qps: 2000
        cool-qps: 200
        cool-for: 30s
      - id: feed-prefix
        match: "feed:*"
        hot-qps: 200
        hot-share: 0.05
      - id: session-prefix
        match: "session:*"
        hot-qps: 500
        cool-after: 10m
      - id: surge-prefix
        match: "promo:*"
        hot-qps: 50
        surge-ratio: 5.0
```

</details>

<details>
<summary><strong>多租户 Worker <code>application.yml</code> 示例</strong></summary>

配置非空 `zeta.worker.tenants` 后，单个 Worker 进程在同一个 gRPC 端口上托管多个 App 租户，各自隔离检测表、规则、派发器、auth tokens 与 mTLS 客户端身份白名单。顶层 `zeta.app-name` 必须保持为 `default`；未声明的租户字段继承自顶层 `zeta.worker.*`、`zeta.transport.auth-tokens` 与 `zeta.transport.tls.allowed-client-identities`。

```yaml
zeta:
  app-name: default # 配置 zeta.worker.tenants 时必须保持 "default"
  worker:
    enabled: true
    window: 1s
    tenants:
      orders:
        auth-tokens: ["orders-token"]
        allowed-client-identities: ["uri:spiffe://cluster.local/ns/orders/sa/order-service"]
        max-hot-keys: 5000
        defaults:
          hot-qps: 500
          surge-ratio: 4.0
      catalog:
        rules-file: /etc/zeta/catalog-rules.yml
        detection-enabled: true
```

</details>

| 配置项                                    | 默认值                                        | 校验与说明                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| ----------------------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.enabled`                     | `false`（独立 `WorkerApplication` 为 `true`） | 以独立 Worker 模式启动（不装配 App 侧 Bean）。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `zeta.worker.node-id`                     | `""`（自动）                                  | 解析顺序：显式属性 → `INSTANCE_ID` → 非临时 `HOSTNAME` → 随机 `worker-<uuid8>`；建连首帧心跳自报。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.worker.epoch-file`                  | `${java.io.tmpdir}/zeta-epoch-<id>`           | 重启代际持久化文件（`worker/Dockerfile` 中为 `/var/lib/zeta/epoch`）。启动取 `max(上次 + 1, 墙钟 * 1000)`，生产须挂载持久卷。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.worker.rules-file`                  | `""`（自动）                                  | 可热加载的 YAML 规则文件路径（存在时同步支持 `zeta.transport.auth-tokens` 与 `zeta.transport.tls.allowed-client-identities`）。显式指定且文件在启动时存在时，Zeta 立即加载初始规则与传输访问覆盖（文件非法时启动期快速失败；文件暂不存在时打印 `WARN` 并暂用内联/默认配置直至文件出现）并持续监听热更新；若文件中省略 `zeta.worker.defaults` 或 `zeta.worker.rules`（例如仅轮换凭据或内容为 `{}`），则保留内联/继承的启动基线，显式写出 `rules: []` 则清空规则。留空时自动取 `spring.config.additional-location` / `SPRING_CONFIG_ADDITIONAL_LOCATION` 中首个存在的 `file:` 项（目录按 `application.yml` → `application.yaml` 探测）。                                                                                                                                                                                                                                                                                                                                                                  |
| `zeta.worker.max-tracked-keys`            | `0`（自动）                                   | `0` = 自动取最大堆 30% 并钳制至 `[10k, 1M]`；`> 0` = 显式上限；`-1` = 无限制。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `zeta.worker.max-hot-keys`                | `10000`                                       | `>= 1`。活跃 `HOT` 名额上限；满额时拒绝新晋升并计入 `zeta.worker.hot.capacity.rejected`，不驱逐已有热 Key。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `zeta.worker.detection-enabled`           | `true`                                        | 为 `false` 时跳过检测评估并计入 `zeta.worker.reports.dropped{reason="disabled"}`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.worker.window`                      | `1s`                                          | `Duration`（`>= 100ms`）。滑动窗口目标时长；QPS 阈值按对齐后的实际生效窗口换算为计数阈值。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `zeta.worker.heartbeat-interval`          | `1s`                                          | `Duration`（`>= 100ms`）。下行结构化心跳发送周期。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.worker.shutdown-drain-delay`        | `0s`                                          | `Duration`（`>= 0`）。标记就绪状态为 `ReadinessState.REFUSING_TRAFFIC` 后、排空 gRPC 流前的等待时长（`worker/kubernetes.yaml` 默认 `3s`）。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `zeta.worker.warmup-duration`             | 未设置（`2 × 实际生效窗口`）                  | `Duration`（`>= 0`）。加入集群时的预热时长（在首个 App 会话建立或首条有效上报到达时开始计时），预热期内不发送 `ACTIVE` 心跳且不晋升热 Key；`0s` 禁用预热（直接以 `ACTIVE` 启动），正值 `< 实际生效窗口` 时启动期打印 `WARN`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.worker.broadcast-rate.hot`          | `5000`                                        | `>= 1`。`HOT` 每秒广播令牌桶上限。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.worker.broadcast-rate.cool`         | `5000`                                        | `>= 1`。`COOL` 每秒广播令牌桶上限。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `zeta.worker.snapshot.enabled`            | `false`                                       | 开启有机 `HOT` 快照的周期/停机本地原子落盘及启动自动回放文件读取；关闭时仍可通过 HTTP 执行无状态内联 `export`/`replay`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `zeta.worker.snapshot.dir`                | `""`（自动）                                  | 本地快照文件 `zeta-snapshot-<safeWorkerId>-<safeTenant>.json` 的目录；留空取归一化后的 `epoch-file` 父目录（如 `/var/lib/zeta`），否则回退 `java.io.tmpdir`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.worker.snapshot.export-interval`    | `5m`                                          | `Duration`（`0` 或 `>= 10s`）。`workerSweepScheduler` 上周期性快照导出的固定延迟间隔；`0` 关闭周期导出，空有机集合不会覆盖旧快照。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.worker.snapshot.export-on-shutdown` | `true`                                        | 启用快照落盘时，在 `WorkerGracefulShutdown` 发出 `DRAINING` 心跳后执行尽力而为的有机快照导出，并将导出耗时从 `shutdown-drain-delay` 中扣除。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `zeta.worker.snapshot.replay-on-startup`  | `false`                                       | 当 Worker 处于活跃态且至少存在一个已连接 App 会话（`sessions.size() > 0`）时，每个进程代际至多自动回放一次本地快照。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `zeta.worker.snapshot.max-entries`        | `1000`                                        | `[1, 100000]`。单份快照保留的 Top-K 有机 `HOT` 条目上限（按 `windowSum` 降序）。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.worker.snapshot.max-age`            | `24h`                                         | `Duration`（`>= 0`）。回放接受的最大快照年龄（`max(0, now - exportedAtMs) <= max-age`）；超时快照按 `reason=stale` 跳过。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `zeta.worker.snapshot.replay-rate`        | `50`                                          | `[1, 10000]`。预测性回放每秒晋升速率，基于 `100ms` 节拍与精确整数十分之一令牌累加器平滑发送。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.worker.snapshot.replay-hold`        | `5m`                                          | `Duration`（`[1s, 24h]`）。回放 Key 在 `REPLAY_HOLD` 中保持的时长；到期后 `LOW_QPS` 按 `!belowCoolBand`、`EXPIRE` 按两参 `eligible(sum, ruleTotal)` 无缝转正，否则立即以 `replay_expire` 冷却。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.worker.defaults.hot-qps`            | `1000`                                        | 默认晋升阈值（QPS）；支持局部覆盖合并。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `zeta.worker.defaults.hot-share`          | 未设置                                        | 可选有限值 `(0.0, 1.0]` 相对流量占比，以 `hot-qps` 为绝对下限；仅作用于默认规则（不继承至显式规则），冷却占比自动派生为 `coolShare = (hotShare * coolCount) / hotCount`。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `zeta.worker.defaults.surge-ratio`        | 未设置                                        | 可选有限值突增倍率（`> 1.0`），对比该 Key 先前已完成窗口的 EWMA 基线（`alpha = 0.25`），以 `hot-qps` 为绝对下限。第 0 窗口在首个基线窗口完成前抑制晋升；仅作用于默认规则（不继承至显式规则）。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `zeta.worker.defaults.cool-qps`           | `max(1, hot-qps / 10)`                        | `>= 1`（派生 `coolCount` 须 `< hotCount`）。低 QPS 冷却阈值上限；使用 `cool-after` 时省略。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `zeta.worker.defaults.cool-for`           | `30s`                                         | `Duration`（`>=` 实际生效窗口）。持续低于 `cool-qps` 的冷却等待时长；使用 `cool-after` 时省略。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.worker.defaults.cool-after`         | 未设置                                        | `Duration`（`>= 1s`）。晋升后固定存活时长（与 `cool-qps` / `cool-for` 互斥）。                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `zeta.worker.rules[]`                     | `[]`                                          | 支持热更新的规则列表 `{id, match, priority, mode, hot-qps, hot-share, surge-ratio, cool-qps, cool-for, cool-after}`；`id` 留空时默认为 `rule-<index+1>`（跨模式唯一且不可为 `"defaults"`）；`mode` 默认为 `ACTIVE`（可选 `ACTIVE` 或 `SHADOW`；`SHADOW` 规则仅在 `ShadowTracker` 内评估，不占用活跃 `HOT` 名额也不发送决策帧，`defaults` 恒为 `ACTIVE`）；`hot-qps` 必填（`>= 1`），`cool-after >= 1s` 或 `cool-for >=` 实际生效窗口且派生 `coolCount < hotCount`；`hot-share` 为有限值 `(0.0, 1.0]` 且拒绝配置在 `EXACT` 规则上；`surge-ratio` 为有限值 `> 1.0`（以 `hot-qps` 为绝对下限，仅作用于声明该项的规则）。`match` 支持 `"exact"`、`"prefix:*"`、`"regex:<pattern>"`。优先级：`priority` 降序 → 特异性（`exact > prefix > regex`）→ 模式长度降序 → 声明顺序（候选影子解析在 `(priority, type, pattern)` 相同时将 `SHADOW` 排在 `ACTIVE` 之前）。                                                                                                                                              |
| `zeta.worker.tenants`                     | `{}`                                          | 可选 `Map<String, TenantSpec>`，键为租户 `zeta.app-name`（`^[A-Za-z0-9_-]+$`）。非空时顶层 `zeta.app-name` 必须保持 `"default"`，未填写的字段（`auth-tokens`、`allowed-client-identities`、`rules-file`、`max-tracked-keys` `>= -1`、`max-hot-keys` `>= 1`、`detection-enabled`、`window` `>= 100ms`、`warmup-duration` `>= 0`、`broadcast-rate`、`snapshot`、`defaults`、`rules`）继承自顶层 `zeta.worker.*`、`zeta.transport.auth-tokens` 与 `zeta.transport.tls.allowed-client-identities`（显式设为 `[]` 可关闭该租户继承的身份白名单）。各租户显式配置的 `rules-file` 在文件存在时于启动期立即加载（文件非法时快速失败），并独立监听热更新。当多租户共享同一 mTLS CA 且未配置各自独立的 `auth-tokens` 时，须配置按租户隔离的 `allowed-client-identities` 和/或独立 `auth-tokens` 以守住租户安全边界（见 [DEPLOY §5](DEPLOY.zh.md#5-安全配置auth-token-与-tls--mtls)）。进程级设置（`node-id`、`epoch-file`、`heartbeat-interval`、`shutdown-drain-delay`）保持顶层共享。单 gRPC 端口承载全部租户。 |
