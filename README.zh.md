<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.hyshmily/zeta"><img src="https://img.shields.io/maven-central/v/io.github.hyshmily/zeta?color=blue" alt="Maven Central"></a>
  <a href="https://jitpack.io/#Hyshmily/Zeta"><img src="https://jitpack.io/v/Hyshmily/Zeta.svg" alt="JitPack"></a>
  <a href="https://github.com/Hyshmily/Zeta/releases"><img src="https://img.shields.io/github/v/release/Hyshmily/Zeta?color=brightgreen" alt="GitHub Release"></a>
  <a href="https://github.com/Hyshmily/Zeta/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Hyshmily/Zeta/ci.yml?branch=master&label=CI&logo=github" alt="CI"></a>
  <a href="https://coveralls.io/github/Hyshmily/Zeta?branch=master"><img src="https://coveralls.io/repos/github/Hyshmily/Zeta/badge.svg" alt="Coveralls"></a>
  <a href="https://openjdk.java.net/"><img src="https://img.shields.io/badge/Java-17-orange" alt="Java"></a>
  <a href="https://spring.io/projects/spring-boot"><img src="https://img.shields.io/badge/Spring%20Boot-3.5.16-brightgreen" alt="Spring Boot"></a>
  <a href="https://github.com/Hyshmily/zeta/commits/master"><img src="https://img.shields.io/github/last-commit/Hyshmily/zeta/master" alt="Last Commit"></a>
  <a href="https://www.apache.org/licenses/LICENSE-2.0"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="License"></a>
  <a href="https://visitor-badge.laobi.icu/badge?page_id=Hyshmily.zeta"><img src="https://visitor-badge.laobi.icu/badge?page_id=Hyshmily.zeta" alt="Visitors"></a>
</p>

<p align="center">
  <a href="README.md"><strong>English</strong></a> ·
  <a href="docs/CONFIG.zh.md">配置参考</a> ·
  <a href="docs/MONITOR.zh.md">监控指南</a>
</p>

**Zeta** 是一款面向 Spring Boot 的**本地优先(Local-First)**多实例缓存与实时热点治理框架。

它无需引入 Redis、ZooKeeper 等外部协调存储，也不依赖任何消息队列（Broker）。仅通过应用实例（App）与 Worker 集群之间的 **gRPC 直连**（每条 HTTP/2 连接承载上下行两条单向流），即可在**零 Key 预注册**的前提下，以极低的性能开销实现全链路热点发现、自动预热与续鲜、多节点缓存一致性同步以及回源熔断降级。

> [!NOTE]
> Zeta `2.0.0` 要求 **Java 17+** 与 **Spring Boot 3.5.x**。

## 目录

- [核心特性](#核心特性)
- [核心机制与性能基准](#核心机制与性能基准)
- [快速开始](#快速开始)
- [声明式注解](#声明式注解)
- [编程式 API 与数据加载器](#编程式-api-与数据加载器)
- [扩展点与事件监听](#扩展点与事件监听)
- [监控与文档导航](#监控与文档导航)
- [致谢与许可](#致谢与许可)
- [配置参考（CONFIG.zh.md）](docs/CONFIG.zh.md)
- [监控指南（MONITOR.zh.md）](docs/MONITOR.zh.md)

## 核心特性

- **零外部中间件依赖**：单机模式开箱即用；集群模式仅需部署无状态/轻量有状态的 Worker 节点，App 与 Worker 通过 gRPC 直连通信，每条连接承载一条上行流与一条下行流。
- **两级热点感知**：本地基于 HeavyKeeper 草图实现微秒级 Top-K 统计；集群侧由 Worker 基于滑动窗口与多级规则（`EXACT` / `NAMESPACE` / `PREFIX` / `REGEX`）下发权威 `HOT` / `COOL` 租约。
- **热度与 TTL 解耦**：热点状态只决定是否触发后台预热（Prewarm）与续鲜（Keep-Warm），绝不擅自改写业务声明的 TTL。
- **轻量多节点最终一致性**：通过无锁单调版本戳（`StampClock`）、短窗口写聚合（`BroadcastBuffer`）、因果消去与失效墓碑，实现跨实例 `INVALIDATE` / `REFRESH` 同步，无需共识协议开销。
- **完备的回源保护**：内置 `SingleFlight` 并发回源合并、软过期异步刷新（Stale-While-Revalidate）以及按命名空间分片的滑动窗口熔断器。
- **开箱即用的可观测性**：提供 Spring Boot Actuator 诊断端点与细粒度 Micrometer 指标。

## 核心机制与性能基准

### 本地与集群两级热点检测

```java
private final Zeta zeta;

// 读穿透缓存：L1 命中直接返回；未命中经 SingleFlight 合并回源，自动参与热点计数
User user = zeta.get("user:123", () -> userRepository.findById(123L));

// 仅做热点计数与上报（不读写 L1，适合外部缓存保护或纯热点探测场景）
zeta.tag("product:123");
zeta.tagAll(Map.of("product:123", 3L, "product:456", 1L));

// 纯内存探测：不触发回源，也不产生热点计数与上报副作用
Product cached = zeta.peek("product:123");
```

- **本地层（默认开启）**：每个实例运行 HeavyKeeper Top-K 草图。进入 Top-K 即标记为**本地热（Local-Hot）**，可作为本地预热/续鲜（Keep-Warm）的触发依据并输出可观测数据，但**绝不改写业务声明的 TTL**。读未命中自动通过 SingleFlight 合并并发请求；软过期后台刷新默认关闭。
- **集群层（按需开启）**：各实例将访问计数按一致性哈希环经 gRPC 流上报至对应 Worker。Worker 为每个 Key 维护滑动窗口；阈值以 **QPS** 声明（`hot-qps` / `cool-qps`），启动时按实际生效窗口换算为窗口计数，再与窗口访问和比对（规则按 `priority` 降序，其次按类型特异性 `EXACT` > `NAMESPACE` > `PREFIX` > `REGEX` 匹配）。`HOT` / `COOL` 决策沿同一条 gRPC 连接的下行流广播回该租户下的全部应用实例；新建立连接的实例（扩容 Pod、断线重连）会立即收到 Worker 当前的 HOT 集合，而不必等待下一次状态变化。

### 多节点缓存一致性

Zeta 借鉴数据库日志复制思路，借助 App 对每个 Worker 持有的上下行两条单向流实现轻量级最终一致性，避免引入 Paxos / Raft 等重型共识协议：

1. **无锁单调版本戳**：任意实例发起同步写（`put(key, value, PutPolicy.synced())`）或失效操作时，本地无锁 `StampClock` 分配单调递增的 `dataVersion`。
2. **短窗口聚合与因果消去**：`BroadcastBuffer` 在短合并窗口（默认 50ms）内聚合写操作；发送 `INVALIDATE` 前自动取消缓冲区中旧版本的待发记录。
3. **无载荷同步与顺序归约**：同步写**不在网络中传输业务值**——仅广播带版本的 `INVALIDATE`；`refresh(..., sync = true)` 广播 `REFRESH` 提示。对端经 `KeyDispatcher` 按 Key 保序归约、校验版本与失效墓碑后，执行本地删除或调用自身 `CacheLoader` 回源。
4. **最终一致兜底**：依赖版本比对、失效墓碑与硬 TTL 兜底，确保消息偶发丢失时仍能在 TTL 内收敛。

### 性能基准

#### 更快：本地热路径吞吐

`HotHitBenchmark`，Intel Ultra 9 285H，JDK 26：

| 操作场景                        | 吞吐量          | 单次耗时   | 路径说明                         |
| ------------------------------- | --------------- | ---------- | -------------------------------- |
| `peek`（纯内存探测）            | **~123M ops/s** | 8.1 ns/op  | Caffeine 查询 + 解包，无副作用   |
| `get`（L1 命中，单线程）        | **~40M ops/s**  | 25.3 ns/op | 完整热路径（含 TopK + Reporter） |
| `get`（L1 命中，8 线程聚合）    | **~99M ops/s**  | 80.8 ns/op | 完整热路径（含 TopK + Reporter） |
| `get`（L1 命中，1KB String 值） | **~39M ops/s**  | 25.9 ns/op | 完整热路径                       |

#### 延迟更低：集群控制面

单机 2 App + 2 Worker，loopback，2 ms 轮询，单位：ms：

<p align="left">
  <img src="docs/img/zeta_cluster_latency.png" alt="直连 gRPC 控制面的端到端传播延迟：同步写到对端失效 p50 7 ms / p99 18 ms，REFRESH 到对端回源写入 p50 28 ms / p99 58 ms，流量突发到双 App 获得 HOT 租约 p50 77 ms / p99 122 ms" width="820">
</p>

| 触发事件 → 生效结果               | 样本数 (n) | p50 | p90 | p99 | max |
| --------------------------------- | ---------: | --: | --: | --: | --: |
| 流量突发 → 双 App 均获得 HOT 租约 |          8 |  77 | 122 | 122 | 122 |
| 同步写 → 对端本地副本失效         |         20 |   7 |  17 |  18 |  18 |
| `REFRESH` → 对端回源写入完成      |         20 |  28 |  45 |  58 |  58 |

#### 更轻：内存与 GC

3 分钟分阶段 + 30 分钟 soak（1,000 新建 key/s + 1,000 读/s，16 万跟踪 key），JDK 21，G1，App 256 MB / Worker 512 MB：

| 指标                             |                         App |                Worker |
| -------------------------------- | --------------------------: | --------------------: |
| Zeta 类实例（idle）              |                     0.11 MB |               0.03 MB |
| 每缓存条                         |                0.33–0.45 KB |                     — |
| 每跟踪 key（12/76/268 字符）     |                           — | 0.14 / 0.16 / 0.36 KB |
| 10k 条 / 60k key                 |                     +3–4 MB |               +7.3 MB |
| 30 分钟 live set                 |              33.3 → 33.5 MB | 47.0 / 50.3 / 77.4 MB |
| young GC（30 分钟，~1.6k ops/s） | 29–30 次/分，p99 2.1–2.8 ms |     每 10 分钟 0–1 次 |
| JVM CPU（30 分钟，~1.6k ops/s）  |              0.37–0.44 core |        0.02–0.04 core |

<small>阶段末 full GC 后的 live set；full GC 为诊断操作。第一行仅统计 Zeta 类实例（key 字符串/数组归 JDK）。窗口 1 s / 16 slices，保留 3 分钟，16 万跟踪 key。</small>

## 快速开始

### 1. 单机模式接入

在 Spring Boot 项目中引入核心依赖即可启用 L1 本地缓存、SingleFlight 防击穿、本地热点检测与声明式注解：

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta</artifactId>
  <version>2.0.0</version>
</dependency>
```

基础配置示例（`application.yml`）：

```yaml
zeta:
  # 单机：不要引入 zeta-transport-grpc —— 默认 dns 发现缺少 dns.service 会启动失败
  local:
    top-k: 100 # 本地 Top-K 排行容量
    min-count: 10 # 进入 Top-K 的最小访问计数
    cache:
      max-size: 100000 # 进程级 L1 缓存最大条目数
    hard-ttl-ms: 300000 # 硬过期时间（默认 5 分钟；Long.MAX_VALUE 表示永不过期）
    soft-ttl-ms: 0 # 软过期后台刷新（0 或 -1 均表示默认关闭）
    key-format: TYPED # 物理 Key 编码格式：TYPED（防碰撞）| PLAIN（cache:value）
    key-formats: {} # 按命名空间覆盖，例如 {products: PLAIN}
    warm:
      enabled: true # 预热与续鲜总开关
      prewarm:
        trigger: OFF # 预热触发源：OFF | LOCAL | CLUSTER | ANY（需命名空间显式开启）
      keep-warm:
        trigger: OFF # 续鲜触发源：与 soft-ttl 独立（需命名空间显式开启）
```

> [!TIP]
> `zeta.report.enabled` 默认为 `false`（因此默认也不会创建上报器与一致性哈希环）。需要把访问计数送入 Worker 集群时显式设置 `zeta.report.enabled=true`；上报器还依赖传输层提供的 `ReportSink`，只引入 `zeta`（未引入 `zeta-transport-grpc`）时不存在该通道，不会创建上报器，访问计数只送本地 HeavyKeeper。

如需暴露运行时诊断端点，引入 `spring-boot-starter-actuator` 并放开端点：

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,hotkey,hotkeyring
```

验证本地状态：

```bash
curl -s localhost:8080/actuator/hotkey | jq '{topK: .local.topK, cacheSize: .local.cacheSize, total: .local.totalRequests}'
```

### 2. 集群模式接入（App 侧）

在单机依赖基础上追加 gRPC 传输模块：

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-transport-grpc</artifactId>
  <version>2.0.0</version>
</dependency>
```

#### 方式一：Kubernetes DNS 服务发现（默认）

在 Kubernetes 环境中，Worker 以 StatefulSet 部署，Pod 名称即节点 ID。App 只需指定 Headless Service 的全限定域名，即可自动发现扩缩容后的 Worker 节点：

```yaml
zeta:
  app-name: order # 租户隔离标识，必须与 Worker 侧完全一致
  report:
    enabled: true # 默认关闭：显式开启后向 Worker 上报访问计数
  worker-listener:
    enabled: true # 接收 Worker 下发的 HOT/COOL 决策与心跳
  sync:
    enabled: true # 可选：开启跨实例 INVALIDATE / REFRESH 同步
  local:
    instance-id: ${HOSTNAME}-1 # 每副本唯一：版本戳节点 ID 取其 CRC32
  transport:
    discovery: dns # 默认值：定时解析 Headless Service SRV 记录
    dns:
      service: zeta-worker.order.svc.cluster.local
      port-name: stream
      refresh-interval: 30s
```

#### 方式二：静态 Worker 列表

在物理机、虚拟机或 Docker Compose 环境中，切换为 `static` 模式，逐台列出 App 可达的 `host:port`：

```yaml
zeta:
  app-name: order
  report:
    enabled: true # 默认关闭；集群热点检测必须显式开启
  worker-listener:
    enabled: true
  sync:
    enabled: true
  transport:
    discovery: static
    workers:
      - node-id: worker-1 # 必须与该 Worker 的 zeta.worker.node-id 一致
        address: worker:9090 # Compose 服务名；跑在宿主机上时用 localhost:9090
      - node-id: worker-2 # 需启用 `--profile cluster`
        address: worker-2:9090 # 宿主机跑 App 用 localhost:9091
```

### 3. 部署 Worker 集群

Worker 负责聚合全集群上报流量、维护滑动窗口并执行规则判定，同时承担实例间心跳与同步转发。提供四种部署方式：

#### 方式 A：Docker Compose（推荐本地与快速验证）

```bash
# 镜像打包依赖已构建的 Worker JAR；源码构建需 JDK 21+（镜像运行 17+）
# 发行包已含 worker/target/ 与 .env：只执行 compose 那一行
mvn clean package -pl worker -am
docker compose -f worker/docker-compose.yml up -d --build
```

- 对外暴露流通信端口 `9090`，管理端口 `8080` 仅限容器内部访问。
- 将 `worker/.env` 中的 `ZETA_APP_NAME` 设为与 App 相同的 `zeta.app-name`。
- Compose 默认将 `ZETA_WORKER_NODE_ID` 固定为 `worker-1`，需与 App 静态配置中的 `workers[].node-id` 保持一致。
- `docker compose -f worker/docker-compose.yml --profile cluster up -d` 追加第二台 Worker（`worker-2`，宿主端口 `9091`，独立 epoch 卷）。
- `worker_epoch` / `worker_epoch_2` 保存重启代际：`down` 保留，`down -v` 会删除。

#### 方式 B：独立 Docker 容器

```bash
docker run -d --name zeta-worker \
  -p 9090:9090 \
  -e ZETA_WORKER_ENABLED=true \
  -e ZETA_APP_NAME=order \
  -e ZETA_WORKER_NODE_ID=worker-1 \
  -e ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch \
  -v zeta_worker_epoch:/var/lib/zeta \
  ghcr.io/hyshmily/zeta-worker:2.0.0
```

> [!WARNING]
> 生产环境务必显式配置稳定的 `ZETA_WORKER_NODE_ID` 并挂载持久卷保存 `epoch` 文件。若未指定节点 ID，Worker 会回退尝试 `INSTANCE_ID`，最终每次重启随机生成，导致静态配置的 App 无法匹配且重启代际（Epoch）持久化失效。

#### 方式 C：Kubernetes StatefulSet

```bash
kubectl apply -f worker/kubernetes.yaml
```

清单会在 `order` 命名空间内创建 Namespace、ConfigMap（`zeta-worker-config`）、Headless Service、StatefulSet、PodDisruptionBudget 以及 NetworkPolicy：

- **部署前提**：`image:` 要能被集群拉取（GHCR 上的镜像公开可拉）；`epoch-*` PVC 需要默认 StorageClass；CNI 需支持 NetworkPolicy，且把 `app: order` 换成 App 标签。
- **命名空间**：对象里的 `order`、`kubernetes.io/metadata.name` 选择器和 App 的 `dns.service` 要一起改。
- **为何使用 StatefulSet**：每副本需要稳定 node id（取 `metadata.name`）和独立 epoch 卷；`discovery: dns` 下扩容不用改 App。
- **扩缩容**：`kubectl -n order scale statefulset/zeta-worker --replicas=3`（缩容用同一条命令）；新 Pod 为 `zeta-worker-<n>` 并带独立 epoch PVC，缩掉的序号保留 PVC 直到手动删除，静态列表需增删条目（DNS 自动跟随）。
- **改规则**：规则在 ConfigMap（挂载 `/etc/zeta`，经 `SPRING_CONFIG_ADDITIONAL_LOCATION` 加载），改完滚动重启即可，无需重建镜像：

```bash
kubectl -n order edit configmap zeta-worker-config
kubectl -n order rollout restart statefulset/zeta-worker
```

#### 方式 D：在 JVM 上直接运行 Worker JAR

模块打出来的是可执行 jar——类在 `BOOT-INF/` 下，不能作为库依赖引入。构建后可用外部配置文件覆盖默认值（没有该文件也能启动）：

```bash
# 构建需 JDK 21+；jar 运行在 17+
mvn clean package -pl worker -am
java -jar worker/target/zeta-worker-2.0.0.jar --spring.config.additional-location=optional:file:/etc/zeta/
```

`/etc/zeta/application.yml`（包内配置已开启 Worker；完全不配置 `detection.defaults.*` 时使用内置兜底规则 `hot-qps: 1000`、低于 100 QPS 持续 30s 即冷却；一旦写了 `detection.defaults` 下的任意键，兜底规则整体失效，该块必须写全）：

```yaml
zeta:
  app-name: order # 必须与 App 的 zeta.app-name 一致
  report:
    enabled: false # 纯 Worker 节点不执行上报
  worker:
    enabled: true
    node-id: worker-1 # 稳定节点 ID，同时用于派生默认 epoch 文件名
    epoch-file: /var/lib/zeta/epoch # 必须跨重启保留
    detection:
      defaults: # 开启检测时 defaults（hot-qps + cool）必须配置完整
        hot-qps: 1000
        cool:
          strategy: COOL_FOR_LOW_QPS
          cool-qps: 100
          low-qps-for: 30s
  transport:
    port: 9090
    max-inbound-message-bytes: 8388608
    outbound-queue: 256
    outbound-queue-bytes: 1048576 # 单会话同步队列载荷字节上限
    keep-alive-time: 30s # 必须与 App 侧保持一致
```

> [!NOTE]
> Worker 发行包默认仅暴露 `health` 端点。如需开启只读的检测诊断视图 `/actuator/hotkey-worker`，需在 `management.endpoints.web.exposure.include` 中加入 `hotkeyworker`，并配置路径映射 `management.endpoints.web.path-mapping.hotkeyworker: hotkey-worker`（Spring Boot 3.5 要求端点 ID 为纯字母数字）。

### 4. 部署验证

按以下三步确认 App 与 Worker 链路；每段同时给出 Compose 与 Kubernetes 命令。

1. **确认 Worker 流端口已监听**（同时确保 App 所在网络与 NetworkPolicy 放行 TCP `9090`）：
   ```bash
   # Docker Compose
   docker compose -f worker/docker-compose.yml logs worker | grep "stream endpoint listening"
   # Kubernetes
   kubectl -n order logs statefulset/zeta-worker | grep "stream endpoint listening"
   ```
2. **确认 App 已收到 Worker 心跳**：
   ```bash
   # 查的是 App 的管理端口，不是 Worker 的
   curl -s localhost:8080/actuator/hotkey | jq '.worker'
   ```
   正常情况下 `health` 应为 `healthy`，`msSinceLastAnyHeartbeat` 接近 `1000`。若为 `-1`，请依次排查 `zeta.transport.*` 连通性（发现方式、Worker `address`）、`zeta.app-name` 是否与 Worker 租户一致，以及 Worker 进程是否存活。心跳由下行分发器直接写入健康视图，与 `zeta.worker-listener.enabled` 无关，该开关只决定是否消费 `TAG_DECISION` 与 `TAG_HOT_SNAPSHOT`。
3. **确认 Worker 已收到上报流量**（先暴露 `hotkeyworker`：`MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,hotkeyworker`）：
   ```bash
   # 未配 path-mapping 时的默认路径；配置后为 /actuator/hotkey-worker
   # Docker Compose
   docker compose -f worker/docker-compose.yml exec worker curl -fsS 'localhost:8080/actuator/hotkeyworker?key=user:42'
   # Kubernetes
   kubectl -n order exec zeta-worker-0 -- curl -fsS 'localhost:8080/actuator/hotkeyworker?key=user:42'
   # 多副本时该 key 可能落在其他 Worker，windowSum 为 0 请查其他副本
   ```
   若 `windowSum` 为正数，或在持续流量下 `hot` 变为 `true`，即表明全链路已贯通。详细字段见 [监控指南 §4](docs/MONITOR.zh.md#4-worker-检测诊断actuatorhotkey-worker)。

## 声明式注解

Zeta 提供与 Spring Cache 风格贴近、但语义更严谨的声明式注解体系：

| 注解              | 作用目标                 | 核心语义                                                                                                                                        |
| ----------------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `@ZetaCached`     | 方法、注解类型           | 读穿透：命中直接返回，未命中执行一次并缓存非 `null` 结果。`condition` 在 Key 解析前生效；`Optional<T>` 自动拆包存储领域值。                     |
| `@ZetaPut`        | 方法、注解类型           | 写穿透：先执行方法体再缓存非 `null` 结果。支持在 Key 中引用 `#result`（方法体返回后求值）；默认开启 `sync = true` 向对端广播失效。              |
| `@ZetaInvalidate` | 方法、注解类型（可重复） | 缓存失效：默认方法体返回后执行（可用 `#result`）；`beforeInvocation = true` 改为前置失效。支持 `eachKey` 批量展开与 `allEntries` 清空命名空间。 |

> [!NOTE]
> 单个方法上只能声明一种读/写/失效动词（`@ZetaCached`、`@ZetaPut`、`@ZetaInvalidate` 互斥），但 `@ZetaInvalidate` 可在同一方法上重复声明多个。

### 组合注解

支持使用 `@AliasFor` 封装业务语义注解，效果与直接标注等价：

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@ZetaCached(cache = "dict", hardTtl = "3600000", softTtl = "-1")
public @interface DictCached {
  @AliasFor(annotation = ZetaCached.class, attribute = "key")
  String key() default "";
}
```

### `@ZetaCached` 常见用法

```java
// 1. 默认组合 Key、配置占位符与 SpEL 上下文变量
@Service
public class CatalogService {

  // cache / hardTtl / softTtl 均支持 ${...} 占位符（启动期一次性解析）
  // 省略 key 时按 DefaultKey 规范编码全部参数（区分类型、Set 排序、数组按内容编码）
  @ZetaCached(cache = "${app.cache.catalog:catalog}", hardTtl = "${app.cache.catalog-ttl:120000}")
  public PageResult<Product> listProducts(Long categoryId, Set<String> tags, int page) {
    return productRepository.findByCategory(categoryId, tags, page);
  }

  // 支持 #root.methodName、#root.args、#root.target、#root.targetClass 以及位置变量 #p0(#a0)
  @ZetaCached(cache = "catalog_views", key = "#root.methodName + ':' + @tenantContext.current() + ':' + #p0")
  public ProductView view(Long productId) {
    return productRepository.findView(productId);
  }
}

// 2. 软过期（Stale-While-Revalidate）+ 动态 TTL
@Service
public class OrderReadService {

  // softTtl = 10s：软过期后立即返回陈旧值，并在后台合并执行单次刷新
  // hardTtl 支持动态表达式：仅在未命中或刷新时求值，L1 命中路径零开销
  // 注意：后台刷新通过反射直接调用目标方法，不经过事务/安全等外层切面；依赖请求态的方法请勿配置 softTtl
  @ZetaCached(cache = "orders", key = "#orderId", softTtl = "10000", hardTtl = "#isVip ? 120000 : 60000")
  public Order getOrder(String orderId, boolean isVip) {
    return orderRepository.findById(orderId);
  }
}

// 3. 前置条件绕过与后置结果否决
@Service
public class OrderGuardService {

  // condition 在 Key 求值前执行：orderId 为 null 时直接透传执行方法体，不触发空 Key 异常
  // unless 在方法返回非 null 后求值（#result 为拆包后的领域值）：为 true 时正常返回但不写入 L1
  // null 返回值天然不缓存，无需在 unless 中重复判断 #result == null
  @ZetaCached(
    cache = "orders",
    key = "#orderId",
    condition = "#orderId != null && !#bypass",
    unless = "#result.status == 'PENDING'"
  )
  public Order getOrder(String orderId, boolean bypass) {
    return orderRepository.findById(orderId);
  }
}

// 4. PLAIN 编码 + 自注册后台预热 Loader（同一命名空间至多声明一个）
// 格式只需配置一次：zeta.local.key-formats.products=PLAIN
@Service
public class ProductWarmReadService {

  // selfWarmLoader = true：启动期自动将本方法绑定为 "products" 的后台加载器
  // 约束：Key 必须可逆（无参常量 / 单标量参数）、禁止配置 condition、unless 仅允许读取 #result、预热需静态 TTL
  // 若方法上存在事务或安全切面，启动期会输出 WARN 提示，此类场景建议改用 ZetaWarmConfigurer 注册
  @ZetaCached(
    cache = "products",
    key = "#id",
    prewarm = HeatTrigger.Option.CLUSTER,
    keepWarm = HeatTrigger.Option.ANY,
    selfWarmLoader = true
  )
  public Product getProduct(Long id) {
    return productRepository.findById(id).orElse(null);
  }
}
```

### `@ZetaPut` 常见用法

```java
@Service
public class AccountWriteService {

  // 1. 插入后按自增主键回写，并支持动态 TTL 与结果否决
  // Key 中引用 #result 时会在方法体返回后求值；unless 为 true 或 #result.id 为 null 时跳过写入
  // sync = true（默认）：本地写入新值，并向对端实例广播带版本的 INVALIDATE（不传输值，支持永久 hardTtl）
  @ZetaPut(
    cache = "accounts",
    key = "#result.id",
    unless = "#result.status != 'ACTIVE'",
    hardTtl = "#result.isVip() ? 3600000 : 600000",
    softTtl = "30000"
  )
  public Account createAccount(AccountDraft draft) {
    Account account = new Account(draft.getUsername(), draft.getEmail());
    accountRepository.insert(account);
    return account;
  }

  // 2. 仅本地写入：sync = false 不发送跨节点广播
  // Optional<T> 自动拆包写入底层对象；Optional.empty() 跳过写入
  @ZetaPut(
    cache = "user_sessions",
    key = "#token",
    condition = "#token != null",
    sync = false,
    hardTtl = "1800000",
    softTtl = "-1"
  )
  public Optional<UserSession> refreshLocalSession(String token) {
    return sessionClient.fetchRemoteSession(token);
  }
}
```

### `@ZetaInvalidate` 常见用法

```java
// 1. 前置失效、批量展开与清空命名空间
@Service
public class InventoryWriteService {

  // beforeInvocation = true：方法体执行前立即删除（不受事务 afterCommit 延迟影响，不可引用 #result）
  @ZetaInvalidate(cache = "inventory", key = "#skuId", beforeInvocation = true, scope = InvalidatePolicy.Scope.BOTH)
  public void deductStock(Long skuId, int quantity) {
    inventoryRepository.decrease(skuId, quantity);
  }

  // eachKey = true：展开数组或 Iterable 批量失效（单次上限 1024 个元素，必须显式声明 key）
  @ZetaInvalidate(cache = "inventory", key = "#skuIds", eachKey = true, condition = "#skuIds != null")
  public void deleteAll(long[] skuIds) {
    inventoryRepository.deleteAll(skuIds);
  }

  // allEntries = true：清空整个命名空间，与 key / eachKey 互斥
  @ZetaInvalidate(cache = "inventory", allEntries = true)
  public void rebuildInventory() {
    inventoryRepository.rebuild();
  }
}

// 2. 可重复声明 + 后置安全导航 + 仅清远端副本
@Service
public class ConfigWriteService {

  // 后置失效（默认）：方法抛异常时不触发删除；#result?.configKey 容忍 null 返回（解析为 null 时静默跳过）
  // scope = REMOTE：保留本机缓存，仅通知对端节点丢弃旧副本
  @ZetaInvalidate(
    cache = "config",
    key = "#result?.configKey",
    condition = "#result != null && #result.published",
    scope = InvalidatePolicy.Scope.REMOTE
  )
  @ZetaInvalidate(
    cache = "config_by_group",
    key = "#result != null ? #result.groupCode : #form.groupCode",
    scope = InvalidatePolicy.Scope.BOTH
  )
  public ConfigItem updateConfig(ConfigUpdateForm form) {
    return configRepository.update(form);
  }
}
```

## 编程式 API 与数据加载器

### 门面接口 `Zeta`

注入 `Zeta` Bean 即可调用完整编程式接口：

- **数据面**：`get` / `getAll`、`put` / `putAll`、`invalidate`（单个或批量）/ `clearNamespace` / `clearPrefix` / `clearAll`、`refresh` / `refreshAll`、`peek`、`tag` / `tagAll`。
- **诊断与底层逃生口**：`isCacheAvailable()`、`warmPolicies()`、`stats()`（L1 统计）、`detector()`（本地 Top-K 查询）、`unsafe()`（直访底层 Caffeine 表）。

### `CacheLoader` SPI

Zeta 不内置数据库或 RPC 客户端，所有回源、后台刷新、预热与对端 `REFRESH` 均通过 `io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader<K, V>` 接入：

| 方法                       | 职责与调用时机                                        | 默认行为    |
| -------------------------- | ----------------------------------------------------- | ----------- |
| `V load(K key)`            | 前台读未命中时调用                                    | 抽象方法    |
| `V reload(K key)`          | 后台刷新 / 预热 / 对端 `REFRESH` 调用（脱离原调用栈） | 委托 `load` |
| `boolean isCacheable(V v)` | 写入 L1 前的准入判断（`null` 永不缓存且不回调本方法） | 返回 `true` |

```java
CacheLoader<String, User> userLoader = new CacheLoader<>() {
  @Override
  public User load(String key) {
    // 前台未命中：启用 callerRunsLoader 时在原调用栈执行，可访问调用方事务或安全上下文
    return userRepository.findByKey(key);
  }

  @Override
  public User reload(String key) {
    // 后台刷新 / 预热 / 对端 REFRESH：必须无状态且线程安全
    // 返回 null 表示本次不替换，旧条目继续服务直至 hardTtl 到期，避免将可用值刷成未命中
    return userReadOnlyRepository.findSnapshotByKey(key);
  }

  @Override
  public boolean isCacheable(User value) {
    // 返回 false 时仍返回给本次调用方，但不落入 L1；切勿在此处执行阻塞 I/O
    return !value.isPlaceholder() && value.isActive();
  }
};

User user = zeta.get("user:1", userLoader);
```

**当未注册命名空间 Loader 时的降级行为**：

| 框架组件                              | 已注册 Loader                                            | 未注册 Loader                                                                                                                      |
| ------------------------------------- | -------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| `HotKeyHandler` 预热                  | 异步加载缺值，并为已驻留条目开启续鲜；连接快照只开启续鲜 | 跳过预热；HOT 仍正常触发 `HotKeyListener`                                                                                          |
| `CacheSyncListener`（对端 `REFRESH`） | 异步回源并更新 L1                                        | 降级为按版本本地失效（除非配置了全局 `fallbackLoader`），下次读取时回源                                                            |
| `SyncPolicy.settle`                   | 可改写回源结果后再落 L1                                  | 不会进入此步骤（未配任何 Loader 时直接按 `VALUE_NOT_FOUND` 失效）；若命中 `fallbackLoader` 则按原样写入（仍受 `isCacheable` 约束） |

### 编程式预热注册（`ZetaWarmConfigurer`）

除注解 `selfWarmLoader = true` 外，还可通过实现 `ZetaWarmConfigurer` Bean 在启动期统一注册各命名空间的 Loader 与预热/续鲜策略。所有 Configurer 执行完毕后注册表即冻结，不再接受运行时变更：

```java
@Configuration
public class WarmConfiguration {

  @Bean
  ZetaWarmConfigurer warmConfig(UserRepository userRepo, QuoteFeed quoteFeed, GenericSource fallbackSource) {
    return (registry) -> {
      // 1. 类型化命名空间：框架自动按 Key 类型反解物理 Key，Loader 直接接收 Long
      // Key 格式由配置 zeta.local.key-formats.<name> 指定，未配置时使用全局默认（TYPED）
      registry
        .namespace("users", Long.class)
        .cacheLoader(
          new CacheLoader<Long, User>() {
            @Override
            public User load(Long id) {
              return userRepo.findById(id);
            }

            @Override
            public boolean isCacheable(User user) {
              return user.isActive();
            }
          }
        )
        .prewarm(HeatTrigger.CLUSTER) // OFF | LOCAL | CLUSTER | ANY
        .keepWarm(HeatTrigger.ANY) // 与 softTtl 独立，需显式开启
        .register();

      // 2. 原始 Key 命名空间：Loader 直接接收完整物理 Key，适合自定义解析或 PLAIN 多形态 Key
      // 若配置 zeta.local.key-formats.quotes=PLAIN，则物理 Key 以 "quotes:" 开头
      registry
        .namespaceRaw("quotes")
        .loader((physicalKey) -> quoteFeed.snapshot(physicalKey.substring("quotes:".length())))
        .prewarm(HeatTrigger.ANY)
        .keepWarm(HeatTrigger.CLUSTER)
        .register();

      // 3. 全局兜底 Loader：仅对未归属任何已注册命名空间的 Key 生效（如动态多租户前缀）
      registry.fallbackLoader(fallbackSource::load);
    };
  }
}
```

| 注册方法                    | Loader 接收参数        | 适用场景                                        |
| --------------------------- | ---------------------- | ----------------------------------------------- |
| `.namespace(name, K.class)` | 反解后的逻辑 Key (`K`) | 单一可逆标量 Key（`Long`、`String`、`UUID` 等） |
| `.namespaceRaw(name)`       | 完整物理 Key（含前缀） | PLAIN 多形态 Key 或自定义格式解析               |
| `.fallbackLoader(loader)`   | 完整物理 Key           | 动态多租户前缀等未注册命名空间                  |

> [!IMPORTANT]
> `.loader(Function)` 与 `.cacheLoader(CacheLoader)` 二选一；每个命名空间至多绑定一个 Loader（与 `@ZetaCached(selfWarmLoader = true)` 互斥）。Key 格式统一由 `zeta.local.key-formats.<name>` 声明，重复注册同一命名空间会在启动期直接报错。

## 扩展点与事件监听

### 观测热度租约与同步终态（只读监听）

`HotKeyListener` 与 `SyncHook` 均通过 Spring `@Bean` 注册，支持同时注册多个。框架会自动隔离单个回调抛出的异常，不会阻断按 Key 保序的分发线程。

```java
@Configuration
public class ZetaObserverConfiguration {

  // 监听 Worker 热度租约的完整生命周期
  @Bean
  public HotKeyListener heatLifecycleMonitor(MeterRegistry metrics) {
    return new HotKeyListener() {
      @Override
      public void onHot(WorkerDecision decision, boolean newlyHot) {
        // newlyHot == false 表示对已有活跃租约的续租广播
        if (newlyHot) {
          metrics.counter("zeta.hot.granted", "worker", decision.stamp().decisionNodeId()).increment();
        }
      }

      @Override
      public void onCool(HeatLease lease, HeatLease.EndReason reason) {
        // 终止原因：COOL（集群冷却）、INCARNATION_DEAD（Worker 宕机/重启）、EVICTED（租约表容量淘汰）
        metrics.counter("zeta.hot.ended", "reason", reason.name()).increment();
      }

      @Override
      public void onHotSkipped(WorkerDecision decision, DecisionSkipReason reason) {
        log.debug("HOT skipped key={} reason={}", decision.cacheKey(), reason);
      }

      @Override
      public void onCoolSkipped(WorkerDecision decision, DecisionSkipReason reason) {
        log.debug("COOL skipped key={} reason={}", decision.cacheKey(), reason);
      }
    };
  }

  // 监听跨节点同步终态：每条经分发器处理的事件恰好命中以下五个回调之一
  @Bean
  public SyncHook syncAuditHook(MeterRegistry metrics) {
    return new SyncHook() {
      @Override
      public void afterValueApplied(SyncEvent event, EntryView entry) {
        metrics.counter("zeta.sync.applied", "type", event.type().name()).increment();
      }

      @Override
      public void afterValueDegraded(SyncEvent event, SyncSkipReason reason) {
        metrics.counter("zeta.sync.degraded", "reason", reason.name()).increment();
      }

      @Override
      public void afterInvalidate(SyncEvent event) {
        metrics.counter("zeta.sync.invalidated").increment();
      }

      @Override
      public void afterClear(List<SyncEvent> clears, int affectedEntries) {
        // 一批 clear 合并为单次表扫描，仅回调一次
        log.info("Sync clear applied: batches={}, removed={}", clears.size(), affectedEntries);
      }

      @Override
      public void onSkipped(SyncEvent event, SyncSkipReason reason) {
        metrics.counter("zeta.sync.skipped", "reason", reason.name()).increment();
      }
    };
  }
}
```

**回调触发时机速查**：

| 扩展接口         | 回调方法                          | 触发条件与枚举值                                                                                                                                                                                                                      |
| ---------------- | --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HotKeyListener` | `onHot(decision, newlyHot)`       | 有效 HOT 租约授予（重复续租广播时 `newlyHot` 为 `false`）                                                                                                                                                                             |
| `HotKeyListener` | `onCool(lease, reason)`           | 活跃 HOT 租约终止：`COOL`、`INCARNATION_DEAD`、`EVICTED`                                                                                                                                                                              |
| `HotKeyListener` | `onHotSkipped(decision, reason)`  | HOT 被拒绝：`VERSION_STALE`、`COVERED_BY_NEWER_DECISION`、`INCARNATION_DEAD`                                                                                                                                                          |
| `HotKeyListener` | `onCoolSkipped(decision, reason)` | COOL 被拒绝：`VERSION_STALE`、`GHOST_COOL`、`COVERED_BY_NEWER_DECISION`、`INCARNATION_DEAD`                                                                                                                                           |
| `SyncHook`       | `afterValueApplied`               | 对端 `REFRESH` 回源成功并写入 L1                                                                                                                                                                                                      |
| `SyncHook`       | `afterValueDegraded`              | 值同步降级为本地失效：`VALUE_NOT_FOUND`、`VALUE_DECLINED_BY_LOADER`、`DEGRADED_TO_INVALIDATE`、`ABSENT_NOT_PREWARMABLE`、`TTL_NOT_PREWARMABLE`、`REFRESH_REJECTED`、`REFRESH_SUPPRESSED_BREAKER`、`REFRESH_TIMEOUT`、`REFRESH_FAILED` |
| `SyncHook`       | `afterInvalidate`                 | 对端 `INVALIDATE` 已应用                                                                                                                                                                                                              |
| `SyncHook`       | `afterClear`                      | 批量 clear 合并扫描完成                                                                                                                                                                                                               |
| `SyncHook`       | `onSkipped`                       | 同步事件未生效：`VERSION_STALE`、`INVALIDATION_TOMBSTONE`、`COVERED_BY_NEWER_EVENT`、`POLICY_REJECTED`、`POLICY_FAILED`                                                                                                               |

---

### 自定义热度动作与同步策略（替换默认实现）

通过暴露 `HotKeyHandler` 或 `SyncPolicy` Bean，可接管默认的热度响应动作或同步准入逻辑（自动配置使用 `@ConditionalOnMissingBean` 兜底，每类仅生效一个 Bean）。框架依然负责租约排序、版本/墓碑守卫、批次归约以及终态回调，业务只需专注策略判定。

```java
@Configuration
public class ZetaStrategyConfiguration {

  // 注意：运行在按 Key 保序的分发线程上，禁止执行同步阻塞 I/O
  @Bean
  public HotKeyHandler customHotKeyHandler(FlashSaleLoader flashSaleLoader) {
    return new HotKeyHandler() {
      @Override
      public void onHot(HotKeyContext context) {
        if (!context.newlyHot()) {
          return; // 同一租约的重复广播不是新的热事件
        }
        EntryView entry = context.entry();
        if (entry != null && entry.isLive()) {
          // 已有活跃条目，但已软过期或临近硬过期：立即异步续鲜，再武装周期续鲜
          if (entry.softExpired() || entry.remainingHardMs() < 3_000L) {
            context.renew();
          }
          context.armKeepWarm();
          return;
        }
        // 连接快照不做全量冷预热，避免启动风暴
        if (context.fromSnapshot()) {
          return;
        }
        if (context.inNamespace("flash")) {
          // 动态 TTL：使用本次调用已知的时长写入。Loader 收到物理 key；
          // rawKey() 是业务 Loader 需要的解码后 key。
          context.prewarm((key) -> flashSaleLoader.load(context.rawKey()), 30_000L, 10_000L);
          return;
        }
        context.prewarm(); // 命名空间预热策略 + 静态 TTL
      }

      @Override
      public void onCool(HotKeyContext context) {
        context.cancelKeepWarmIfCold();
        // 只有本机确实持有过租约时 endedLease() 才非空；纯 COOL 墓碑写入返回 null
        HeatLease ended = context.endedLease();
        if (ended != null) {
          auditCool(context.namespace(), ended.rawKey(), ended.ageMs(), context.endReason());
        }
      }
    };
  }

  @Bean
  public SyncPolicy customSyncPolicy() {
    return new SyncPolicy() {
      @Override
      public SyncAdmission admit(SyncEvent event, @Nullable EntryView current) {
        // clear 事件中 current 恒为 null；affectsNamespace() 自动处理整表清空与前缀清空的重叠判定
        if (event.isClear()) {
          return event.affectsNamespace("users") ? SyncAdmission.PROCEED : SyncAdmission.SKIP;
        }
        // orders 命名空间拒绝跨节点回源，改为直接本地失效
        if (event.isValue() && "orders".equals(event.namespace())) {
          return SyncAdmission.INVALIDATE_LOCAL;
        }
        return "users".equals(event.namespace()) ? SyncAdmission.PROCEED : SyncAdmission.SKIP;
      }

      @Override
      public SyncValueAction settle(SyncEvent event, Object resolvedValue, @Nullable EntryView current) {
        // 仅在 REFRESH 回源成功后执行；框架写入前会再次校验版本、墓碑与 isCacheable
        if (resolvedValue instanceof User user) {
          if (user.deletedAt() != null) {
            return SyncValueAction.INVALIDATE; // 软删除降级为按版本本地失效
          }
          if (!user.isComplete() && EntryView.isLive(current)) {
            return SyncValueAction.SKIP; // 保留本地未过期的完整副本
          }
          return SyncValueAction.apply(user.masked());
        }
        return SyncValueAction.apply(resolvedValue);
      }
    };
  }
}
```

**`SyncAdmission` 与 `SyncValueAction` 语义对照**：

| 准入决策 (`SyncAdmission`) | `REFRESH`                                          | `INVALIDATE`                      | `INVALIDATE_ALL` / `INVALIDATE_PREFIX`     |
| -------------------------- | -------------------------------------------------- | --------------------------------- | ------------------------------------------ |
| `PROCEED`                  | 触发回源，成功后交由 `settle` 决定                 | 按版本驱逐本地条目                | 记录水位并参与合并扫描                     |
| `INVALIDATE_LOCAL`         | 跳过回源，降级本地失效（`DEGRADED_TO_INVALIDATE`） | 等效 `PROCEED`（本身即删除）      | 等效 `PROCEED`（本身即本地扫描）           |
| `SKIP`                     | 保持条目不变（`POLICY_REJECTED`）                  | 保持条目不变（`POLICY_REJECTED`） | 该条 clear 不参与扫描（`POLICY_REJECTED`） |

| 值处理决策 (`SyncValueAction`) | 生效行为                                                           |
| ------------------------------ | ------------------------------------------------------------------ |
| `SyncValueAction.apply(val)`   | 按事件版本写入，写入前复检守卫与 `isCacheable`；被拒绝时降级为失效 |
| `SyncValueAction.INVALIDATE`   | 丢弃回源值，按版本本地失效（`DEGRADED_TO_INVALIDATE`）             |
| `SyncValueAction.SKIP`         | 保持本地常驻条目不变（`POLICY_REJECTED`）                          |

> [!NOTE]
> `admit` 仅对归约后的生效事件调用一次（被覆盖的旧消息直接报告 `COVERED_BY_NEWER_EVENT`），且版本/墓碑预检先于策略执行。若策略抛出异常或返回 `null`，框架统一按 `POLICY_FAILED` 结算，确保每条事件恰好触发一次 `SyncHook` 终态回调。

## 监控与文档导航

Zeta 同时提供 **Actuator 诊断端点**（`/actuator/hotkey`、`/actuator/hotkeyring`、`/actuator/hotkey-worker`）与 **Micrometer 指标**。设置 `zeta.monitor.redact-keys=true` 可将业务 Key 渲染为进程内令牌而非明文。

- 完整配置项、默认值、校验规则与调优建议：[配置参考（CONFIG.zh.md）](docs/CONFIG.zh.md)
- 端点请求示例、返回字段详解与全量指标说明：[监控指南（MONITOR.zh.md）](docs/MONITOR.zh.md)

## 致谢与许可

Zeta 的设计受到京东 [hotkey](https://gitee.com/jd-platform-opensource/hotkey) 项目启发，部分算法实现参考了 [Aegis](https://github.com/go-kratos/aegis) 与 [neural](https://github.com/yu120/neural/tree/master)。

本项目基于 [Apache License 2.0](LICENSE) 开源。
