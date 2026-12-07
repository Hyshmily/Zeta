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

**Zeta** 是一个面向 Spring Boot 的**本地优先（Local-First）**、基于直连 `gRPC` 的多实例 L1 缓存与实时热点治理框架。

无需引入 `Redis`、`ZooKeeper` 或消息队列（`Broker`）。只需引入 `Starter` 并部署轻量级 `Worker` 节点，即可在不预先注册任何 Key 的前提下，自动获得**进程内内存级读延迟、端到端实时热点检测、按策略自动预热与后台异步主动刷新，以及多实例缓存一致性**能力。

框架支持将各实例的本地热点访问计数按潮汐节拍汇总上报至独立部署的 Worker 集群；Worker 识别并跟踪全集群热点后，将 `HOT` / `COOL` 决策广播至同租户下的所有应用实例。收到 `HOT` 广播（授予热度租约）后，满足命名空间策略的实例会自动异步预热缺失数据，并为驻留条目开启后台主动刷新（Keep-Warm）任务——在临近过期前异步从数据源合并回源加载新值，从而将刷新开销完全移出前台请求路径，**在不阻塞业务线程的前提下保持热点数据新鲜**，并**显著减少同 Key 重复回源请求**（调度周期由配置控制）；收到 `COOL` 广播（结束热度租约）后，按命名空间策略自动取消对应的主动刷新调度任务。

同时，Zeta 通过扩展点（`HotKeyHandler` / `HotKeyListener`、`SyncPolicy` / `SyncHook`）将控制权交还给业务：你可以自定义收到 Worker 热点决策广播后的预热、主动刷新与可观测逻辑，也可以接管跨实例缓存同步广播的消费与降级策略。

> [!NOTE]
> Zeta `2.0.0` 需要 **Java 17+** 与 **Spring Boot 3.5.x**。

## 目录

- [核心特性](#核心特性)
- [核心机制与性能基准](#核心机制与性能基准)
- [快速开始](#快速开始)
- [编程式 API 与数据加载器](#编程式-api-与数据加载器)
- [声明式注解](#声明式注解)
- [扩展点与事件监听](#扩展点与事件监听)
- [监控与文档导航](#监控与文档导航)
- [致谢与许可](#致谢与许可)
- [配置参考（CONFIG.zh.md）](docs/CONFIG.zh.md)
- [监控指南（MONITOR.zh.md）](docs/MONITOR.zh.md)

## 核心特性

- **零外部中间件依赖**  
  不依赖 `Redis`、`ZooKeeper` 或 `MQ`。App 与 Worker 通过 gRPC（HTTP/2）直连，原生支持静态列表与 Kubernetes Headless Service（SRV 记录）DNS 服务发现。
- **零预注册的全链路热点治理**  
  无需提前声明热点 Key。流量进入后自动完成全集群热点识别、租约下发与冷却回收；新扩容或重连的 App 实例通过建连快照自动对齐当前热态。
- **防击穿、熔断降级与后台主动刷新（Keep-Warm）**  
  内置进程内单飞合并并发回源、按命名空间分片的滑动窗口熔断器、加载策略（软过期后台刷新 / 故障陈旧兜底），以及热点自动预热与自动后台主动刷新。
- **事务感知的多实例缓存同步**  
  跨实例广播 `INVALIDATE` 与 `REFRESH`。原生集成并支持 Spring 事务回滚。
- **Spring Boot 原生体验与可观测性**  
  提供 `@ZetaCached`、`@ZetaPut`、`@ZetaInvalidate` 注解与简洁的 `Zeta` 编程式门面；内置 Micrometer 指标、Spring Boot Actuator 诊断端点（`/actuator/hotkey`、`/actuator/hotkeyring`）及 Key 脱敏支持。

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

- **本地层（默认开启）**：所有 Key 读未命中均通过 `SingleFlight` 自动合并并发回源，降低数据源压力。同时，每个实例在本地进入前 N 的热点 Key 会被标记作为命名空间预热/主动刷新策略的本地信号，并对外输出可观测指标。
- **集群层（按需开启）**：各实例将聚合后的访问计数按一致性哈希环，经 `gRPC` 上行流路由至对应的 Worker 节点。Worker 为跟踪中的 Key 维护滑动窗口，触发配置规则后生成 `HOT` / `COOL` 决策并沿同一条 `gRPC` 连接的下行流广播至该租户下的全部在线的应用实例。

### 多节点缓存一致性

Zeta 不引入 `Paxos` / `Raft` 等共识协议，也不依赖外部 `MQ`，而是基于自定义的逻辑时钟与无载荷控制帧，复用 App 与 Worker 间的上下行 gRPC 流实现轻量级最终一致性：

1. **去中心化**：同步层内置时钟超前漂移防护，无需中心调度即可维持跨节点版本序可用。
2. **Spring 事务感知**：原生集成 Spring 事务。
3. **更低的网络通信**：所有实例间的广播会先进入本地缓冲区。发送实例间广播前会自动取消合并缓冲区中旧版本的待发广播，大幅减少网络通信和 `I/O` 开销。

### 性能基准

#### 本地热路径吞吐

`HotHitBenchmark`，Intel Ultra 9 285H，JDK 26：

| 操作场景                        |      聚合吞吐量 | 单线程平均耗时 | 路径说明                                                  |
| :------------------------------ | --------------: | -------------: | :-------------------------------------------------------- |
| `peek`（纯内存探测）            | **~123M ops/s** |      8.1 ns/op | Caffeine 查询 + 解包（纯本地基线）                        |
| `get`（L1 命中，单线程）        |  **~40M ops/s** |     25.3 ns/op | 完整热路径（含 TopK + Reporter，相对 `peek` 仅增 ~17 ns） |
| `get`（L1 命中，8 线程）        |  **~99M ops/s** |     80.8 ns/op | 完整热路径（8 线程并发聚合，均摊每线程 80.8 ns）          |
| `get`（L1 命中，1KB String 值） |  **~39M ops/s** |     25.9 ns/op | 完整热路径（堆内引用直返，零反序列化开销）                |

#### 集群控制面延迟

单机 2 App + 2 Worker（loopback，2 ms 状态轮询，不含跨机房 RTT），单位：ms：

<p align="left">
  <img src="docs/img/zeta_cluster_latency.png" alt="直连 gRPC 控制面的端到端传播延迟：同步写到对端失效 p50 7 ms / max 18 ms，REFRESH 到对端回源写入 p50 28 ms / max 58 ms，流量突发到双 App 获得 HOT 租约 p50 77 ms / max 122 ms" width="820">
</p>

| 触发事件 → 生效结果               | 样本数 (n) |    p50 | p90 | max | 说明                                               |
| :-------------------------------- | ---------: | -----: | --: | --: | :------------------------------------------------- |
| 同步写 → 对端本地副本失效         |         20 |  **7** |  17 |  18 | `INVALIDATE` 立即直发                              |
| `REFRESH` → 对端回源写入完成      |         20 | **28** |  45 |  58 | 含 `BroadcastBuffer` 50 ms 合批等待（均值 ~25 ms） |
| 流量突发 → 双 App 均获得 HOT 租约 |          8 | **77** | 122 | 122 | 含端侧潮汐上报 + Worker 滑窗判定与下发             |

#### 内存与 GC 占用

3 分钟分阶段 + 30 分钟长稳压测（实测 ~1.6k ops/s 持续读写与新 Key 创建，峰值 16 万跟踪 Key），JDK 21，G1，堆上限 App 256 MB / Worker 512 MB：

| 指标                                  |                         App |                                         Worker |
| :------------------------------------ | --------------------------: | ---------------------------------------------: |
| Zeta 类实例（idle）                   |                     0.11 MB |                                        0.03 MB |
| 单条缓存占用                          |                0.33–0.45 KB |                                              — |
| 单跟踪 Key 占用（12 / 76 / 268 字符） |                           — |                          0.14 / 0.16 / 0.36 KB |
| 增量占用（10k 缓存条 / 60k 跟踪 Key） |                     +3–4 MB |                                        +7.3 MB |
| 30 分钟稳态 live set                  |              33.3 → 33.5 MB | 47.0 / 50.3 / 77.4 MB（按 12 / 76 / 268 字符） |
| Young GC（30 分钟）                   | 29–30 次/分，p99 2.1–2.8 ms |                              每 10 分钟 0–1 次 |
| JVM CPU（30 分钟）                    |              0.37–0.44 core |                                 0.02–0.04 core |

## 快速开始

### I. 单机模式(单App,无Worker)接入

在 Spring Boot 项目中引入核心依赖即可启用本地缓存、单飞、本地热点检测与声明式注解：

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
  # 单机：不要引入 zeta-transport-grpc,默认的 dns 发现缺少 dns.service 会启动失败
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
      enabled: true # 预热与主动刷新总开关
      prewarm:
        # OFF | LOCAL | CLUSTER | ANY；单机模式在 LOCAL 与 ANY 下触发（全局默认适用于未显式声明策略的命名空间；启用的命名空间必须具备 Loader，且启用预热时须有静态 TTL）
        trigger: OFF # 预热触发策略
      keep-warm:
        # OFF | LOCAL | CLUSTER | ANY
        trigger: OFF # 主动刷新触发策略
```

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

### II. 1.集群模式接入部署App:

在单机依赖基础上追加 `gRPC` 传输模块：

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-transport-grpc</artifactId>
  <version>2.0.0</version>
</dependency>
```

App 提供两种部署方式：

#### 方式A：静态 Worker 列表

在物理机、虚拟机或 Docker Compose 环境中，切换为 `static` 模式，逐台列出 App 可达的 `host:port`：

```yaml
zeta:
  app-name: default # 租户隔离标识，必须与对应 Worker 完全一致
  report:
    enabled: true # 默认关闭；集群热点检测必须显式开启
  worker-listener:
    enabled: true # 接收 Worker 下发的 HOT/COOL 决策与心跳
  sync:
    enabled: true # 可选：开启跨实例 INVALIDATE / REFRESH 同步
  transport:
    discovery: static
    workers:
      - node-id: worker-1 # 必须与该 Worker 的 zeta.worker.node-id 一致
        address: worker:9090 # Compose 服务名；跑在宿主机上时用 localhost:9090
      - node-id: worker-2 # 需启用 `--profile cluster`
        address: worker-2:9090 # 宿主机跑 App 用 localhost:9091
```

#### 方式B：Kubernetes DNS 服务发现（默认）

在 Kubernetes 环境中，Worker 以 StatefulSet 部署，Pod 名称即节点 ID。App 只需指定 Headless Service 的全限定域名，即可自动发现扩缩容后的 Worker 节点：

```yaml
zeta:
  app-name: default # 租户隔离标识，必须与对应 Worker 完全一致
  report:
    enabled: true # 默认关闭；集群热点检测必须显式开启
  worker-listener:
    enabled: true # 接收 Worker 下发的 HOT/COOL 决策与心跳
  sync:
    enabled: true # 可选：开启跨实例 INVALIDATE / REFRESH 同步
  local:
    instance-id: ${HOSTNAME}-1 # 每副本唯一：版本戳节点 ID 取其 CRC32
  transport:
    discovery: dns # 默认值：定时解析 Headless Service SRV 记录
    dns:
      service: zeta-worker.demo.svc.cluster.local
      port-name: stream
      refresh-interval: 30s
```

### II. 2.集群模式接入部署Worker:

#### Worker 规则配置（适用于所有部署方式）

无论以 Docker Compose、独立容器、Kubernetes（ConfigMap 挂载至 `/etc/zeta`）还是直接运行 JAR 启动，Worker 包内已默认开启自身服务，且遵循同一套配置与兜底规则：

- **默认热点兜底规则（全有或全无）**：所有未命中 `detection.rules` 的 Key 均落入 `detection.defaults`。当**完全不配置** `zeta.worker.detection.defaults.*` 时，自动启用内置兜底（`hot-qps: 1000`，低于 `100 QPS` 持续 `30s` 冷却）；一旦通过配置文件或环境变量设置了该块下的**任意键**，内置兜底将整块关闭，必须按所选冷却策略写全对应字段。
- **外部配置示例**（如 `/etc/zeta/application.yml` 或 K8s ConfigMap 中的 `application.yml`，等效项也可通过环境变量注入）：

```yaml
zeta:
  worker:
    detection:
      defaults:
        hot-qps: 1000
        cool:
          strategy: COOL_FOR_LOW_QPS
          cool-qps: 100
          low-qps-for: 30s
```

完整配置项、默认值与启动期校验规则见[配置参考 §11 Worker 热点检测规则与冷却](docs/CONFIG.zh.md#11-worker-热点检测规则与冷却)。

> [!NOTE]
> Worker 默认仅暴露 `/actuator/health`。如需开启只读的检测诊断端点，在配置中放行 `hotkeyworker` 即可（默认访问 `/actuator/hotkeyworker`）。由于 Spring Boot Actuator 要求端点 ID 仅包含字母和数字，若希望使用 `/actuator/hotkey-worker` 路径，可额外补充 `path-mapping` 映射：
>
> ```yaml
> management:
>   endpoints:
>     web:
>       exposure:
>         include: health,hotkeyworker
>       path-mapping:
>         hotkeyworker: hotkey-worker # 可选：不配则直接访问 /actuator/hotkeyworker
> ```

Worker 提供四种部署方式：

| 方式                                                         | 适用环境            | 说明                                                     |
| :----------------------------------------------------------- | :------------------ | :------------------------------------------------------- |
| [A. Docker Compose](#方式-adocker-compose推荐本地与快速验证) | 本地 / CI 快速验证  | 一条命令拉起单台或双台 Worker，镜像与配置随仓库提供      |
| [B. 独立 Docker 容器](#方式-b独立-docker-容器)               | 已有容器运行时      | 逐台 `docker run`，node id 与 epoch 卷由启动参数显式指定 |
| [C. Kubernetes StatefulSet](#方式-ckubernetes-statefulset)   | Kubernetes 生产集群 | 稳定 Pod 名即 node id，配合 DNS 发现自动跟随扩缩容       |
| [D. 直接运行 Worker JAR](#方式-d直接运行-worker-jar)         | 物理机 / 虚拟机     | `java -jar` 启动，可用外部目录覆盖默认配置               |

#### 方式 A：Docker Compose（推荐本地与快速验证）

##### 启动I.

```bash
# 镜像打包依赖已构建的 Worker JAR；源码构建需 JDK 21+（镜像运行 17+）
# 发行包已含 worker/target/ 与 .env：只执行 compose 那一行
mvn clean package -pl worker -am
docker compose -f worker/docker-compose.yml up -d --build
```

默认会启动一台 Worker节点:

| 容器名称      | node id    | 宿主端口 | 容器内端口 | epoch 卷            | App 侧 `address`                             |
| :------------ | :--------- | :------- | :--------- | :------------------ | :------------------------------------------- |
| `zeta-worker` | `worker-1` | `9090`   | `9090`     | `zeta_worker_epoch` | `<host>:9090`（本机调试用 `localhost:9090`） |

```bash
docker compose -f worker/docker-compose.yml exec worker \
  curl -fsS http://localhost:8080/actuator/health
```

##### 启动II.

按设定的集群模式启动:

```bash
docker compose -f worker/docker-compose.yml --profile cluster up -d
```

该命令会默认启动两台 Worker 节点：

| 容器服务   | node id    | 宿主端口 | 容器内端口 | epoch 卷         | App 侧 `address`                           |
| :--------- | :--------- | :------- | :--------- | :--------------- | :----------------------------------------- |
| `worker`   | `worker-1` | `9090`   | `9090`     | `worker_epoch`   | `worker:9090`（宿主机 `localhost:9090`）   |
| `worker-2` | `worker-2` | `9091`   | `9090`     | `worker_epoch_2` | `worker-2:9090`（宿主机 `localhost:9091`） |

两台共享 `x-worker-environment` 中的租户配置，管理端口 `8080` 均不发布到宿主机，只在各自容器网络内可达；停止或 `down` 时同样要带 `--profile cluster`，否则 `worker-2` 会被跳过。

如需要启动第三台及其以上，在 compose 中复制一份 service 即可：

```yaml
worker-3:
  <<: *worker
  profiles: ["cluster"]
  ports:
    - "9092:9090"
  environment:
    <<: *worker-environment
    ZETA_WORKER_NODE_ID: worker-3
  volumes:
    - worker_epoch_3:/var/lib/zeta
```

#### 方式 B：独立 Docker 容器

```bash
docker run -d --name zeta-worker \
  -p 9090:9090 \
  -e ZETA_WORKER_ENABLED=true \
  -e ZETA_APP_NAME=default \
  -e ZETA_WORKER_NODE_ID=worker-1 \
  -e ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch \
  -v zeta_worker_epoch:/var/lib/zeta \
  ghcr.io/hyshmily/zeta-worker:2.0.0
```

| 容器名称      | node id    | 宿主端口 | 容器内端口 | epoch 卷            | App 侧 `address`                             |
| :------------ | :--------- | :------- | :--------- | :------------------ | :------------------------------------------- |
| `zeta-worker` | `worker-1` | `9090`   | `9090`     | `zeta_worker_epoch` | `<host>:9090`（本机调试用 `localhost:9090`） |

#### 方式 C：Kubernetes StatefulSet

清单默认在 `demo` 命名空间内创建 Namespace、ConfigMap（`zeta-worker-config`）、Headless Service、StatefulSet、PDB 与 NetworkPolicy。选用 StatefulSet 是为了给每个副本提供稳定的 `node-id`（取 `metadata.name`）和独立的 `epoch` 持久化卷；配合 `discovery: dns` 时扩缩容无需改 App。

**部署前核对：**

| 配置项   | 所在位置                            | 要求与修改说明                                                                                                                      |
| :------- | :---------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------- |
| 镜像地址 | `StatefulSet` (`image:`)            | 确保节点可拉取；私有仓库补充 `imagePullSecrets`                                                                                     |
| 租户标识 | `StatefulSet` env (`ZETA_APP_NAME`) | 必须与 App 侧 `zeta.app-name` 一致                                                                                                  |
| 持久化卷 | `volumeClaimTemplates` (`epoch-*`)  | 依赖集群默认 `StorageClass`（否则显式指定 `storageClassName`）                                                                      |
| 流量放行 | `NetworkPolicy` (`app: demo`)       | 需 CNI 支持；将 `app: demo` 替换为实际 App Pod 标签                                                                                 |
| 命名空间 | 清单 + App 配置                     | 替换 `demo` 须三处联动：清单 `Namespace`/各资源 `namespace`、`NetworkPolicy` 的 `kubernetes.io/metadata.name`、App 侧 `dns.service` |

**部署、扩缩容与改规则：**

```bash
# 1. 部署（按上表改完清单后执行）
kubectl apply -f worker/kubernetes.yaml

# 2. 扩缩容（新副本自动命名为 zeta-worker-<n> 并挂独立 PVC）
#    - 缩容会保留旧序号 PVC 以延续 epoch 单调递增，确认永久下线后再手动删除
#    - DNS 发现模式自动跟随；静态列表模式需同步增删 App 节点配置
kubectl -n demo scale statefulset/zeta-worker --replicas=3

# 3. 改配置与规则（ConfigMap 挂载至 /etc/zeta，经 SPRING_CONFIG_ADDITIONAL_LOCATION 加载，无需重建镜像）
kubectl -n demo edit configmap zeta-worker-config
kubectl -n demo rollout restart statefulset/zeta-worker
```

#### 方式 D：直接运行 Worker JAR

模块打出来的是可执行 JAR（类位于 `BOOT-INF/`，不能作为库依赖引入）。构建后可直接运行，也可通过外部目录覆盖默认配置（目录或文件不存在时同样可启动）：

```sh
# 构建需 JDK 21+；运行时需 JDK 17+
mvn clean package -pl worker -am
java -jar worker/target/zeta-worker-2.0.0.jar --spring.config.additional-location=optional:file:/etc/zeta/
```

```yaml
zeta:
  app-name: default # 租户隔离标识，必须与 App 的 zeta.app-name 一致
  report:
    enabled: false # 纯 Worker 节点不执行上报
  worker:
    enabled: true
    node-id: worker-1 # 稳定节点 ID，同时用于派生默认 epoch 文件名
    epoch-file: /var/lib/zeta/epoch # 必须跨重启保留
    detection:
      defaults: # 一旦出现任意键，hot-qps + cool 必须按策略写全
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

### III. 部署验证

1. **确认 Worker 流端口已监听**（确保 App 所在网络与 NetworkPolicy 放行 TCP `9090`）：

   ```bash
   # Docker Compose（服务名按 docker-compose.yml 实际定义调整）
   docker compose -f worker/docker-compose.yml logs worker | grep "stream endpoint listening"
   # Kubernetes（多副本默认只看单 Pod；查看全部副本可改用 -l app=zeta-worker）
   kubectl -n demo logs statefulset/zeta-worker | grep "stream endpoint listening"
   ```

2. **确认 App 已收到 Worker 心跳**（需确保 App 已暴露 `hotkey` 端点，且请求的是 **App 管理端口**而非 Worker 的 `8080`）：

   ```bash
   # 本地 / Docker Compose（按 App 实际管理地址替换）
   curl -s http://<app-host>:<app-mgmt-port>/actuator/hotkey | jq '.worker'
   # Kubernetes（在 App Pod 内执行或先 port-forward 至本地）
   kubectl -n demo exec <app-pod> -- curl -s localhost:8080/actuator/hotkey | jq '.worker'
   ```

   正常情况下 `health` 应为 `healthy`，`msSinceLastAnyHeartbeat` 保持在心跳周期内波动（通常 `0–1000+` ms）。若为 `-1`，请依次排查 `zeta.transport.*` 连通性（发现方式与 Worker 地址）、`zeta.app-name` 是否与 Worker 租户一致，以及 Worker 进程是否存活。心跳由下行通道直接写入健康视图，即使关闭 `zeta.worker-listener.enabled` 也会正常更新。

3. **确认 Worker 已收到上报流量**：先在 Worker 侧放行诊断端点（`MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,hotkeyworker`），再向 App 发起几次针对目标 Key（如 `user:42`）的读请求后查询：
   ```bash
   # 未配 path-mapping 时的默认路径；配置后为 /actuator/hotkey-worker
   # Docker Compose
   docker compose -f worker/docker-compose.yml exec worker curl -fsS 'localhost:8080/actuator/hotkeyworker?key=user:42'
   # Kubernetes
   kubectl -n demo exec zeta-worker-0 -- curl -fsS 'localhost:8080/actuator/hotkeyworker?key=user:42'
   # 多副本时该 Key 可能路由至其他 Worker；若 windowSum 为 0，请查询其余副本
   ```
   若 `windowSum` 大于 `0`，或在持续压测下 `hot` 变为 `true`，即表明全链路已贯通。详细字段见 [监控指南 §4](docs/MONITOR.zh.md#4-worker-检测诊断actuatorhotkey-worker)。

## 编程式 API 与数据加载器

### 门面接口 `Zeta`

注入 `Zeta` Bean 即可调用完整编程式接口。

### `CacheLoader` SPI

Zeta 不内置数据库或 RPC 客户端，所有前台回源、后台刷新、主动调用 `refresh`、预热与对端 `REFRESH` 均通过函数式接口 `io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader<K, V>` 接入（简单场景可直接传入 Lambda 或 `Supplier`）：

| 方法                       | 职责与调用时机                                                        | 默认行为    |
| -------------------------- | --------------------------------------------------------------------- | ----------- |
| `V load(K key)`            | 前台读未命中时调用                                                    | 抽象方法    |
| `V reload(K key)`          | 后台刷新 / 主动调用 `refresh` / 预热 / 对端 `REFRESH`（脱离原调用栈） | 委托 `load` |
| `boolean isCacheable(V v)` | 写入 L1 前的准入判断（`null` 永不缓存且不回调本方法）                 | 返回 `true` |

```java
// 简单场景：直接传 Supplier 或 Lambda（isCacheable 默认返回 true）
User simple = zeta.get("user:1", () -> userRepository.findByKey("user:1"));

// 完整控制：区分前后台回源并按值过滤准入
CacheLoader<String, User> userLoader = new CacheLoader<>() {
  @Override
  public User load(String key) {
    // 前台未命中：开启 GetPolicy.callerRunsLoader 时在原调用栈执行，可访问调用方事务或安全上下文
    return userRepository.findByKey(key);
  }

  @Override
  public User reload(String key) {
    // 后台刷新 / 预热 / 对端 REFRESH：必须无状态且线程安全
    // 刷新路径返回 null 表示本次不替换，旧条目继续服务直至 hardTtl 到期，避免将可用值刷成未命中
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

**不同 Loader 注册状态下的框架行为**：

| 框架组件                                       | 已注册命名空间 Loader（或命中 `fallbackLoader`）                      | 均未注册 Loader                                                                                                                                                               |
| ---------------------------------------------- | --------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HotKeyHandler` 预热                           | 异步加载缺值，并为已驻留条目开启主动刷新；连接快照只开启主动刷新      | 跳过预热；`HOT` 仍正常触发 `HotKeyListener`                                                                                                                                   |
| `CacheSyncListener`（对端 `REFRESH`）          | 异步回源并按版本更新 L1                                               | 降级为按版本本地失效（存在活跃驻留条目或允许冷预热时记 `VALUE_NOT_FOUND`；若缺失/硬过期且不可预热，则记 `TTL_NOT_PREWARMABLE` 或 `ABSENT_NOT_PREWARMABLE`），下次读取时再回源 |
| `SyncPolicy.settle`（对端 `REFRESH` 落库钩子） | 回源完成后进入 `settle`，可改写或拦截结果（改写后复检 `isCacheable`） | 不会进入此步骤（因无 Loader 可回源，已在上一步降级为本地失效）                                                                                                                |

### 编程式预热注册（`ZetaWarmConfigurer`）

除注解 `@ZetaCached(selfWarmLoader = true)` 外，还可通过实现 `ZetaWarmConfigurer` Bean 在启动期统一注册各命名空间的 Loader 与预热/主动刷新触发器。所有 Configurer 执行完毕后注册表即冻结，不再接受运行时变更：

```java
@Configuration
public class WarmConfiguration {

  @Bean
  ZetaWarmConfigurer warmConfig(UserRepository userRepo, QuoteFeed quoteFeed, GenericSource fallbackSource) {
    return (registry) -> {
      // 1. 类型化命名空间：框架按配置好的 Key 格式反解物理 Key，Loader 直接接收 Long
      // Key 格式由 zeta.local.key-formats.<name> 指定，未配置时使用全局默认（TYPED）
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
>
> - `.loader(Function)` 与 `.cacheLoader(CacheLoader)` 二选一；每个命名空间至多绑定一个 Loader（**Loader 绑定**与 `@ZetaCached(selfWarmLoader = true)` 互斥，但已由注解绑定 Loader 的命名空间仍可在此仅注册 `prewarm`/`keepWarm` 触发器）。
> - Key 格式统一由 `zeta.local.key-formats.<name>` 声明；重复注册同一命名空间时，若双方均绑定了 Loader 或声明了相互冲突的触发器会在启动期报错（无冲突的声明会自动合并）；开启触发器却无可用 Loader，或创建 Builder 后漏调 `.register()`，同样会在启动期直接报错。

## 声明式注解

Zeta 提供与 Spring Cache 风格贴近、但语义更严谨的声明式注解体系：

| 注解              | 作用目标                 | 核心语义                                                                                                                                        |
| ----------------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `@ZetaCached`     | 方法、注解类型           | 读穿透：命中直接返回，未命中执行一次并缓存非 `null` 结果。`condition` 在 Key 解析前生效；`Optional<T>` 自动拆包存储领域值。                     |
| `@ZetaPut`        | 方法、注解类型           | 写穿透：先执行方法体再缓存非 `null` 结果。支持在 Key 中引用 `#result`（方法体返回后求值）；默认开启 `sync = true` 向对端广播失效。              |
| `@ZetaInvalidate` | 方法、注解类型（可重复） | 缓存失效：默认方法体返回后执行（可用 `#result`）；`beforeInvocation = true` 改为前置失效。支持 `eachKey` 批量展开与 `allEntries` 清空命名空间。 |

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
  // 约束：Key 必须可逆（无参常量、单标量参数，或 TYPED 下多参数默认 Key；PLAIN 仅允许单个显式标量 Key）、
  // 禁止配置 condition、unless 仅允许读取 #result、启用预热（prewarm）时须使用静态 TTL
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
          // 已有活跃条目，但已软过期或临近硬过期：立即异步主动刷新，再开启周期主动刷新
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
          // 动态 TTL：使用本次调用已知的时长写入。Loader 收到物理 Key；
          // rawKey() 会剥离命名空间与分隔符（keyBodyOf）：PLAIN 命名空间（如 flash:sku-1）返回原始标量 Key（sku-1），
          // 而 TYPED 命名空间返回编码后的 Key 体（如 [J:42]）。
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
| `SyncValueAction.SKIP`         | 保持本地驻留条目不变（`POLICY_REJECTED`）                          |

## 监控与文档导航

Zeta 同时提供 **Actuator 诊断端点**（`/actuator/hotkey`、`/actuator/hotkeyring`、`/actuator/hotkeyworker`——仅当配置 `management.endpoints.web.path-mapping.hotkeyworker` 时映射为 `/actuator/hotkey-worker`）与 **Micrometer 指标**。设置 `zeta.monitor.redact-keys=true` 可将业务 Key 渲染为进程内令牌而非明文。

- 完整配置项、默认值、校验规则与调优建议：[配置参考（CONFIG.zh.md）](docs/CONFIG.zh.md)
- 端点请求示例、返回字段详解与全量指标说明：[监控指南（MONITOR.zh.md）](docs/MONITOR.zh.md)

## 致谢与许可

Zeta 的设计受到京东 [hotkey](https://gitee.com/jd-platform-opensource/hotkey) 项目启发，部分算法实现参考了 [Aegis](https://github.com/go-kratos/aegis) 与 [neural](https://github.com/yu120/neural/tree/master)。

本项目基于 [Apache License 2.0](LICENSE) 开源。
