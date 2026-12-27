<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.hyshmily/zeta"><img src="https://img.shields.io/maven-central/v/io.github.hyshmily/zeta?color=blue" alt="Maven Central"></a>
  <a href="https://github.com/Hyshmily/Zeta/releases"><img src="https://img.shields.io/github/v/release/Hyshmily/Zeta?color=brightgreen" alt="GitHub Release"></a>
  <a href="https://github.com/Hyshmily/Zeta/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Hyshmily/Zeta/ci.yml?branch=master&label=CI&logo=github" alt="CI"></a>
  <a href="https://coveralls.io/github/Hyshmily/Zeta?branch=master"><img src="https://coveralls.io/repos/github/Hyshmily/Zeta/badge.svg" alt="Coveralls"></a>
  <a href="https://openjdk.java.net/"><img src="https://img.shields.io/badge/Java-17-orange" alt="Java"></a>
  <a href="https://spring.io/projects/spring-boot"><img src="https://img.shields.io/badge/Spring%20Boot-3.5.16-brightgreen" alt="Spring Boot"></a>
  <a href="https://github.com/Hyshmily/Zeta/commits/master"><img src="https://img.shields.io/github/last-commit/Hyshmily/Zeta/master" alt="Last Commit"></a>
  <a href="https://www.apache.org/licenses/LICENSE-2.0"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="License"></a>
  <a href="https://visitor-badge.laobi.icu/badge?page_id=Hyshmily.Zeta"><img src="https://visitor-badge.laobi.icu/badge?page_id=Hyshmily.Zeta" alt="Visitors"></a>
</p>
<p align="center">
  <a href="README.md"><strong>English</strong></a> ·
  <a href="docs/CONFIG.zh.md">配置参考</a> ·
  <a href="docs/MONITOR.zh.md">监控指南</a> ·
  <a href="docs/DEPLOY.zh.md">部署指南</a> ·
  <a href="docs/TESTING.md">测试指南</a> ·
  <a href="CHANGELOG.md">更新日志</a>
</p>

**Zeta** 是一个面向 Spring Boot 的**本地优先（Local-First）**、基于直连 `gRPC` 的多实例 L1 缓存与实时热点治理框架。

只需引入 `Starter` 并部署轻量级 `Worker` 节点，即可在不预先注册任何 Key 的前提下，自动获得**进程内内存级读延迟、端到端实时热点检测、按策略自动预热与后台异步主动刷新，以及多实例缓存一致性**能力。

<p align="center">
  <img src="docs/img/zeta-demo-qps.webp" alt="Zeta 实时热点治理演示：突发热点触发 Worker 广播 HOT 后，Origin DB 回源 QPS 断崖下降 99.3%，并持续执行 Keep-Warm 主动刷新与冷却后自动 COOL 回收" width="49%">
  <img src="docs/img/zeta-demo-hitrate.webp" alt="Zeta 跨节点 L1 缓存命中率：Worker 广播 HOT 后对端 App-2 自动异步预热，双节点命中率齐升至 99.5%，零冷穿透" width="49%">
</p>

框架支持将各实例的本地热点访问计数按潮汐节拍汇总上报至独立部署的 Worker 集群；Worker 识别并跟踪全集群热点后，将 `HOT` / `COOL` 决策广播至同租户下的所有应用实例。收到 `HOT` 广播后，实例按该 Key 解析出的预热策略自动异步预热缺失数据，并为驻留条目开启后台主动刷新（Keep-Warm）任务，从而将刷新开销完全移出前台请求路径，**在不阻塞业务线程的前提下保持热点数据新鲜**，并**显著减少同 Key 重复回源请求**；收到 `COOL` 广播后，按该 Key 的解析策略自动取消对应的主动刷新调度任务。

同时，Zeta 通过扩展点将控制权交还给业务：你可以自定义收到 Worker 热点决策广播后的预热、主动刷新与可观测逻辑，也可以接管跨实例缓存同步广播的消费与降级策略。

> [!NOTE]
> Zeta `2.0.0` 运行时要求 **Java 17+** 与 **Spring Boot 3.5.x**。如需从源码构建或参与贡献，环境要求见 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 目录

- [核心特性](#核心特性)
- [核心机制](#核心机制)
- [性能基准](#性能基准)
- [快速开始](#快速开始)
- [编程式 API 与数据加载器](#编程式-api-与数据加载器)
- [声明式注解](#声明式注解)
- [扩展点与事件监听](#扩展点与事件监听)
- [监控与文档导航](#监控与文档导航)
- [致谢与许可](#致谢与许可)
- [配置参考（CONFIG.zh.md）](docs/CONFIG.zh.md)
- [监控指南（MONITOR.zh.md）](docs/MONITOR.zh.md)
- [部署指南（DEPLOY.zh.md）](docs/DEPLOY.zh.md)

## 核心特性

- **零外部中间件依赖**
  不依赖 `Redis`、`ZooKeeper` 或 `MQ`。App 与 Worker 通过 gRPC（HTTP/2）直连，原生支持静态列表、Kubernetes Headless Service（SRV 记录）DNS 服务发现与可选 Spring Cloud `discovery://` 协议。
- **零预注册的全链路热点治理**
  无需提前声明热点 Key。流量进入后自动完成全集群热点识别、租约下发与冷却回收；新扩容或重连的 App 实例通过建连快照自动对齐当前热态。
- **防击穿、熔断降级与后台主动刷新（Keep-Warm）**
  内置进程内单飞合并并发回源、按模式分片（取最长前缀匹配）的滑动窗口熔断器、加载策略（软过期后台刷新 / 故障陈旧兜底），以及热点自动预热与自动后台主动刷新。
- **事务感知的多实例缓存同步**
  跨实例广播 `INVALIDATE` 与 `REFRESH`。原生集成并支持 Spring 事务回滚。
- **Spring Boot 原生体验与可观测性**
  提供 `@ZetaCached`、`@ZetaPut`、`@ZetaInvalidate` 注解与简洁的 `Zeta` 编程式门面；内置 Micrometer 指标、统一的 Spring Boot Actuator 诊断端点（App 与 Worker 均为 `/actuator/zeta`），并默认开启 Key 脱敏（`zeta.monitor.redact-keys=true`）。

## 核心机制

**本地与集群两级热点检测**

```java
private final Zeta zeta;

// 读穿透缓存：L1 命中直接返回；未命中经 SingleFlight 合并回源，自动参与热点计数
User user = zeta.get("user:123", () -> userRepository.findById(123L));

// 仅做热点计数与上报（不读写 L1，适合外部缓存保护或纯热点探测场景）
zeta.tag("product:123");
zeta.tagAll(Map.of("product:123", 3L, "product:456", 1L));

// 纯内存探测：不触发回源，也不产生热点计数与上报副作用
Product cached = zeta.peek("product:123");

// 缓存旁路请求读：L1 命中按 get 处理并计数
Product product = zeta.getIfPresent("product:123");
```

- **本地层（默认开启）**：所有 Key 读未命中均通过 `SingleFlight` 自动合并并发回源，降低数据源压力。同时，每个实例在本地进入前 N 的热点 Key 会被标记，作为其 Key 模式预热/主动刷新策略的本地信号，并对外输出可观测指标。
- **集群层（按需开启）**：各实例将聚合后的访问计数按一致性哈希环，经 `gRPC` 上行流路由至对应的 Worker 节点。Worker 为跟踪中的 Key 维护滑动窗口，触发配置规则后生成 `HOT` / `COOL` 决策并沿同一条 `gRPC` 连接的下行流广播至该租户下的全部在线的应用实例。

**多节点缓存一致性**

Zeta 不引入 `Paxos` / `Raft` 等共识协议，也不依赖外部 `MQ`，而是基于自定义的逻辑时钟与无载荷控制帧，复用 App 与 Worker 间的上下行 gRPC 流实现轻量级最终一致性：

1. **去中心化**：同步层内置时钟超前漂移防护，无需中心调度即可维持跨节点版本序可用。
2. **Spring 事务感知**：原生集成 Spring 事务。
3. **更低的网络通信**：所有实例间的广播会先进入本地缓冲区。发送实例间广播前会自动取消合并缓冲区中旧版本的待发广播，大幅减少网络通信和 `I/O` 开销。

## 性能基准

**本地热路径吞吐** · <sub>HotHitBenchmark · Intel Ultra 9 285H · JDK 26</sub>

| 场景                                   |        聚合吞吐 |   平均耗时 |
| :------------------------------------- | --------------: | ---------: |
| `peek` <sub>纯内存基线</sub>           | **~123M ops/s** |  8.1 ns/op |
| `get` <sub>L1 命中 · 8 线程</sub>      |  **~99M ops/s** | 80.8 ns/op |
| `get` <sub>L1 命中 · 单线程</sub>      |  **~40M ops/s** | 25.3 ns/op |
| `get` <sub>L1 命中 · 1 KB String</sub> |  **~39M ops/s** | 25.9 ns/op |

**集群控制面延迟** · <sub>单机 2 App + 2 Worker · loopback · 2 ms 轮询</sub>

| 触发事件 → 生效结果        |  n  |       p50 |    p90 |    max |
| :------------------------- | :-: | --------: | -----: | -----: |
| 同步写 → 对端本地失效      | 20  |  **7 ms** |  17 ms |  18 ms |
| `REFRESH` → 对端回源写入   | 20  | **28 ms** |  45 ms |  58 ms |
| 流量突发 → 双 App 获 `HOT` |  8  | **77 ms** | 122 ms | 122 ms |

**内存与 GC 占用** · <sub>~1.6k ops/s · 峰值 16 万 Key · JDK 21 G1 · 堆上限 256 MB / 512 MB</sub>

| 指标                                                |                                   App |                    Worker |
| :-------------------------------------------------- | ------------------------------------: | ------------------------: |
| 空闲 Zeta 实例                                      |                               0.11 MB |                   0.03 MB |
| 单条缓存 / 单跟踪 Key <sub>12 / 76 / 268 字符</sub> |                          0.33–0.45 KB |     0.14 / 0.16 / 0.36 KB |
| 增量占用 <sub>+10k 缓存条 / +60k Key</sub>          |                               +3–4 MB |                   +7.3 MB |
| 30 分钟稳态 live set                                |                    **33.3 → 33.5 MB** | **47.0 / 50.3 / 77.4 MB** |
| Young GC <sub>30 分钟</sub>                         | 29–30 次/分 <sub>p99 2.1–2.8 ms</sub> |        **0–1 次 / 10 分** |
| JVM CPU <sub>30 分钟</sub>                          |                        0.37–0.44 core |        **0.02–0.04 core** |

## 快速开始

| 场景                                    | App 依赖与服务发现                              | Worker 部署                            | 快速跳转                                                                                                                                                     |
| :-------------------------------------- | :---------------------------------------------- | :------------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 单机本地模式                            | `zeta`（零 YAML）                               | 无需部署                               | [§1 单机模式](#1-单机模式)                                                                                                                                   |
| 本地开发 / VM / Docker                  | `zeta-transport-grpc` + 静态 `host:port`        | Compose / Docker / JAR                 | [§2 App](#2-集群模式部署-app) · [§3 Worker](#3-集群模式部署-worker) · [DEPLOY §2](docs/DEPLOY.zh.md#2-docker-与-docker-compose)                              |
| Kubernetes（生产推荐）                  | `zeta-transport-grpc` + `dns://zeta-worker`     | StatefulSet / Helm（`PSS restricted`） | [§2 App](#2-集群模式部署-app) · [§3 Worker](#3-集群模式部署-worker) · [DEPLOY §3](docs/DEPLOY.zh.md#3-kubernetes-statefulset)                                |
| Spring Cloud（Nacos / Consul / Eureka） | `zeta-transport-grpc` + `discovery://`          | `zeta-worker` Starter 或外部同步       | [§2 App](#2-集群模式部署-app) · [§3 Worker](#3-集群模式部署-worker) · [DEPLOY §4](docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包) |
| 自定义注册中心 / 非 Spring Cloud        | `zeta-transport-grpc` + `@Bean WorkerDiscovery` | 官方镜像 + 外部注册                    | [§2 App](#2-集群模式部署-app) · [DEPLOY §4](docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)                                       |

**生产与 Day-2 运维：** [Auth Token 与 TLS/mTLS](docs/DEPLOY.zh.md#5-安全配置auth-token-与-tls--mtls) · [滚动规则更新与 `rulesHash`](docs/DEPLOY.zh.md#6-滚动更新规则与-ruleshash-核对) · [冒烟验证](docs/DEPLOY.zh.md#7-部署后冒烟验证) · [Worker 规则与多租户](docs/CONFIG.zh.md#9-worker-配置与规则) · [Day-2 运维要点](docs/DEPLOY.zh.md#8-day-2-运维要点)

### 1. 单机模式

<sub>单 App，无 Worker</sub> — 引入核心依赖即可，**零行 YAML 配置**即可启用本地缓存、单飞、本地热点检测与声明式注解：

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta</artifactId>
  <version>2.0.0</version>
</dependency>
```

如需暴露运行时诊断端点，引入 `spring-boot-starter-actuator` 并放开 `zeta`：

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,zeta
```

验证本地状态：

```bash
curl -s localhost:8080/actuator/zeta | jq '{topKeys: .local.topKeys, cacheSize: .local.cacheSize, topKCount: .local.topKCount, cacheHitRate: .local.cacheHitRate}'
```

### 2. 集群模式：部署 App

将单机依赖替换为单一 `gRPC` 传输模块（传递引入 `zeta`）：

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-transport-grpc</artifactId>
  <version>2.0.0</version>
</dependency>
```

> [!NOTE]
> `zeta-transport-grpc` 通过 `grpc-netty-shaded` 隔离 Netty 依赖，默认跟随最新安全修复版本的 gRPC。若业务项目已自带 gRPC，只需在自身 `<dependencyManagement>` 中导入项目使用的 `io.grpc:grpc-bom` 覆盖传递版本即可，无需逐项编写 `<exclusion>`：
>
> ```xml
> <dependencyManagement>
>   <dependencies>
>     <dependency>
>       <groupId>io.grpc</groupId>
>       <artifactId>grpc-bom</artifactId>
>       <version>${your.grpc.version}</version>
>       <type>pom</type>
>       <scope>import</scope>
>     </dependency>
>   </dependencies>
> </dependencyManagement>
> ```

配置非空 `zeta.workers` 即自动启用 report、decision、sync 三个平面与 gRPC 流传输：

**方式 A · 静态 Worker 列表**

```yaml
zeta:
  app-name: order-service # 租户隔离标识，必须与所有 Worker 一致
  workers: ["worker:9090", "worker-2:9090"] # 同时支持裸主机名（"localhost"）与 IPv6（"[::1]:9090"）
```

**方式 B · Kubernetes DNS 服务发现**

```yaml
zeta:
  app-name: order-service # 租户隔离标识，必须与所有 Worker 一致
  workers: ["dns://zeta-worker"] # 自动展开 /etc/resolv.conf search 域；跨命名空间用 "dns://zeta-worker.orders.svc.cluster.local?port=stream"
```

**方式 C · Spring Cloud 服务发现**

```yaml
zeta:
  app-name: order-service # 租户隔离标识，必须与所有 Worker 一致
  workers: ["discovery://zeta-worker"] # 需可选依赖 spring-cloud-commons 与 DiscoveryClient（Nacos / Consul / Eureka），见 docs/DEPLOY.zh.md
```

接入非 Spring Cloud 注册中心（如原生 Nacos SDK、Consul 客户端或 EndpointSlice Watch）时，注册 `@Bean WorkerDiscovery` 即可自动激活集群模式，无需再配置 `zeta.workers`，详见[部署指南 §4](docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)。

### 3. 集群模式：部署 Worker

<sub>规则配置适用于所有部署方式</sub> — Worker 镜像默认启用自身服务并暴露 `health,prometheus`。挂载在 `/etc/zeta/application.yml` 的外部配置支持 `zeta.worker.defaults` 局部覆盖与扁平 `match:` 规则语法：

```yaml
zeta:
  worker:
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
```

完整配置项与校验规则见[配置参考 §9 Worker 配置与规则](docs/CONFIG.zh.md#9-worker-配置与规则)与[部署指南](docs/DEPLOY.zh.md)。

> [!NOTE]
> Worker 默认暴露 `health,prometheus`。在 `management.endpoints.web.exposure.include` 中追加 `zeta` 即可开启统一的 `/actuator/zeta` 只读诊断端点（支持 `?key=` 单 Key 查询）。

Worker 提供五种部署方式：

**方式 A · Docker Compose** · <sub>推荐本地与快速验证</sub>

```bash
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml up -d                  # worker-1，宿主机 9090
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml --profile cluster up -d # 追加 worker-2，宿主机 9091
docker compose -f worker/docker-compose.yml -f worker/docker-compose.build.yml up -d --build    # 先 mvn clean package -pl worker -am 后本地构建
```

**方式 B · 独立 Docker 容器** · <sub>单机容器运行</sub>

```bash
docker run -d --name zeta-worker -p 9090:9090 \
  -e ZETA_APP_NAME=order-service -e ZETA_WORKER_NODE_ID=worker-1 \
  -v zeta_worker_epoch:/var/lib/zeta ghcr.io/hyshmily/zeta-worker:2.0.0
```

**方式 C · Kubernetes StatefulSet** · <sub>Kubernetes 生产部署（清单与 Helm）</sub>

`worker/kubernetes.yaml`（及 Helm Chart `deploy/helm/zeta-worker/`）与命名空间无关并遵循 PSS `restricted`，可部署至任意命名空间：

```bash
kubectl -n orders apply -f worker/kubernetes.yaml
kubectl -n orders set env statefulset/zeta-worker ZETA_APP_NAME=order-service
kubectl -n orders scale statefulset/zeta-worker --replicas=3
```

规则热更新、`rulesHash` 校验、`auth-tokens`/TLS 轮换与 `scripts/worker_smoke.py --mode verify` 见[部署指南](docs/DEPLOY.zh.md)。

**方式 D · 直接运行 Worker JAR** · <sub>物理机 / 虚拟机部署</sub>

```sh
mvn clean package -pl worker -am
java -jar worker/target/zeta-worker-2.0.0-exec.jar --spring.config.additional-location=optional:file:/etc/zeta/
```

**方式 E · Maven 依赖自定义组装** · <sub>Nacos / Consul / Eureka 或企业内部 Starter</sub>

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-worker</artifactId>
  <version>2.0.0</version>
</dependency>
```

在自建 Spring Boot 工程中启用 `zeta.worker.enabled: true` 并注册 `zeta.grpc.port: "9090"` 元数据，完整示例见[部署指南 §4](docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)。

## 编程式 API 与数据加载器

**门面接口 · `Zeta`**

注入 `Zeta` Bean（Spring Bean 名称为 `zeta`）即可调用完整编程式接口：

| 方法分组                  | 核心方法                                                                                                                   | 说明                                                                                          |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| 读取                      | `get`、`getAll`、`getIfPresent`、`getAllPresent`、`peek`、`peekAll`、`async()`                                             | `Class<V>` 重载在类型不匹配时抛 `ClassCastException`；`async()` 提供 `CompletionStage` 操作。 |
| 写入与失效                | `put`、`putAll`、`refresh`、`refreshAll`、`invalidate`、`invalidateAll`、`invalidatePrefix`、`clearAll`                    | `PutPolicy.of(Ttl)` / `hardTtl(Duration)` / `permanent([soft])`；`put` 默认同步。             |
| 检测（`zeta.detector()`） | `tag`、`tagAll`（含 `TagMode` 重载）、`isLocalHot`、`isClusterHot`、`localTopKeys`、`isClusterHealthy`、`aliveWorkers`     | 读路径绝不阻塞等待集群 I/O。                                                                  |
| 预热（`zeta.warm()`）     | `prewarm`、`prewarmAll`、`renew`、`renewAll`、`resolve`、`resolvePattern`、`defaultPolicy`、`isEnabled`、`isKeepWarmArmed` | `KeyPolicyView.matchedPattern()` 返回命中的模式。                                             |
| Unsafe（`zeta.unsafe()`） | `entries()`、`cleanUp()`、`forgetDedup(String...)`                                                                         | 诊断/维护逃生口（已移除 `raw()`）。                                                           |

**`CacheLoader` 与 `BatchCacheLoader` SPI**

Zeta 不内置数据库或 RPC 客户端。单 Key 回源与刷新通过 `io.github.hyshmily.zeta.CacheLoader<V>` 接入，批量读、批量刷新与批量预热通过 `io.github.hyshmily.zeta.BatchCacheLoader<V>` 接入（两者均为 `@FunctionalInterface`，单 Key 简单场景也可直接传入 Lambda、方法引用或 `Supplier`）：

| 接口方法                                                                   | 职责与调用时机                                                                                                                                  | 默认行为                  |
| -------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------- |
| `CacheLoader.load(String)` / `BatchCacheLoader.loadBatch(Set<String>)`     | 前台读未命中时调用（`loadBatch` 按熔断器分片每次接收一个不可变 Key 集合）                                                                       | 抽象方法                  |
| `CacheLoader.reload(String)` / `BatchCacheLoader.reloadBatch(Set<String>)` | 后台软过期刷新 / 主动 `refresh` & `refreshAll` / 预热 / 对端 `REFRESH`（脱离原调用栈；`refreshAll` 整批调用一次，其余批量操作按熔断器分片调用） | 委托 `load` / `loadBatch` |
| `isCacheable(String, V)`                                                   | 写入 L1 前的逐 Key 准入判断（`null` 永不缓存且不回调本方法）                                                                                    | 返回 `true`               |

<details>
<summary><strong><code>CacheLoader</code> 与 <code>BatchCacheLoader</code> 使用示例</strong></summary>

```java
// 简单场景：直接传 Supplier 或方法引用（isCacheable 默认返回 true）
User simple = zeta.get("user:1", () -> userRepository.findByKey("user:1"));

Map<String, User> batch = zeta.getAll(keys, userRepository::findAllByKeys);

// 缓存旁路请求读：不传 loader 也按 get 口径计命中/未命中；未命中后由调用方自行回源并显式 put
Map<String, User> cached = zeta.getAllPresent(keys);

// 完整控制：区分前后台回源并按 Key 过滤准入
CacheLoader<User> userLoader = new CacheLoader<>() {
  @Override
  public User load(String key) {
    // 前台未命中：开启 GetPolicy.defaults().callerRuns() 时在原调用栈执行，可访问调用方事务或安全上下文
    return userRepository.findByKey(key);
  }

  @Override
  public User reload(String key) {
    // 后台刷新 / 预热 / 对端 REFRESH：必须无状态且线程安全
    // 刷新路径返回 null 表示本次不替换，旧条目继续服务直至 hardTtl 到期，避免将可用值刷成未命中
    return userReadOnlyRepository.findSnapshotByKey(key);
  }

  @Override
  public boolean isCacheable(String key, User value) {
    // 返回 false 时仍返回给本次调用方，但不落入 L1；切勿在此处执行阻塞 I/O
    return !value.isPlaceholder() && value.isActive();
  }
};

User user = zeta.get("user:1", userLoader);
```

</details>

<details>
<summary><strong>不同 Loader 注册状态下的框架行为</strong></summary>

| 框架组件                                       | 该 Key 模式已注册 Loader（或命中 `fallbackLoader`）                   | 均未注册 Loader                                                                                                                         |
| ---------------------------------------------- | --------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `HeatPolicy` 预热                              | 异步加载缺值，并为已驻留条目开启主动刷新；连接快照只开启主动刷新      | 跳过预热；`HOT` 仍正常触发 `HeatListener`                                                                                               |
| `SyncReceiver`（对端 `REFRESH`）               | 异步回源并按版本更新 L1                                               | 降级为按版本本地失效（存在活跃驻留条目或允许冷预热时记 `NO_LOADER`；若缺失/硬过期且不可预热，则记 `NOT_PREWARMABLE`），下次读取时再回源 |
| `SyncPolicy.settle`（对端 `REFRESH` 落库钩子） | 回源完成后进入 `settle`，可改写或拦截结果（改写后复检 `isCacheable`） | 不会进入此步骤（因无 Loader 可回源，已在上一步降级为本地失效）                                                                          |

</details>

**编程式预热注册 · `ZetaKeyPolicyConfigurer`**

后台触发策略、模式 TTL 与 Loader 均按 Key 模式声明：通过 `ZetaKeyPolicyConfigurer`（Lambda DSL `registry.pattern(pattern, rule -> ...)`；精确 Key 或尾部 `*` 前缀）注册，或在可逆读方法上用 `@ZetaCached(pattern = ...)` 绑定；复杂映射、自定义 `CacheLoader`、TTL 覆盖或 `fallbackLoader` 在 Configurer 中声明（框架不自动拾取独立的 `@Bean CacheLoader<Object>`）。`zeta.warm.overrides` 仅覆盖触发器，所有 Configurer 执行完毕后注册表在启动期冻结：

<details>
<summary><strong>完整 <code>ZetaKeyPolicyConfigurer</code> 示例</strong></summary>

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
      // 1. 前缀模式 + 全量 Key Loader：Loader 收到业务 Key 原文（"users:42"），不追加前缀或解码
      registry.pattern("users:*", (rule) ->
        rule
          .loader(
            new CacheLoader<User>() {
              @Override
              public User load(String key) {
                return userRepo.findByCacheKey(key);
              }

              @Override
              public boolean isCacheable(String key, User user) {
                return user.isActive();
              }
            }
          )
          .prewarm(HeatTrigger.CLUSTER) // OFF | LOCAL | CLUSTER | ANY
          .keepWarm(HeatTrigger.ANY) // 与 softTtl 独立，需显式开启
          .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
      );

      // 2. 前缀模式 + suffixLoader：剥离 "orders:" 前缀，Loader 仅接收后缀（如 "42"）
      registry.pattern("orders:*", (rule) ->
        rule.suffixLoader(orderRepo::findById).prewarm(HeatTrigger.ANY).keepWarm(HeatTrigger.CLUSTER)
      );

      // 3. 精确模式 + 无参 Supplier Loader 及永久硬 TTL（可选软窗口）
      registry.pattern("home_banner", (rule) ->
        rule.loader(bannerRepo::loadCurrent).ttlPermanent(Duration.ofSeconds(30)).warm(HeatTrigger.CLUSTER)
      );

      // 4. 为没有编程式触发器的模式声明静态时长：读未命中回填、预热、续期与对端写入的条目都按此时长落盘，
      // 而不是套用全局 zeta.cache.hard-ttl
      registry.pattern("flash:*", (rule) -> rule.ttl(Duration.ofSeconds(30)));

      // 5. 全局兜底 Loader：仅对未命中任何已声明模式的 Key 生效（如动态多租户前缀）
      registry.fallbackLoader(fallbackSource::load);
    };
  }
}
```

</details>

| 注册方法                                    | Loader 接收参数              | 适用场景                                     |
| ------------------------------------------- | ---------------------------- | -------------------------------------------- |
| `.pattern("users:*", p -> p.loader(...))`   | 业务 Key 原文（`users:42`）  | 前缀族：所有以 `users:` 开头的 Key           |
| `.pattern("orders:*", p -> p.suffixLoader)` | 剥离前缀后的后缀（如 `42`）  | 仅需前缀后业务 ID 的前缀族                   |
| `.pattern("home_banner", p -> p.loader(s))` | 无参（`Supplier`）或精确 Key | 单个精确条目或无参单例源                     |
| `.fallbackLoader(loader)`                   | 业务 Key                     | 未命中任何已声明模式的 Key，如动态多租户前缀 |

## 声明式注解

Zeta 提供与 Spring Cache 风格贴近、但语义更严谨的声明式注解体系：

| 注解              | 作用目标                 | 核心语义                                                                                                                                                                                                 |
| ----------------- | ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@ZetaCached`     | 方法、注解类型           | 读穿透：命中直接返回；未命中执行一次并缓存非 `null` 结果。`key` 必填；可选 `keyPrefix`、`condition`/`unless`、静态 TTL、`pattern` Loader 绑定及 `prewarm`/`keepWarm` 触发器、`stalePolicy` 与 `report`。 |
| `@ZetaPut`        | 方法、注解类型（可重复） | 写穿透：先执行方法体再缓存非 `null` 结果，可重复声明。支持 `keyPrefix`、调用时 TTL SpEL、`condition`/`unless`、`sync`/`immediate` 及同方法 `@ZetaInvalidate`。                                           |
| `@ZetaInvalidate` | 方法、注解类型（可重复） | 默认方法返回后失效（`beforeInvocation` 改为前置），目标严格三选一：`key`/`keys`/`clearPrefix`；支持 `immediate()`、`keyPrefix` 与 `scope`（`BOTH`/`LOCAL`/`REMOTE`）。                                   |

<details>
<summary><strong>组合注解</strong></summary>

支持使用 `@AliasFor` 封装业务语义注解，效果与直接标注等价：

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@ZetaCached(hardTtl = "1h", softTtl = "off")
public @interface DictCached {
  @AliasFor(annotation = ZetaCached.class, attribute = "key")
  String key() default "'dict:' + #code";
}
```

</details>

<details>
<summary><strong><code>@ZetaCached</code> 常见用法</strong></summary>

```java
// 1. 必填 Key 表达式、配置占位符与 SpEL 上下文变量
@Service
public class CatalogService {

  // hardTtl / softTtl / pattern 支持 ${...} 占位符（启动期一次性解析）；key 是纯 SpEL。
  // hardTtl / softTtl 支持可读时长（"500ms"、"30s"、"5m"、"1h"、"7d"、"PT5M"）、关键字（hardTtl 为 "permanent"，softTtl 为 "off"）、
  // 整数毫秒以及启动期求值的无调用态 SpEL 表达式（依赖参数/Bean 的表达式会被拒绝；动态 TTL 请用 @ZetaPut）。
  // key 必填：不存在隐式默认 Key，业务必须把 Key 写出来。
  // 表达式结果按原文作为缓存 Key（此处即 "catalog:7:1"）；其它非 null 标量走 String.valueOf，
  // 而数组、Collection、Map 作为顶层 Key 会被拒绝。
  @ZetaCached(key = "'catalog:' + #categoryId + ':' + #page", hardTtl = "${app.cache.catalog-ttl:2m}")
  public PageResult<Product> listProducts(Long categoryId, Set<String> tags, int page) {
    return productRepository.findByCategory(categoryId, tags, page);
  }

  // 支持 #root.methodName、#root.args、#root.target、#root.targetClass 以及位置变量 #p0(#a0)
  @ZetaCached(key = "'catalog_views:' + @tenantContext.current() + ':' + #p0")
  public ProductView view(Long productId) {
    return productRepository.findView(productId);
  }
}

// 2. 软过期（Stale-While-Revalidate）+ 模式级静态 TTL
@Service
public class OrderReadService {

  // softTtl = "10s"：软过期后立即返回陈旧值，并在后台合并执行单次刷新
  // hardTtl 只声明静态寿命（按类别的不同寿命写进 Key 前缀并在 ZetaKeyPolicyConfigurer 中声明模式 TTL）；按调用变化的 TTL 属于 @ZetaPut
  // 注意：后台刷新通过反射直接调用目标方法，不经过事务/安全等外层切面；依赖请求态的方法请勿配置 softTtl
  @ZetaCached(key = "'orders:' + #orderId", softTtl = "10s", hardTtl = "1m")
  public Order getOrder(String orderId) {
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
    key = "'orders:' + #orderId",
    condition = "#orderId != null && !#bypass",
    unless = "#result.status == 'PENDING'"
  )
  public Order getOrder(String orderId, boolean bypass) {
    return orderRepository.findById(orderId);
  }
}

// 4. 单条目族常量 Key 与可逆 @ZetaCached(pattern = ...) 绑定
@Service
public class BannerReadService {

  // 精确业务 Key 只需字面量表达式。
  // 声明 pattern 会直接将本方法绑定为 "home_banner" 的后台 Loader
  // （也可在 @ZetaCached 上声明 prewarm/keepWarm 触发器，或集中在 ZetaKeyPolicyConfigurer / zeta.warm.overrides 中配置）。
  // 前缀模式（如 pattern = "users:*"、key = "'users:' + #id"）要求仅含单个可逆标量参数；
  // 多参数 Key 或依赖事务/安全等外层切面的方法请改用 ZetaKeyPolicyConfigurer 注册。
  @ZetaCached(key = "'home_banner'", pattern = "home_banner", report = true)
  public Banner getHomeBanner() {
    return bannerRepository.load();
  }
}
```

</details>

<details>
<summary><strong><code>@ZetaPut</code> 常见用法</strong></summary>

```java
@Service
public class AccountWriteService {

  // 1. 插入后按自增主键回写，并支持动态 TTL 与结果否决
  // key 必填；引用 #result 的 Key 在方法体返回后求值，因此前缀须由业务自行写出
  // unless 为 true 或 #result.id 为 null 时跳过写入；sync = true 本地写入新值，并向对端实例广播
  // 带版本的 INVALIDATE（不传输值，支持 "permanent" 永久 hardTtl）
  @ZetaPut(
    key = "'accounts:' + #result.id",
    unless = "#result.status != 'ACTIVE'",
    hardTtl = "#result.isVip() ? '1h' : '10m'",
    softTtl = "30s",
    sync = true
  )
  public Account createAccount(AccountDraft draft) {
    Account account = new Account(draft.getUsername(), draft.getEmail());
    accountRepository.insert(account);
    return account;
  }

  // 2. 仅本地写入：sync = false 不发送跨节点广播
  // Optional<T> 自动拆包写入底层对象；Optional.empty() 跳过写入
  @ZetaPut(
    key = "'user_sessions:' + #token",
    condition = "#token != null",
    sync = false,
    hardTtl = "30m",
    softTtl = "off"
  )
  public Optional<UserSession> refreshLocalSession(String token) {
    return sessionClient.fetchRemoteSession(token);
  }
}
```

</details>

<details>
<summary><strong><code>@ZetaInvalidate</code> 常见用法</strong></summary>

```java
// 1. 前置失效、批量展开与前缀清空
@Service
public class InventoryWriteService {

  // beforeInvocation = true：方法体执行前立即删除（不受事务 afterCommit 延迟影响，不可引用 #result）
  @ZetaInvalidate(key = "'inventory:' + #skuId", beforeInvocation = true, scope = InvalidatePolicy.Scope.BOTH)
  public void deductStock(Long skuId, int quantity) {
    inventoryRepository.decrease(skuId, quantity);
  }

  // keys：展开数组或 Iterable 经 invalidateAll 批量失效（单次去重上限 1024 个元素）。
  // 每个元素都必须是一条完整的业务 Key，且 key / keys / clearPrefix 严格三选一互斥。
  @ZetaInvalidate(keys = "#skuKeys", condition = "#skuKeys != null")
  public void deleteAll(String[] skuKeys) {
    inventoryRepository.deleteAll(skuKeys);
  }

  // clearPrefix：走 invalidatePrefix 清空整个 Key 族，与 key / keys 严格互斥。
  // 前缀必须以分隔符收尾——写成 "inventory" 会连 "inventory_audit:1" 一起清掉
  @ZetaInvalidate(clearPrefix = "'inventory:'")
  public void rebuildInventory() {
    inventoryRepository.rebuild();
  }
}

// 2. 可重复声明 + 后置安全导航 + 仅清远端副本
@Service
public class ConfigWriteService {

  // 后置失效（默认）：方法抛异常时不触发删除；condition 拦住 null 与未发布结果，
  // 避免解析出实体 Key；解析为 null 的 Key 是空操作
  // scope = REMOTE：保留本机缓存，仅通知对端节点丢弃旧副本
  @ZetaInvalidate(
    key = "'config:' + #result?.configKey",
    condition = "#result != null && #result.published",
    scope = InvalidatePolicy.Scope.REMOTE
  )
  @ZetaInvalidate(
    key = "'config_by_group:' + (#result != null ? #result.groupCode : #form.groupCode)",
    scope = InvalidatePolicy.Scope.BOTH
  )
  public ConfigItem updateConfig(ConfigUpdateForm form) {
    return configRepository.update(form);
  }
}
```

</details>

## 扩展点与事件监听

**观测热度租约与同步终态** · <sub>只读监听</sub>

`HeatListener` 与 `SyncListener` 均通过 Spring `@Bean` 注册，支持同时注册多个。框架会自动隔离单个回调抛出的异常，不会阻断按 Key 保序的分发线程。

```java
@Configuration
public class ZetaObserverConfiguration {

  // 监听 Worker 热度租约的完整生命周期
  @Bean
  public HeatListener heatLifecycleMonitor(MeterRegistry metrics) {
    return new HeatListener() {...};
  }

  // 监听跨节点同步
  @Bean
  public SyncListener syncAuditHook(MeterRegistry metrics) {
    return new SyncListener() {...};
  }
}
```

<details>
<summary><strong>回调触发时机速查</strong></summary>

| 扩展接口            | 回调方法                                      | 触发条件与枚举值                                                                                                                                                                                                                                            |
| ------------------- | --------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HeatListener`      | `onHot(HotEvent)`                             | 有效 HOT 租约授予（`HeatListener.HotEvent`：`lease()`、`key()`、`stamp()`、`newlyHot()`、`fromSnapshot()`、`inPrefix()`、`stripPrefix()`；重复续租广播时 `newlyHot()` 为 `false`）                                                                          |
| `HeatListener`      | `onCool(CoolEvent)`                           | 活跃 HOT 租约终止（`HeatListener.CoolEvent`：`lease()`、`key()`、`stamp()`、`reason()`、`fromSnapshot()`、`inPrefix()`、`stripPrefix()`；`HeatLease.EndReason`：`COOL`、`INCARNATION_DEAD`、`EVICTED`）                                                     |
| `HeatListener`      | `onSkipped(decision, reason)`                 | HOT / COOL 被拒绝（`HeatListener.SkipReason`）：`VERSION_STALE`、`GHOST_COOL`（仅 COOL）、`SUPERSEDED`、`INCARNATION_DEAD`（`WorkerDecision` 提供 `key()`、`stamp()`、`kind()`、`isHot()`、`isCool()`、`inPrefix()`、`stripPrefix()`）                      |
| `SyncListener`      | `afterRefresh(event, entry)`                  | 对端 `REFRESH` 回源成功并写入 L1                                                                                                                                                                                                                            |
| `SyncListener`      | `afterRefreshDegraded(event, reason, effect)` | 对端 `REFRESH` 降级为本地失效（`SyncListener.DegradeReason`，附带 `SyncListener.DegradeEffect` 的 `REMOVED` / `SOFT_EXPIRED`）：`NO_LOADER`、`EMPTY`、`DECLINED`、`POLICY_INVALIDATED`、`NOT_PREWARMABLE`、`SATURATED`、`BREAKER_OPEN`、`TIMEOUT`、`FAILED` |
| `SyncListener`      | `afterInvalidate(event)`                      | 对端 `INVALIDATE` 已应用                                                                                                                                                                                                                                    |
| `SyncListener`      | `afterClear(clears, affectedEntries)`         | 批量 clear 合并扫描完成                                                                                                                                                                                                                                     |
| `SyncListener`      | `onSkipped(event, reason)`                    | 同步事件未生效（`SyncListener.SkipReason`）：`VERSION_STALE`、`INVALIDATION_TOMBSTONE`、`SUPERSEDED`、`POLICY_REJECTED`、`POLICY_FAILED`                                                                                                                    |
| `ZetaErrorListener` | `onError(context, error)`                     | Zeta 后台线程池、调度器、有序分发器或后台刷新任务抛出未捕获异常时触发（支持多 Bean 按 `@Order` 依次派发；未注册时回退为 `WARN` 日志）                                                                                                                       |

</details>

---

**自定义热度动作与同步策略** · <sub>替换默认实现</sub>

通过暴露 `HeatPolicy` 或 `SyncPolicy` Bean，可接管默认的热度响应动作或同步准入逻辑（自动配置使用 `@ConditionalOnMissingBean` 兜底，每类仅生效一个 Bean）。框架依然负责租约排序、版本/墓碑守卫、批次归约以及终态回调，业务只需专注策略判定。

<details>
<summary><strong>完整 <code>HeatPolicy</code> 与 <code>SyncPolicy</code> 示例</strong></summary>

```java
@Configuration
public class ZetaStrategyConfiguration {

  // 注意：运行在按 Key 保序的分发线程上，禁止执行同步阻塞 I/O
  @Bean
  public HeatPolicy customHeatPolicy(FlashSaleLoader flashSaleLoader) {
    return new HeatPolicy() {
      @Override
      public void onHot(HotContext context) {
        if (!context.newlyHot()) {
          return; // 同一租约的重复广播不是新的热事件
        }
        EntryView entry = context.entry();
        if (entry != null && entry.isLive()) {
          // 已有活跃条目，但已软过期或临近硬过期：立即异步主动刷新，再开启周期主动刷新
          Duration remaining = entry.remainingHard();
          if (entry.isSoftExpired() || (remaining != null && remaining.toMillis() < 3_000L)) {
            context.renew();
          }
          context.armKeepWarm();
          return;
        }
        // 连接快照不做全量冷预热，避免启动风暴
        if (context.fromSnapshot()) {
          return;
        }
        String flashId = context.stripPrefix("flash:");
        if (flashId != null) {
          // 预热使用 Key 所属模式的静态 TTL（由 ZetaKeyPolicyConfigurer 的 pattern.ttl(...) 声明）
          context.prewarm(() -> flashSaleLoader.load(context.key()));
          return;
        }
        context.prewarm(); // 该 Key 模式的预热策略 + 静态 TTL
      }

      @Override
      public void onCool(CoolContext context) {
        context.cancelKeepWarmIfCold();
        // 只有本机确实持有过租约时 endedLease() 才非空；纯 COOL 墓碑写入返回 null
        HeatLease ended = context.endedLease();
        if (ended != null) {
          auditCool(context.key(), ended.key(), ended.age(), context.endReason());
        }
      }
    };
  }

  @Bean
  public SyncPolicy customSyncPolicy() {
    return new SyncPolicy() {
      @Override
      public Admission admit(Context context) {
        SyncEvent event = context.event();
        // clear 事件中 context.entry() 恒为 null；affectsPrefix() 自动处理整表清空与前缀清空的重叠判定
        if (event.isClear()) {
          return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
        }
        // orders 族拒绝跨节点回源，改为直接本地失效
        if (event.isRefresh() && event.affectsPrefix("orders:")) {
          return Admission.INVALIDATE;
        }
        return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
      }

      @Override
      public ValueAction settle(Context context, Object resolvedValue) {
        // 仅在 REFRESH 回源成功后执行；框架写入前会再次校验版本、墓碑与 isCacheable
        if (resolvedValue instanceof User user) {
          if (user.deletedAt() != null) {
            return ValueAction.INVALIDATE; // 软删除降级为按版本本地失效
          }
          if (!user.isComplete() && context.hasLiveEntry()) {
            return ValueAction.SKIP; // 保留本地未过期的完整副本
          }
          return ValueAction.apply(user.masked());
        }
        return ValueAction.apply(resolvedValue);
      }
    };
  }
}
```

</details>

<details>
<summary><strong><code>SyncPolicy.Admission</code> 与 <code>SyncPolicy.ValueAction</code> 语义对照</strong></summary>

| 准入决策 (`SyncPolicy.Admission`) | `REFRESH`                                      | `INVALIDATE`                      | `INVALIDATE_ALL` / `INVALIDATE_PREFIX`     |
| --------------------------------- | ---------------------------------------------- | --------------------------------- | ------------------------------------------ |
| `PROCEED`                         | 触发回源，成功后交由 `settle` 决定             | 按版本驱逐本地条目                | 记录水位并参与合并扫描                     |
| `INVALIDATE`                      | 跳过回源，降级本地失效（`POLICY_INVALIDATED`） | 等效 `PROCEED`（本身即删除）      | 等效 `PROCEED`（本身即本地扫描）           |
| `SKIP`                            | 保持条目不变（`POLICY_REJECTED`）              | 保持条目不变（`POLICY_REJECTED`） | 该条 clear 不参与扫描（`POLICY_REJECTED`） |

| 值处理决策 (`SyncPolicy.ValueAction`) | 生效行为                                                           |
| ------------------------------------- | ------------------------------------------------------------------ |
| `SyncPolicy.ValueAction.apply(val)`   | 按事件版本写入，写入前复检守卫与 `isCacheable`；被拒绝时降级为失效 |
| `SyncPolicy.ValueAction.INVALIDATE`   | 丢弃回源值，按版本本地失效（`POLICY_INVALIDATED`）                 |
| `SyncPolicy.ValueAction.SKIP`         | 保持本地驻留条目不变（`POLICY_REJECTED`）                          |

</details>

## 监控与文档导航

Zeta 在 App 与 Worker 上统一提供 **Actuator 诊断端点**（`/actuator/zeta`，支持 `?key=` 查询）以及规范化 **Micrometer 指标**（无 `.total` 后缀）。`zeta.monitor.redact-keys` 默认为 `true`，将业务 Key 渲染为进程内 HMAC 令牌。

- 完整配置项、默认值、校验规则与调优建议：[配置参考（CONFIG.zh.md）](docs/CONFIG.zh.md)
- 端点请求示例、返回字段详解与全量指标说明：[监控指南（MONITOR.zh.md）](docs/MONITOR.zh.md)
- Docker、Compose、Kubernetes/Helm、监控套件、`auth-tokens`/TLS 轮换与冒烟校验：[部署指南（DEPLOY.zh.md）](docs/DEPLOY.zh.md)
- 测试分层、验证 Profile、CI 流程与 Python 工具：[测试指南（TESTING.md）](docs/TESTING.md)
- 参与贡献、安全政策与变更记录：[CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md) · [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) · [CHANGELOG.md](CHANGELOG.md)

## 致谢与许可

Zeta 的设计受到京东 [hotkey](https://gitee.com/jd-platform-opensource/hotkey) 项目启发，部分算法实现参考了 [Aegis](https://github.com/go-kratos/aegis) 与 [neural](https://github.com/yu120/neural/tree/master)。

本项目基于 [Apache License 2.0](LICENSE) 开源。
