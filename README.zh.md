<h1 align="center">Zeta</h1>

<p align="center">
  <strong>面向 Spring Boot 的本地优先（Local-First）多实例 L1 缓存与实时热点治理框架，基于直连 gRPC 构建。</strong>
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.hyshmily/zeta"><img src="https://img.shields.io/maven-central/v/io.github.hyshmily/zeta?color=blue" alt="Maven Central"></a>
  <a href="https://github.com/Hyshmily/Zeta/releases"><img src="https://img.shields.io/github/v/release/Hyshmily/Zeta?color=brightgreen" alt="GitHub Release"></a>
  <a href="https://github.com/Hyshmily/Zeta/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Hyshmily/Zeta/ci.yml?branch=master&label=CI&logo=github" alt="CI"></a>
  <a href="https://coveralls.io/github/Hyshmily/Zeta?branch=master"><img src="https://coveralls.io/repos/github/Hyshmily/Zeta/badge.svg" alt="Coveralls"></a>
  <a href="https://openjdk.java.net/"><img src="https://img.shields.io/badge/Java-17%2B-orange" alt="Java 17+"></a>
  <a href="https://spring.io/projects/spring-boot"><img src="https://img.shields.io/badge/Spring%20Boot-3.5.x-brightgreen" alt="Spring Boot 3.5.x"></a>
  <a href="https://www.apache.org/licenses/LICENSE-2.0"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="License"></a>
</p>

<p align="center">
  <a href="README.md"><strong>English</strong></a> ·
  <a href="docs/API.zh.md">API 与注解</a> ·
  <a href="docs/EXTENSIONS.zh.md">扩展点</a> ·
  <a href="docs/CONFIG.zh.md">配置参考</a> ·
  <a href="docs/DEPLOY.zh.md">部署指南</a> ·
  <a href="docs/MONITOR.zh.md">监控指南</a> ·
  <a href="docs/TESTING.md">测试指南</a> ·
  <a href="CHANGELOG.md">更新日志</a>
</p>

<p align="center">
  <img src="docs/img/zeta-demo-qps.webp" alt="Zeta 实时热点治理演示：突发热点触发 Worker 广播 HOT 后，Origin DB 回源 QPS 断崖下降 99.3%，并持续执行 Keep-Warm 保活续期与冷却后自动 COOL 回收" width="49%">
  <img src="docs/img/zeta-demo-hitrate.webp" alt="Zeta 跨节点 L1 缓存命中率：Worker 广播 HOT 后对端 App-2 自动异步预热，双节点命中率齐升至 99.5%，零冷穿透" width="49%">
</p>

**Zeta** 是一个面向 Spring Boot 的**本地优先（Local-First）**、基于直连 `gRPC` 的多实例 L1 缓存与实时热点治理框架。只需引入 `Starter` 并部署轻量级 `Worker` 节点，即可在不预先注册任何 Key 的前提下，自动获得**进程内内存级读延迟、端到端实时热点检测、按策略自动预热与后台异步主动刷新，以及多实例缓存一致性**能力。

框架将各实例的本地热点访问计数按潮汐节拍汇总上报至独立部署的 Worker 集群；Worker 识别并跟踪全集群热点后，将 `HOT` / `COOL` 决策广播至同租户下的所有应用实例。收到 `HOT` 广播后，实例按该 Key 解析出的预热与保活策略（Warm Policy）自动异步预热缺失数据，并为驻留条目开启后台 `Keep-Warm`（保活续期 / 主动刷新）任务，将刷新开销完全移出前台请求路径，**在不阻塞业务线程的前提下保持热点数据新鲜**，并**显著减少同 Key 重复回源请求**；收到 `COOL` 广播后，按该 Key 的解析策略自动取消对应的调度任务。

同时，Zeta 通过扩展点将控制权交还给业务：你可以自定义收到 Worker 热点决策广播后的预热、保活续期与可观测逻辑，也可以接管跨实例缓存同步广播的消费与降级策略。

> [!NOTE]
> Zeta `2.0.0` 运行时要求 **Java 17+** 与 **Spring Boot 3.5.x**。如需从源码构建或参与贡献，环境要求见 [CONTRIBUTING.md](CONTRIBUTING.md)。

## 你会得到什么？

零 YAML 引入 Starter 即可启用单机能力；搭配轻量级 `Worker` 节点，即可获得全集群热点治理与多节点 L1 一致性——**无需 Redis、ZooKeeper 或消息队列（Broker）**。

- **零中间件负担** — App 与 Worker 基于双向 gRPC（HTTP/2）流直连，原生支持静态列表、Kubernetes Headless Service DNS（SRV）、Spring Cloud `discovery://` 及自定义 `WorkerDiscovery`。
- **零预注册全链路热点治理** — 流量进来即自动识别全集群热点、下发 `HOT` / `COOL` 决策与建连快照，并自动回收冷却 Key，无需维护任何热点名单。
- **防击穿与后台保活续期（Keep-Warm）** — 进程内 `SingleFlight`（单飞合并）合并并发未命中，按模式分片的熔断器隔离故障，预热（Prewarm）与保活续期（Keep-Warm）把刷新彻底移出前台请求路径。
- **事务感知的多节点同步** — 无业务值、仅带版本戳的 `INVALIDATE` 与 `REFRESH` 控制帧在本地缓冲合并，原生集成 Spring 事务与回滚语义。
- **Spring Boot 原生与可观测** — 提供简洁的 `Zeta` 门面、`@ZetaCached` / `@ZetaPut` / `@ZetaInvalidate` 注解、Micrometer 指标、App 与 Worker 统一的 `/actuator/zeta` 端点，默认开启 HMAC Key 脱敏。

## 工作机制一览

```java
@ZetaCached(key = "#id", keyPrefix = "users:", hardTtl = "5m", softTtl = "30s")
public User findUser(Long id) { return userRepo.findById(id); }

User u = zeta.get("users:42", () -> userRepo.findById(42L)); // 读穿透 + SingleFlight（单飞合并）
zeta.tag("product:123");                                       // 仅计数与上报，不读写 L1
User cached = zeta.getIfPresent("users:42");                   // 无 Loader 缓存读（仅命中新鲜条目）
User quiet  = zeta.peek("users:42");                           // 静默内存探测，无统计与上报副作用
```

- **本地层（默认开启）** — 单张 Caffeine L1 表 + `SingleFlight` 去重 + HeavyKeeper Top-K，实时标记本实例热点需求（`Local-Hot`）。
- **集群层（按需开启）** — 聚合后的访问计数经一致性哈希环路由到运行滑动窗口规则的 Worker；Worker 沿同一条 gRPC 连接回推 `HOT` / `COOL` 热度租约（`Cluster-Hot`），触发受策略门控的预热与保活续期（Keep-Warm）。
- **多节点一致性** — 去中心化混合逻辑时钟（`dataVersion`）配合超前时钟漂移防护，无需共识协议或 Broker 即可为缓冲合并的无载荷失效/刷新帧排定版本序。

**核心不变量：** 读路径绝不等待集群，热度状态绝不改写条目 TTL。深入阅读：[API 与注解](docs/API.zh.md)、[领域词汇表 CONTEXT.md](CONTEXT.md) 与[设计决策](docs/design-decisions.md)。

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

## 快速上手

| 场景                                    | App 依赖与服务发现                              | Worker 部署                            | 快速跳转                                                                                                                                                                    |
| :-------------------------------------- | :---------------------------------------------- | :------------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 单机本地模式                            | `zeta`（零 YAML）                               | 无需部署                               | [§1 单机模式](#1-单机模式) · [示例](examples/standalone/README.zh.md)                                                                                                       |
| 本地开发 / VM / Docker                  | `zeta-transport-grpc` + 静态 `host:port`        | Compose / Docker / JAR                 | [DEPLOY §2](docs/DEPLOY.zh.md#2-docker-与-docker-compose) · [示例](examples/cluster-compose/README.zh.md)                                                                   |
| Kubernetes（生产推荐）                  | `zeta-transport-grpc` + `dns://zeta-worker`     | StatefulSet / Helm（`PSS restricted`） | [DEPLOY §3](docs/DEPLOY.zh.md#3-kubernetes-statefulset)                                                                                                                     |
| Spring Cloud（Nacos / Consul / Eureka） | `zeta-transport-grpc` + `discovery://`          | `zeta-worker` Starter 或外部同步       | [DEPLOY §4](docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包) · [示例](examples/worker-nacos/README.zh.md)                                         |
| 自定义注册中心 / 非 Spring Cloud        | `zeta-transport-grpc` + `@Bean WorkerDiscovery` | 官方镜像 + 外部注册                    | [EXTENSIONS §6](docs/EXTENSIONS.zh.md#6-自定义-worker-服务发现workerdiscovery-spi) · [DEPLOY §4](docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包) |

**生产与 Day-2：** [Auth Token 与 TLS/mTLS](docs/DEPLOY.zh.md#5-安全配置auth-token-与-tls--mtls) · [滚动更新规则](docs/DEPLOY.zh.md#6-滚动更新规则与-ruleshash-核对) · [冒烟验证](docs/DEPLOY.zh.md#7-部署后冒烟验证) · [Worker 规则与多租户](docs/CONFIG.zh.md#9-worker-配置与规则) · [Day-2 运维](docs/DEPLOY.zh.md#8-day-2-运维要点)

### 1. 单机模式

零 YAML 即可启用 L1 缓存、`SingleFlight`、本地 Top-K 检测与声明式注解：

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta</artifactId>
  <version>2.0.0</version>
</dependency>
```

引入 `spring-boot-starter-actuator` 并暴露 `health,zeta`（`management.endpoints.web.exposure.include: health,zeta`）后，即可查看实时诊断：

```bash
curl -s localhost:8080/actuator/zeta | jq '{topKeys: .local.topKeys, cacheSize: .local.cacheSize, cacheHitRate: .local.cacheHitRate}'
```

### 2. 集群模式：接入 App

将 `zeta` 替换为 `zeta-transport-grpc`（传递引入 `zeta`，并通过 `grpc-netty-shaded` 隔离 Netty 依赖）：

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-transport-grpc</artifactId>
  <version>2.0.0</version>
</dependency>
```

<details>
<summary><strong>覆盖传递的 gRPC 版本</strong>（导入项目自身的 <code>grpc-bom</code>）</summary>

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.grpc</groupId>
      <artifactId>grpc-bom</artifactId>
      <version>${your.grpc.version}</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

</details>

配置非空 `zeta.workers`（或注册 `@Bean WorkerDiscovery`）即可自动激活集群模式：

```yaml
zeta:
  app-name: order-service # 必须与所有 Worker 一致
  workers:
    # 方式 A：静态 host[:port] 列表（同时支持裸主机名与 [::1]:9090）
    - worker:9090
    - worker-2:9090
    # 方式 B（Kubernetes）：["dns://zeta-worker"] 或 ["dns://zeta-worker.orders.svc.cluster.local?port=stream"]
    # 方式 C（Spring Cloud）：["discovery://zeta-worker"]
```

### 3. 集群模式：部署 Worker

在 `/etc/zeta/application.yml` 中配置规则（支持 `defaults` 局部覆盖，完整说明见 [CONFIG §9](docs/CONFIG.zh.md#9-worker-配置与规则)）：

```yaml
zeta:
  worker:
    defaults: { hot-qps: 1000, cool-qps: 100, cool-for: 30s }
    rules:
      - id: users-prefix
        match: "users:*"
        priority: 10
        hot-qps: 2000
        cool-qps: 200
        cool-for: 30s
```

```bash
# Docker Compose（单节点 :9090；追加 `--profile cluster` 在 :9091 启动 worker-2）
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml up -d

# 独立 Docker 容器
docker run -d --name zeta-worker -p 9090:9090 \
  -e ZETA_APP_NAME=order-service -e ZETA_WORKER_NODE_ID=worker-1 \
  -v zeta_worker_epoch:/var/lib/zeta ghcr.io/hyshmily/zeta-worker:2.0.0

# Kubernetes StatefulSet（命名空间无关，符合 PSS restricted；Helm Chart 位于 deploy/helm/zeta-worker/）
kubectl -n orders apply -f worker/kubernetes.yaml
kubectl -n orders set env statefulset/zeta-worker ZETA_APP_NAME=order-service
```

<details>
<summary><strong>物理机 / VM 可执行 JAR 与自定义 Spring Boot Worker（<code>zeta-worker</code>）</strong></summary>

```sh
# 可执行 JAR
mvn clean package -pl worker -am
java -jar worker/target/zeta-worker-2.0.0-exec.jar --spring.config.additional-location=optional:file:/etc/zeta/
```

从 Maven Central 引入可组合库 JAR，搭配 Nacos / Consul / Eureka Starter 并在自有配置中开启 `zeta.worker.enabled: true`（见 [DEPLOY §4](docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)）：

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-worker</artifactId>
  <version>2.0.0</version>
</dependency>
```

</details>

## 文档导航

| 文档                                                            | 内容覆盖                                                                                                                                                       |
| :-------------------------------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [API 与注解](docs/API.zh.md)                                    | `Zeta` 门面、策略选项、`zeta.async()`、加载器、`ZetaKeyPolicyConfigurer`、`@ZetaCached` / `@ZetaPut` / `@ZetaInvalidate`                                       |
| [扩展点与 SPI](docs/EXTENSIONS.zh.md)                           | `HeatListener`、`SyncListener`、`ZetaErrorListener`、`HeatPolicy`、`SyncPolicy`、`ZetaCacheCustomizer`、`WorkerDiscovery`、测试工具                            |
| [配置参考](docs/CONFIG.zh.md)                                   | 全部 `zeta.*` 配置项、默认值、校验范围、虚拟线程自适应行为，以及 Worker 规则与多租户                                                                           |
| [部署指南](docs/DEPLOY.zh.md)                                   | Docker、Compose、Kubernetes/Helm、Nacos/Consul/Eureka、Auth Token、TLS/mTLS 热轮换、`rulesHash` 与冒烟校验                                                     |
| [监控指南](docs/MONITOR.zh.md)                                  | 统一的 `/actuator/zeta`（App 与 Worker）、双探针、Key 脱敏与全量 Micrometer 指标目录                                                                           |
| [可运行示例](examples/standalone/README.zh.md)                  | [standalone](examples/standalone/README.zh.md) · [cluster-compose](examples/cluster-compose/README.zh.md) · [worker-nacos](examples/worker-nacos/README.zh.md) |
| [测试指南](docs/TESTING.md)                                     | 五层测试注解、确定性并发工具、Lincheck/JCStress/PIT/Jazzer Profile、CI 轨道与 Python 验证脚本                                                                  |
| [设计决策](docs/design-decisions.md) & [领域词汇表](CONTEXT.md) | 架构不变量、规避的具体故障、实测权衡、被否决方案与规范术语                                                                                                     |

## 参与贡献与社区规范

- [CONTRIBUTING.md](CONTRIBUTING.md) — 构建前提、仓库结构、编码规范与验证命令
- [PR 模板](.github/PULL_REQUEST_TEMPLATE.md) & [Issue 跟踪](https://github.com/Hyshmily/Zeta/issues) — 提议 API/协议变更与反馈缺陷
- [SECURITY.md](SECURITY.md) — 私密漏洞上报、响应 SLA 与传输/管理端口安全边界
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) & [CHANGELOG.md](CHANGELOG.md) — 社区行为准则与版本变更记录

## 致谢与许可

Zeta 的设计受到京东 [hotkey](https://gitee.com/jd-platform-opensource/hotkey) 项目启发，部分算法实现参考了 [Aegis](https://github.com/go-kratos/aegis) 与 [neural](https://github.com/yu120/neural/tree/master)。

本项目基于 [Apache License 2.0](LICENSE) 开源。
