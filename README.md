<h1 align="center">Zeta</h1>

<p align="center">
  <strong>Local-first, multi-instance L1 caching and real-time hotkey governance for Spring Boot over direct gRPC.</strong>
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
  <a href="README.zh.md"><strong>中文</strong></a> ·
  <a href="docs/API.md">API &amp; Annotations</a> ·
  <a href="docs/EXTENSIONS.md">Extensions</a> ·
  <a href="docs/CONFIG.md">Configuration</a> ·
  <a href="docs/DEPLOY.md">Deployment</a> ·
  <a href="docs/MONITOR.md">Monitoring</a> ·
  <a href="docs/TESTING.md">Testing</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

<p align="center">
  <img src="docs/img/zeta-demo-qps.webp" alt="Zeta real-time hotkey governance: sudden spike triggers Worker HOT broadcast, dropping Origin DB QPS by 99.3% with proactive Keep-Warm refreshes and automatic COOL reclamation" width="49%">
  <img src="docs/img/zeta-demo-hitrate.webp" alt="Zeta cross-node L1 cache hit rate: peer App-2 auto-prewarms on Worker HOT broadcast so both instances reach 99.5% hit rate with zero cold misses" width="49%">
</p>

**Zeta** is a **local-first**, direct-`gRPC`, multi-instance L1 caching and real-time hotkey governance framework for Spring Boot.

Add the starter alongside lightweight `Worker` nodes to get **in-memory local read latency, end-to-end real-time hotkey detection, policy-driven prewarming and background proactive Keep-Warm refreshes, and multi-instance cache consistency** with zero key pre-registration. Instances flush local access counts on tide intervals to the Worker cluster, which tracks cluster-wide hotspots and broadcasts `HOT` / `COOL` decisions to every online instance of the same tenant. On `HOT`, instances asynchronously prewarm missing entries when permitted by the key's warm policy and arm background `Keep-Warm` renewal tasks for resident entries — moving refresh work off foreground request paths to **keep hot data fresh without blocking business threads** and **sharply cut duplicate origin loads**; on `COOL`, scheduled renewals cancel according to the key's resolved policy.

At the same time, Zeta returns control to your application via extension points: customize prewarming, proactive renewal, and observability when Worker heat decisions arrive, or take over consumption and degradation for cross-instance cache sync broadcasts.

> [!NOTE]
> Zeta `2.0.0` requires **Java 17+** and **Spring Boot 3.5.x** at runtime. For building from source, see [CONTRIBUTING.md](CONTRIBUTING.md).

## What You Get

Add the starter in standalone mode with zero YAML, or deploy lightweight `Worker` nodes alongside it for cluster-wide hotkey governance and multi-node L1 consistency — **no Redis, ZooKeeper, or message broker required**.

- **Zero Broker Tax** — Apps connect directly to Workers over bidirectional gRPC (HTTP/2) streams with static lists, Kubernetes Headless Service DNS (SRV), Spring Cloud `discovery://`, or custom `WorkerDiscovery`.
- **Zero Pre-Registration Hotkey Governance** — Traffic promotes hot keys automatically across the cluster, pushes `HOT` / `COOL` decisions and connect-time snapshots, and reclaims cold keys with zero key lists to maintain.
- **Stampede Protection & Proactive Keep-Warm** — In-process `SingleFlight` coalesces concurrent misses, pattern-sharded circuit breakers isolate failures, and policy-gated prewarming plus `Keep-Warm` renewals move refreshes off foreground paths.
- **Transaction-Aware Multi-Node Sync** — Payload-free, version-stamped `INVALIDATE` and `REFRESH` frames coalesce in local buffers and integrate natively with Spring transactions and rollbacks.
- **Spring Boot Native & Observable** — Clean `Zeta` facade, `@ZetaCached` / `@ZetaPut` / `@ZetaInvalidate`, Micrometer metrics, unified `/actuator/zeta` on App and Worker, and HMAC key redaction enabled by default.

## How It Works

```java
@ZetaCached(key = "#id", keyPrefix = "users:", hardTtl = "5m", softTtl = "30s")
public User findUser(Long id) { return userRepo.findById(id); }

User u = zeta.get("users:42", () -> userRepo.findById(42L)); // read-through + SingleFlight
zeta.tag("product:123");                                       // count & report without caching
User cached = zeta.getIfPresent("users:42");                   // fresh-only cache-aside read
User quiet  = zeta.peek("users:42");                           // stats-quiet diagnostic probe
```

- **Local Tier (on by default)** — Single Caffeine L1 table + `SingleFlight` dedup + HeavyKeeper Top-K tracking instance-local demand (`Local-Hot`).
- **Cluster Tier (opt-in)** — Aggregated counts route over a consistent hash ring to Workers running sliding-window rules; Workers emit `HOT` / `COOL` leases (`Cluster-Hot`) back over the same gRPC connection to trigger policy-gated prewarm and `Keep-Warm`.
- **Multi-Node Consistency** — A decentralized hybrid logical clock (`dataVersion`) with forward clock-drift protection orders buffered, value-less invalidations and refreshes without consensus or a broker.

**Core invariants:** Read paths never wait for the cluster, and heat never rewrites entry TTLs. Dive into [API & Annotations](docs/API.md), [CONTEXT.md](CONTEXT.md), and [Design Decisions](docs/design-decisions.md).

## Performance Benchmarks

**Local Hot-Path Throughput** · <sub>HotHitBenchmark · Intel Ultra 9 285H · JDK 26</sub>

| Scenario                              |      Throughput | Avg Latency |
| :------------------------------------ | --------------: | ----------: |
| `peek` <sub>in-memory baseline</sub>  | **~123M ops/s** |   8.1 ns/op |
| `get` <sub>L1 hit · 8 threads</sub>   |  **~99M ops/s** |  80.8 ns/op |
| `get` <sub>L1 hit · 1 thread</sub>    |  **~40M ops/s** |  25.3 ns/op |
| `get` <sub>L1 hit · 1 KB String</sub> |  **~39M ops/s** |  25.9 ns/op |

**Cluster Control-Plane Latency** · <sub>2 Apps + 2 Workers · loopback · 2 ms polling</sub>

| Event → Outcome                 |  n  |       p50 |    p90 |    max |
| :------------------------------ | :-: | --------: | -----: | -----: |
| Sync write → peer invalidated   | 20  |  **7 ms** |  17 ms |  18 ms |
| `REFRESH` → peer reloaded       | 20  | **28 ms** |  45 ms |  58 ms |
| Traffic burst → both Apps `HOT` |  8  | **77 ms** | 122 ms | 122 ms |

**Memory & GC Footprint** · <sub>~1.6k ops/s · 160k peak keys · JDK 21 G1GC · heap 256 MB / 512 MB</sub>

| Metric                                                 |                                  App |                    Worker |
| :----------------------------------------------------- | -----------------------------------: | ------------------------: |
| Idle Zeta instances                                    |                              0.11 MB |                   0.03 MB |
| Per entry / tracked key <sub>12 / 76 / 268 chars</sub> |                         0.33–0.45 KB |     0.14 / 0.16 / 0.36 KB |
| Incremental <sub>+10k entries / +60k keys</sub>        |                              +3–4 MB |                   +7.3 MB |
| 30-min live set                                        |                   **33.3 → 33.5 MB** | **47.0 / 50.3 / 77.4 MB** |
| Young GC <sub>30 min</sub>                             | 29–30 /min <sub>p99 2.1–2.8 ms</sub> |          **0–1 / 10 min** |
| JVM CPU <sub>30 min</sub>                              |                       0.37–0.44 core |        **0.02–0.04 core** |

## Quick Start

| Scenario                               | App Artifact & Discovery                        | Worker Deployment                      | Jump To                                                                                                                                                                                                  |
| :------------------------------------- | :---------------------------------------------- | :------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Single instance (local-only)           | `zeta` (zero YAML)                              | None required                          | [§1 Standalone](#1-standalone-mode) · [Example](examples/standalone/README.md)                                                                                                                           |
| Local dev / VM / Docker                | `zeta-transport-grpc` + static `host:port`      | Compose / Docker / JAR                 | [DEPLOY §2](docs/DEPLOY.md#2-docker-and-docker-compose) · [Example](examples/cluster-compose/README.md)                                                                                                  |
| Kubernetes (recommended)               | `zeta-transport-grpc` + `dns://zeta-worker`     | StatefulSet / Helm (`PSS restricted`)  | [DEPLOY §3](docs/DEPLOY.md#3-kubernetes-statefulset)                                                                                                                                                     |
| Spring Cloud (Nacos / Consul / Eureka) | `zeta-transport-grpc` + `discovery://`          | `zeta-worker` starter or external sync | [DEPLOY §4](docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging) · [Example](examples/worker-nacos/README.md)                                                |
| Custom registry / non-Spring-Cloud     | `zeta-transport-grpc` + `@Bean WorkerDiscovery` | Official image + external registration | [EXTENSIONS §6](docs/EXTENSIONS.md#6-custom-worker-service-discovery-workerdiscovery-spi) · [DEPLOY §4](docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging) |

**Production & Day-2:** [Auth Token & TLS/mTLS](docs/DEPLOY.md#5-security-auth-token-and-tls--mtls) · [Rolling Rule Updates](docs/DEPLOY.md#6-rolling-rule-updates-and-ruleshash-verification) · [Smoke Check](docs/DEPLOY.md#7-post-deploy-smoke-verification) · [Worker Rules & Multi-Tenancy](docs/CONFIG.md#9-worker-configuration-and-rules) · [Day-2 Ops](docs/DEPLOY.md#8-day-2-operations)

### 1. Standalone Mode

Zero YAML enables L1 caching, `SingleFlight`, local Top-K detection, and declarative annotations:

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta</artifactId>
  <version>2.0.0</version>
</dependency>
```

With `spring-boot-starter-actuator` (`management.endpoints.web.exposure.include: health,zeta`), inspect live status:

```bash
curl -s localhost:8080/actuator/zeta | jq '{topKeys: .local.topKeys, cacheSize: .local.cacheSize, cacheHitRate: .local.cacheHitRate}'
```

### 2. Cluster Mode: App

Replace `zeta` with `zeta-transport-grpc` (pulls `zeta` transitively; isolates Netty via `grpc-netty-shaded`):

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-transport-grpc</artifactId>
  <version>2.0.0</version>
</dependency>
```

<details>
<summary><strong>Overriding the transitive gRPC version</strong> (import your own <code>grpc-bom</code>)</summary>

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

Non-empty `zeta.workers` (or a `@Bean WorkerDiscovery`) automatically activates cluster mode:

```yaml
zeta:
  app-name: order-service # Must match every Worker
  workers:
    # Option A: Static host[:port] list (also supports bare hostnames & [::1]:9090)
    - worker:9090
    - worker-2:9090
    # Option B (Kubernetes): ["dns://zeta-worker"] or ["dns://zeta-worker.orders.svc.cluster.local?port=stream"]
    # Option C (Spring Cloud): ["discovery://zeta-worker"]
```

### 3. Cluster Mode: Worker

Configure rules under `/etc/zeta/application.yml` (partial `defaults` overrides supported; full schema in [CONFIG §9](docs/CONFIG.md#9-worker-configuration-and-rules)):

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
# Docker Compose (single node on :9090; add `--profile cluster` for worker-2 on :9091)
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml up -d

# Standalone Docker container
docker run -d --name zeta-worker -p 9090:9090 \
  -e ZETA_APP_NAME=order-service -e ZETA_WORKER_NODE_ID=worker-1 \
  -v zeta_worker_epoch:/var/lib/zeta ghcr.io/hyshmily/zeta-worker:2.0.0

# Kubernetes StatefulSet (namespace-agnostic, PSS restricted; Helm chart at deploy/helm/zeta-worker/)
kubectl -n orders apply -f worker/kubernetes.yaml
kubectl -n orders set env statefulset/zeta-worker ZETA_APP_NAME=order-service
```

<details>
<summary><strong>Bare-metal JAR &amp; custom Spring Boot Worker (<code>zeta-worker</code>)</strong></summary>

```sh
# Executable JAR
mvn clean package -pl worker -am
java -jar worker/target/zeta-worker-2.0.0-exec.jar --spring.config.additional-location=optional:file:/etc/zeta/
```

Embed the composable library JAR (Maven Central) alongside Nacos / Consul / Eureka starters and set `zeta.worker.enabled: true` (see [DEPLOY §4](docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging)):

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-worker</artifactId>
  <version>2.0.0</version>
</dependency>
```

</details>

## Documentation Map

| Guide                                                                        | Covers                                                                                                                                                |
| :--------------------------------------------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------- |
| [API & Annotations](docs/API.md)                                             | `Zeta` facade, policies, `zeta.async()`, loaders, `ZetaKeyPolicyConfigurer`, `@ZetaCached`/`@ZetaPut`/`@ZetaInvalidate`                               |
| [Extensions & SPI](docs/EXTENSIONS.md)                                       | `HeatListener`, `SyncListener`, `ZetaErrorListener`, `HeatPolicy`, `SyncPolicy`, `ZetaCacheCustomizer`, `WorkerDiscovery`, test utils                 |
| [Configuration Reference](docs/CONFIG.md)                                    | Every `zeta.*` property, default, validation bound, virtual-thread behavior, and Worker rules / multi-tenancy                                         |
| [Deployment Guide](docs/DEPLOY.md)                                           | Docker, Compose, Kubernetes/Helm, Nacos/Consul/Eureka, auth tokens, TLS/mTLS rotation, `rulesHash`, smoke checks                                      |
| [Monitoring Guide](docs/MONITOR.md)                                          | Unified `/actuator/zeta` (App & Worker), probes, key redaction, and full Micrometer metrics catalog                                                   |
| [Runnable Examples](examples/standalone/README.md)                           | [standalone](examples/standalone/README.md) · [cluster-compose](examples/cluster-compose/README.md) · [worker-nacos](examples/worker-nacos/README.md) |
| [Testing Guide](docs/TESTING.md)                                             | 5-tier annotations, deterministic helpers, Lincheck/JCStress/PIT/Jazzer profiles, CI tracks, Python harnesses                                         |
| [Design Decisions](docs/design-decisions.md) & [Domain Glossary](CONTEXT.md) | Architecture invariants, failure modes prevented, measured trade-offs, ruled-out designs, canonical terminology                                       |

## Community & Contributing

- [CONTRIBUTING.md](CONTRIBUTING.md) — build prerequisites, repo layout, coding standards, and verification commands
- [Pull Request Template](.github/PULL_REQUEST_TEMPLATE.md) & [Issue Tracker](https://github.com/Hyshmily/Zeta/issues) — propose API/wire changes and report bugs
- [SECURITY.md](SECURITY.md) — private vulnerability reporting, SLAs, and transport/management security boundaries
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) & [CHANGELOG.md](CHANGELOG.md) — community norms and release history

## Acknowledgments & License

Zeta's design is inspired by JD's [hotkey](https://gitee.com/jd-platform-opensource/hotkey) project, with parts of its algorithms referencing [Aegis](https://github.com/go-kratos/aegis) and [neural](https://github.com/yu120/neural/tree/master).

This project is licensed under the [Apache License 2.0](LICENSE).
