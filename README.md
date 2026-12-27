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
  <a href="README.zh.md"><strong>中文</strong></a> ·
  <a href="docs/CONFIG.md">Configuration</a> ·
  <a href="docs/MONITOR.md">Monitoring</a> ·
  <a href="docs/DEPLOY.md">Deployment</a> ·
  <a href="docs/TESTING.md">Testing</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

**Zeta** is a **Local-First**, multi-instance L1 caching and real-time hotkey governance `gRPC` framework for Spring Boot.

No `Redis`, `ZooKeeper`, or message queue (`Broker`) is required: deploy the Starter alongside lightweight `Worker` nodes to automatically achieve **in-memory local read latency, end-to-end real-time hotkey detection, automatic prewarming and proactive asynchronous refresh, and multi-instance cache consistency** with zero key pre-registration.

<p align="center">
  <img src="docs/img/zeta-demo-qps.webp" alt="Zeta real-time hotkey governance: sudden spike triggers Worker HOT broadcast, dropping Origin DB QPS by 99.3% with proactive Keep-Warm refreshes and automatic COOL reclamation" width="49%">
  <img src="docs/img/zeta-demo-hitrate.webp" alt="Zeta cross-node L1 cache hit rate: peer App-2 auto-prewarms on Worker HOT broadcast so both instances reach 99.5% hit rate with zero cold misses" width="49%">
</p>

The framework provides cluster-level reporting of local hot keys, identified and tracked by independently deployed Worker nodes, and broadcasts hotkey decisions to all bound application instances. Instances receiving a `HOT` broadcast automatically prewarm missing data asynchronously when the key's resolved warm policy allows it, and attach a background proactive refresh (keep-warm) task to the key. This moves refresh overhead off foreground request paths, keeping hot keys up to date **without blocking business threads** and **significantly reducing duplicate data-source requests for the same key**. Upon receiving a `COOL` broadcast, the corresponding scheduled tasks are automatically canceled according to the key's resolved policy.

At the same time, Zeta returns control to your application via extension points: you can customize prewarming, proactive refresh, and observability behavior after receiving Worker hotkey decision broadcasts, as well as customize how cross-instance cache sync broadcasts are consumed or degraded.

> [!NOTE]
> Zeta `2.0.0` requires **Java 17+** and **Spring Boot 3.5.x** at runtime. For building from source and contribution prerequisites, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Table of Contents

- [Key Features](#key-features)
- [Core Mechanisms](#core-mechanisms)
- [Performance Benchmarks](#performance-benchmarks)
- [Quick Start](#quick-start)
- [Programmatic API & Data Loaders](#programmatic-api--data-loaders)
- [Declarative Annotations](#declarative-annotations)
- [Extension Points & Event Listeners](#extension-points--event-listeners)
- [Monitoring & Documentation](#monitoring--documentation)
- [Acknowledgments & License](#acknowledgments--license)
- [Configuration Reference (CONFIG.md)](docs/CONFIG.md)
- [Monitoring Guide (MONITOR.md)](docs/MONITOR.md)
- [Deployment Guide (DEPLOY.md)](docs/DEPLOY.md)

## Key Features

- **Zero External Middleware Dependencies**
  No `Redis`, `ZooKeeper`, or `MQ` required. Apps connect directly to Workers over gRPC (HTTP/2), with native support for static worker lists, Kubernetes Headless Service (SRV record) DNS discovery, and optional Spring Cloud `discovery://` URIs.
- **Zero Pre-Registration End-to-End Hotkey Governance**
  No need to declare hot keys ahead of time. Once traffic arrives, cluster-wide hotkey detection, lease issuance, and cooldown reclamation happen automatically; newly scaled-out or reconnected App instances align with current heat state via a connection snapshot.
- **Stampede Protection, Circuit Breaking & Background Keep-Warm (Proactive Refresh)**
  Built-in in-process SingleFlight to coalesce concurrent origin loads, pattern-sharded sliding-window circuit breakers (one shard per longest-prefix match), loading strategies (soft-TTL background refresh / stale-on-error fallback), plus automatic hotkey prewarming and background keep-warm (proactive refresh).
- **Transaction-Aware Multi-Instance Cache Synchronization**
  Broadcasts `INVALIDATE` and `REFRESH` across instances, with native Spring transaction integration and rollback support.
- **Spring Boot Native Experience & Observability**
  Provides `@ZetaCached`, `@ZetaPut`, and `@ZetaInvalidate` annotations alongside a clean `Zeta` programmatic facade; includes built-in Micrometer metrics, a unified Spring Boot Actuator diagnostic endpoint (`/actuator/zeta` on both App and Worker), and key redaction enabled by default (`zeta.monitor.redact-keys=true`).

## Core Mechanisms

**Two-Tier Hotkey Detection (Local & Cluster)**

```java
private final Zeta zeta;

// Read-through cache: returns directly on L1 hit; coalesces origin loads via SingleFlight on miss and automatically participates in hotkey counting
User user = zeta.get("user:123", () -> userRepository.findById(123L));

// Hotkey counting and reporting only (does not read or write L1; ideal for protecting external caches or pure hotkey detection)
zeta.tag("product:123");
zeta.tagAll(Map.of("product:123", 3L, "product:456", 1L));

// Pure in-memory probe: triggers no origin load and produces no hotkey counting or reporting side effects
Product cached = zeta.peek("product:123");

// Cache-aside request read: fresh L1 hits are served and counted like get
Product product = zeta.getIfPresent("product:123");
```

- **Local Tier (Enabled by Default)**: All cache misses automatically coalesce concurrent origin loads via `SingleFlight` to reduce pressure on downstream data sources. Meanwhile, keys entering an instance's local Top-K are marked as local signals for the prewarm/keep-warm policy of their key pattern and exposed as observability metrics.
- **Cluster Tier (Opt-In)**: Each instance routes aggregated access counts over a consistent hash ring via an upstream `gRPC` stream to the corresponding Worker node. Workers maintain sliding windows for tracked keys, emit `HOT` / `COOL` decisions when configured rules trigger, and broadcast them along the downstream stream of the same `gRPC` connection to all online application instances under that tenant.

**Multi-Node Cache Consistency**

Zeta introduces neither consensus protocols like `Paxos` / `Raft` nor an external `MQ`. Instead, it uses a custom logical clock and payload-free control frames over the existing bidirectional gRPC streams between Apps and Workers to provide lightweight eventual consistency:

1. **Decentralized**: The synchronization layer includes built-in forward clock-drift protection, maintaining reliable cross-node version ordering without a central coordinator.
2. **Spring Transaction-Aware**: Natively integrates with Spring transactions.
3. **Lower Network Overhead**: All cross-instance broadcasts first enter a local buffer. Before transmission, stale pending broadcasts for older versions in the buffer are automatically canceled and coalesced, significantly reducing network and `I/O` overhead.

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

| Scenario                               | App Artifact & Discovery                        | Worker Deployment                      | Quick Jump                                                                                                                                                                                                  |
| :------------------------------------- | :---------------------------------------------- | :------------------------------------- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Single instance (local-only)           | `zeta` (zero YAML)                              | None required                          | [§1 Standalone](#1-standalone-mode)                                                                                                                                                                         |
| Local dev / VM / Docker                | `zeta-transport-grpc` + static `host:port`      | Compose / Docker / JAR                 | [§2 App](#2-cluster-mode-deploying-the-app) · [§3 Worker](#3-cluster-mode-deploying-workers) · [DEPLOY §2](docs/DEPLOY.md#2-docker-and-docker-compose)                                                      |
| Kubernetes (recommended)               | `zeta-transport-grpc` + `dns://zeta-worker`     | StatefulSet / Helm (`PSS restricted`)  | [§2 App](#2-cluster-mode-deploying-the-app) · [§3 Worker](#3-cluster-mode-deploying-workers) · [DEPLOY §3](docs/DEPLOY.md#3-kubernetes-statefulset)                                                         |
| Spring Cloud (Nacos / Consul / Eureka) | `zeta-transport-grpc` + `discovery://`          | `zeta-worker` starter or external sync | [§2 App](#2-cluster-mode-deploying-the-app) · [§3 Worker](#3-cluster-mode-deploying-workers) · [DEPLOY §4](docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging) |
| Custom registry / non-Spring-Cloud     | `zeta-transport-grpc` + `@Bean WorkerDiscovery` | Official image + external registration | [§2 App](#2-cluster-mode-deploying-the-app) · [DEPLOY §4](docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging)                                                  |

**Production & Day-2 Operations:** [Auth Token & TLS/mTLS](docs/DEPLOY.md#5-security-auth-token-and-tls--mtls) · [Rolling Rule Updates & `rulesHash`](docs/DEPLOY.md#6-rolling-rule-updates-and-ruleshash-verification) · [Smoke Verification](docs/DEPLOY.md#7-post-deploy-smoke-verification) · [Worker Rules & Multi-Tenancy](docs/CONFIG.md#9-worker-configuration-and-rules) · [Day-2 Operations](docs/DEPLOY.md#8-day-2-operations)

### 1. Standalone Mode

<sub>Single App, no Worker</sub> — add the core dependency; **zero YAML is required** to enable local caching, SingleFlight, local hotkey detection, and declarative annotations:

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta</artifactId>
  <version>2.0.0</version>
</dependency>
```

To expose runtime diagnostics, add `spring-boot-starter-actuator` and expose `zeta`:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,zeta
```

Verify local status:

```bash
curl -s localhost:8080/actuator/zeta | jq '{topKeys: .local.topKeys, cacheSize: .local.cacheSize, topKCount: .local.topKCount, cacheHitRate: .local.cacheHitRate}'
```

### 2. Cluster Mode: Deploying the App

Replace the standalone dependency with the single `gRPC` transport artifact (it pulls in `zeta` transitively):

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-transport-grpc</artifactId>
  <version>2.0.0</version>
</dependency>
```

> [!NOTE]
> `zeta-transport-grpc` isolates Netty via `grpc-netty-shaded` and tracks the latest security-patched gRPC release by default. If your application already manages its own gRPC stack, import your project's `io.grpc:grpc-bom` in `<dependencyManagement>` to override the transitive version cleanly—no manual `<exclusion>` blocks needed:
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

Non-empty `zeta.workers` automatically activates the report, decision, and sync planes plus the gRPC stream transport:

**Option A · Static Worker List**

```yaml
zeta:
  app-name: order-service # Tenant isolation ID; must match every Worker
  workers: ["worker:9090", "worker-2:9090"] # Also accepts bare hostnames ("localhost") and IPv6 ("[::1]:9090")
```

**Option B · Kubernetes DNS Service Discovery**

```yaml
zeta:
  app-name: order-service # Tenant isolation ID; must match every Worker
  workers: ["dns://zeta-worker"] # Expands /etc/resolv.conf search domain; cross-ns: "dns://zeta-worker.orders.svc.cluster.local?port=stream"
```

**Option C · Spring Cloud Service Discovery**

```yaml
zeta:
  app-name: order-service # Tenant isolation ID; must match every Worker
  workers: ["discovery://zeta-worker"] # Optional spring-cloud-commons + DiscoveryClient (Nacos / Consul / Eureka); see docs/DEPLOY.md
```

For non-Spring-Cloud registries (native Nacos SDK, Consul client, or EndpointSlice watches), register a `@Bean WorkerDiscovery` to auto-activate cluster mode without `zeta.workers`; see [Deployment Guide §4](docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging).

### 3. Cluster Mode: Deploying Workers

<sub>Rule configuration applies to all deployment modes</sub> — the Worker image enables itself by default and exposes `health,prometheus`. External configuration at `/etc/zeta/application.yml` supports partial `zeta.worker.defaults` overrides and flat `match:` rules:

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

For full configuration options, defaults, and validation rules, see [Configuration Reference §9 Worker Configuration and Rules](docs/CONFIG.md#9-worker-configuration-and-rules) and [Deployment Guide](docs/DEPLOY.md).

> [!NOTE]
> Workers expose `health,prometheus` by default. Add `zeta` to `management.endpoints.web.exposure.include` to enable the unified `/actuator/zeta` read-only diagnostic endpoint (supporting `?key=` inspection).

Workers support five deployment options:

**Option A · Docker Compose** · <sub>Recommended for local & quick validation</sub>

```bash
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml up -d                  # worker-1 on localhost:9090
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml --profile cluster up -d # adds worker-2 on localhost:9091
docker compose -f worker/docker-compose.yml -f worker/docker-compose.build.yml up -d --build    # local build after `mvn clean package -pl worker -am`
```

**Option B · Standalone Docker Container** · <sub>Single-host container runtime</sub>

```bash
docker run -d --name zeta-worker -p 9090:9090 \
  -e ZETA_APP_NAME=order-service -e ZETA_WORKER_NODE_ID=worker-1 \
  -v zeta_worker_epoch:/var/lib/zeta ghcr.io/hyshmily/zeta-worker:2.0.0
```

**Option C · Kubernetes StatefulSet** · <sub>Production on Kubernetes (manifest & Helm)</sub>

`worker/kubernetes.yaml` (and Helm chart `deploy/helm/zeta-worker/`) is namespace-agnostic and conforms to PSS `restricted`. Deploy into any namespace:

```bash
kubectl -n orders apply -f worker/kubernetes.yaml
kubectl -n orders set env statefulset/zeta-worker ZETA_APP_NAME=order-service
kubectl -n orders scale statefulset/zeta-worker --replicas=3
```

See [docs/DEPLOY.md](docs/DEPLOY.md) for hot-reloadable rule updates, `rulesHash` verification, `auth-tokens`/TLS rotation, and `scripts/worker_smoke.py --mode verify`.

**Option D · Running the Worker JAR Directly** · <sub>VM / bare-metal runtime</sub>

```sh
mvn clean package -pl worker -am
java -jar worker/target/zeta-worker-2.0.0-exec.jar --spring.config.additional-location=optional:file:/etc/zeta/
```

**Option E · Custom Spring Boot Worker (`Maven Central`)** · <sub>Nacos / Consul / Eureka or custom Spring Boot starters</sub>

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-worker</artifactId>
  <version>2.0.0</version>
</dependency>
```

Enable `zeta.worker.enabled: true` alongside your registry starter and register `zeta.grpc.port: "9090"` metadata; see [Deployment Guide §4](docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging).

## Programmatic API & Data Loaders

**Facade Interface · `Zeta`**

Inject the `Zeta` bean (Spring bean name `zeta`) to access the full programmatic API:

| Method Group                  | Key Operations                                                                                                                    | Notes                                                                                                      |
| ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| Reads                         | `get`, `getAll`, `getIfPresent`, `getAllPresent`, `peek`, `peekAll`, `async()`                                                    | `Class<V>` overloads throw `ClassCastException` on type mismatch; `async()` exposes `CompletionStage` ops. |
| Writes & Invalidations        | `put`, `putAll`, `refresh`, `refreshAll`, `invalidate`, `invalidateAll`, `invalidatePrefix`, `clearAll`                           | `PutPolicy.of(Ttl)` / `hardTtl(Duration)` / `permanent([soft])`; `put` syncs by default.                   |
| Detection (`zeta.detector()`) | `tag`, `tagAll` (including `TagMode` overloads), `isLocalHot`, `isClusterHot`, `localTopKeys`, `isClusterHealthy`, `aliveWorkers` | Never blocks the read path on cluster I/O.                                                                 |
| Warming (`zeta.warm()`)       | `prewarm`, `prewarmAll`, `renew`, `renewAll`, `resolve`, `resolvePattern`, `defaultPolicy`, `isEnabled`, `isKeepWarmArmed`        | `KeyPolicyView.matchedPattern()` reports the winning pattern.                                              |
| Unsafe (`zeta.unsafe()`)      | `entries()`, `cleanUp()`, `forgetDedup(String...)`                                                                                | Diagnostic/maintenance escape hatch (`raw()` removed).                                                     |

**`CacheLoader` & `BatchCacheLoader` SPI**

Zeta does not bundle a database or RPC client. Single-key reads and refreshes plug in through `io.github.hyshmily.zeta.CacheLoader<V>`, and batch reads/refreshes/prewarms plug in through `io.github.hyshmily.zeta.BatchCacheLoader<V>` (both are `@FunctionalInterface`s, so a Lambda, method reference, or `Supplier` works directly for single reads):

| Interface Method                                                           | Responsibility & Invocation Context                                                                                                                                                                                          | Default Behavior                  |
| -------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- |
| `CacheLoader.load(String)` / `BatchCacheLoader.loadBatch(Set<String>)`     | Called on foreground read misses (`loadBatch` receives one unmodifiable key set per circuit-breaker shard)                                                                                                                   | Abstract method                   |
| `CacheLoader.reload(String)` / `BatchCacheLoader.reloadBatch(Set<String>)` | Background soft refresh / manual `refresh` & `refreshAll` / prewarm / peer `REFRESH` (off caller stack; `refreshAll` passes the whole distinct batch once, while `getAll` / `prewarmAll` / `renewAll` invoke once per shard) | Delegates to `load` / `loadBatch` |
| `isCacheable(String, V)`                                                   | Per-key admission check before writing to L1 (`null` is never cached and skips this method)                                                                                                                                  | Returns `true`                    |

<details>
<summary><strong><code>CacheLoader</code> &amp; <code>BatchCacheLoader</code> usage example</strong></summary>

```java
// Simple usage: pass a Supplier or method reference directly (isCacheable defaults to true)
User simple = zeta.get("user:1", () -> userRepository.findByKey("user:1"));

Map<String, User> batch = zeta.getAll(keys, userRepository::findAllByKeys);

// Cache-aside request read: counts hit/miss like get without a loader; on a miss the caller loads and puts explicitly
Map<String, User> cached = zeta.getAllPresent(keys);

// Full control: distinguish foreground vs. background loads and filter cache admission per key
CacheLoader<User> userLoader = new CacheLoader<>() {
  @Override
  public User load(String key) {
    // Foreground miss: runs on the caller stack when GetPolicy.defaults().callerRuns() is enabled,
    // allowing access to caller transactions or security context
    return userRepository.findByKey(key);
  }

  @Override
  public User reload(String key) {
    // Background refresh / prewarm / peer REFRESH: must be stateless and thread-safe
    // Returning null on refresh paths skips replacement so the existing entry continues serving until hardTtl expires
    return userReadOnlyRepository.findSnapshotByKey(key);
  }

  @Override
  public boolean isCacheable(String key, User value) {
    // When false, the value is still returned to the current caller without being stored in L1; never perform blocking I/O here
    return !value.isPlaceholder() && value.isActive();
  }
};

User user = zeta.get("user:1", userLoader);
```

</details>

<details>
<summary><strong>Framework Behavior Across Loader Registration States</strong></summary>

| Framework Component                              | Loader Registered for the Key's Pattern (or `fallbackLoader` Matched)                                        | No Loader Registered                                                                                                                                                                                  |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HeatPolicy` prewarm                             | Asynchronously loads missing values and arms keep-warm for resident entries; snapshots arm keep-warm only    | Skips prewarming; `HOT` still triggers `HeatListener` normally                                                                                                                                        |
| `SyncReceiver` (peer `REFRESH`)                  | Asynchronously reloads from origin and updates L1 by version                                                 | Degrades to versioned local invalidation (`NO_LOADER` when a live resident exists or cold prewarm is eligible; `NOT_PREWARMABLE` when absent/hard-expired and not prewarmable); reloaded on next read |
| `SyncPolicy.settle` (peer `REFRESH` commit hook) | Invoked after reload completes to transform or intercept the result (re-checks `isCacheable` if transformed) | Not invoked (already degraded to local invalidation due to missing Loader)                                                                                                                            |

</details>

**Programmatic Prewarm Registration · `ZetaKeyPolicyConfigurer`**

Background triggers, pattern TTLs and loaders are declared per key pattern through `ZetaKeyPolicyConfigurer` (Lambda DSL `registry.pattern(pattern, rule -> ...)`; exact key or trailing-`*` prefix) or bound directly on an invertible read method with `@ZetaCached(pattern = ...)`; use the configurer for complex mappings, custom `CacheLoader`s, TTL overrides or `fallbackLoader` (standalone `@Bean CacheLoader<Object>` beans are not auto-detected). `zeta.warm.overrides` only overrides triggers, and the registry is frozen at startup once all configurers finish:

<details>
<summary><strong>Complete <code>ZetaKeyPolicyConfigurer</code> example</strong></summary>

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
      // 1. Prefix pattern with full key loader: the loader receives the business key itself ("users:42").
      // Nothing is prefixed, encoded, decoded or unwrapped.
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
          .keepWarm(HeatTrigger.ANY) // Independent of softTtl; must be explicitly enabled
          .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
      );

      // 2. Prefix pattern with suffixLoader: strips "orders:" so the loader receives only "42"
      registry.pattern("orders:*", (rule) ->
        rule.suffixLoader(orderRepo::findById).prewarm(HeatTrigger.ANY).keepWarm(HeatTrigger.CLUSTER)
      );

      // 3. Exact pattern with key-free Supplier loader and permanent hard TTL (optional soft window)
      registry.pattern("home_banner", (rule) ->
        rule.loader(bannerRepo::loadCurrent).ttlPermanent(Duration.ofSeconds(30)).warm(HeatTrigger.CLUSTER)
      );

      // 4. Static lifetime for a pattern with no programmatic trigger: read-through misses, prewarm, renewal and a
      // peer-written value are all built under this TTL instead of the global zeta.cache.hard-ttl
      registry.pattern("flash:*", (rule) -> rule.ttl(Duration.ofSeconds(30)));

      // 5. Global fallback Loader: applies only to keys no declared pattern governs (e.g., dynamic multi-tenant prefixes)
      registry.fallbackLoader(fallbackSource::load);
    };
  }
}
```

</details>

| Registration Method                         | Parameter Passed to Loader               | Use Case                                                                |
| ------------------------------------------- | ---------------------------------------- | ----------------------------------------------------------------------- |
| `.pattern("users:*", p -> p.loader(...))`   | The business key as written (`users:42`) | A prefix family: every key that starts with `users:`                    |
| `.pattern("orders:*", p -> p.suffixLoader)` | The suffix after the prefix (`42`)       | A prefix family whose loader expects only the ID/suffix                 |
| `.pattern("home_banner", p -> p.loader(s))` | None (`Supplier`) or exact key           | One exact entry or key-free singleton source                            |
| `.fallbackLoader(loader)`                   | The business key                         | Keys no declared pattern governs, such as dynamic multi-tenant prefixes |

## Declarative Annotations

Zeta provides declarative annotations similar in style to Spring Cache, with stricter semantics:

| Annotation        | Target                          | Core Semantics                                                                                                                                                                                                                                                  |
| ----------------- | ------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@ZetaCached`     | Method, Annotation Type         | Read-through: a hit returns immediately; a miss loads once and caches non-`null` results. `key` is mandatory; optional `keyPrefix`, `condition`/`unless`, static TTLs, `pattern` loader binding with `prewarm`/`keepWarm` triggers, `stalePolicy` and `report`. |
| `@ZetaPut`        | Method, Annotation (Repeatable) | Write-through: runs the body, then caches non-`null` results; repeatable. Supports `keyPrefix`, per-call TTL SpEL, `condition`/`unless`, `sync`/`immediate`, and co-declared `@ZetaInvalidate`.                                                                 |
| `@ZetaInvalidate` | Method, Annotation (Repeatable) | Invalidates after return (or before with `beforeInvocation`) for strictly one of `key`/`keys`/`clearPrefix`; supports `immediate()`, `keyPrefix`, and `scope` (`BOTH`/`LOCAL`/`REMOTE`).                                                                        |

<details>
<summary><strong>Composed Annotations</strong></summary>

Supports `@AliasFor` to encapsulate domain-specific cache annotations with identical semantics to direct annotations:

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
<summary><strong>Common <code>@ZetaCached</code> Usage</strong></summary>

```java
// 1. Mandatory key expression, property placeholders, and SpEL root variables
@Service
public class CatalogService {

  // hardTtl / softTtl / pattern support ${...} placeholders (resolved once at startup); key is pure SpEL.
  // hardTtl / softTtl accept readable durations ("500ms", "30s", "5m", "1h", "7d", "PT5M"),
  // keywords ("permanent" on hardTtl, "off" on softTtl), integer ms, and startup-folded context-free SpEL (no arguments/beans; per-call TTL uses @ZetaPut).
  // key is required: there is no implicit default key, so write the business key out.
  // The expression's result is stored verbatim — "catalog:7:1" here — and every non-null scalar is
  // accepted (String.valueOf), while arrays, Collections and Maps are rejected as a top-level key.
  @ZetaCached(key = "'catalog:' + #categoryId + ':' + #page", hardTtl = "${app.cache.catalog-ttl:2m}")
  public PageResult<Product> listProducts(Long categoryId, Set<String> tags, int page) {
    return productRepository.findByCategory(categoryId, tags, page);
  }

  // Supports #root.methodName, #root.args, #root.target, #root.targetClass, and positional vars #p0 (#a0)
  @ZetaCached(key = "'catalog_views:' + @tenantContext.current() + ':' + #p0")
  public ProductView view(Long productId) {
    return productRepository.findView(productId);
  }
}

// 2. Soft Expiration (Stale-While-Revalidate) + pattern-level static TTL
@Service
public class OrderReadService {

  // softTtl = "10s": returns stale value immediately after soft expiry and coalesces a single background refresh
  // hardTtl is static (per-class lifetimes go in the key pattern's ZetaKeyPolicyConfigurer TTL); per-call TTL belongs to @ZetaPut
  // Note: background refresh invokes the target method directly via reflection, bypassing outer transaction/security aspects;
  // do not configure softTtl on methods that depend on request-scoped context
  @ZetaCached(key = "'orders:' + #orderId", softTtl = "10s", hardTtl = "1m")
  public Order getOrder(String orderId) {
    return orderRepository.findById(orderId);
  }
}

// 3. Pre-Condition Bypass & Post-Execution Result Veto
@Service
public class OrderGuardService {

  // condition runs before key evaluation: when orderId is null, executes method directly without null-key errors
  // unless runs after a non-null return (#result is the unwrapped domain value): returns normally without writing to L1 when true
  // null returns are never cached; no need to check #result == null in unless
  @ZetaCached(
    key = "'orders:' + #orderId",
    condition = "#orderId != null && !#bypass",
    unless = "#result.status == 'PENDING'"
  )
  public Order getOrder(String orderId, boolean bypass) {
    return orderRepository.findById(orderId);
  }
}

// 4. Constant key & invertible @ZetaCached(pattern = ...) loader binding
@Service
public class BannerReadService {

  // An exact business key needs no SpEL beyond a quoted literal.
  // Declaring pattern binds this method itself as the background loader for "home_banner"
  // (optional prewarm/keepWarm triggers may also be set on @ZetaCached, or centralized in ZetaKeyPolicyConfigurer / zeta.warm.overrides).
  // Prefix patterns (e.g. pattern = "users:*", key = "'users:' + #id") require a single invertible scalar parameter;
  // multi-arg keys or methods needing caller-scoped advice register via ZetaKeyPolicyConfigurer instead.
  @ZetaCached(key = "'home_banner'", pattern = "home_banner", report = true)
  public Banner getHomeBanner() {
    return bannerRepository.load();
  }
}
```

</details>

<details>
<summary><strong>Common <code>@ZetaPut</code> Usage</strong></summary>

```java
@Service
public class AccountWriteService {

  // 1. Write-back by generated ID after insert, with dynamic TTL and result veto
  // The key is mandatory; a key referencing #result is evaluated post-return, so write the prefix yourself
  // unless = true or #result.id null skips the write; sync = true writes locally and broadcasts a versioned
  // INVALIDATE to peers (payload-free; supports "permanent" hardTtl)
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

  // 2. Local-only write: sync = false suppresses cross-node broadcasts
  // Optional<T> is unwrapped automatically; Optional.empty() skips writing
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
<summary><strong>Common <code>@ZetaInvalidate</code> Usage</strong></summary>

```java
// 1. Pre-Invocation Invalidation, Batch Expansion, and Prefix Clear
@Service
public class InventoryWriteService {

  // beforeInvocation = true: deletes immediately before method execution (not deferred to transaction afterCommit; cannot reference #result)
  @ZetaInvalidate(key = "'inventory:' + #skuId", beforeInvocation = true, scope = InvalidatePolicy.Scope.BOTH)
  public void deductStock(Long skuId, int quantity) {
    inventoryRepository.decrease(skuId, quantity);
  }

  // keys: expands arrays or Iterables via invalidateAll (up to 1024 distinct elements per call).
  // Every element is one complete business key, and key / keys / clearPrefix are strictly mutually exclusive.
  @ZetaInvalidate(keys = "#skuKeys", condition = "#skuKeys != null")
  public void deleteAll(String[] skuKeys) {
    inventoryRepository.deleteAll(skuKeys);
  }

  // clearPrefix: clears the whole family through invalidatePrefix, strictly mutually exclusive with key / keys.
  // End the prefix with a separator — "inventory" would also sweep "inventory_audit:1"
  @ZetaInvalidate(clearPrefix = "'inventory:'")
  public void rebuildInventory() {
    inventoryRepository.rebuild();
  }
}

// 2. Repeatable Annotations + Safe Navigation + Remote-Only Invalidation
@Service
public class ConfigWriteService {

  // Post-invocation (default): skipped if method throws; the condition keeps a null or unpublished
  // result from building a key, and a null key is a no-op removal
  // scope = REMOTE: preserves local entry and only instructs peer instances to drop stale copies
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

## Extension Points & Event Listeners

**Observing Heat Leases & Sync Terminal States** · <sub>Read-Only Listeners</sub>

Both `HeatListener` and `SyncListener` are registered as Spring `@Bean`s, and multiple beans can be registered simultaneously. The framework isolates exceptions thrown by individual callbacks so key-ordered dispatch threads are never disrupted.

```java
@Configuration
public class ZetaObserverConfiguration {

  // Observe the full lifecycle of Worker heat leases
  @Bean
  public HeatListener heatLifecycleMonitor(MeterRegistry metrics) {
    return new HeatListener() {...};
  }

  // Observe cross-node sync terminal outcomes
  @Bean
  public SyncListener syncAuditHook(MeterRegistry metrics) {
    return new SyncListener() {...};
  }
}
```

<details>
<summary><strong>Callback Trigger Quick Reference</strong></summary>

| Extension Interface | Callback Method                               | Trigger Condition & Enum Values                                                                                                                                                                                                                                            |
| ------------------- | --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HeatListener`      | `onHot(HotEvent)`                             | Valid `HOT` lease granted (`HeatListener.HotEvent`: `lease()`, `key()`, `stamp()`, `newlyHot()`, `fromSnapshot()`, `inPrefix()`, `stripPrefix()`; `newlyHot()` is `false` on lease renewal broadcasts)                                                                     |
| `HeatListener`      | `onCool(CoolEvent)`                           | Active `HOT` lease ended (`HeatListener.CoolEvent`: `lease()`, `key()`, `stamp()`, `reason()`, `fromSnapshot()`, `inPrefix()`, `stripPrefix()`; `HeatLease.EndReason`: `COOL`, `INCARNATION_DEAD`, `EVICTED`)                                                              |
| `HeatListener`      | `onSkipped(decision, reason)`                 | `HOT` / `COOL` rejected (`HeatListener.SkipReason`): `VERSION_STALE`, `GHOST_COOL` (`COOL` only), `SUPERSEDED`, `INCARNATION_DEAD` (`WorkerDecision` exposes `key()`, `stamp()`, `kind()`, `isHot()`, `isCool()`, `inPrefix()`, `stripPrefix()`)                           |
| `SyncListener`      | `afterRefresh(event, entry)`                  | Peer `REFRESH` reloaded successfully and wrote to L1                                                                                                                                                                                                                       |
| `SyncListener`      | `afterRefreshDegraded(event, reason, effect)` | Peer `REFRESH` degraded to local invalidation (`SyncListener.DegradeReason`, with `SyncListener.DegradeEffect` of `REMOVED` / `SOFT_EXPIRED`): `NO_LOADER`, `EMPTY`, `DECLINED`, `POLICY_INVALIDATED`, `NOT_PREWARMABLE`, `SATURATED`, `BREAKER_OPEN`, `TIMEOUT`, `FAILED` |
| `SyncListener`      | `afterInvalidate(event)`                      | Peer `INVALIDATE` applied                                                                                                                                                                                                                                                  |
| `SyncListener`      | `afterClear(clears, affectedEntries)`         | Merged batch clear scan completed                                                                                                                                                                                                                                          |
| `SyncListener`      | `onSkipped(event, reason)`                    | Sync event not applied (`SyncListener.SkipReason`): `VERSION_STALE`, `INVALIDATION_TOMBSTONE`, `SUPERSEDED`, `POLICY_REJECTED`, `POLICY_FAILED`                                                                                                                            |
| `ZetaErrorListener` | `onError(context, error)`                     | Uncaught exception in a Zeta background executor, scheduler, ordered dispatcher, or background refresher (multi-bean fan-out in `@Order` sequence; falls back to `WARN` logging when no bean is registered)                                                                |

</details>

---

**Customizing Heat Actions & Sync Policies** · <sub>Replacing Defaults</sub>

Expose a `HeatPolicy` or `SyncPolicy` bean to replace the default heat response actions or sync admission logic (auto-configuration backs off via `@ConditionalOnMissingBean`; only one bean per type is active). The framework continues to handle lease ordering, version/tombstone guards, batch reduction, and terminal callbacks, leaving your code focused purely on policy decisions.

<details>
<summary><strong>Complete <code>HeatPolicy</code> &amp; <code>SyncPolicy</code> example</strong></summary>

```java
@Configuration
public class ZetaStrategyConfiguration {

  // Note: executes on a key-ordered dispatch thread; never perform synchronous blocking I/O here
  @Bean
  public HeatPolicy customHeatPolicy(FlashSaleLoader flashSaleLoader) {
    return new HeatPolicy() {
      @Override
      public void onHot(HotContext context) {
        if (!context.newlyHot()) {
          return; // Repeated broadcast for an existing lease is not a new heat event
        }
        EntryView entry = context.entry();
        if (entry != null && entry.isLive()) {
          // Live resident entry exists and is soft-expired or close to hard expiry: trigger immediate keep-warm refresh now, then arm keep-warm
          Duration remaining = entry.remainingHard();
          if (entry.isSoftExpired() || (remaining != null && remaining.toMillis() < 3_000L)) {
            context.renew();
          }
          context.armKeepWarm();
          return;
        }
        // Skip bulk cold prewarming from connection snapshots to avoid startup storms
        if (context.fromSnapshot()) {
          return;
        }
        String flashId = context.stripPrefix("flash:");
        if (flashId != null) {
          // Prewarm stores under the key pattern's static TTL (declared via ZetaKeyPolicyConfigurer pattern.ttl(...))
          context.prewarm(() -> flashSaleLoader.load(context.key()));
          return;
        }
        context.prewarm(); // The key pattern's prewarm policy + static TTL
      }

      @Override
      public void onCool(CoolContext context) {
        context.cancelKeepWarmIfCold();
        // endedLease() is non-null only if this instance actually held a lease; pure COOL tombstone writes return null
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
        // context.entry() is always null for clear events; affectsPrefix() handles overlap between full-table and prefix clears
        if (event.isClear()) {
          return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
        }
        // Reject cross-node origin reload for the orders family; invalidate locally instead
        if (event.isRefresh() && event.affectsPrefix("orders:")) {
          return Admission.INVALIDATE;
        }
        return event.affectsPrefix("users:") ? Admission.PROCEED : Admission.SKIP;
      }

      @Override
      public ValueAction settle(Context context, Object resolvedValue) {
        // Runs only after a peer REFRESH reload succeeds; framework re-checks version, tombstones, and isCacheable before writing
        if (resolvedValue instanceof User user) {
          if (user.deletedAt() != null) {
            return ValueAction.INVALIDATE; // Degrade soft-deleted records to versioned local invalidation
          }
          if (!user.isComplete() && context.hasLiveEntry()) {
            return ValueAction.SKIP; // Retain the live complete local copy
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
<summary><strong><code>SyncPolicy.Admission</code> &amp; <code>SyncPolicy.ValueAction</code> Semantics</strong></summary>

| Admission Decision (`SyncPolicy.Admission`) | `REFRESH`                                                                  | `INVALIDATE`                               | `INVALIDATE_ALL` / `INVALIDATE_PREFIX`                |
| ------------------------------------------- | -------------------------------------------------------------------------- | ------------------------------------------ | ----------------------------------------------------- |
| `PROCEED`                                   | Triggers origin reload, then passes result to `settle`                     | Evicts local entry by version              | Records watermark and joins merged scan               |
| `INVALIDATE`                                | Skips origin reload; degrades to local invalidation (`POLICY_INVALIDATED`) | Same as `PROCEED` (already a delete)       | Same as `PROCEED` (already a local scan)              |
| `SKIP`                                      | Leaves entry unchanged (`POLICY_REJECTED`)                                 | Leaves entry unchanged (`POLICY_REJECTED`) | Excludes this clear from the scan (`POLICY_REJECTED`) |

| Value Decision (`SyncPolicy.ValueAction`) | Effective Behavior                                                                                           |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `SyncPolicy.ValueAction.apply(val)`       | Writes at the event version after re-checking guards and `isCacheable`; degrades to invalidation if rejected |
| `SyncPolicy.ValueAction.INVALIDATE`       | Discards the reloaded value and invalidates locally by version (`POLICY_INVALIDATED`)                        |
| `SyncPolicy.ValueAction.SKIP`             | Keeps the resident local entry unchanged (`POLICY_REJECTED`)                                                 |

</details>

## Monitoring & Documentation

Zeta provides a unified **Actuator diagnostic endpoint** (`/actuator/zeta` on both App and Worker, supporting `?key=` queries) and normalized **Micrometer metrics** (no `.total` suffixes). `zeta.monitor.redact-keys` defaults to `true`, rendering business keys as process-local HMAC tokens.

- Full configuration properties, defaults, validation rules, and tuning tips: [Configuration Reference (CONFIG.md)](docs/CONFIG.md)
- Endpoint request examples, response field details, and full metrics catalog: [Monitoring Guide (MONITOR.md)](docs/MONITOR.md)
- Docker, Compose, Kubernetes/Helm, observability pack, `auth-tokens`/TLS rotation, and smoke checks: [Deployment Guide (DEPLOY.md)](docs/DEPLOY.md)
- Testing tiers, profiles, CI workflows, and Python harnesses: [Testing Guide (TESTING.md)](docs/TESTING.md)
- Contributing, security, and release history: [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md) · [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) · [CHANGELOG.md](CHANGELOG.md)

## Acknowledgments & License

Zeta's design is inspired by JD's [hotkey](https://gitee.com/jd-platform-opensource/hotkey) project, with parts of its algorithms referencing [Aegis](https://github.com/go-kratos/aegis) and [neural](https://github.com/yu120/neural/tree/master).

This project is licensed under the [Apache License 2.0](LICENSE).
