> [!WARNING]
> **Zeta 2.0.0 is currently under development.** The `master` branch contains unreleased, unstable changes and is not recommended for production use. Please use the latest stable release until 2.0.0 is officially released.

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
  <a href="README.zh.md"><strong>中文</strong></a> ·
  <a href="docs/CONFIG.md">Configuration Reference</a> ·
  <a href="docs/MONITOR.md">Monitoring Guide</a>
</p>

**Zeta** is a **Local-First**, multi-instance L1 caching and real-time hotkey governance `gRPC` framework for Spring Boot.

No `Redis`, `ZooKeeper`, or message queue (`Broker`) is required: deploy the Starter alongside lightweight `Worker` nodes to automatically achieve **in-memory local read latency, end-to-end real-time hotkey detection, automatic prewarming and proactive asynchronous refresh, and multi-instance cache consistency** with zero key pre-registration.

<p align="center">
  <img src="docs/img/zeta.webp" alt="Zeta architecture: apps report access counts to a Worker over the uplink stream, the Worker broadcasts hotkey decisions and a connection snapshot over the downlink stream, and apps synchronize across instances" width="720">
</p>

The framework provides cluster-level reporting of local hot keys, identified and tracked by independently deployed Worker nodes, and broadcasts hotkey decisions to all bound application instances. Instances receiving a `HOT` broadcast automatically prewarm missing data asynchronously when the key's resolved warm policy allows it, and attach a background proactive refresh (keep-warm) task to the key. This moves refresh overhead off foreground request paths, keeping hot keys up to date **without blocking business threads** and **significantly reducing duplicate data-source requests for the same key**. Upon receiving a `COOL` broadcast, the corresponding scheduled tasks are automatically canceled according to the key's resolved policy.

At the same time, Zeta returns control to your application via extension points: you can customize prewarming, proactive refresh, and observability behavior after receiving Worker hotkey decision broadcasts, as well as customize how cross-instance cache sync broadcasts are consumed or degraded.

> [!NOTE]
> Zeta `2.0.0` requires **Java 17+** and **Spring Boot 3.5.x**.

## Table of Contents

- [Key Features](#key-features)
- [Core Mechanisms & Benchmarks](#core-mechanisms--benchmarks)
- [Quick Start](#quick-start)
- [Programmatic API & Data Loaders](#programmatic-api--data-loaders)
- [Declarative Annotations](#declarative-annotations)
- [Extension Points & Event Listeners](#extension-points--event-listeners)
- [Monitoring & Documentation](#monitoring--documentation)
- [Acknowledgments & License](#acknowledgments--license)
- [Configuration Reference (CONFIG.md)](docs/CONFIG.md)
- [Monitoring Guide (MONITOR.md)](docs/MONITOR.md)

## Key Features

- **Zero External Middleware Dependencies**  
  No `Redis`, `ZooKeeper`, or `MQ` required. Apps connect directly to Workers over gRPC (HTTP/2), with native support for static worker lists and Kubernetes Headless Service (SRV record) DNS service discovery.
- **Zero Pre-Registration End-to-End Hotkey Governance**  
  No need to declare hot keys ahead of time. Once traffic arrives, cluster-wide hotkey detection, lease issuance, and cooldown reclamation happen automatically; newly scaled-out or reconnected App instances align with current heat state via a connection snapshot.
- **Stampede Protection, Circuit Breaking & Background Keep-Warm (Proactive Refresh)**  
  Built-in in-process SingleFlight to coalesce concurrent origin loads, pattern-sharded sliding-window circuit breakers (one shard per longest-prefix match), loading strategies (soft-TTL background refresh / stale-on-error fallback), plus automatic hotkey prewarming and background keep-warm (proactive refresh).
- **Transaction-Aware Multi-Instance Cache Synchronization**  
  Broadcasts `INVALIDATE` and `REFRESH` across instances, with native Spring transaction integration and rollback support.
- **Spring Boot Native Experience & Observability**  
  Provides `@ZetaCached`, `@ZetaPut`, and `@ZetaInvalidate` annotations alongside a clean `Zeta` programmatic facade; includes built-in Micrometer metrics, Spring Boot Actuator diagnostic endpoints (`/actuator/hotkey`, `/actuator/hotkeyring`), and key redaction support.

## Core Mechanisms & Benchmarks

### Two-Tier Hotkey Detection (Local & Cluster)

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
Product product = zeta.lookup("product:123");
```

- **Local Tier (Enabled by Default)**: All cache misses automatically coalesce concurrent origin loads via `SingleFlight` to reduce pressure on downstream data sources. Meanwhile, keys entering an instance's local Top-K are marked as local signals for the prewarm/keep-warm policy of their key pattern and exposed as observability metrics.
- **Cluster Tier (Opt-In)**: Each instance routes aggregated access counts over a consistent hash ring via an upstream `gRPC` stream to the corresponding Worker node. Workers maintain sliding windows for tracked keys, emit `HOT` / `COOL` decisions when configured rules trigger, and broadcast them along the downstream stream of the same `gRPC` connection to all online application instances under that tenant.

### Multi-Node Cache Consistency

Zeta introduces neither consensus protocols like `Paxos` / `Raft` nor an external `MQ`. Instead, it uses a custom logical clock and payload-free control frames over the existing bidirectional gRPC streams between Apps and Workers to provide lightweight eventual consistency:

1. **Decentralized**: The synchronization layer includes built-in forward clock-drift protection, maintaining reliable cross-node version ordering without a central coordinator.
2. **Spring Transaction-Aware**: Natively integrates with Spring transactions.
3. **Lower Network Overhead**: All cross-instance broadcasts first enter a local buffer. Before transmission, stale pending broadcasts for older versions in the buffer are automatically canceled and coalesced, significantly reducing network and `I/O` overhead.

### Performance Benchmarks

#### Local Hot-Path Throughput

`HotHitBenchmark`, Intel Ultra 9 285H, JDK 26:

| Operation Scenario               | Aggregate Throughput | Avg Latency (Single Thread) | Path Description                                                               |
| :------------------------------- | -------------------: | --------------------------: | :----------------------------------------------------------------------------- |
| `peek` (pure in-memory probe)    |      **~123M ops/s** |                   8.1 ns/op | Caffeine lookup + unwrapping (pure local baseline)                             |
| `get` (L1 hit, single thread)    |       **~40M ops/s** |                  25.3 ns/op | Full hot path (incl. TopK + Reporter; only ~17 ns overhead over `peek`)        |
| `get` (L1 hit, 8 threads)        |       **~99M ops/s** |                  80.8 ns/op | Full hot path (8-thread concurrent aggregate; 80.8 ns amortized per thread)    |
| `get` (L1 hit, 1KB String value) |       **~39M ops/s** |                  25.9 ns/op | Full hot path (direct in-heap reference return; zero deserialization overhead) |

#### Cluster Control-Plane Latency

Single machine, 2 Apps + 2 Workers (loopback, 2 ms state polling, excluding cross-DC RTT), unit: ms:

| Trigger Event → Effective Outcome              | Samples (n) |    p50 | p90 | max | Notes                                                             |
| :--------------------------------------------- | ----------: | -----: | --: | --: | :---------------------------------------------------------------- |
| Sync write → peer local copy invalidated       |          20 |  **7** |  17 |  18 | `INVALIDATE` dispatched immediately                               |
| `REFRESH` → peer origin load & write completed |          20 | **28** |  45 |  58 | Includes 50 ms `BroadcastBuffer` batching window (~25 ms average) |
| Traffic burst → both Apps acquire `HOT` lease  |           8 | **77** | 122 | 122 | Includes client-side periodic reporting + Worker windowing & push |

#### Memory & GC Footprint

3-minute staged test + 30-minute steady-state soak test (measured ~1.6k ops/s sustained reads/writes and new key creation, peaking at 160k tracked keys), JDK 21, G1GC, max heap App 256 MB / Worker 512 MB:

| Metric                                         |                              App |                                          Worker |
| :--------------------------------------------- | -------------------------------: | ----------------------------------------------: |
| Zeta class instances (idle)                    |                          0.11 MB |                                         0.03 MB |
| Memory per cached entry                        |                     0.33–0.45 KB |                                               — |
| Memory per tracked key (12 / 76 / 268 chars)   |                                — |                           0.14 / 0.16 / 0.36 KB |
| Incremental footprint (10k entries / 60k keys) |                          +3–4 MB |                                         +7.3 MB |
| 30-min steady-state live set                   |                   33.3 → 33.5 MB | 47.0 / 50.3 / 77.4 MB (for 12 / 76 / 268 chars) |
| Young GC (30 min)                              | 29–30 cycles/min, p99 2.1–2.8 ms |                            0–1 cycle per 10 min |
| JVM CPU (30 min)                               |                   0.37–0.44 core |                                  0.02–0.04 core |

## Quick Start

### I. Standalone Mode (Single App, No Worker)

Add the core dependency to your Spring Boot project to enable local caching, SingleFlight, local hotkey detection, and declarative annotations:

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta</artifactId>
  <version>2.0.0</version>
</dependency>
```

Basic configuration example (`application.yml`):

```yaml
zeta:
  # Standalone: do NOT include zeta-transport-grpc; default DNS discovery fails startup without dns.service
  local:
    top-k: 100 # Local Top-K ranking capacity
    min-count: 10 # Minimum access count to enter Top-K
    cache:
      max-size: 100000 # Max entries in process-level L1 cache
    hard-ttl-ms: 300000 # Hard TTL (default 5 min; Long.MAX_VALUE means never expire)
    soft-ttl-ms: 0 # Soft-TTL background refresh (0 or -1 disables it by default)
    warm:
      enabled: true # Master switch for prewarming and keep-warm
      prewarm:
        # OFF | LOCAL | CLUSTER | ANY; standalone fires on LOCAL and ANY (applies to key patterns without an explicit trigger; any enabled pattern requires a loader, while TTL falls back to the pattern or global defaults)
        trigger: OFF # Prewarm trigger policy
      keep-warm:
        # OFF | LOCAL | CLUSTER | ANY
        trigger: OFF # Keep-Warm (proactive refresh) trigger policy
```

To expose runtime diagnostic endpoints, add `spring-boot-starter-actuator` and expose the endpoints:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,hotkey,hotkeyring
```

Verify local status:

```bash
curl -s localhost:8080/actuator/hotkey | jq '{topK: .local.topK, cacheSize: .local.cacheSize, total: .local.totalRequests}'
```

### II. 1. Cluster Mode: Deploying the App

Add the `gRPC` transport module on top of the standalone dependency:

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-transport-grpc</artifactId>
  <version>2.0.0</version>
</dependency>
```

Apps support two discovery modes:

#### Option A: Static Worker List

For bare-metal, VM, or Docker Compose environments, switch to `static` mode and list each Worker's reachable `host:port`:

```yaml
zeta:
  app-name: default # Tenant isolation ID; must match the corresponding Workers exactly
  report:
    enabled: true # Disabled by default; must be explicitly enabled for cluster hotkey detection
  worker-listener:
    enabled: true # Receives HOT/COOL decisions and heartbeats from Workers
  sync:
    enabled: true # Optional: enables cross-instance INVALIDATE / REFRESH sync
  transport:
    discovery: static
    workers:
      - node-id: worker-1 # Must match the Worker's zeta.worker.node-id
        address: worker:9090 # Compose service name; use localhost:9090 when running on host
      - node-id: worker-2 # Requires `--profile cluster`
        address: worker-2:9090 # Use localhost:9091 when running App on host
```

#### Option B: Kubernetes DNS Service Discovery (Default)

In Kubernetes environments, Workers are deployed as a StatefulSet where each Pod name serves as its node ID. The App only needs the Headless Service FQDN to automatically discover scaled Worker nodes:

```yaml
zeta:
  app-name: default # Tenant isolation ID; must match the corresponding Workers exactly
  report:
    enabled: true # Disabled by default; must be explicitly enabled for cluster hotkey detection
  worker-listener:
    enabled: true # Receives HOT/COOL decisions and heartbeats from Workers
  sync:
    enabled: true # Optional: enables cross-instance INVALIDATE / REFRESH sync
  local:
    instance-id: ${HOSTNAME}-1 # Unique per replica: version-stamp node ID derives from its CRC32
  transport:
    discovery: dns # Default: periodically resolves Headless Service SRV records
    dns:
      service: zeta-worker.demo.svc.cluster.local
      port-name: stream
      refresh-interval: 30s
```

### II. 2. Cluster Mode: Deploying Workers

#### Worker Rule Configuration (Applies to All Deployment Modes)

Whether started via Docker Compose, standalone Docker containers, Kubernetes (ConfigMap mounted at `/etc/zeta`), or directly as a JAR, the Worker artifact enables its own service by default and follows the same configuration and fallback rules:

- **Default Hotkey Fallback Rule (All-or-Nothing)**: Any key not matching `detection.rules` falls back to `detection.defaults`. When **none** of `zeta.worker.detection.defaults.*` is configured, the built-in fallback is enabled automatically (`hot-qps: 1000`, cooling down after staying below `100 QPS` for `30s`). Once **any key** under this block is set via config file or environment variable, the entire built-in fallback is disabled and you must specify all required fields for the chosen cooldown strategy.
- **External Configuration Example** (e.g., `/etc/zeta/application.yml` or `application.yml` in a K8s ConfigMap; equivalents can also be injected via environment variables):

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

For full configuration options, defaults, and startup validation rules, see [Configuration Reference §11 Worker Hotspot Detection Rules and Cooling](docs/CONFIG.md#11-worker-hotspot-detection-rules-and-cooling).

> [!NOTE]
> Workers expose only `/actuator/health` by default. To enable the read-only detection diagnostic endpoint, expose `hotkeyworker` in configuration (accessible at `/actuator/hotkeyworker` by default). Because Spring Boot Actuator requires endpoint IDs to be alphanumeric, add `path-mapping` if you prefer the `/actuator/hotkey-worker` path:
>
> ```yaml
> management:
>   endpoints:
>     web:
>       exposure:
>         include: health,hotkeyworker
>       path-mapping:
>         hotkeyworker: hotkey-worker # Optional: omit to access /actuator/hotkeyworker directly
> ```

Workers support four deployment options:

| Option                                                                                | Target Environment          | Description                                                                                 |
| :------------------------------------------------------------------------------------ | :-------------------------- | :------------------------------------------------------------------------------------------ |
| [A. Docker Compose](#option-a-docker-compose-recommended-for-local--quick-validation) | Local / CI quick validation | Spin up one or two Workers with a single command; Dockerfile & config included in repo      |
| [B. Standalone Docker Container](#option-b-standalone-docker-container)               | Existing container runtime  | Run individual containers with `docker run`, explicitly passing node ID and epoch volume    |
| [C. Kubernetes StatefulSet](#option-c-kubernetes-statefulset)                         | Kubernetes production       | Stable Pod names serve as node IDs; pairs with DNS discovery to track scaling automatically |
| [D. Running the Worker JAR Directly](#option-d-running-the-worker-jar-directly)       | Bare-metal / VM             | Launch with `java -jar` and optionally override default settings from an external directory |

#### Option A: Docker Compose (Recommended for Local & Quick Validation)

##### Startup I.

```bash
# Image build depends on the packaged Worker JAR; source builds require JDK 21+ (runtime image uses 17+)
# Release archives already include worker/target/ and .env: only run the compose command
mvn clean package -pl worker -am
docker compose -f worker/docker-compose.yml up -d --build
```

Starts a single Worker node by default:

| Compose Service | node id    | Host Port | Container Port | Epoch Volume   | App-Side `address`                       |
| :-------------- | :--------- | :-------- | :------------- | :------------- | :--------------------------------------- |
| `worker`        | `worker-1` | `9090`    | `9090`         | `worker_epoch` | `worker:9090` (`localhost:9090` on host) |

```bash
docker compose -f worker/docker-compose.yml exec worker \
  curl -fsS http://localhost:8080/actuator/health
```

##### Startup II.

Start in cluster profile mode:

```bash
docker compose -f worker/docker-compose.yml --profile cluster up -d
```

Starts two Worker nodes by default:

| Compose Service | node id    | Host Port | Container Port | Epoch Volume     | App-Side `address`                         |
| :-------------- | :--------- | :-------- | :------------- | :--------------- | :----------------------------------------- |
| `worker`        | `worker-1` | `9090`    | `9090`         | `worker_epoch`   | `worker:9090` (`localhost:9090` on host)   |
| `worker-2`      | `worker-2` | `9091`    | `9090`         | `worker_epoch_2` | `worker-2:9090` (`localhost:9091` on host) |

Both share the tenant settings in `x-worker-environment`. Management port `8080` is not published to the host and is reachable only inside the container network. Always include `--profile cluster` when stopping or running `down`; otherwise `worker-2` will be skipped.

To add a third or additional Worker, duplicate the service block in Compose:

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

#### Option B: Standalone Docker Container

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

| Container name | node id    | Host Port | Container Port | Epoch Volume        | App-Side `address`                       |
| :------------- | :--------- | :-------- | :------------- | :------------------ | :--------------------------------------- |
| `zeta-worker`  | `worker-1` | `9090`    | `9090`         | `zeta_worker_epoch` | `<host>:9090` (`localhost:9090` locally) |

#### Option C: Kubernetes StatefulSet

By default, the manifest creates a Namespace (`demo`), ConfigMap (`zeta-worker-config`), Headless Service, StatefulSet, PDB, and NetworkPolicy. A StatefulSet gives each replica a stable `node-id` (derived from `metadata.name`) and an independent persistent `epoch` volume; combined with `discovery: dns`, scaling requires zero App configuration changes.

**Pre-Deployment Checklist:**

| Setting           | Location                            | Requirements & Notes                                                                                                                                            |
| :---------------- | :---------------------------------- | :-------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Image             | `StatefulSet` (`image:`)            | Ensure cluster nodes can pull the image; add `imagePullSecrets` for private registries                                                                          |
| Tenant ID         | `StatefulSet` env (`ZETA_APP_NAME`) | Must match `zeta.app-name` on the App side                                                                                                                      |
| Persistent Volume | `volumeClaimTemplates` (`epoch-*`)  | Relies on the cluster's default `StorageClass` (otherwise specify `storageClassName` explicitly)                                                                |
| Traffic Policy    | `NetworkPolicy` (`app: demo`)       | Requires CNI NetworkPolicy support; replace `app: demo` with your actual App Pod label                                                                          |
| Namespace         | Manifest + App config               | Renaming `demo` requires updating 3 places: `Namespace` / resource `namespace` in manifest, `kubernetes.io/metadata.name` in `NetworkPolicy`, and `dns.service` |

**Deployment, Scaling & Updating Rules:**

```bash
# 1. Deploy (after updating the manifest per the checklist above)
kubectl apply -f worker/kubernetes.yaml

# 2. Scale (new replicas are named zeta-worker-<n> with dedicated PVCs)
#    - Scaling down retains older PVCs so epochs remain monotonically increasing; delete manually only after permanent decommissioning
#    - DNS discovery tracks changes automatically; static-list mode requires updating App configs in sync
kubectl -n demo scale statefulset/zeta-worker --replicas=3

# 3. Update config & rules (ConfigMap mounts at /etc/zeta via SPRING_CONFIG_ADDITIONAL_LOCATION; no image rebuild needed)
kubectl -n demo edit configmap zeta-worker-config
kubectl -n demo rollout restart statefulset/zeta-worker
```

#### Option D: Running the Worker JAR Directly

This module builds an executable Spring Boot JAR (classes live under `BOOT-INF/`, so it cannot be added as a library dependency). Once built, run it directly and optionally override defaults via an external directory (starts normally even if the directory or file does not exist):

```sh
# Building requires JDK 21+; runtime requires JDK 17+
mvn clean package -pl worker -am
java -jar worker/target/zeta-worker-2.0.0.jar --spring.config.additional-location=optional:file:/etc/zeta/
```

```yaml
zeta:
  app-name: default # Tenant isolation ID; must match App's zeta.app-name
  report:
    enabled: false # Dedicated Worker nodes do not report metrics upstream
  worker:
    enabled: true
    node-id: worker-1 # Stable node ID; also used to derive default epoch filename
    epoch-file: /var/lib/zeta/epoch # Must persist across restarts
    detection:
      defaults: # Once any key is present, hot-qps + cool must be fully specified per strategy
        hot-qps: 1000
        cool:
          strategy: COOL_FOR_LOW_QPS
          cool-qps: 100
          low-qps-for: 30s
  transport:
    port: 9090
    max-inbound-message-bytes: 8388608
    outbound-queue: 256
    outbound-queue-bytes: 1048576 # Per-session sync queue payload byte limit
    keep-alive-time: 30s # Must match the App side
```

### III. Deployment Verification

1. **Verify the Worker stream endpoint is listening** (ensure App networking and NetworkPolicy allow TCP `9090`):

   ```bash
   # Docker Compose (adjust service name per docker-compose.yml)
   docker compose -f worker/docker-compose.yml logs worker | grep "stream endpoint listening"
   # Kubernetes (defaults to one Pod for multi-replica sets; use -l app=zeta-worker to inspect all replicas)
   kubectl -n demo logs statefulset/zeta-worker | grep "stream endpoint listening"
   ```

2. **Verify the App is receiving Worker heartbeats** (ensure the App exposes the `hotkey` endpoint, and query the **App management port**, not Worker port `8080`):

   ```bash
   # Local / Docker Compose (substitute your App's actual management host and port)
   curl -s http://<app-host>:<app-mgmt-port>/actuator/hotkey | jq '.worker'
   # Kubernetes (run inside the App Pod or port-forward locally first)
   kubectl -n demo exec <app-pod> -- curl -s localhost:8080/actuator/hotkey | jq '.worker'
   ```

   Under normal operation, `health` should be `healthy` and `msSinceLastAnyHeartbeat` should stay within the heartbeat interval (typically `0–1000+` ms). If it reads `-1`, check `zeta.transport.*` connectivity (discovery mode and Worker addresses), verify `zeta.app-name` matches the Worker tenant, and confirm the Worker process is running. Heartbeats update the health view directly from the downstream channel even when `zeta.worker-listener.enabled` is `false`.

3. **Verify the Worker is receiving reported traffic**: expose the diagnostic endpoint on the Worker (`MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,hotkeyworker`), issue several read requests to the App for a target key (e.g., `user:42`), then query:
   ```bash
   # Default path without path-mapping; /actuator/hotkey-worker if mapped
   # Docker Compose
   docker compose -f worker/docker-compose.yml exec worker curl -fsS 'localhost:8080/actuator/hotkeyworker?key=user:42'
   # Kubernetes
   kubectl -n demo exec zeta-worker-0 -- curl -fsS 'localhost:8080/actuator/hotkeyworker?key=user:42'
   # In multi-replica deployments, the key may hash to another Worker; if windowSum is 0, check the remaining replicas
   ```
   A `windowSum` greater than `0`—or `hot` flipping to `true` under sustained load—confirms the full pipeline is connected. See [Monitoring Guide §4](docs/MONITOR.md#4-worker-detection-diagnostics-actuatorhotkey-worker) for detailed field descriptions.

## Programmatic API & Data Loaders

### Facade Interface: `Zeta`

Inject the `Zeta` bean (Spring bean name `zeta`) to access the full programmatic API:

### `CacheLoader` & `BatchCacheLoader` SPI

Zeta does not bundle a database or RPC client. Single-key reads and refreshes plug in through `io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader<K, V>`, and batch reads/refreshes/prewarms plug in through `io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader<K, V>` (both are `@FunctionalInterface`s, so a Lambda, method reference, or `Supplier` works directly for single reads):

| Interface Method                                                 | Responsibility & Invocation Context                                                                                                                                                                                          | Default Behavior                  |
| ---------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- |
| `CacheLoader.load(K)` / `BatchCacheLoader.loadBatch(Set<K>)`     | Called on foreground read misses (`loadBatch` receives one unmodifiable key set per circuit-breaker shard)                                                                                                                   | Abstract method                   |
| `CacheLoader.reload(K)` / `BatchCacheLoader.reloadBatch(Set<K>)` | Background soft refresh / manual `refresh` & `refreshAll` / prewarm / peer `REFRESH` (off caller stack; `refreshAll` passes the whole distinct batch once, while `getAll` / `prewarmAll` / `renewAll` invoke once per shard) | Delegates to `load` / `loadBatch` |
| `isCacheable(K, V)`                                              | Per-key admission check before writing to L1 (`null` is never cached and skips this method)                                                                                                                                  | Returns `true`                    |

```java
// Simple usage: pass a Supplier or method reference directly (isCacheable defaults to true)
User simple = zeta.get("user:1", () -> userRepository.findByKey("user:1"));

Map<String, User> batch = zeta.getAll(keys, userRepository::findAllByKeys);

// Cache-aside request read: counts hit/miss like get without a loader; on a miss the caller loads and puts explicitly
Map<String, User> cached = zeta.lookupAll(keys);

// Full control: distinguish foreground vs. background loads and filter cache admission per key
CacheLoader<String, User> userLoader = new CacheLoader<>() {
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

**Framework Behavior Across Loader Registration States**:

| Framework Component                              | Loader Registered for the Key's Pattern (or `fallbackLoader` Matched)                                        | No Loader Registered                                                                                                                                                                                  |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HotKeyHandler` prewarm                          | Asynchronously loads missing values and arms keep-warm for resident entries; snapshots arm keep-warm only    | Skips prewarming; `HOT` still triggers `HotKeyListener` normally                                                                                                                                      |
| `CacheSyncListener` (peer `REFRESH`)             | Asynchronously reloads from origin and updates L1 by version                                                 | Degrades to versioned local invalidation (`NO_LOADER` when a live resident exists or cold prewarm is eligible; `NOT_PREWARMABLE` when absent/hard-expired and not prewarmable); reloaded on next read |
| `SyncPolicy.settle` (peer `REFRESH` commit hook) | Invoked after reload completes to transform or intercept the result (re-checks `isCacheable` if transformed) | Not invoked (already degraded to local invalidation due to missing Loader)                                                                                                                            |

### Programmatic Prewarm Registration (`ZetaWarmConfigurer`)

Background triggers (`prewarm` / `keep-warm`) and pattern static TTLs live centrally by key pattern—registered via `ZetaWarmConfigurer` or overridden operationally via `zeta.local.warm.overrides`—while background loaders can come either from `@ZetaCached(warmPattern = ...)` (for simple invertible read methods) or from `ZetaWarmConfigurer` (for complex key mappings, custom `CacheLoader`, pattern TTL overrides, or `fallbackLoader`; Zeta never auto-detects standalone `@Bean CacheLoader<String, Object>` beans). A pattern is either an exact business key (`"home_banner"`) or a business-key prefix written with a trailing `*` (`"users:*"`), configured through the Lambda DSL `registry.pattern(pattern, rule -> ...)` that seals and publishes automatically when the lambda returns. Once all configurers finish running, the registry is frozen at startup and rejects runtime mutations:

```java
@Configuration
public class WarmConfiguration {

  @Bean
  ZetaWarmConfigurer warmConfig(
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
            new CacheLoader<String, User>() {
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
      // peer-written value are all built under this TTL instead of the global zeta.local.hard-ttl-ms
      registry.pattern("flash:*", (rule) -> rule.ttl(Duration.ofSeconds(30)));

      // 5. Global fallback Loader: applies only to keys no declared pattern governs (e.g., dynamic multi-tenant prefixes)
      registry.fallbackLoader(fallbackSource::load);
    };
  }
}
```

| Registration Method                         | Parameter Passed to Loader               | Use Case                                                                |
| ------------------------------------------- | ---------------------------------------- | ----------------------------------------------------------------------- |
| `.pattern("users:*", p -> p.loader(...))`   | The business key as written (`users:42`) | A prefix family: every key that starts with `users:`                    |
| `.pattern("orders:*", p -> p.suffixLoader)` | The suffix after the prefix (`42`)       | A prefix family whose loader expects only the ID/suffix                 |
| `.pattern("home_banner", p -> p.loader(s))` | None (`Supplier`) or exact key           | One exact entry or key-free singleton source                            |
| `.fallbackLoader(loader)`                   | The business key                         | Keys no declared pattern governs, such as dynamic multi-tenant prefixes |

## Declarative Annotations

Zeta provides declarative annotations similar in style to Spring Cache, with stricter semantics:

| Annotation        | Target                          | Core Semantics                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ----------------- | ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@ZetaCached`     | Method, Annotation Type         | Read-through: returns immediately on hit; on miss executes once and caches non-`null` results. `key` is mandatory and its SpEL result is the literal cache key. `condition` runs before key evaluation; `Optional<T>` is unwrapped automatically. `hardTtl` / `softTtl` are **static** lifetime declarations: readable duration literals (`"500ms"`, `"30s"`, `"5m"`, `"1h"`, `"7d"`, `"PT5M"`), `"permanent"` (`hardTtl` only), `"off"` (`softTtl` only), integer ms, `${...}` placeholders, or context-free SpEL evaluated at startup (expressions depending on invocation arguments/`#root`/beans fail startup; use `@ZetaPut` for a per-call TTL). Declaring `warmPattern` also registers this static TTL as the pattern's `TtlContract`, so read fills, prewarm, refresh and renewal share one lifetime. `stalePolicy` (`SOFT_REFRESH` / `REVALIDATE` / `RETURN`) and `report` control stale handling and Worker reporting. Optional `warmPattern` registers the method itself as its key pattern's background loader when invertible (0-arg exact key or 1 invertible scalar arg for a trailing-`*` prefix; background triggers stay in `ZetaWarmConfigurer` / `zeta.local.warm.overrides`). |
| `@ZetaPut`        | Method, Annotation Type         | Write-through: executes method body first, then caches non-`null` results. `key` is mandatory and supports `#result` (evaluated post-return); `hardTtl` / `softTtl` accept the same duration, keyword, and placeholder forms as `@ZetaCached`, plus invocation-dependent SpEL expressions (including `#result`); defaults to `sync = false` (local-only, like `PutPolicy.defaults()`). May carry `@ZetaInvalidate` removals on the same method.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `@ZetaInvalidate` | Method, Annotation (Repeatable) | Cache invalidation: runs after method return by default (supports `#result`); `beforeInvocation = true` invalidates beforehand. Targets strictly one of `key` (`invalidate`), `keys` (array/`Iterable` batch via `invalidateAll`), or `prefix` (`clearPrefix` semantics); declaring none or more than one fails startup.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |

### Composed Annotations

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

### Common `@ZetaCached` Usage

```java
// 1. Mandatory key expression, property placeholders, and SpEL root variables
@Service
public class CatalogService {

  // key / hardTtl / softTtl all support ${...} placeholders (resolved once at startup)
  // hardTtl / softTtl accept readable durations ("500ms", "30s", "5m", "1h", "7d", "PT5M"),
  // keywords ("permanent" on hardTtl, "off" on softTtl), integer ms, and startup-folded context-free SpEL (no arguments/beans; per-call TTL uses @ZetaPut).
  // key is required: there is no implicit default key, so write the business key out.
  // The expression's result is stored verbatim — "catalog:7:1" here — and every non-null scalar is
  // accepted (String.valueOf), while arrays, Collections and Maps are rejected as a top-level key.
  @ZetaCached(
    key = "'${app.cache.catalog:catalog}:' + #categoryId + ':' + #page",
    hardTtl = "${app.cache.catalog-ttl:2m}"
  )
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
  // hardTtl is static (per-class lifetimes go in the key pattern's ZetaWarmConfigurer TTL); per-call TTL belongs to @ZetaPut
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

// 4. Constant key & invertible @ZetaCached(warmPattern = ...) loader binding
@Service
public class BannerReadService {

  // An exact business key needs no SpEL beyond a quoted literal.
  // Declaring warmPattern binds this method itself as the background loader for "home_banner",
  // while prewarm/keep-warm triggers (and any pattern TTL overrides) live in ZetaWarmConfigurer or zeta.local.warm.overrides.
  // Prefix patterns (e.g. warmPattern = "users:*", key = "'users:' + #id") require a single invertible scalar parameter;
  // multi-arg keys or methods needing caller-scoped advice register via ZetaWarmConfigurer instead.
  @ZetaCached(key = "'home_banner'", warmPattern = "home_banner", report = true)
  public Banner getHomeBanner() {
    return bannerRepository.load();
  }
}
```

### Common `@ZetaPut` Usage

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

### Common `@ZetaInvalidate` Usage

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
  // Every element is one complete business key, and key / keys / prefix are strictly mutually exclusive.
  @ZetaInvalidate(keys = "#skuKeys", condition = "#skuKeys != null")
  public void deleteAll(String[] skuKeys) {
    inventoryRepository.deleteAll(skuKeys);
  }

  // prefix: clears the whole family through clearPrefix, and is strictly mutually exclusive with key / keys.
  // End the prefix with a separator — "inventory" would also sweep "inventory_audit:1"
  @ZetaInvalidate(prefix = "'inventory:'")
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

## Extension Points & Event Listeners

### Observing Heat Leases & Sync Terminal States (Read-Only Listeners)

Both `HotKeyListener` and `SyncHook` are registered as Spring `@Bean`s, and multiple beans can be registered simultaneously. The framework isolates exceptions thrown by individual callbacks so key-ordered dispatch threads are never disrupted.

```java
@Configuration
public class ZetaObserverConfiguration {

  // Observe the full lifecycle of Worker heat leases
  @Bean
  public HotKeyListener heatLifecycleMonitor(MeterRegistry metrics) {
    return new HotKeyListener() {...};
  }

  // Observe cross-node sync terminal outcomes
  @Bean
  public SyncHook syncAuditHook(MeterRegistry metrics) {
    return new SyncHook() {...};
  }
}
```

**Callback Trigger Quick Reference**:

| Extension Interface | Callback Method                               | Trigger Condition & Enum Values                                                                                                                                                                                                                                    |
| ------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `HotKeyListener`    | `onHot(HotEvent)`                             | Valid `HOT` lease granted (`HotKeyListener.HotEvent`: `lease()`, `key()`, `stamp()`, `newlyHot()`, `fromSnapshot()`, `inPrefix()`, `stripPrefix()`; `newlyHot()` is `false` on lease renewal broadcasts)                                                           |
| `HotKeyListener`    | `onCool(CoolEvent)`                           | Active `HOT` lease ended (`HotKeyListener.CoolEvent`: `lease()`, `key()`, `stamp()`, `reason()`, `fromSnapshot()`, `inPrefix()`, `stripPrefix()`; `HeatLease.EndReason`: `COOL`, `INCARNATION_DEAD`, `EVICTED`)                                                    |
| `HotKeyListener`    | `onHotSkipped(decision, reason)`              | `HOT` rejected (`DecisionSkipReason`): `VERSION_STALE`, `COVERED_BY_NEWER_DECISION`, `INCARNATION_DEAD` (`WorkerDecision` exposes `key()`, `stamp()`, `kind()`, `isHot()`, `isCool()`, `inPrefix()`, `stripPrefix()`)                                              |
| `HotKeyListener`    | `onCoolSkipped(decision, reason)`             | `COOL` rejected (`DecisionSkipReason`): `VERSION_STALE`, `GHOST_COOL`, `COVERED_BY_NEWER_DECISION`, `INCARNATION_DEAD`                                                                                                                                             |
| `SyncHook`          | `afterRefresh(event, entry)`                  | Peer `REFRESH` reloaded successfully and wrote to L1                                                                                                                                                                                                               |
| `SyncHook`          | `afterRefreshDegraded(event, reason, effect)` | Peer `REFRESH` degraded to local invalidation (`SyncHook.DegradeReason`, with `SyncHook.DegradeEffect` of `REMOVED` / `SOFT_EXPIRED`): `NO_LOADER`, `EMPTY`, `DECLINED`, `POLICY_INVALIDATED`, `NOT_PREWARMABLE`, `SATURATED`, `BREAKER_OPEN`, `TIMEOUT`, `FAILED` |
| `SyncHook`          | `afterInvalidate(event)`                      | Peer `INVALIDATE` applied                                                                                                                                                                                                                                          |
| `SyncHook`          | `afterClear(clears, affectedEntries)`         | Merged batch clear scan completed                                                                                                                                                                                                                                  |
| `SyncHook`          | `onSkipped(event, reason)`                    | Sync event not applied (`SyncHook.SkipReason`): `VERSION_STALE`, `INVALIDATION_TOMBSTONE`, `COVERED_BY_NEWER_EVENT`, `POLICY_REJECTED`, `POLICY_FAILED`                                                                                                            |

---

### Customizing Heat Actions & Sync Policies (Replacing Defaults)

Expose a `HotKeyHandler` or `SyncPolicy` bean to replace the default heat response actions or sync admission logic (auto-configuration backs off via `@ConditionalOnMissingBean`; only one bean per type is active). The framework continues to handle lease ordering, version/tombstone guards, batch reduction, and terminal callbacks, leaving your code focused purely on policy decisions.

```java
@Configuration
public class ZetaStrategyConfiguration {

  // Note: executes on a key-ordered dispatch thread; never perform synchronous blocking I/O here
  @Bean
  public HotKeyHandler customHotKeyHandler(FlashSaleLoader flashSaleLoader) {
    return new HotKeyHandler() {
      @Override
      public void onHot(HotKeyContext context) {
        if (!context.newlyHot()) {
          return; // Repeated broadcast for an existing lease is not a new heat event
        }
        EntryView entry = context.entry();
        if (entry != null && entry.isLive()) {
          // Live resident entry exists and is soft-expired or close to hard expiry: trigger immediate keep-warm refresh now, then arm keep-warm
          if (entry.softExpired() || entry.remainingHardMs() < 3_000L) {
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
          // Prewarm stores under the key pattern's static TTL (declared via ZetaWarmConfigurer pattern.ttl(...))
          context.prewarm(() -> flashSaleLoader.load(context.key()));
          return;
        }
        context.prewarm(); // The key pattern's prewarm policy + static TTL
      }

      @Override
      public void onCool(HotKeyContext context) {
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
          return Admission.INVALIDATE_LOCAL;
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

**`SyncPolicy.Admission` & `SyncPolicy.ValueAction` Semantics**:

| Admission Decision (`SyncPolicy.Admission`) | `REFRESH`                                                                  | `INVALIDATE`                               | `INVALIDATE_ALL` / `INVALIDATE_PREFIX`                |
| ------------------------------------------- | -------------------------------------------------------------------------- | ------------------------------------------ | ----------------------------------------------------- |
| `PROCEED`                                   | Triggers origin reload, then passes result to `settle`                     | Evicts local entry by version              | Records watermark and joins merged scan               |
| `INVALIDATE_LOCAL`                          | Skips origin reload; degrades to local invalidation (`POLICY_INVALIDATED`) | Same as `PROCEED` (already a delete)       | Same as `PROCEED` (already a local scan)              |
| `SKIP`                                      | Leaves entry unchanged (`POLICY_REJECTED`)                                 | Leaves entry unchanged (`POLICY_REJECTED`) | Excludes this clear from the scan (`POLICY_REJECTED`) |

| Value Decision (`SyncPolicy.ValueAction`) | Effective Behavior                                                                                           |
| ----------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| `SyncPolicy.ValueAction.apply(val)`       | Writes at the event version after re-checking guards and `isCacheable`; degrades to invalidation if rejected |
| `SyncPolicy.ValueAction.INVALIDATE`       | Discards the reloaded value and invalidates locally by version (`POLICY_INVALIDATED`)                        |
| `SyncPolicy.ValueAction.SKIP`             | Keeps the resident local entry unchanged (`POLICY_REJECTED`)                                                 |

## Monitoring & Documentation

Zeta provides both **Actuator diagnostic endpoints** (`/actuator/hotkey`, `/actuator/hotkeyring`, `/actuator/hotkeyworker` — `/actuator/hotkey-worker` only when `management.endpoints.web.path-mapping.hotkeyworker` is configured) and **Micrometer metrics**. Setting `zeta.monitor.redact-keys=true` renders business keys as process-local tokens instead of plaintext.

- Full configuration properties, defaults, validation rules, and tuning tips: [Configuration Reference (CONFIG.md)](docs/CONFIG.md)
- Endpoint request examples, response field details, and full metrics catalog: [Monitoring Guide (MONITOR.md)](docs/MONITOR.md)

## Acknowledgments & License

Zeta's design is inspired by JD's [hotkey](https://gitee.com/jd-platform-opensource/hotkey) project, with parts of its algorithms referencing [Aegis](https://github.com/go-kratos/aegis) and [neural](https://github.com/yu120/neural/tree/master).

This project is licensed under the [Apache License 2.0](LICENSE).
