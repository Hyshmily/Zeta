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
  <a href="docs/CONFIG.md">Configuration reference</a> ·
  <a href="docs/MONITOR.md">Monitoring guide</a>
</p>

**Zeta** is a **local-first** caching and real-time hot-key management framework for multi-instance Spring Boot applications.

It needs no external coordination store such as Redis or ZooKeeper and no message broker. Purely through the **direct gRPC connections** between application instances (Apps) and the Worker cluster — an uplink and a downlink stream on one HTTP/2 connection each, it delivers end-to-end hot-key detection, automatic prewarming and keep-warm renewal, multi-node cache coherence and load degradation at minimal overhead — with **zero per-key pre-registration**.

> [!NOTE]
> Zeta `2.0.0` requires **Java 17+** with **Spring Boot 3.5.x**.

## Contents

- [Core features](#core-features)
- [Core mechanisms and benchmarks](#core-mechanisms-and-benchmarks)
- [Quick start](#quick-start)
- [Declarative annotations](#declarative-annotations)
- [Programmatic API and loaders](#programmatic-api-and-loaders)
- [Extension points and event listeners](#extension-points-and-event-listeners)
- [Monitoring and documentation map](#monitoring-and-documentation-map)
- [Acknowledgements and license](#acknowledgements-and-license)
- [Configuration reference (CONFIG.md)](docs/CONFIG.md)
- [Monitoring guide (MONITOR.md)](docs/MONITOR.md)

## Core features

- **No external middleware**: single-node mode works out of the box; cluster mode only needs stateless or lightly stateful Worker nodes, and Apps talk to them over direct gRPC connections, each carrying one uplink and one downlink stream.
- **Two-tier heat awareness**: locally, a HeavyKeeper sketch gives microsecond-level Top-K counting; cluster-wide, Workers issue authoritative `HOT` / `COOL` leases from a sliding window and ordered rules (`EXACT` / `NAMESPACE` / `PREFIX` / `REGEX`).
- **Heat decoupled from TTL**: heat state only decides whether background prewarm and keep-warm run; it never rewrites a TTL the application declared.
- **Lightweight multi-node eventual consistency**: a lock-free monotonic version stamp (`StampClock`), a short write-coalescing window (`BroadcastBuffer`), causal cancellation and invalidation tombstones deliver cross-instance `INVALIDATE` / `REFRESH` without a consensus protocol.
- **Complete source-load protection**: built-in `SingleFlight` coalescing, soft-expiry asynchronous refresh (stale-while-revalidate) and a per-namespace sliding-window circuit breaker.
- **Observability out of the box**: Spring Boot Actuator diagnostic endpoints and fine-grained Micrometer meters.

## Core mechanisms and benchmarks

### Local and cluster detection

```java
private final Zeta zeta;

// read-through: an L1 hit returns immediately; a miss coalesces through SingleFlight and counts as an access
User user = zeta.get("user:123", () -> userRepository.findById(123L));

// count heat only (no L1 read or write; for external caches or detection-only deployments)
zeta.tag("product:123");
zeta.tagAll(Map.of("product:123", 3L, "product:456", 1L));

// pure in-memory probe: no load, no access counting, no reporting side effect
Product cached = zeta.peek("product:123");
```

- **Local layer (on by default)**: every instance runs a HeavyKeeper Top-K sketch. A key entering the Top-K set is marked **local-hot**; that is its own evidence for local prewarm and keep-warm renewal and it is exposed as observability data, but it **never rewrites the TTL the application declared**. A read miss coalesces concurrent requests through SingleFlight; background refresh of soft-expired entries is off by default.
- **Cluster layer (on demand)**: each instance reports access counts over the gRPC stream to the Worker that owns the key on the consistent-hash ring. The Worker keeps a sliding window per key; thresholds are declared in **QPS** (`hot-qps` / `cool-qps`) and converted to window counts against the window actually in force at startup, then compared with the window sum (rules are ordered by `priority` descending, then by match specificity `EXACT` > `NAMESPACE` > `PREFIX` > `REGEX`). `HOT` / `COOL` decisions are broadcast back to every instance of that tenant over the downlink stream of the same gRPC connection, and an instance that connects (a scale-out Pod, a reconnect) receives the Worker's live HOT set on the spot instead of waiting for the next transition.

### Multi-node cache coherence

Zeta borrows the log-replication idea from databases and builds lightweight eventual consistency on the uplink and downlink streams each App holds to each Worker, avoiding heavy consensus protocols such as Paxos or Raft:

1. **Lock-free monotonic version stamps**: when any instance issues a synced write (`put(key, value, PutPolicy.synced())`) or an invalidation, the local lock-free `StampClock` allocates a monotonically increasing `dataVersion`.
2. **Short-window coalescing and causal cancellation**: `BroadcastBuffer` merges writes inside a short window (50 ms by default) and cancels buffered records of older versions before an `INVALIDATE` leaves.
3. **Payload-free sync and in-order reduction**: a synced write **carries no business value over the network** — it only broadcasts a versioned `INVALIDATE`; `refresh(..., sync = true)` broadcasts a `REFRESH` hint. Peers reduce each key's batch in order through `KeyDispatcher`, check the version and the invalidation tombstone, then delete locally or reload through their own `CacheLoader`.
4. **Eventual-consistency backstop**: version comparison, invalidation tombstones and hard TTLs converge within the TTL even when a message is lost.

### Benchmarks

#### Faster: local hot-path throughput

`HotHitBenchmark`, Intel Ultra 9 285H, JDK 26:

| Operation                            | Throughput      | Latency    | Path                                            |
| ------------------------------------ | --------------- | ---------- | ----------------------------------------------- |
| `peek` (in-memory probe)             | **~123M ops/s** | 8.1 ns/op  | Caffeine lookup plus unwrapping, no side effect |
| `get` (L1 hit, single thread)        | **~40M ops/s**  | 25.3 ns/op | Full hot path (TopK + reporter included)        |
| `get` (L1 hit, 8 threads aggregated) | **~99M ops/s**  | 80.8 ns/op | Full hot path (TopK + reporter included)        |
| `get` (L1 hit, 1 KB String value)    | **~39M ops/s**  | 25.9 ns/op | Full hot path                                   |

#### Lower latency: cluster control plane

2 Apps + 2 Workers on one host, loopback, 2 ms polling, in ms:

<p align="left">
  <img src="docs/img/zeta_cluster_latency.png" alt="End-to-end propagation latency of the direct gRPC control plane: synced write to peer invalidation p50 7 ms / p99 18 ms, REFRESH to peer reload p50 28 ms / p99 58 ms, traffic burst to HOT lease on both Apps p50 77 ms / p99 122 ms" width="820">
</p>

| Event → effect                             | Samples (n) | p50 | p90 | p99 | max |
| ------------------------------------------ | ----------: | --: | --: | --: | --: |
| Traffic burst → both Apps hold a HOT lease |           8 |  77 | 122 | 122 | 122 |
| Synced write → peer local copy invalidated |          20 |   7 |  17 |  18 |  18 |
| `REFRESH` → peer reload written            |          20 |  28 |  45 |  58 |  58 |

#### Lighter: memory and GC

3-min phases + 30-min soak (1,000 new keys/s + 1,000 reads/s, 160k tracked keys), JDK 21, G1, App 256 MB / Worker 512 MB:

| Metric                            |                       App |                Worker |
| --------------------------------- | ------------------------: | --------------------: |
| Zeta classes, idle                |                   0.11 MB |               0.03 MB |
| Per cached entry                  |              0.33–0.45 KB |                     — |
| Per tracked key (12/76/268 chars) |                         — | 0.14 / 0.16 / 0.36 KB |
| 10k entries / 60k keys            |                   +3–4 MB |               +7.3 MB |
| 30-min live set                   |            33.3 → 33.5 MB | 47.0 / 50.3 / 77.4 MB |
| Young GC (30 min, ~1.6k ops/s)    | 29–30/min, p99 2.1–2.8 ms |        0–1 per 10 min |
| JVM CPU (30 min, ~1.6k ops/s)     |            0.37–0.44 core |        0.02–0.04 core |

<small>Phase-end live sets; full GCs are diagnostic. First row counts Zeta class instances only; key strings/arrays are JDK-attributed. Window 1 s / 16 slices, 3-min retention, 160k tracked keys.</small>

## Quick start

### 1. Single-node setup

Add the core dependency to a Spring Boot project to enable the L1 cache, SingleFlight deduplication, local hot-key detection and the declarative annotations:

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta</artifactId>
  <version>2.0.0</version>
</dependency>
```

Basic configuration (`application.yml`):

```yaml
zeta:
  # single node: keep zeta-transport-grpc off the classpath — the default dns discovery fails without dns.service
  local:
    top-k: 100 # local Top-K capacity
    min-count: 10 # minimum count to enter the Top-K
    cache:
      max-size: 100000 # process-wide L1 entry bound
    hard-ttl-ms: 300000 # hard expiry (default 5 minutes; Long.MAX_VALUE means never)
    soft-ttl-ms: 0 # background refresh on soft expiry (0 and -1 both mean off)
    key-format: TYPED # physical key encoding: TYPED (collision-safe) | PLAIN (cache:value)
    key-formats: {} # per-namespace overrides, e.g. {products: PLAIN}
    warm:
      enabled: true # global switch for prewarm and keep-warm
      prewarm:
        trigger: OFF # prewarm trigger: OFF | LOCAL | CLUSTER | ANY (a namespace must opt in)
      keep-warm:
        trigger: OFF # keep-warm trigger: independent of soft-ttl (a namespace must opt in)
```

> [!TIP]
> `zeta.report.enabled` defaults to `false` (so neither the reporter nor the hash ring is created by default). Turn it on with `zeta.report.enabled=true` to feed a Worker cluster; the reporter also needs a `ReportSink` from the transport, so with only `zeta` on the classpath (no `zeta-transport-grpc`) no reporter is created and access counts only reach the local HeavyKeeper.

To expose the runtime diagnostic endpoints, add `spring-boot-starter-actuator` and expose them:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,hotkey,hotkeyring
```

Verify local state:

```bash
curl -s localhost:8080/actuator/hotkey | jq '{topK: .local.topK, cacheSize: .local.cacheSize, total: .local.totalRequests}'
```

### 2. Cluster setup (App side)

Add the gRPC transport module on top of the single-node dependency:

```xml
<dependency>
  <groupId>io.github.hyshmily</groupId>
  <artifactId>zeta-transport-grpc</artifactId>
  <version>2.0.0</version>
</dependency>
```

#### Option 1: Kubernetes DNS discovery (default)

On Kubernetes the Worker runs as a StatefulSet, so the pod name is the node id. Naming the headless Service's fully qualified domain name is enough for the App to follow Workers as they scale:

```yaml
zeta:
  app-name: order # tenant key, must match the Worker side exactly
  report:
    enabled: true # off by default: opt in to report access counts to the Workers
  worker-listener:
    enabled: true # receive HOT/COOL decisions and heartbeats from the Workers
  sync:
    enabled: true # optional: cross-instance INVALIDATE / REFRESH sync
  local:
    instance-id: ${HOSTNAME}-1 # unique per replica: the version-stamp node id is its CRC32
  transport:
    discovery: dns # default: resolve the headless Service's SRV records on a cadence
    dns:
      service: zeta-worker.order.svc.cluster.local
      port-name: stream
      refresh-interval: 30s
```

#### Option 2: static Worker list

On bare metal, virtual machines or Docker Compose, switch to `static` and list each Worker as a `host:port` the App can reach:

```yaml
zeta:
  app-name: order
  report:
    enabled: true # off by default: cluster detection needs it
  worker-listener:
    enabled: true
  sync:
    enabled: true
  transport:
    discovery: static
    workers:
      - node-id: worker-1 # must match that Worker's zeta.worker.node-id
        address: worker:9090 # Compose service name; use localhost:9090 from the host
      - node-id: worker-2 # requires `--profile cluster`
        address: worker-2:9090 # localhost:9091 from the host
```

### 3. Deploy the Worker cluster

The Worker aggregates the cluster's report traffic, maintains the sliding windows, evaluates the rules, and relays heartbeats and sync frames between instances. Four deployment options:

#### Option A: Docker Compose (recommended for local and quick verification)

```bash
# the image build needs the Worker JAR; a source build needs JDK 21+ (the image runs on 17+)
# the release archive already contains worker/target/ and .env: run only the compose line
mvn clean package -pl worker -am
docker compose -f worker/docker-compose.yml up -d --build
```

- Exposes the stream port `9090`; the management port `8080` stays inside the container.
- Set `ZETA_APP_NAME` in `worker/.env` to the same value as the App's `zeta.app-name`.
- Compose pins `ZETA_WORKER_NODE_ID` to `worker-1` by default; it must match `workers[].node-id` in the App's static configuration.
- `docker compose -f worker/docker-compose.yml --profile cluster up -d` adds a second Worker (`worker-2`, host port `9091`, its own epoch volume).
- `worker_epoch` / `worker_epoch_2` keep the restart epoch across restarts: `down` keeps them, `down -v` deletes them.

#### Option B: standalone Docker container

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
> In production always set a stable `ZETA_WORKER_NODE_ID` and mount a persistent volume for the `epoch` file. Without a node id the Worker falls back to `INSTANCE_ID` and finally generates one per start, so a statically configured App no longer matches it and epoch persistence across restarts is lost.

#### Option C: Kubernetes StatefulSet

```bash
kubectl apply -f worker/kubernetes.yaml
```

The manifest creates the Namespace, a ConfigMap (`zeta-worker-config`), the headless Service, the StatefulSet, a PodDisruptionBudget and a NetworkPolicy in the `order` namespace:

- **Before applying**: `image:` must be pullable (the published GHCR image is public); `epoch-*` PVCs need a default StorageClass; the CNI must enforce NetworkPolicy, and `app: order` must become the App's label.
- **Namespace**: change `order` in every object, the `kubernetes.io/metadata.name` selector and the App's `dns.service`.
- **Why a StatefulSet**: each replica needs a stable node id (`metadata.name`) and its own epoch volume; with `discovery: dns`, scaling needs no App change.
- **Scaling**: `kubectl -n order scale statefulset/zeta-worker --replicas=3` (the same command scales down); a new pod is `zeta-worker-<n>` with its own epoch PVC, a removed ordinal keeps its PVC until deleted, and a static list needs the entry changed (DNS follows automatically).
- **Rules**: they live in the ConfigMap (mounted at `/etc/zeta`, loaded through `SPRING_CONFIG_ADDITIONAL_LOCATION`), so editing plus a rollout restart is enough — no rebuild:

```bash
kubectl -n order edit configmap zeta-worker-config
kubectl -n order rollout restart statefulset/zeta-worker
```

#### Option D: run the Worker JAR on a JVM

The module ships as an executable jar — its classes live under `BOOT-INF/`, so it cannot be added as a library dependency. Build it and run it with an optional external config file:

```bash
# needs JDK 21+ to build; the jar runs on 17+
mvn clean package -pl worker -am
java -jar worker/target/zeta-worker-2.0.0.jar --spring.config.additional-location=optional:file:/etc/zeta/
```

`/etc/zeta/application.yml` — the packaged configuration enables the Worker, and a Worker that configures no `detection.defaults.*` at all runs the built-in fallback rule (`hot-qps: 1000`, `COOL_FOR_LOW_QPS` below 100 QPS for 30 s); anything written under `detection.defaults` replaces that fallback entirely and must be complete:

```yaml
zeta:
  app-name: order # must match the App's zeta.app-name
  report:
    enabled: false # a Worker-only node never reports
  worker:
    enabled: true
    node-id: worker-1 # stable node id, also the basis of the default epoch file name
    epoch-file: /var/lib/zeta/epoch # must survive restarts
    detection:
      defaults: # with detection on, defaults (hot-qps + cool) must be complete
        hot-qps: 1000
        cool:
          strategy: COOL_FOR_LOW_QPS
          cool-qps: 100
          low-qps-for: 30s
  transport:
    port: 9090
    max-inbound-message-bytes: 8388608
    outbound-queue: 256
    outbound-queue-bytes: 1048576 # per-session payload bound of the sync queue
    keep-alive-time: 30s # must match the App side
```

> [!NOTE]
> The Worker distribution exposes only `health` by default. To enable the read-only detection view `/actuator/hotkey-worker`, add `hotkeyworker` to `management.endpoints.web.exposure.include` and map the path with `management.endpoints.web.path-mapping.hotkeyworker: hotkey-worker` (Spring Boot 3.5 requires an alphanumeric endpoint id).

### 4. Deployment verification

Three steps confirm the App-to-Worker path; each block shows the Compose command and the Kubernetes equivalent.

1. **The Worker's stream port is listening** (and TCP `9090` is allowed from the App's network by the NetworkPolicy):
   ```bash
   # Docker Compose
   docker compose -f worker/docker-compose.yml logs worker | grep "stream endpoint listening"
   # Kubernetes
   kubectl -n order logs statefulset/zeta-worker | grep "stream endpoint listening"
   ```
2. **The App receives Worker heartbeats**:
   ```bash
   # the App's management port, not the Worker's
   curl -s localhost:8080/actuator/hotkey | jq '.worker'
   ```
   `health` should be `healthy` and `msSinceLastAnyHeartbeat` close to `1000`. If it is `-1`, check `zeta.transport.*` connectivity (discovery, Worker `address`), that `zeta.app-name` matches the Worker's tenant, and that the Worker process is alive. Heartbeats are recorded by the downlink dispatcher regardless of `zeta.worker-listener.enabled`, which only gates `TAG_DECISION` and `TAG_HOT_SNAPSHOT`.
3. **The Worker receives report traffic** (expose `hotkeyworker` first: `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE=health,hotkeyworker`):
   ```bash
   # default path; with path-mapping it is /actuator/hotkey-worker
   # Docker Compose
   docker compose -f worker/docker-compose.yml exec worker curl -fsS 'localhost:8080/actuator/hotkeyworker?key=user:42'
   # Kubernetes
   kubectl -n order exec zeta-worker-0 -- curl -fsS 'localhost:8080/actuator/hotkeyworker?key=user:42'
   # several Workers: the key may hash to another replica, so check each pod
   ```
   A positive `windowSum`, or `hot` turning `true` under sustained traffic, means the whole path works. Field details are in [Monitoring guide §4](docs/MONITOR.md#4-worker-detection-diagnostics-actuatorhotkey-worker).

## Declarative annotations

Zeta's annotations follow the Spring Cache style but with stricter semantics:

| Annotation        | Target                               | Semantics                                                                                                                                                                                               |
| ----------------- | ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `@ZetaCached`     | Method, annotation type              | Read-through: a hit returns directly, a miss runs the body once and caches a non-`null` result. `condition` is evaluated before key resolution; `Optional<T>` is unwrapped and the domain value stored. |
| `@ZetaPut`        | Method, annotation type              | Write-through: the body runs first, then a non-`null` result is cached. A key may reference `#result` (evaluated after the body); `sync = true` (default) broadcasts an invalidation to peers.          |
| `@ZetaInvalidate` | Method, annotation type (repeatable) | Invalidation: after the body returns by default (may use `#result`); `beforeInvocation = true` invalidates first. Supports `eachKey` expansion and `allEntries` namespace clearing.                     |

> [!NOTE]
> A method may declare only one read/write/invalidate verb (`@ZetaCached`, `@ZetaPut` and `@ZetaInvalidate` are mutually exclusive), but `@ZetaInvalidate` may be repeated on the same method.

### Composed annotations

`@AliasFor` can wrap business-semantic annotations with identical effect:

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@ZetaCached(cache = "dict", hardTtl = "3600000", softTtl = "-1")
public @interface DictCached {
  @AliasFor(annotation = ZetaCached.class, attribute = "key")
  String key() default "";
}
```

### Common `@ZetaCached` usages

```java
// 1. default composite keys, configuration placeholders and SpEL context variables
@Service
public class CatalogService {

  // cache / hardTtl / softTtl all accept ${...} placeholders (resolved once at startup)
  // with no key, every argument is encoded per DefaultKey (type-tagged, Sets sorted, arrays by content)
  @ZetaCached(cache = "${app.cache.catalog:catalog}", hardTtl = "${app.cache.catalog-ttl:120000}")
  public PageResult<Product> listProducts(Long categoryId, Set<String> tags, int page) {
    return productRepository.findByCategory(categoryId, tags, page);
  }

  // supports #root.methodName, #root.args, #root.target, #root.targetClass and #p0 (#a0)
  @ZetaCached(cache = "catalog_views", key = "#root.methodName + ':' + @tenantContext.current() + ':' + #p0")
  public ProductView view(Long productId) {
    return productRepository.findView(productId);
  }
}

// 2. soft expiry (stale-while-revalidate) plus a dynamic TTL
@Service
public class OrderReadService {

  // softTtl = 10s: a soft-expired entry returns the stale value while one refresh runs in the background
  // hardTtl accepts a dynamic expression, evaluated only on a miss or refresh — the L1 hit path pays nothing
  // note: background refresh calls the method reflectively, outside transactions and security; do not set softTtl
  // on a method whose body depends on request-scoped state
  @ZetaCached(cache = "orders", key = "#orderId", softTtl = "10000", hardTtl = "#isVip ? 120000 : 60000")
  public Order getOrder(String orderId, boolean isVip) {
    return orderRepository.findById(orderId);
  }
}

// 3. precondition bypass and postcondition veto
@Service
public class OrderGuardService {

  // condition runs before key evaluation: with a null orderId the body runs directly, no empty-key error
  // unless runs after a non-null return (#result is the unwrapped domain value): true returns normally without storing
  // a null return is never cached, so unless does not need to re-check #result == null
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

// 4. PLAIN encoding plus a self-registering background warm loader (at most one per namespace)
// configure the format once: zeta.local.key-formats.products=PLAIN
@Service
public class ProductWarmReadService {

  // selfWarmLoader = true: at startup this method becomes the namespace's background loader
  // constraints: the key must be reversible (no-arg constant or single scalar argument), condition is forbidden,
  // unless may only read #result, and prewarming needs a static TTL
  // a transaction or security aspect on the method logs a startup WARN; register through ZetaWarmConfigurer instead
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

### Common `@ZetaPut` usages

```java
@Service
public class AccountWriteService {

  // 1. write back by generated key after an insert, with a dynamic TTL and a result veto
  // a key referencing #result is evaluated after the body returns; unless true or a null #result.id skips the write
  // sync = true (default): store locally and broadcast a versioned INVALIDATE (no value, so permanent hardTtl works)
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

  // 2. local write only: sync = false sends no cross-node broadcast
  // Optional<T> is unwrapped before storing; Optional.empty() skips the write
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

### Common `@ZetaInvalidate` usages

```java
// 1. invalidate first, expand a batch and clear a namespace
@Service
public class InventoryWriteService {

  // beforeInvocation = true: delete before the body runs (no afterCommit delay, #result unavailable)
  @ZetaInvalidate(cache = "inventory", key = "#skuId", beforeInvocation = true, scope = InvalidatePolicy.Scope.BOTH)
  public void deductStock(Long skuId, int quantity) {
    inventoryRepository.decrease(skuId, quantity);
  }

  // eachKey = true expands an array or Iterable (at most 1024 elements per call; key is mandatory)
  @ZetaInvalidate(cache = "inventory", key = "#skuIds", eachKey = true, condition = "#skuIds != null")
  public void deleteAll(long[] skuIds) {
    inventoryRepository.deleteAll(skuIds);
  }

  // allEntries = true clears the whole namespace; mutually exclusive with key / eachKey
  @ZetaInvalidate(cache = "inventory", allEntries = true)
  public void rebuildInventory() {
    inventoryRepository.rebuild();
  }
}

// 2. repeatable declarations, post-invocation safe navigation and remote-only invalidation
@Service
public class ConfigWriteService {

  // post-invocation (default): an exception skips the delete; #result?.configKey tolerates a null return
  // scope = REMOTE: keep this instance's copy and only tell peers to drop theirs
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

## Programmatic API and loaders

### The `Zeta` facade

Inject the `Zeta` bean to reach the full programmatic surface:

- **Data plane**: `get` / `getAll`, `put` / `putAll`, `invalidate` (single or batch) / `clearNamespace` / `clearPrefix` / `clearAll`, `refresh` / `refreshAll`, `peek`, `tag` / `tagAll`.
- **Diagnostics and escape hatches**: `isCacheAvailable()`, `warmPolicies()`, `stats()` (L1 statistics), `detector()` (local Top-K queries), `unsafe()` (direct access to the underlying Caffeine table).

### The `CacheLoader` SPI

Zeta ships no database or RPC client. Every load, background refresh, prewarm and peer `REFRESH` goes through `io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader<K, V>`:

| Method                     | Responsibility and timing                                                        | Default behaviour   |
| -------------------------- | -------------------------------------------------------------------------------- | ------------------- |
| `V load(K key)`            | Called on a foreground read miss                                                 | Abstract            |
| `V reload(K key)`          | Background refresh / prewarm / peer `REFRESH` (detached from the original call)  | Delegates to `load` |
| `boolean isCacheable(V v)` | Admission check before an L1 write (`null` is never cached and never reaches it) | Returns `true`      |

```java
CacheLoader<String, User> userLoader = new CacheLoader<>() {
  @Override
  public User load(String key) {
    // foreground miss: runs on the caller's stack when callerRunsLoader is on, so the caller's
    // transaction and security context are visible
    return userRepository.findByKey(key);
  }

  @Override
  public User reload(String key) {
    // background refresh / prewarm / peer REFRESH: must be stateless and thread-safe
    // returning null keeps the old entry serving until hardTtl instead of turning a usable value into a miss
    return userReadOnlyRepository.findSnapshotByKey(key);
  }

  @Override
  public boolean isCacheable(User value) {
    // false still returns the value to this caller but skips the L1 write; never do blocking I/O here
    return !value.isPlaceholder() && value.isActive();
  }
};

User user = zeta.get("user:1", userLoader);
```

**Behaviour without a registered namespace loader**:

| Framework component                  | Loader registered                                                                                     | No loader                                                                                                                |
| ------------------------------------ | ----------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `HotKeyHandler` prewarm              | Loads a missing value asynchronously and arms a resident's renewal; a connect-time snapshot arms only | Skips prewarming; HOT still fires `HotKeyListener`                                                                       |
| `CacheSyncListener` (peer `REFRESH`) | Reloads asynchronously and updates L1                                                                 | Degrades to a versioned local invalidation (unless `fallbackLoader` is set); the next read reloads                       |
| `SyncPolicy.settle`                  | May rewrite the loaded value before it lands in L1                                                    | Not reached without a loader (`VALUE_NOT_FOUND` invalidates first); under `fallbackLoader`, writes as-is (`isCacheable`) |

### Programmatic warming (`ZetaWarmConfigurer`)

Besides the annotation attribute `selfWarmLoader = true`, a `ZetaWarmConfigurer` bean registers each namespace's loader and its prewarm / keep-warm policy at startup. The registry freezes once every configurer has run and accepts no runtime change:

```java
@Configuration
public class WarmConfiguration {

  @Bean
  ZetaWarmConfigurer warmConfig(UserRepository userRepo, QuoteFeed quoteFeed, GenericSource fallbackSource) {
    return (registry) -> {
      // 1. typed namespace: the framework decodes the physical key back to the key type, so the loader takes Long
      // (key format comes from zeta.local.key-formats.<name>, defaulting to zeta.local.key-format = TYPED)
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
        .keepWarm(HeatTrigger.ANY) // independent of softTtl; must be enabled explicitly
        .register();

      // 2. raw-key namespace: the loader receives the whole physical key, for custom parsing or PLAIN multi-shape keys
      // with zeta.local.key-formats.quotes=PLAIN, physical keys use the "quotes:" prefix
      registry
        .namespaceRaw("quotes")
        .loader((physicalKey) -> quoteFeed.snapshot(physicalKey.substring("quotes:".length())))
        .prewarm(HeatTrigger.ANY)
        .keepWarm(HeatTrigger.CLUSTER)
        .register();

      // 3. global fallback loader: only keys outside every registered namespace (dynamic multi-tenant prefixes)
      registry.fallbackLoader(fallbackSource::load);
    };
  }
}
```

| Registration method         | Loader argument                 | Use case                                                      |
| --------------------------- | ------------------------------- | ------------------------------------------------------------- |
| `.namespace(name, K.class)` | Decoded logical key (`K`)       | A single reversible scalar key (`Long`, `String`, `UUID`, …)  |
| `.namespaceRaw(name)`       | Full physical key (with prefix) | PLAIN multi-shape keys or custom format parsing               |
| `.fallbackLoader(loader)`   | Full physical key               | Namespaces outside the registry, e.g. dynamic tenant prefixes |

> [!IMPORTANT]
> `.loader(Function)` and `.cacheLoader(CacheLoader)` are alternatives; each namespace binds at most one loader (and that is mutually exclusive with `@ZetaCached(selfWarmLoader = true)`). Key formats are declared solely via `zeta.local.key-formats.<name>`; a duplicate namespace registration fails startup.

## Extension points and event listeners

### Observing heat leases and sync outcomes (read-only)

`HotKeyListener` and `SyncHook` are registered as Spring `@Bean`s and may be declared several times. The framework isolates an exception thrown by one callback so it cannot break the per-key ordered dispatch thread.

```java
@Configuration
public class ZetaObserverConfiguration {

  // observe the full lifecycle of Worker heat leases
  @Bean
  public HotKeyListener heatLifecycleMonitor(MeterRegistry metrics) {
    return new HotKeyListener() {
      @Override
      public void onHot(WorkerDecision decision, boolean newlyHot) {
        // newlyHot == false means a renewal broadcast over a live lease
        if (newlyHot) {
          metrics.counter("zeta.hot.granted", "worker", decision.stamp().decisionNodeId()).increment();
        }
      }

      @Override
      public void onCool(HeatLease lease, HeatLease.EndReason reason) {
        // end reasons: COOL (cluster cool-down), INCARNATION_DEAD (Worker gone or restarted), EVICTED (lease table full)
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

  // observe sync outcomes: every event the dispatcher handles hits exactly one of these five callbacks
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
        // a batch of clears becomes one table scan, so this fires once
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

**Callback timing cheat sheet**:

| Extension        | Callback                          | Trigger and enum values                                                                                                                                                                                                                                        |
| ---------------- | --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `HotKeyListener` | `onHot(decision, newlyHot)`       | A valid HOT lease was granted (`newlyHot` is `false` for a renewal broadcast)                                                                                                                                                                                  |
| `HotKeyListener` | `onCool(lease, reason)`           | A live HOT lease ended: `COOL`, `INCARNATION_DEAD`, `EVICTED`                                                                                                                                                                                                  |
| `HotKeyListener` | `onHotSkipped(decision, reason)`  | HOT refused: `VERSION_STALE`, `COVERED_BY_NEWER_DECISION`, `INCARNATION_DEAD`                                                                                                                                                                                  |
| `HotKeyListener` | `onCoolSkipped(decision, reason)` | COOL refused: `VERSION_STALE`, `GHOST_COOL`, `COVERED_BY_NEWER_DECISION`, `INCARNATION_DEAD`                                                                                                                                                                   |
| `SyncHook`       | `afterValueApplied`               | A peer `REFRESH` reloaded successfully and wrote L1                                                                                                                                                                                                            |
| `SyncHook`       | `afterValueDegraded`              | A value sync degraded to a local invalidation: `VALUE_NOT_FOUND`, `VALUE_DECLINED_BY_LOADER`, `DEGRADED_TO_INVALIDATE`, `ABSENT_NOT_PREWARMABLE`, `TTL_NOT_PREWARMABLE`, `REFRESH_REJECTED`, `REFRESH_SUPPRESSED_BREAKER`, `REFRESH_TIMEOUT`, `REFRESH_FAILED` |
| `SyncHook`       | `afterInvalidate`                 | A peer `INVALIDATE` was applied                                                                                                                                                                                                                                |
| `SyncHook`       | `afterClear`                      | A merged clear scan finished                                                                                                                                                                                                                                   |
| `SyncHook`       | `onSkipped`                       | A sync event had no effect: `VERSION_STALE`, `INVALIDATION_TOMBSTONE`, `COVERED_BY_NEWER_EVENT`, `POLICY_REJECTED`, `POLICY_FAILED`                                                                                                                            |

---

### Custom heat actions and sync policy (replacing the defaults)

Exposing a `HotKeyHandler` or `SyncPolicy` bean takes over the default heat response or sync admission logic (autoconfiguration falls back with `@ConditionalOnMissingBean`, so one bean per type wins). The framework still owns lease ordering, the version and tombstone guards, batch reduction and the terminal callbacks; the policy only decides.

```java
@Configuration
public class ZetaStrategyConfiguration {

  // note: this runs on the per-key ordered dispatch thread, so no blocking I/O
  @Bean
  public HotKeyHandler customHotKeyHandler(FlashSaleLoader flashSaleLoader) {
    return new HotKeyHandler() {
      @Override
      public void onHot(HotKeyContext context) {
        if (!context.newlyHot()) {
          return; // a repeat broadcast over the same lease is not a new heat event
        }
        EntryView entry = context.entry();
        if (entry != null && entry.isLive()) {
          // Already resident, but stale or close to its hard deadline: reload now, then arm the cycle.
          if (entry.softExpired() || entry.remainingHardMs() < 3_000L) {
            context.renew();
          }
          context.armKeepWarm();
          return;
        }
        // A connect-time snapshot never prewarms the whole hot set: that is the cold-start stampede.
        if (context.fromSnapshot()) {
          return;
        }
        if (context.inNamespace("flash")) {
          // Dynamic TTL: store under the lifetime this invocation knows. The loader receives the
          // physical key; rawKey() is the decoded form this business loader expects.
          context.prewarm((key) -> flashSaleLoader.load(context.rawKey()), 30_000L, 10_000L);
          return;
        }
        context.prewarm(); // namespace prewarm policy and static TTL
      }

      @Override
      public void onCool(HotKeyContext context) {
        context.cancelKeepWarmIfCold();
        // endedLease() is non-null only when this node actually held a lease; a bare COOL tombstone
        // reports null here.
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
        // current is always null for a clear event; affectsNamespace() handles whole-table and prefix clears
        if (event.isClear()) {
          return event.affectsNamespace("users") ? SyncAdmission.PROCEED : SyncAdmission.SKIP;
        }
        // the orders namespace refuses cross-node reloads and degrades to a local invalidation
        if (event.isValue() && "orders".equals(event.namespace())) {
          return SyncAdmission.INVALIDATE_LOCAL;
        }
        return "users".equals(event.namespace()) ? SyncAdmission.PROCEED : SyncAdmission.SKIP;
      }

      @Override
      public SyncValueAction settle(SyncEvent event, Object resolvedValue, @Nullable EntryView current) {
        // only runs after a successful REFRESH load; the framework re-checks version, tombstone and isCacheable before writing
        if (resolvedValue instanceof User user) {
          if (user.deletedAt() != null) {
            return SyncValueAction.INVALIDATE; // a soft delete degrades to a versioned local invalidation
          }
          if (!user.isComplete() && EntryView.isLive(current)) {
            return SyncValueAction.SKIP; // keep the local copy that has not expired yet
          }
          return SyncValueAction.apply(user.masked());
        }
        return SyncValueAction.apply(resolvedValue);
      }
    };
  }
}
```

**`SyncAdmission` and `SyncValueAction` semantics**:

| Admission decision (`SyncAdmission`) | `REFRESH`                                                           | `INVALIDATE`                                   | `INVALIDATE_ALL` / `INVALIDATE_PREFIX`          |
| ------------------------------------ | ------------------------------------------------------------------- | ---------------------------------------------- | ----------------------------------------------- |
| `PROCEED`                            | Reloads; a success is settled by `settle`                           | Evicts the local entry by version              | Records the watermark and joins the merged scan |
| `INVALIDATE_LOCAL`                   | Skips the reload and invalidates locally (`DEGRADED_TO_INVALIDATE`) | Same as `PROCEED` (it is already a delete)     | Same as `PROCEED` (it is already a local scan)  |
| `SKIP`                               | Leaves the entry untouched (`POLICY_REJECTED`)                      | Leaves the entry untouched (`POLICY_REJECTED`) | That clear skips the scan (`POLICY_REJECTED`)   |

| Value decision (`SyncValueAction`) | Effect                                                                                                            |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `SyncValueAction.apply(val)`       | Writes at the event version after re-checking the guards and `isCacheable`; a refusal degrades to an invalidation |
| `SyncValueAction.INVALIDATE`       | Discards the loaded value and invalidates locally by version (`DEGRADED_TO_INVALIDATE`)                           |
| `SyncValueAction.SKIP`             | Leaves the resident local entry untouched (`POLICY_REJECTED`)                                                     |

> [!NOTE]
> `admit` runs once per reduced effective event (a superseded message reports `COVERED_BY_NEWER_EVENT` directly), and the version/tombstone pre-check runs before the policy. If the policy throws or returns `null`, the framework settles it as `POLICY_FAILED`, so every event fires exactly one terminal `SyncHook` callback.

## Monitoring and documentation map

Zeta provides both **Actuator diagnostic endpoints** (`/actuator/hotkey`, `/actuator/hotkeyring`, `/actuator/hotkey-worker`) and **Micrometer meters**. Set `zeta.monitor.redact-keys=true` to render business keys as process-local tokens instead of verbatim.

- Every property, default, validation rule and tuning hint: [Configuration reference (CONFIG.md)](docs/CONFIG.md)
- Endpoint request examples, response fields and the full meter list: [Monitoring guide (MONITOR.md)](docs/MONITOR.md)

## Acknowledgements and license

Zeta's design was inspired by JD's [hotkey](https://gitee.com/jd-platform-opensource/hotkey); some algorithm implementations reference [Aegis](https://github.com/go-kratos/aegis) and [neural](https://github.com/yu120/neural/tree/master).

This project is open source under the [Apache License 2.0](LICENSE).
