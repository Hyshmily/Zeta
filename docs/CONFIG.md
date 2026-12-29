[← Home](../README.md) · [中文](CONFIG.zh.md) · [API](API.md) · [Extensions](EXTENSIONS.md) · [Monitor](MONITOR.md) · [Deploy](DEPLOY.md)

# Zeta Configuration Reference

All Zeta configuration properties live under the `zeta.*` prefix and are grouped by concern:

- **Shared by both sides**: `zeta.app-name`, `zeta.transport.*`, `zeta.monitor.redact-keys`
- **App-side**: `zeta.workers`, `zeta.cluster.*`, `zeta.cache.*`, `zeta.load.*`, `zeta.detector.*`, `zeta.warm.*`, `zeta.circuit-breaker.*`, `zeta.report.*`, `zeta.executors.*`, `zeta.sync.*`, `zeta.decision.*`
- **Worker-side**: `zeta.worker.*`

Every time/interval property is a Spring Boot `Duration` (`50ms`, `5s`, `10m`, `1h`, or ISO-8601 `PT5M`), and every size property is a Spring Boot `DataSize` (`8MB`, `1048576B`). The global `zeta.cache.hard-ttl` accepts durations, bare millisecond counts, or `permanent`. There is no global soft TTL: soft expiry windows exist only where declared (`@ZetaCached`, `@ZetaPut`, `ZetaKeyPolicyConfigurer`, `PutPolicy`), where `off` / `-1` disables them.

## Table of Contents

- [1. Deployment, Activation, and Tenant Identity](#1-deployment-activation-and-tenant-identity)
- [2. Local Hotspot Detection (HeavyKeeper TopK)](#2-local-hotspot-detection-heavykeeper-topk)
- [3. L1 Cache, TTL, and Background Warming](#3-l1-cache-ttl-and-background-warming)
- [4. Origin Loading, Executors, and Refresh](#4-origin-loading-executors-and-refresh)
- [5. Circuit Breaker](#5-circuit-breaker)
- [6. Reporting](#6-reporting)
- [7. gRPC Stream Transport, Auth, and TLS](#7-grpc-stream-transport-auth-and-tls)
- [8. Decision Listener, Sync, and Diagnostics](#8-decision-listener-sync-and-diagnostics)
- [9. Worker Configuration and Rules](#9-worker-configuration-and-rules)

---

## 1. Deployment, Activation, and Tenant Identity

Setting a non-empty `zeta.workers` list or registering a `@Bean WorkerDiscovery` automatically activates cluster mode (report, sync, decision, and gRPC transport). `zeta.cluster.enabled` remains available as an explicit override or kill-switch (and `zeta.worker.enabled=true` always keeps App cluster mode off).

```yaml
zeta:
  app-name: order-service # Defaults to "default"; set a unique name in production
  workers:
    - worker-1:9090
    - worker-2:9090
    # Or Kubernetes DNS discovery (single entry):
    # - dns://zeta-worker
    # - dns://zeta-worker.orders.svc.cluster.local?port=stream
    # Or Spring Cloud DiscoveryClient (single entry, optional spring-cloud-commons):
    # - discovery://zeta-worker?port-meta=zeta.grpc.port
  cluster:
    heartbeat-timeout: 10s
    min-alive-workers: 0
```

| Property                         | Default   | Validation & Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| -------------------------------- | --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.app-name`                  | `default` | Non-empty; matches `^[A-Za-z0-9_-]+$`. Sole end-to-end tenant isolation key; App and Worker must match. Both App and Worker log a WARN at startup when left as `"default"`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `zeta.workers`                   | `[]`      | `List<String>`. Static `"localhost"`, `"worker-1:9090"`, `"[::1]:9090"` entries, a single `"dns://zeta-worker"` / `"dns://zeta-worker.ns.svc.cluster.local?port=stream"` URI (expands `/etc/resolv.conf` search domains and falls back to A/AAAA + `:9090`), or a single `"discovery://<serviceId>[?port-meta=zeta.grpc.port&default-port=9090]"` URI backed by optional `org.springframework.cloud:spring-cloud-commons` and a `DiscoveryClient` bean (listens to `HeartbeatEvent` / `InstanceRegisteredEvent`). Mixing schemes or repeating dynamic URIs fails startup. Non-empty auto-activates cluster mode. See [DEPLOY §4](DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging). |
| `zeta.cluster.enabled`           | Unset     | `Boolean`. Default `null` means auto-enable iff `zeta.workers` is non-empty or a [`WorkerDiscovery`](EXTENSIONS.md#6-custom-worker-service-discovery-workerdiscovery-spi) bean is registered (and `zeta.worker.enabled` is `false`); explicit `false` acts as a kill-switch.                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `zeta.cluster.instance-id`       | `""`      | Instance identifier used for session naming and default `node-id` derivation; auto-generated per context when blank.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `zeta.cluster.node-id`           | Unset     | Optional 10-bit `dataVersion` node ID (`0..1023`). Derived from `instance-id` via CRC32 when omitted. Explicit unique values eliminate birthday-bound collisions across restarts.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `zeta.cluster.heartbeat-timeout` | `10s`     | `Duration` (`>= 1ms`). Maximum heartbeat silence window. Adaptive Jacobson/Karels RTO is always ON with an internal floor of `min(3s, heartbeat-timeout)`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `zeta.cluster.min-alive-workers` | `0`       | Minimum alive Workers for `isClusterHealthy()`. `0` auto-derives `max(1, ceil(N / 3))`; positive values enforce an absolute threshold.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |

---

## 2. Local Hotspot Detection (HeavyKeeper TopK)

The App maintains a local HeavyKeeper Top-K sketch. Keys entering Top-K become **Local-Hot** for `LOCAL` / `ANY` warming triggers and observability. Local detection never rewrites entry TTLs.

```yaml
zeta:
  detector:
    top-k: 100
    min-count: 10
    interval: 500ms
```

| Property                  | Default | Validation & Description                                                                                                                                       |
| ------------------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.detector.top-k`     | `100`   | `>= 1`. Capacity of the local Top-K set.                                                                                                                       |
| `zeta.detector.min-count` | `10`    | `>= 1`. Minimum access count required for a key to enter local Top-K.                                                                                          |
| `zeta.detector.interval`  | `500ms` | `Duration` (`>= 1ms`). Maximum elapsed time between sketch ingests on the shared access counter; also serves as the tide interval when no reporter is enabled. |

---

## 3. L1 Cache, TTL, and Background Warming

All keys share a single Caffeine L1 table. `zeta.cache.ttl-jitter` applies a strictly subtractive random offset so expiry deadlines scatter earlier and never extend.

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
    overrides:
      "users:*":
        prewarm: CLUSTER
        keep-warm: ANY
      "catalog:{0}:{1}":
        prewarm: OFF
```

| Property                     | Default  | Validation & Description                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| ---------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.cache.max-size`        | `100000` | `>= 1`. Global maximum entry count for the single L1 Caffeine table. To switch to weight-based eviction instead, register a `@Bean` [`ZetaCacheCustomizer`](EXTENSIONS.md#5-customizing-l1-caffeine-zetacachecustomizer--zetacachebuilder) calling `builder.maximumWeight(long, ToIntBiFunction<String, Object>)`; customizers run before Zeta applies `zeta.cache.max-size`, overriding count-based sizing without colliding in Caffeine.                                           |
| `zeta.cache.hard-ttl`        | `5m`     | `Duration`, bare milliseconds, or `permanent`. Blank resolves to `5m`; finite values must be in `[1, 2147483647000]` ms (`TtlPolicy.TTL_MAX_MS`). `off` and non-positive values fail binding.                                                                                                                                                                                                                                                                                        |
| `zeta.cache.ttl-jitter`      | `0.05`   | `[0.0, 1.0]`. Subtractive jitter ratio (`[-(ttl * ratio), 0]`). `0` disables jitter.                                                                                                                                                                                                                                                                                                                                                                                                 |
| `zeta.warm.enabled`          | `true`   | Master switch for background prewarming and keep-warm.                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `zeta.warm.prewarm`          | `OFF`    | Global cold-prewarm trigger (`OFF` / `LOCAL` / `CLUSTER` / `ANY`). Registering a loader alone does not opt into prewarming.                                                                                                                                                                                                                                                                                                                                                          |
| `zeta.warm.keep-warm`        | `OFF`    | Global keep-warm proactive refresh trigger (`OFF` / `LOCAL` / `CLUSTER` / `ANY`). Orthogonal to `softTtl`.                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.warm.keep-warm-jitter` | `0.15`   | Finite `[0.0, 0.5]`. One-sided subtractive jitter ratio applied on top of the keep-warm safety lead to disperse simultaneous renewals (clamped `>= 200ms`). `0.0` disables jitter.                                                                                                                                                                                                                                                                                                   |
| `zeta.warm.overrides`        | `{}`     | Per-pattern trigger overrides keyed by exact key, composite template (quote in YAML, e.g. `"catalog:{0}:{1}"`), or trailing-`*` prefix (`prewarm` / `keep-warm` only). Template keys canonicalize parameter names (`"catalog:{categoryId}:{page}"`, `"catalog:{0}:{1}"`, and `"catalog:{}:{}"` are the same key; duplicates fail startup). Overrides win over programmatic and global defaults. See [API §4](API.md#4-pattern-policies--background-warming-zetakeypolicyconfigurer). |

---

## 4. Origin Loading, Executors, and Refresh

`SingleFlight` coalesces concurrent foreground misses. Background reloads (soft-TTL refresh, keep-warm, peer `REFRESH`) share `refresh-timeout` and `refresh-concurrency`.

Zeta auto-detects virtual threads with no Zeta YAML knob: when the JVM supports virtual threads, `spring.threads.virtual.enabled` wins when explicitly set; otherwise virtual threads activate automatically on JDK 24+ (unpinned monitors, JEP 491) and platform threads (`ElasticThreadPool`) are used on JDK 17–23. Under virtual-thread mode (`BoundedVirtualExecutor`), `core-pool-size` is ignored, `max-pool-size` bounds concurrent executing tasks, and `queue-capacity` bounds queued waiting tasks.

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

| Property                        | Default    | Validation & Description                                                                                                                                                                                                                           |
| ------------------------------- | ---------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.load.timeout`             | `3s`       | `Duration` (`>= 1ms`). Single foreground origin-load execution budget (queue wait excluded). On timeout, serves hard-unexpired stale value or throws `ZetaSuppressedException`.                                                                    |
| `zeta.load.refresh-timeout`     | `5s`       | `Duration` (`>= 1ms`). Single background reload execution budget covering soft refresh, keep-warm, and peer `REFRESH`.                                                                                                                             |
| `zeta.load.refresh-concurrency` | `0` (auto) | `>= 0`. Max concurrency for background reloads and `zetaPeerRefreshExecutor`. `0` derives half of effective load max threads (at least `1`); positive values are clamped to `zeta.executors.max-pool-size`.                                        |
| `zeta.executors.core-pool-size` | `8`        | `>= 1`. Core platform-thread count for `zetaRefreshExecutor` and `zetaLoadExecutor` (`zetaSendExecutor` is fixed at `4..16` / queue `2000`; `zetaPeerRefreshExecutor` sizes both bounds to `refresh-concurrency`). Ignored in virtual-thread mode. |
| `zeta.executors.max-pool-size`  | `32`       | `>= core-pool-size`. Maximum thread count (or concurrency ceiling in virtual-thread mode) for `zetaRefreshExecutor` and `zetaLoadExecutor`, and upper bound used to derive `refresh-concurrency`.                                                  |
| `zeta.executors.queue-capacity` | `2000`     | `>= 1`. Bounded waiting-task queue capacity for `zetaRefreshExecutor`, `zetaLoadExecutor`, and `zetaPeerRefreshExecutor` in both platform-thread and virtual-thread modes (`zetaSendExecutor` stays fixed at `2000`).                              |

---

## 5. Circuit Breaker

Sharded per resolved key pattern (exact key, canonical template such as `"catalog:{0}:{1}"`, longest matching prefix, or `_default`). Disabled by default because enabling it changes miss-failure semantics.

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

| Property                                  | Default | Validation & Description                                                                                                    |
| ----------------------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------- |
| `zeta.circuit-breaker.enabled`            | `false` | Enables pattern-sharded sliding-window circuit breakers on `SingleFlight` loads.                                            |
| `zeta.circuit-breaker.window`             | `10s`   | `Duration` (`[10ms, 1099511758848ms]`). Total sliding statistics window duration (traffic-driven, no background thread).    |
| `zeta.circuit-breaker.fail-threshold`     | `0.5`   | `[0.0, 1.0]`. Failure ratio above which a shard transitions to `OPEN`.                                                      |
| `zeta.circuit-breaker.min-requests`       | `20`    | `>= 0`. Minimum requests in the window before evaluating failure ratio.                                                     |
| `zeta.circuit-breaker.open-duration`      | `5s`    | `Duration` (`>= 1ms`). Wait duration before transitioning `OPEN` → `HALF_OPEN`, and the stalled-probe guard timeout.        |
| `zeta.circuit-breaker.exclude-exceptions` | `[]`    | Fully qualified `Throwable` class names excluded from failure counts (precedes `include-exceptions`). Validated at startup. |
| `zeta.circuit-breaker.include-exceptions` | `[]`    | Fully qualified `Throwable` class names counted as failures; empty means all exceptions count. Validated at startup.        |

---

## 6. Reporting

Access counts aggregate in `WaveCounter` and flush periodically to Workers over the uplink stream.

```yaml
zeta:
  report:
    interval: 50ms
```

| Property               | Default | Validation & Description                                                                                   |
| ---------------------- | ------- | ---------------------------------------------------------------------------------------------------------- |
| `zeta.report.enabled`  | Unset   | `Boolean`. Overrides cluster auto-activation for the report plane (`App → Worker` access count reporting). |
| `zeta.report.interval` | `50ms`  | `Duration` (`>= 1ms`). Baseline flush cadence (subject to `WaveCounter`'s 50 ms scheduling floor).         |

---

## 7. gRPC Stream Transport, Auth, and TLS

Each App maintains one persistent HTTP/2 connection per Worker carrying an uplink stream (`report`, `sync`) and a downlink stream (`decision`, `heartbeat`, `hot_snapshot`, relayed `sync`).

```yaml
zeta:
  transport:
    port: 9090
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

| Property                                       | Default | Validation & Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ---------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.transport.port`                          | `9090`  | `0..65535`. Worker gRPC listening port (`0` selects an ephemeral port) and default port for bare hostnames in `zeta.workers`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `zeta.transport.max-frame-size`                | `8MB`   | `DataSize` (`[1024B, 64MB]`). Maximum single binary frame size accepted on either side (hard codec ceiling `64MB`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.transport.keep-alive-time`               | `30s`   | `Duration` (`>= 10s`). Idle ping interval. Worker sets `permitKeepAlive = min(7.5s, 3/4 * keepAlive)`, avoiding lockstep `GOAWAY too_many_pings` failures.                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `zeta.transport.keep-alive-timeout`            | `10s`   | `Duration` (`>= 10ms`). Ping acknowledgment wait timeout before reconnecting.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `zeta.transport.discovery-refresh`             | `30s`   | `Duration` (`>= 1ms`). Polling interval for dynamic `WorkerDiscovery` resolvers (skipped for static resolvers); preserves existing connections on empty/failed lookups.                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `zeta.transport.auth-tokens`                   | `[]`    | Ordered `List<String>` of shared secrets (no null/blank entries) for `x-zeta-auth`. Apps send the first entry; Workers accept any entry via constant-time scan (`UNAUTHENTICATED` on mismatch); reloadable live.                                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.transport.tls.enabled`                   | `false` | Enables native TLS on gRPC connections (JDK SSL provider supporting live credential rotation).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.transport.tls.bundle`                    | `""`    | Optional Spring Boot `SslBundles` name with `reload-on-update` rotation; mutually exclusive with `cert-chain`, `private-key`, and `trust-cert`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `zeta.transport.tls.reload`                    | `true`  | Watches direct PEM files via `FileWatcher` (handles Kubernetes `..data` symlink swaps) or subscribes to SSL bundle updates to rotate leaf certs and mTLS CA roots live; retains prior valid credentials on error.                                                                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.transport.tls.cert-chain`                | `""`    | Path to PEM certificate chain (required on Worker when TLS is enabled without `bundle`; optional on App for mTLS; must be set together with `private-key` or both left blank).                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.transport.tls.private-key`               | `""`    | Path to PEM private key matching `cert-chain` (must be set together with `cert-chain` or both left blank).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `zeta.transport.tls.trust-cert`                | `""`    | Path to PEM CA trust bundle (validates Worker certs on App; setting it on Worker enables mTLS client verification).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.transport.tls.allowed-client-identities` | `[]`    | Optional `List<String>` mTLS client certificate SAN/CN identity allowlist enforced on the Worker after TLS handshake verification (`PERMISSION_DENIED` on mismatch; `UNAUTHENTICATED` when no peer certificate is presented). Accepts `dns:<pattern>`, `uri:<spiffe-or-uri>`, `cn:<value>`, or an unprefixed SAN (matching DNS/URI/email/IP SANs, with RFC 6125 Subject CN fallback only when the certificate has no DNS or URI SANs). Supports leading single-label `*.` DNS wildcards on `dns:` or unprefixed DNS entries. Fails fast at startup if non-empty without mTLS; hot-reloadable via `WorkerConfigReloader`. |

---

## 8. Decision Listener, Sync, and Diagnostics

Sync frames are payload-free and carry version stamps only. `INVALIDATE` dispatches immediately; `REFRESH` coalesces within `zeta.sync.flush-delay`. Both App and Worker expose `/actuator/zeta`.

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

| Property                   | Default | Validation & Description                                                                                                                                   |
| -------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.sync.enabled`        | Unset   | `Boolean`. Overrides cluster auto-activation for cross-instance cache sync (`INVALIDATE` / `REFRESH`).                                                     |
| `zeta.sync.flush-delay`    | `50ms`  | `Duration` (`>= 0`). Non-sliding coalescing window for buffered `REFRESH` hints.                                                                           |
| `zeta.sync.jitter`         | `50ms`  | `Duration` (`>= 0`). Maximum random peer dispatch delay for `REFRESH` hints (`INVALIDATE` never waits).                                                    |
| `zeta.decision.enabled`    | Unset   | `Boolean`. Overrides cluster auto-activation for consuming `HOT` / `COOL` decisions and `HOT` snapshots. Heartbeats update `HealthView` independently.     |
| `zeta.decision.jitter`     | `50ms`  | `Duration` (`>= 0`). Maximum random delay before applying a `HOT` broadcast (`COOL` never waits).                                                          |
| `zeta.monitor.redact-keys` | `true`  | When `true` (default), Actuator `/actuator/zeta` responses render business keys as process-local HMAC tokens (`k#…(len=N)`). See [MONITOR.md](MONITOR.md). |

---

## 9. Worker Configuration and Rules

Standalone Worker configuration is flattened directly under `zeta.worker.*` with all durations typed as `Duration`. Partial overrides of `zeta.worker.defaults` are safe: omitted fields inherit their defaults (`hot-qps: 1000`, `cool-qps: max(1, hot-qps / 10)`, `cool-for: 30s`), or set `cool-after` for fixed-expire cooling.

Standalone Worker defaults live at `META-INF/zeta-worker/application.yml` (loaded only by `WorkerApplication` in the container image and `-exec.jar`), setting `zeta.worker.enabled: true`, `spring.lifecycle.timeout-per-shutdown-phase: 15s`, and `management.endpoints.web.exposure.include: health,prometheus`. Downstream Spring Boot apps embedding `io.github.hyshmily:zeta-worker` set `zeta.worker.enabled: true` in their own `application.yml` (see [DEPLOY §4](DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging)).

<details>
<summary><strong>Full Worker <code>application.yml</code> example</strong></summary>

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
<summary><strong>Multi-tenant Worker <code>application.yml</code> example</strong></summary>

When `zeta.worker.tenants` is non-empty, a single Worker process serves multiple App tenants on one gRPC port with isolated detection tables, rules, dispatchers, auth tokens, and mTLS client identity allowlists. Leave top-level `zeta.app-name` as `default`; unset tenant fields inherit from top-level `zeta.worker.*`, `zeta.transport.auth-tokens`, and `zeta.transport.tls.allowed-client-identities`.

```yaml
zeta:
  app-name: default # Must stay "default" when zeta.worker.tenants is non-empty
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

| Property                           | Default                                            | Validation & Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| ---------------------------------- | -------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.enabled`              | `false` (`true` in standalone `WorkerApplication`) | Starts the process in standalone Worker mode (App beans omitted).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.worker.node-id`              | `""` (auto)                                        | Resolution order: explicit property → `INSTANCE_ID` → non-ephemeral `HOSTNAME` → random `worker-<uuid8>`. Self-reported on greeting heartbeat.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.worker.epoch-file`           | `${java.io.tmpdir}/zeta-epoch-<id>`                | Restart epoch file (`/var/lib/zeta/epoch` in `worker/Dockerfile`). Computes `max(previous + 1, wallClock * 1000)`. Mount persistently in production.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `zeta.worker.rules-file`           | `""` (auto)                                        | Path to a reloadable YAML rules file (also supports `zeta.transport.auth-tokens` and `zeta.transport.tls.allowed-client-identities` when present). When explicitly set and present at startup, Zeta loads its initial rules and transport access overrides immediately (failing fast on invalid files; a missing file logs a `WARN` and uses inline/default configuration until it appears) and watches it for live reloads. If the file omits `zeta.worker.defaults` or `zeta.worker.rules` (for example, a credentials-only rotation or `{}`), the inline/inherited startup baseline is preserved; an explicit `rules: []` clears the rules. Blank falls back to the first existing `file:` entry in `spring.config.additional-location` / `SPRING_CONFIG_ADDITIONAL_LOCATION` (`application.yml` then `application.yaml` for directories).                                                                                                                                                                                                                                                                                                                                          |
| `zeta.worker.max-tracked-keys`     | `0` (auto)                                         | `0` = auto 30% of max heap clamped to `[10k, 1M]`; `> 0` = explicit cap; `-1` = unlimited.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `zeta.worker.max-hot-keys`         | `10000`                                            | `>= 1`. Cap on concurrent active `HOT` seats; excess promotions increment `zeta.worker.hot.capacity.rejected` without evicting existing hot keys.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `zeta.worker.detection-enabled`    | `true`                                             | When `false`, skips evaluation and increments `zeta.worker.reports.dropped{reason="disabled"}`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.worker.window`               | `1s`                                               | `Duration` (`>= 100ms`). Target sliding-window duration. QPS thresholds convert to counts against the aligned effective window.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.worker.heartbeat-interval`   | `1s`                                               | `Duration` (`>= 100ms`). Structured downlink heartbeat interval.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `zeta.worker.shutdown-drain-delay` | `0s`                                               | `Duration` (`>= 0`). Delay after publishing `ReadinessState.REFUSING_TRAFFIC` before draining Worker gRPC streams (`3s` in `worker/kubernetes.yaml`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `zeta.worker.warmup-duration`      | Unset (`2 × effective window`)                     | `Duration` (`>= 0`). Join warm-up duration before emitting `ACTIVE` heartbeats or promoting keys, armed lazily on the first opened App session or first valid accepted report. `0s` disables warm-up (starts directly in `ACTIVE`); positive values `< effective window` log a startup `WARN`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.worker.broadcast-rate.hot`   | `5000`                                             | `>= 1`. Token-bucket cap for outbound `HOT` broadcasts per second.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `zeta.worker.broadcast-rate.cool`  | `5000`                                             | `>= 1`. Token-bucket cap for outbound `COOL` broadcasts per second.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `zeta.worker.defaults.hot-qps`     | `1000`                                             | Default promotion threshold in QPS. Partial overrides under `zeta.worker.defaults` are merged safely.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `zeta.worker.defaults.hot-share`   | Unset                                              | Optional finite `(0.0, 1.0]` relative traffic share paired with `hot-qps` as its absolute floor. Applies only to the default rule (not inherited onto explicit rules); derives `coolShare = (hotShare * coolCount) / hotCount`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.worker.defaults.surge-ratio` | Unset                                              | Optional finite surge multiplier (`> 1.0`) against a key's prior completed-window EWMA baseline (`alpha = 0.25`) paired with `hot-qps` as its absolute floor. Window 0 suppresses promotion until one baseline window completes. Applies only to the default rule (not inherited onto explicit rules).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `zeta.worker.defaults.cool-qps`    | `max(1, hot-qps / 10)`                             | `>= 1` (derived `coolCount` must be `< hotCount`). Low-QPS cooling ceiling; omitted when using `cool-after`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.worker.defaults.cool-for`    | `30s`                                              | `Duration` (`>=` effective window). Dwell duration below `cool-qps` before cooling; omitted when using `cool-after`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `zeta.worker.defaults.cool-after`  | Unset                                              | `Duration` (`>= 1s`). Fixed-expire lifetime after promotion (mutually exclusive with `cool-qps` / `cool-for`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `zeta.worker.rules[]`              | `[]`                                               | Live-reloadable rule list `{id, match, priority, mode, hot-qps, hot-share, surge-ratio, cool-qps, cool-for, cool-after}`. `id` defaults to `rule-<index+1>` (unique across both modes, cannot be `"defaults"`). `mode` defaults to `ACTIVE` (`ACTIVE` or `SHADOW`; `SHADOW` rules evaluate inside `ShadowTracker` without emitting wire frames or consuming live `HOT` seats, while `defaults` is always `ACTIVE`). `hot-qps` is required (`>= 1`); `cool-after >= 1s` or `cool-for >=` effective window with derived `coolCount < hotCount`. `hot-share` is finite `(0.0, 1.0]` (rejected on `EXACT` rules); `surge-ratio` is finite `> 1.0` (paired with `hot-qps` as its absolute floor; applies only to the rule that declares it). `match` accepts `"exact"`, `"prefix:*"`, or `"regex:<pattern>"`. Precedence: `priority` desc → specificity (`exact > prefix > regex`) → pattern length desc → declaration order (candidate shadow resolution ranks `SHADOW` ahead of `ACTIVE` for identical `(priority, type, pattern)`).                                                                                                                                                      |
| `zeta.worker.tenants`              | `{}`                                               | Optional `Map<String, TenantSpec>` keyed by tenant `zeta.app-name` (`^[A-Za-z0-9_-]+$`). When non-empty, top-level `zeta.app-name` must stay `"default"`, and unset fields (`auth-tokens`, `allowed-client-identities`, `rules-file`, `max-tracked-keys` `>= -1`, `max-hot-keys` `>= 1`, `detection-enabled`, `window` `>= 100ms`, `warmup-duration` `>= 0`, `broadcast-rate`, `defaults`, `rules`) inherit from top-level `zeta.worker.*`, `zeta.transport.auth-tokens`, and `zeta.transport.tls.allowed-client-identities` (an explicit `[]` disables the inherited allowlist for that tenant). Each tenant's explicit `rules-file` is loaded at startup when present (failing fast on invalid files) and watched independently for live reloads. When multiple tenants share one mTLS CA without distinct per-tenant `auth-tokens`, configure per-tenant `allowed-client-identities` and/or distinct `auth-tokens` to enforce the tenant security boundary (see [DEPLOY §5](DEPLOY.md#5-security-auth-token-and-tls--mtls)). Process-scoped settings (`node-id`, `epoch-file`, `heartbeat-interval`, `shutdown-drain-delay`) remain top-level. Serves all tenants on one gRPC port. |
