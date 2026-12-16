[← Back to Home](../README.md) · [Monitoring Guide →](MONITOR.md)

# Zeta Configuration Reference

All Zeta configuration properties live under the `zeta.*` prefix and are organized as follows:

- **Shared by both sides**: `zeta.app-name` (tenant isolation identifier), `zeta.transport.*` (gRPC stream transport settings), `zeta.monitor.*` (diagnostic redaction)
- **App-side**: `zeta.local.*`, `zeta.report.*`, `zeta.worker-listener.*`, `zeta.sync.*`, `zeta.scheduling.*`
- **Worker-side**: `zeta.worker.*`

> [!NOTE]
> Configuration effective timing: `hard-ttl-ms`, `soft-ttl-ms`, `ttl-jitter-ratio`, `warm.enabled`, `warm.keep-warm.{max-tasks,min-window-ms,lead-max-ms}`, and runtime circuit-breaker toggles/thresholds (`enabled`, `fail-threshold`, `request-volume-threshold`, `single-test-interval-ms`, `half-open-max-probes`, `consecutive-success-threshold`, `log-enabled`) are read live at runtime. Construction-time parameters—`refresh-max-pools`, `refresh-timeout-ms`, `warm.{prewarm,keep-warm}.trigger`, `warm.overrides`, circuit-breaker structural/filter fields (`window-time-ms`, `window-buckets`, `exclude-exceptions`, `include-exceptions`, `max-prefixes`), Sketch geometry, thread pool sizes, queue capacities, Worker detection rules, and window geometry—are frozen at bean initialization and validated for integrity at startup.

## Table of Contents

- [1. Deployment and Tenant Identity](#1-deployment-and-tenant-identity)
- [2. Local Hotspot Detection (HeavyKeeper TopK)](#2-local-hotspot-detection-heavykeeper-topk)
- [3. L1 Cache, TTL, and Background Warming](#3-l1-cache-ttl-and-background-warming)
- [4. Origin Loading, Thread Pools, and Refresh](#4-origin-loading-thread-pools-and-refresh)
- [5. Circuit Breaker](#5-circuit-breaker)
- [6. Reporting Cadence and Queues](#6-reporting-cadence-and-queues)
- [7. gRPC Stream Transport and Service Discovery](#7-grpc-stream-transport-and-service-discovery)
- [8. Worker Listener, Heartbeat, and Hash Ring](#8-worker-listener-heartbeat-and-hash-ring)
- [9. Multi-Node Cache Synchronization](#9-multi-node-cache-synchronization)
- [10. Worker Basics and Broadcast Control](#10-worker-basics-and-broadcast-control)
- [11. Worker Hotspot Detection Rules and Cooling](#11-worker-hotspot-detection-rules-and-cooling)
- [12. Shared Scheduling Thread Pool](#12-shared-scheduling-thread-pool)

---

## 1. Deployment and Tenant Identity

`zeta.app-name` is the sole end-to-end tenant isolation key. Worker-side tenant validation on handshake metadata for every call, the `appName` field inside decision and sync frames, App-side validation on every inbound frame, and Worker-side report ownership checks all rely on it. Therefore, **App and Worker must be configured with the exact same value**.

`zeta.worker.enabled` determines whether the process runs in App mode or standalone Worker mode. `zeta.worker-listener.enabled` controls whether the App consumes `HOT`/`COOL` decisions and `HOT` snapshots pushed by Workers. Heartbeats are written directly to `HealthView` by the downlink dispatcher regardless of this switch, and the reporting pipeline is unaffected as well.

**Basic App-side configuration**:

```yaml
zeta:
  app-name: order-service # Defaults to "default"; set a unique business name in production
  local:
    instance-id: ${HOSTNAME} # Unique per replica; node-id is derived from it
  report:
    enabled: true
  worker-listener:
    enabled: true # Required when a Worker cluster is deployed
```

**Basic Worker-side configuration**:

```yaml
zeta:
  app-name: order-service # Must match zeta.app-name on the App side
  worker:
    enabled: true
    node-id: worker-1
    epoch-file: /data/zeta/epoch # Must reside on persistent storage across restarts
```

| Property                                | Default   | Validation & Description                                                                                                                                                                                                                                                                                                                                     |
| --------------------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.app-name`                         | `default` | Non-empty; must match `^[A-Za-z0-9_-]+$`. Each Worker cluster serves only a single `app-name`. Distinct applications should configure unique identifiers and connect to dedicated Worker clusters. Keeping `default` forfeits cross-application misconnection isolation and logs a WARN at startup.                                                          |
| `zeta.local.instance-id`                | `""`      | Instance identifier used for session naming and default `node-id` derivation. When blank, auto-generated per application context as `<server.port / SERVER_PORT / instance>-<HOSTNAME / local>-<8-char random hex>` to prevent collisions across multi-instance hosts or multiple contexts in the same JVM.                                                  |
| `zeta.local.node-id`                    | Unset     | 10-bit version-stamp node ID (`0..1023`). When unset it is a stable CRC32 of `instance-id`. Explicit unique assignment is recommended in multi-instance clusters, especially above the 10-bit birthday bound (~38 instances) where a derived collision is the normal state; a runtime self-heal is process-local, so a restart comes back on the derived id. |
| `zeta.local.clock-max-forward-drift-ms` | `60000`   | `>= 0`. Maximum milliseconds a peer's version stamp may lead local physical time. Out-of-bounds stamps do not advance the local logical clock (preventing a bad clock from poisoning the cluster), though the message is still applied normally. `0` accepts only stamps no later than local current time.                                                   |
| `zeta.worker.enabled`                   | `false`   | When `true`, enables pure Worker mode: App-side components (`Zeta` facade, L1 cache, reporting, and sync plane) are not registered at all, so no injectable `Zeta` bean exists in a Worker application.                                                                                                                                                      |
| `zeta.worker-listener.enabled`          | `false`   | When `true`, enables the App to consume `HOT`/`COOL` decisions and on-connect `HOT` snapshots. Heartbeats, Worker liveness tracking, and report routing are wired independently; disabling this switch only stops decision-driven prewarming and keep-warm.                                                                                                  |
| `zeta.monitor.redact-keys`              | `false`   | When `true`, Actuator diagnostic endpoints render business keys as per-process HMAC tokens (`k#…(len=N)`) instead of plaintext. Tokens are stable within a single process and cannot be reversed offline; endpoints still require independent access control.                                                                                                |

---

## 2. Local Hotspot Detection (HeavyKeeper TopK)

The App side maintains a local Top-K ranking using HeavyKeeper (a Count-Min Sketch variant). Keys entering Top-K become **Local-Hot**, driving local prewarming/keep-warm (when triggers include `LOCAL` or `ANY`) and observability metrics.

> [!TIP]
> Local Top-K **never rewrites business-declared TTLs**; it acts solely as a lightweight local heat signal. Authoritative cluster-level `HOT`/`COOL` leases are decided by Workers.

```yaml
zeta:
  local:
    top-k: 100
    width: 50000 # Rounded up to a power of 2 at initialization (65,536 effective)
    depth: 5
    decay: 0.92
    min-count: 10
    sketch-window-count: 4
    expelled-queue-capacity: 10000
```

| Property                             | Default | Validation & Description                                                                                                                                                                                    |
| ------------------------------------ | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.top-k`                   | `100`   | `>= 1`. Capacity of the local Top-K set.                                                                                                                                                                    |
| `zeta.local.width`                   | `50000` | `1..200000`. Sketch width; rounded up to the nearest power of 2 at bean creation (65,536 by default) to allow bitmask indexing.                                                                             |
| `zeta.local.depth`                   | `5`     | `1..10`. Sketch depth (number of hash functions). Local tracking only needs fast heuristic estimation, so the default 5 rows suffice.                                                                       |
| `zeta.local.decay`                   | `0.92`  | `(0.0, 1.0]`. Collision decay probability base: on collision, the incumbent count is decremented by 1 with probability `decay^count`. Higher values decay faster; lower values protect existing hot counts. |
| `zeta.local.min-count`               | `10`    | `>= 1`. Minimum access count required for a key to enter local Top-K.                                                                                                                                       |
| `zeta.local.sketch-window-count`     | `4`     | `2..10`. Number of circular sliding windows per bucket (rounded up to a power of 2 at initialization) to smooth hotspot drift.                                                                              |
| `zeta.local.expelled-queue-capacity` | `10000` | `>= 1`. Capacity of the staging queue for keys evicted from Top-K, preventing unbounded memory growth during scaling or heavy churn.                                                                        |

---

## 3. L1 Cache, TTL, and Background Warming

Every key shares a single Caffeine table; `cache.max-size` is the process-wide entry cap across that entire table. Every entry follows a single TTL declaration:

- **Hard TTL**: Caffeine's actual eviction boundary. Once expired, the entry can no longer be served.
- **Soft TTL**: Stale-While-Revalidate window. Once expired, the stale value is returned immediately while an asynchronous background refresh runs.
- **One-way random jitter**: `ttl-jitter-ratio` applies a **strictly subtractive** offset, expiring entries up to 5% earlier by default and never extending them, spreading out synchronized expiration storms.

```yaml
zeta:
  local:
    cache:
      max-size: 100000
      tombstone-maximum-size: 10000
      tombstone-ttl-seconds: 600
    hard-ttl-ms: 300000 # Default 5 minutes
    soft-ttl-ms: 0 # Soft-TTL background refresh disabled by default
    ttl-jitter-ratio: 0.05 # Subtractive jitter, up to 5% earlier
    warm:
      enabled: true
      max-cluster-leases: 50000
      cool-tombstone-ms: 60000
      prewarm:
        trigger: OFF
      keep-warm:
        trigger: OFF
        max-tasks: 100000
        min-window-ms: 2000
        lead-max-ms: 30000
      # Example per-pattern trigger overrides (the pattern must already be declared or inherit a policy):
      # overrides:
      #   "users:vip:*": { prewarm: OFF }
      #   "home_banner": { keep-warm: LOCAL }
```

### L1 and TTL Configuration

| Property                                  | Default          | Validation & Description                                                                                                                                                                                                                                                                           |
| ----------------------------------------- | ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.cache.max-size`               | `100000`         | `>= 1`. Global maximum entry count for the L1 cache, shared by every key in the process.                                                                                                                                                                                                           |
| `zeta.local.cache.tombstone-maximum-size` | `10000`          | `>= 1`. Maximum capacity of per-key invalidation tombstones, preventing stale in-flight loads from overwriting newer invalidations (anti-resurrection) and capping memory during mass invalidation.                                                                                                |
| `zeta.local.cache.tombstone-ttl-seconds`  | `600`            | `>= 1`. Retention duration (in seconds) for invalidation tombstones; only needs to cover the duration of a single in-flight origin load.                                                                                                                                                           |
| `zeta.local.hard-ttl-ms`                  | `300000` (5 min) | `0` falls back to the built-in default `300000`; a negative value fails binding, because a hard TTL has no disabled state. Maximum finite positive value is `2147483647000` ms. To never expire, explicitly set `Long.MAX_VALUE` (`9223372036854775807`).                                          |
| `zeta.local.soft-ttl-ms`                  | `0` (disabled)   | `0` inherits this value, which is `0` (disabled) by default; `-1` disables the window explicitly. Maximum finite positive value is `2147483647000` ms; `Long.MAX_VALUE` means never stale. Disabled by default because background refreshes run outside the caller's transaction/security context. |
| `zeta.local.ttl-jitter-ratio`             | `0.05`           | `[0.0, 1.0]`. Subtractive jitter ratio; random offsets fall in `[-(ttl * ratio), 0]` and never extend expiration. `0` disables jitter.                                                                                                                                                             |

### Prewarm and Keep-Warm Configuration

| Property                                  | Default  | Validation & Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| ----------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.warm.enabled`                 | `true`   | Master switch for background prewarming and keep-warm.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `zeta.local.warm.max-cluster-leases`      | `50000`  | `>= 1`. Maximum number of cluster leases and `COOL` tombstone records tracked by `HeatDirectory`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `zeta.local.warm.cool-tombstone-ms`       | `60000`  | `>= 1000`. Retention duration for `COOL` tombstones, used to reject delayed lower-version `HOT` decisions from the network.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `zeta.local.warm.prewarm.trigger`         | `OFF`    | Cold prewarm trigger on missing entries: `OFF` / `LOCAL` / `CLUSTER` / `ANY`. Registering a loader does not automatically enable prewarming; it must be explicitly enabled globally or per key pattern (`zeta.local.warm.overrides`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `zeta.local.warm.keep-warm.trigger`       | `OFF`    | Resident-entry keep-warm trigger: `OFF` / `LOCAL` / `CLUSTER` / `ANY`. Fully orthogonal to `soft-ttl-ms`; patterns with only a Hard TTL can still enable keep-warm.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `zeta.local.warm.keep-warm.max-tasks`     | `100000` | `>= 1`. Maximum scheduled keep-warm tasks; excess tasks are dropped immediately.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.local.warm.keep-warm.min-window-ms` | `2000`   | `>= 1`. Background keep-warm is skipped if the entry's declared TTL window is shorter than this threshold (evaluated against declared `softTtlMs`, falling back to declared `hardTtlMs` when `softTtlMs < min-window-ms` or the soft deadline has passed).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `zeta.local.warm.keep-warm.lead-max-ms`   | `30000`  | `>= 1`. Maximum lead time before expiration to trigger keep-warm; actual lead time is also capped at 1/4 of the remaining window.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `zeta.local.warm.overrides`               | `{}`     | Operational trigger overrides for `prewarm` / `keep-warm` keyed by **key pattern**: an exact business key (`"home_banner"`) or a business-key prefix with a trailing `*` (`"users:*"`). Overrides refer to a pattern declared via `ZetaWarmConfigurer` or `@ZetaCached(warmPattern = ...)`, one covered by a wider declared prefix, or one served by a deployment-wide `fallbackLoader`. Overrides carry triggers only—never TTL or Loader. Startup fails if an override names an illegal pattern (blank, bare `*`, or a non-trailing `*`), names an uncovered pattern with no fallback loader, or leaves any enabled `prewarm` / `keep-warm` pattern without a loader (TTLs inherit from parent patterns or `zeta.local.hard-ttl-ms` / `soft-ttl-ms`). |

---

## 4. Origin Loading, Thread Pools, and Refresh

On a read miss, `SingleFlight` coalesces concurrent origin loads for the same key into a single execution, and `in-flight-timeout-seconds` bounds single-load execution time (excluding queue wait). Internally, Zeta maintains a refresh fan-out pool, an interruptible load pool (`load-executor`), and a broadcast send pool (`send-executor`). The latter two inherit shared pool defaults unless scaled independently.

```yaml
zeta:
  local:
    in-flight-max-size: 50000
    in-flight-ttl-seconds: 5
    in-flight-timeout-seconds: 3
    executor-core-pool-size: 8
    executor-max-pool-size: 32
    executor-queue-capacity: 2000
    executor-rejection: abort
    load-executor-core-pool-size: 0 # 0 = inherit executor-core-pool-size
    load-executor-max-pool-size: 0 # 0 = inherit executor-max-pool-size
    load-executor-queue-capacity: 0 # 0 = inherit executor-queue-capacity
    send-executor-core-pool-size: 0 # 0 = inherit executor-core-pool-size
    send-executor-max-pool-size: 0 # 0 = inherit executor-max-pool-size
    send-executor-queue-capacity: 0 # 0 = inherit executor-queue-capacity
    refresh-max-pools: 0 # 0 = half of effective load-executor max threads (at least 1)
    refresh-timeout-ms: 30000
```

| Property                               | Default       | Validation & Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| -------------------------------------- | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.in-flight-max-size`        | `50000`       | `>= 1`. Maximum entries in the `SingleFlight` concurrency deduplication table.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `zeta.local.in-flight-ttl-seconds`     | `5`           | `>= 1`. Deduplication entry retention duration; recommended to exceed the slowest downstream data source latency. Effective retention is `max(in-flight-ttl-seconds, timeout + 1)`.                                                                                                                                                                                                                                                                                                                                                                                       |
| `zeta.local.in-flight-timeout-seconds` | `3`           | `>= 1`. Single origin-load execution timeout (seconds). On timeout, falls back to a hard-unexpired stale value if present, otherwise throws `ZetaSuppressedException` (`Reason.TIMEOUT`).                                                                                                                                                                                                                                                                                                                                                                                 |
| `zeta.local.executor-core-pool-size`   | `8`           | `>= 1`. Default core thread count for the refresh fan-out pool and both dedicated pools.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `zeta.local.executor-max-pool-size`    | `32`          | Must be `>= executor-core-pool-size`. Default maximum thread count.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `zeta.local.executor-queue-capacity`   | `2000`        | `>= 1`. Default queue capacity.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `zeta.local.executor-rejection`        | `abort`       | `abort` (throws rejection exception) or `caller-runs` (executes on submitting thread). **Applies only to the refresh fan-out pool**; load and send pools always use `abort`. On load-pool rejection, falls back to a hard-unexpired stale value if present, otherwise throws `ZetaSuppressedException` (`Reason.EXECUTOR_SATURATED`).                                                                                                                                                                                                                                     |
| `zeta.local.load-executor-*`           | `0` (inherit) | `core-pool-size` / `max-pool-size` / `queue-capacity`. Sizing up the load pool for slow data sources does not affect the broadcast send pool. `load-executor-queue-capacity` is also inherited by `peerRefreshExecutor`, and `load-executor-max-pool-size` caps and derives `effectiveRefreshMaxPools()`. Effective `max` must be `>=` effective `core`.                                                                                                                                                                                                                  |
| `zeta.local.send-executor-*`           | `0` (inherit) | `core-pool-size` / `max-pool-size` / `queue-capacity`. Overrides for the dedicated broadcast send pool. Effective `max` must be `>=` effective `core`.                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `zeta.local.refresh-max-pools`         | `0` (auto)    | `>= 0`. Max concurrency limit for background reloads: sets the shared semaphore in `DefaultBackgroundRefresher` (for soft-TTL background refreshes, keep-warm proactive refreshes, and prewarm permits) and the core/max pool size of `peerRefreshExecutor`. `0` uses half of the effective load-executor max threads (at least 1). Values exceeding the load-pool ceiling are clamped to it so background refreshes cannot starve foreground misses.                                                                                                                     |
| `zeta.local.refresh-timeout-ms`        | `30000`       | `>= 1`. Execution budget for a single background reload, covering soft-TTL background refresh, keep-warm, and peer `REFRESH`. All three interrupt the loader at the budget, but **only peer `REFRESH` downgrades to local invalidation**; soft-TTL background refresh closes the soft retry window (resident stays servable until its hard deadline), and keep-warm marks the cycle `EXHAUSTED` leaving the resident and its deadlines untouched. Occupies a refresh permit and the key's deduplication slot for its duration; keep below the shortest business Hard TTL. |

---

## 5. Circuit Breaker

The circuit breaker applies to `SingleFlight` origin loads, sharded by the pattern that governs the key (`SingleFlight` queries `CircuitBreakerRegistry` for shard verdicts; the shard is the key's exact pattern, else its longest matching prefix, else one shared `_default` bucket). When a shard opens, new origin loads are immediately suppressed; reads prefer returning any stale entry still within its Hard TTL, or throw `ZetaSuppressedException` (`Reason.BREAKER_OPEN`) if none exists (never disguising suppression as a cache miss).

Because enabling the circuit breaker alters read-path failure semantics, it is **disabled by default** and should be enabled as needed when downstream sources are prone to timeout cascades.

```yaml
zeta:
  local:
    circuit-breaker:
      enabled: true
      window-time-ms: 10000
      window-buckets: 10
      fail-threshold: 0.5
      request-volume-threshold: 20
      single-test-interval-ms: 5000
      half-open-max-probes: 3
      consecutive-success-threshold: 3
      max-prefixes: 64
      exclude-exceptions:
        - java.lang.IllegalArgumentException
```

| Property                                                   | Default | Validation & Description                                                                                                                                                                                                            |
| ---------------------------------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.circuit-breaker.enabled`                       | `false` | Enables the sliding-window circuit breaker.                                                                                                                                                                                         |
| `zeta.local.circuit-breaker.window-time-ms`                | `10000` | `1..1099511758848` (`Long.MAX_VALUE / 8388607`), and must be `>= window-buckets`. Total sliding statistics window duration (driven by request traffic with no background rotation thread).                                          |
| `zeta.local.circuit-breaker.window-buckets`                | `10`    | `1..8388607` (`2^23 - 1`). Number of buckets in the window (at least 1 ms per bucket).                                                                                                                                              |
| `zeta.local.circuit-breaker.fail-threshold`                | `0.5`   | `[0.0, 1.0]`. Failure-rate threshold above which the circuit opens.                                                                                                                                                                 |
| `zeta.local.circuit-breaker.request-volume-threshold`      | `20`    | `>= 0`. Minimum request volume within the window required before evaluating failure rate.                                                                                                                                           |
| `zeta.local.circuit-breaker.single-test-interval-ms`       | `5000`  | `>= 1`. Half-open probe interval; also serves as a no-progress fallback timeout during `HALF_OPEN` to prevent a hung probe from wedging the state permanently.                                                                      |
| `zeta.local.circuit-breaker.half-open-max-probes`          | `3`     | `>= 1`. Maximum concurrent probes permitted in `HALF_OPEN` state; excess requests are rejected immediately.                                                                                                                         |
| `zeta.local.circuit-breaker.consecutive-success-threshold` | `3`     | `>= 1`. Number of consecutive probe successes in `HALF_OPEN` required to close the breaker, avoiding flapping on sporadic successes.                                                                                                |
| `zeta.local.circuit-breaker.log-enabled`                   | `true`  | Logs `OPEN` / `HALF_OPEN` / `CLOSED` state transitions.                                                                                                                                                                             |
| `zeta.local.circuit-breaker.exclude-exceptions`            | `[]`    | Fully qualified class names of exceptions excluded from failures (matching the exception or its `cause` counts as a success; takes precedence over `include-exceptions`).                                                           |
| `zeta.local.circuit-breaker.include-exceptions`            | `[]`    | Only listed exceptions count as failures; empty means all exceptions count. Unloadable class names match no exception.                                                                                                              |
| `zeta.local.circuit-breaker.max-prefixes`                  | `64`    | `>= 1`. Maximum active breaker shards, counted per pattern the policy registry resolves the key to (an exact key, a longest matching prefix, or the shared `_default` bucket), isolating single-source failures from other domains. |

---

## 6. Reporting Cadence and Queues

The App read path aggregates access counts in a shared counter and flushes them in batches to Workers on a "Tide" cycle.

### Adaptive Reporting Cadence (Feed Loop)

`zeta.local.report-interval-tuning` controls whether the reporting interval is fixed or dynamically tuned to traffic density:

| Mode               | Behavior                                                                                                                                            |
| ------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `off`              | Tuning disabled; uses fixed `report-interval-ms`. `min-ms` / `max-ms` / `target-batch` have no effect.                                              |
| `shadow` (default) | Computes target intervals in the background and exposes recommendations via `zeta.reporter.feedloop.*` metrics without altering the actual cadence. |
| `on`               | Applies the computed interval on every flush (including empty windows), clamped to `[min-ms, max-ms]`.                                              |

**Dynamic tuning example** (100–800 ms adaptive, aligned with a 1 s Worker window):

```yaml
zeta:
  report:
    enabled: true
  local:
    report-interval-ms: 200 # Initial seed (clamped automatically if outside [min, max])
    report-interval-min-ms: 100
    report-interval-max-ms: 800 # Worst-case idle first-report latency: 2 × 800 = 1600 ms (< 2 Worker windows)
    report-interval-target-batch: 512
    report-interval-tuning: on
    queue-capacity: 1024
    queue-offer-timeout-ms: 100
    consumer-count: 0 # 0 = max(4, CPU cores / 2)
```

> [!NOTE]
> When the reporter is inactive (`zeta.report.enabled=false` or the transport dependency is absent), the shared counter feeds counts directly into the local HeavyKeeper at `detect-interval-ms`, bypassing network reporting. In pure Worker mode (`zeta.worker.enabled=true`), `ZetaAutoConfiguration` is skipped so no `AccessCounter`, `HeavyKeeper`, or `HotKeyDetector` bean is created.

| Property                                  | Default  | Validation & Description                                                                                                                                                                                                                         |
| ----------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.report.enabled`                     | `false`  | Enables App → Worker count reporting and aggregation. Disabled by default; enable on Apps that report counts to a Worker cluster.                                                                                                                |
| `zeta.local.report-interval-ms`           | `50`     | `>= 1`. Baseline reporting interval (initial seed in `on` mode). `WaveCounter` has a 50 ms scheduling floor; lower values still execute at 50 ms.                                                                                                |
| `zeta.local.detect-interval-ms`           | `500`    | `>= 1`. Maximum interval between local Sketch ingestions; doubles as the baseline Tide interval when no reporter is wired (driving `WaveCounter` directly, where it is subject to `WaveCounter`'s 50 ms scheduling floor).                       |
| `zeta.local.report-interval-tuning`       | `shadow` | `off` / `shadow` / `on`; see table above.                                                                                                                                                                                                        |
| `zeta.local.report-interval-target-batch` | `512`    | `>= 1`. Target distinct keys per batch for the tuner: lengthens interval on sparse batches, shortens it on dense batches.                                                                                                                        |
| `zeta.local.report-interval-min-ms`       | `50`     | `>= 1`. Lower bound for tuned intervals (subject to the 50 ms `WaveCounter` tick floor; values below 50 ms behave as 50 ms).                                                                                                                     |
| `zeta.local.report-interval-max-ms`       | `1000`   | `>= 1`; must be `>= min-ms` when `shadow` or `on`. Upper bound for tuned intervals and for first-report latency of a new hotspot (at most `max-ms` under traffic, `2 × max-ms` when idle).                                                       |
| `zeta.local.queue-capacity`               | `1024`   | `>= 1`. Reporting dispatch queue capacity (in batches). Queue saturation is the sole reporting-side backpressure; stale batches waiting over 5 seconds are dropped on dequeue without retry. Increase when fan-out across many Workers is large. |
| `zeta.local.queue-offer-timeout-ms`       | `100`    | `>= 1`. Shared enqueue timeout budget (ms) for a single flush. Once the shared flush deadline expires, remaining batches switch to non-blocking `offer` (still enqueuing if capacity opened up and dropping only if the queue is still full).    |
| `zeta.local.consumer-count`               | `0`      | `>= 0`. Number of reporting consumer/sender threads; `0` defaults to `max(4, availableProcessors / 2)`.                                                                                                                                          |

---

## 7. gRPC Stream Transport and Service Discovery

Each App instance establishes one **persistent gRPC connection** to every Worker, carrying two unidirectional HTTP/2 streams: an **uplink stream** (reports and cache sync frames, App → Worker) and a **downlink stream** (decisions, heartbeats, relayed sync frames, and on-connect `HOT` snapshots, Worker → App). Frame tags: `report`=1, `sync`=2, `decision`=3, `heartbeat`=4, `hot_snapshot`=5.

- **Service discovery modes**: Defaults to `discovery: dns`, periodically resolving SRV records of a Kubernetes Headless Service (where the first label of the target hostname is the node ID) for zero-config Worker scaling. Outside Kubernetes, switch to `discovery: static` and configure `workers[]`. Regardless of discovery mode, the connection model always maintains **one direct channel per Worker** (guaranteeing deterministic key routing) without a load-balanced connection pool.
- **Dual outbound priority queues and backpressure isolation**: On the Worker side, each session maintains a **control queue** (decisions, heartbeats, and `HOT` snapshots, bounded by `outbound-queue` frame count) and a **sync queue** (bounded by both `outbound-queue` frame count and `outbound-queue-bytes`), always draining the control queue first. Exceeding limits drops frames for that session and increments metrics, so a slow client cannot degrade the Worker or stall healthy peers. Inbound auto flow control is disabled: the receiver prefetches 4 frames and replenishes 2 frames for every 2 consumed, protecting executors against traffic bursts.

```yaml
zeta:
  transport:
    port: 9090
    max-inbound-message-bytes: 8388608
    outbound-queue: 256
    outbound-queue-bytes: 1048576
    sync-targets: 1
    flow-control-window: 262144
    keep-alive-time: 30s
    keep-alive-timeout: 10s
    keep-alive-without-calls: true
    discovery: static # Defaults to dns; set to static when using workers[]
    workers: # App-side static mode only
      - node-id: zeta-worker-0
        address: zeta-worker-0.zeta-worker:9090
    # Under the default discovery: dns mode, use the following instead of static + workers[]:
    # dns:
    #   service: zeta-worker.demo.svc.cluster.local
    #   port-name: stream
    #   refresh-interval: 30s
```

| Property                                   | Default   | Validation & Description                                                                                                                                                                                                                                                                                                         |
| ------------------------------------------ | --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.transport.port`                      | `9090`    | `0..65535`. Worker stream endpoint listening port; `0` binds an ephemeral system port.                                                                                                                                                                                                                                           |
| `zeta.transport.max-inbound-message-bytes` | `8388608` | `1024..67108864`. Maximum single-frame size accepted by both sides (default 8 MiB); must cover a single report batch or sync frame. Oversized frames are rejected proactively on the App side to prevent the Worker from resetting the shared stream; 64 MiB is the hard codec limit.                                            |
| `zeta.transport.outbound-queue`            | `256`     | `>= 1`. Maximum queued frames per Worker session for each of the control queue and sync queue; full queues drop new frames.                                                                                                                                                                                                      |
| `zeta.transport.outbound-queue-bytes`      | `1048576` | `>= 1024`. Maximum payload bytes in a Worker session's sync queue (default 1 MiB), preventing large sync frames from amplifying memory by instance count.                                                                                                                                                                        |
| `zeta.transport.sync-targets`              | `1`       | `>= 1`. Target number of **accepting** Worker connections (`Math.min(targets, size)`) for a single sync frame. `GrpcSyncSink` scans up to all connections failing over past refusals, declaring failure only when `0` Workers accept. `1` suffices in fully connected topologies; raise only for partially connected topologies. |
| `zeta.transport.flow-control-window`       | `262144`  | `>= 65535`. Per-stream HTTP/2 flow-control window size (default 256 KiB). The lower bound is the protocol default connection window, which a stream window cannot shrink below.                                                                                                                                                  |
| `zeta.transport.keep-alive-time`           | `30s`     | `>= 10s`. Idle connection ping interval. **Must match on both sides**: Workers reject client pings faster than 3/4 of their own interval, triggering `GOAWAY too_many_pings`.                                                                                                                                                    |
| `zeta.transport.keep-alive-timeout`        | `10s`     | `>= 10ms`. Time to wait for a ping acknowledgment before closing and reconnecting. Smaller values would be clamped to 10 ms by `grpc-netty`, so they are rejected at startup.                                                                                                                                                    |
| `zeta.transport.keep-alive-without-calls`  | `true`    | Continues sending pings when no calls are active, allowing prompt detection of half-open connections after network partitions.                                                                                                                                                                                                   |
| `zeta.transport.discovery`                 | `dns`     | App endpoint discovery mechanism: `dns` (Headless Service SRV records) or `static` (reads `workers[]`).                                                                                                                                                                                                                          |
| `zeta.transport.workers[]`                 | `[]`      | Active only on the App side in `static` mode. Each entry has `node-id` (must match the Worker's `zeta.worker.node-id`) and `address` (`host:port`; wrap IPv6 in brackets, e.g., `[::1]:9090`). An empty list under `discovery: static` fails startup since topology is defined exclusively here.                                 |
| `zeta.transport.dns.service`               | `""`      | Required under `discovery: dns`: FQDN of the Headless Service (e.g., `zeta-worker.<ns>.svc.cluster.local`). Missing value fails startup.                                                                                                                                                                                         |
| `zeta.transport.dns.port-name`             | `stream`  | Service port name matching the SRV record in the Kubernetes Service definition.                                                                                                                                                                                                                                                  |
| `zeta.transport.dns.refresh-interval`      | `30s`     | `>= 1ms`. SRV polling interval. Existing active connections are preserved if resolution fails or returns empty. Before any Worker is discovered, retries back off exponentially starting at 1 s up to this interval for fast cold-start convergence.                                                                             |

---

## 8. Worker Listener, Heartbeat, and Hash Ring

On the downlink stream, the App receives Worker `HOT`/`COOL` decisions, heartbeats, relayed sync frames, and `HOT` snapshots, aggregating heartbeats into `HealthView` to select report routing targets and assess whether cluster heat leases are trustworthy. Workers validate the App's tenant on both RPCs during `startCall`, and Apps validate `appName` on every incoming decision and heartbeat frame, ensuring Workers belonging to another `app-name` never enter the local hash ring.

```yaml
zeta:
  local:
    consistent-hashing:
      enabled: true
      virtual-nodes: 500
    heartbeat:
      timeout-ms: 10000
      adaptive-timeout: true
      adaptive-floor-ms: 3000
      min-alive-workers: 0
  worker-listener:
    enabled: true
    jitter-ms: 50
    scheduler-pool-size: 4
    max-pending-units: 200000
```

### Decision Listener

| Property                                   | Default  | Validation & Description                                                                                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------ | -------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker-listener.enabled`             | `false`  | Enables `HOT`/`COOL` decision listening and `HOT` snapshot consumption. Heartbeats and `HealthView` are wired independently; this switch only gates decision-driven prewarming/keep-warm.                                                                                                                                                                                                                                                            |
| `zeta.worker-listener.jitter-ms`           | `50`     | `>= 0`. Maximum random delay before applying a `HOT` broadcast (staggering cluster-wide cold prewarming). `0` applies immediately. `COOL` is a control message and is never jittered.                                                                                                                                                                                                                                                                |
| `zeta.worker-listener.scheduler-pool-size` | `4`      | `>= 1`. Thread pool size for scheduling jittered delay tasks.                                                                                                                                                                                                                                                                                                                                                                                        |
| `zeta.worker-listener.max-pending-units`   | `200000` | `>= 1`. Global pending cap for the ordered decision dispatcher. Live `HOT` decisions use flat weight `1` (not ~1 KB payload units); `COOL` decisions, connect-time `HOT` snapshots, and snapshot revocations use `submitControl` and bypass this global budget. Refused live `HOT` and snapshot `HOT` entries drop, whereas refused `COOL` and snapshot revocations execute inline in `HeatDirectory` and cancel keep-warm (without user callbacks). |

### Heartbeat and Liveness Detection

| Property                                 | Default | Validation & Description                                                                                                                                                                                       |
| ---------------------------------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.heartbeat.timeout-ms`        | `10000` | `>= 1`. Heartbeat timeout threshold; serves as both the warm-up window and upper bound when adaptive timeout is enabled.                                                                                       |
| `zeta.local.heartbeat.adaptive-timeout`  | `true`  | Computes a per-Worker Jacobson/Karels estimate (`SRTT + 4×RTTVAR`) from heartbeat intervals, clamped to `[adaptive-floor-ms, timeout-ms]`. `false` reverts to a fixed timeout.                                 |
| `zeta.local.heartbeat.adaptive-floor-ms` | `3000`  | `>= 1`; must be `<= timeout-ms` when adaptive timeout is enabled. Should exceed several heartbeat periods (Worker defaults to 1 s) to avoid false failure detection on single packet drops or brief GC pauses. |
| `zeta.local.heartbeat.min-alive-workers` | `0`     | `>= 0`. Minimum alive Workers required to consider the cluster healthy. `0` derives `max(1, ceil(observedTotal / 3))` (e.g., 3→1, 5→2, 9→3); positive values act as an absolute threshold.                     |

### Consistent Hash Ring

| Property                                      | Default | Validation & Description                                                                                                                                                              |
| --------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.consistent-hashing.enabled`       | `true`  | **Controls only whether the `/actuator/hotkeyring` inspection endpoint is registered.** Report routing always uses the consistent hash ring; setting `false` does not affect routing. |
| `zeta.local.consistent-hashing.virtual-nodes` | `500`   | `>= 1`. Number of virtual nodes per physical Worker on the hash ring.                                                                                                                 |

---

## 9. Multi-Node Cache Synchronization

When `zeta.sync.enabled` is `true`, `put(..., PutPolicy.synced())`, `refresh(..., RefreshPolicy.synced())`, `invalidate`, `invalidateAll`, `clearPrefix`, and `clearAll` broadcast `INVALIDATE` / `REFRESH` events to other instances sharing the same `app-name`.

- **No-payload sync & permanent TTL compatibility**: Sync frames never carry business values—synced writes only instruct peers to delete stale copies by version, making **permanent Hard TTLs (`Long.MAX_VALUE`) fully compatible with synced writes**. `refresh` instructs peers to reload from origin using their own loaders.
- **Missing-key `REFRESH` behavior**: If a peer does not currently hold the entry, it cold-loads only when the global master switch `zeta.local.warm.enabled=true` is enabled, this peer's local/cluster heat satisfies the key pattern's `prewarm` trigger, and a loader is available (writing under the pattern's resolved TTL contract, which inherits parent pattern or global `zeta.local.hard-ttl-ms` / `soft-ttl-ms` defaults); otherwise it automatically downgrades to a versioned `INVALIDATE`. Existing resident entries refresh directly while inheriting their existing TTL policy.
- **Default behavior note**: `refresh(key)` / `refresh(key, loader)` and `refreshAll(...)` update only locally by default (`RefreshPolicy.defaults()`); pass `RefreshPolicy.synced()` (or `syncedImmediate()`) to broadcast.

```yaml
zeta:
  sync:
    enabled: true
    flush-delay-ms: 50
    dedup-window-seconds: 10
    dedup-max-size: 10000
    jitter-ms: 50
    scheduler-pool-size: 6
    max-pending-units: 50000
```

| Property                         | Default | Validation & Description                                                                                                                                                                                                                                                                                                                                                                             |
| -------------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.sync.enabled`              | `false` | Enables cross-instance cache synchronization (requires `zeta-transport-grpc`).                                                                                                                                                                                                                                                                                                                       |
| `zeta.sync.flush-delay-ms`       | `50`    | `>= 0`. Coalescing window for `REFRESH` hints (measured from the first record, non-sliding) to merge duplicate refreshes for the same key. The `INVALIDATE` family evicts older buffered `REFRESH` hints and dispatches immediately without waiting on this window.                                                                                                                                  |
| `zeta.sync.dedup-window-seconds` | `10`    | `>= 1`. Sender-side deduplication window: `REFRESH`/`INVALIDATE` events whose version does not exceed the key's latest announced record are skipped (a same-version `INVALIDATE` still supersedes a `REFRESH`).                                                                                                                                                                                      |
| `zeta.sync.dedup-max-size`       | `10000` | `>= 1`. Maximum entries in the sender-side deduplication cache.                                                                                                                                                                                                                                                                                                                                      |
| `zeta.sync.jitter-ms`            | `50`    | `>= 0`. Maximum random delay on the receiving peer before initial dispatch, staggering origin thundering herds for `REFRESH` (only `REFRESH` parks here and actual origin loading runs on the dedicated `peerRefreshExecutor`; `INVALIDATE` does not wait).                                                                                                                                          |
| `zeta.sync.scheduler-pool-size`  | `6`     | `>= 1`. Thread pool size for ordered sync dispatching (handles O(1) `INVALIDATE`/`CLEAR` and jitter parking).                                                                                                                                                                                                                                                                                        |
| `zeta.sync.max-pending-units`    | `50000` | `>= 1`. Global pending cap for the sync dispatcher (~1 KB payload per unit). Refused tasks are not dropped: they execute `fallbackEvict` inline (versioned local eviction or clear watermark/sweep, without firing `SyncHook`). `INVALIDATE`, `INVALIDATE_ALL`, `INVALIDATE_PREFIX`, and decomposed `INVALIDATE_BATCH` (split into per-key `INVALIDATE` control events) are exempt from this budget. |

---

## 10. Worker Basics and Broadcast Control

A pure Worker process (`zeta.worker.enabled=true`) ingests App reports, maintains sliding windows, and broadcasts `HOT`/`COOL` decisions.

**Deployment mode comparison**:

| Mode        | `zeta.worker.enabled` | Active Components                                                                    |
| ----------- | --------------------- | ------------------------------------------------------------------------------------ |
| App mode    | `false` (default)     | L1 cache, local TopK, reporter, sync plane, App Actuator endpoints                   |
| Worker mode | `true`                | Worker detection and broadcast plane only; App-side beans (including `Zeta`) omitted |

```yaml
zeta:
  app-name: order-service # Must match zeta.app-name on the App side
  worker:
    enabled: true
    node-id: worker-1
    max-tracked-keys: 1000000
    epoch-file: /data/zeta/epoch
    report-consumer:
      staleness-threshold-ms: 0
    broadcast:
      hot-queue-capacity: 10000
      cool-queue-capacity: 10000
      cool-burst: 32
      hot-burst: 8
      max-decision-age-ms: 30000
    heartbeat:
      ping-interval-ms: 1000
```

| Property                                             | Default                                   | Validation & Description                                                                                                                                                                                                                                                                            |
| ---------------------------------------------------- | ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.enabled`                                | `false`                                   | Starts the process in Worker mode.                                                                                                                                                                                                                                                                  |
| `zeta.worker.node-id`                                | `""` (auto)                               | Stable Worker node ID: must match App-side `workers[].node-id` in `static` mode, or StatefulSet Pod `metadata.name` in `dns` mode. Resolution order: this property → `INSTANCE_ID` → random per startup (breaks epoch continuity).                                                                  |
| `zeta.worker.epoch-file`                             | `${java.io.tmpdir}/zeta-epoch-<workerId>` | Persistence file for restart epochs (8-byte binary `long`, atomically updated with a sibling `.lock` file). Each startup computes `max(prev + 1, wallClock × 1000)` to prevent epoch regression across clock rollbacks or rapid restarts. **Must be mounted on a persistent volume in production.** |
| `zeta.worker.max-tracked-keys`                       | `1000000`                                 | `>= 0` (`0` = unlimited). Soft cap on concurrently tracked distinct keys for OOM protection. See memory and eviction details below.                                                                                                                                                                 |
| `zeta.worker.report-consumer.staleness-threshold-ms` | `0` (disabled)                            | `>= 0`. Consumer-side stale report filter threshold (cross-host wall-clock comparison). Drops only reports with positive age exceeding the threshold; negative ages (sender clock ahead) are always accepted.                                                                                       |
| `zeta.worker.broadcast.hot-queue-capacity`           | `10000`                                   | `>= 1`. Pending `HOT` broadcast queue capacity. Dropping on overflow automatically revokes the promotion and returns the `HOT` seat (send failures, expiration, and shutdown drops also return the seat).                                                                                           |
| `zeta.worker.broadcast.cool-queue-capacity`          | `10000`                                   | `>= 1`. Pending `COOL` broadcast queue capacity (burst buffer; the `HOT` seat is already released before enqueue). Dropped `COOL` decisions converge via App Hard TTL.                                                                                                                              |
| `zeta.worker.broadcast.cool-burst`                   | `32`                                      | `>= 1`. Maximum `COOL` frames sent per drain turn before yielding to `HOT`. Token bucket cap is `max(max-cool-broadcasts-per-second, cool-burst)`.                                                                                                                                                  |
| `zeta.worker.broadcast.hot-burst`                    | `8`                                       | `>= 1`. Maximum `HOT` frames sent per drain turn, preventing `COOL` floods from starving `HOT`. Token bucket cap is `max(max-hot-broadcasts-per-second, hot-burst)`.                                                                                                                                |
| `zeta.worker.broadcast.max-decision-age-ms`          | `30000`                                   | `1..3600000` (1 ms–1 h). Maximum time a decision may remain queued before expiring and being dropped (expired `HOT` decisions return their seat).                                                                                                                                                   |
| `zeta.worker.heartbeat.ping-interval-ms`             | `1000`                                    | `>= 100`. Structured heartbeat emission interval.                                                                                                                                                                                                                                                   |

> [!TIP]
> **`max-tracked-keys` memory sizing and admission mechanism**:
>
> - **Memory footprint**: Startup estimation assumes a worst-case full ring window per key: `2 × alignedSlices × 8 B + 96 B` (96 B covers the window object, map entry, and key string). At the default 16 slices, this is **352 B/key**, so a `1,000,000` cap consumes roughly **336 MiB** for the window table alone; a WARN is logged if the estimate exceeds half of max heap. Keys hitting only a single slice allocate just a single counter, so real-world memory usage is lower.
> - **Soft cap**: The cap is checked directly against the window table size. When full, a single sample (up to 32 entries) reclaims idle windows untouched for more than a full window duration. If that sample finds nothing reclaimable, the Worker enters a **50 ms saturation window** during which newly arriving keys are rejected immediately without sampling. Both the admission that triggered the unsuccessful sample and admissions that lose lock contention are rejected as well; otherwise, during a sustained flood, the table would grow by one entry per reporting thread per sample, defeating the cap. Rejection is transient—the key retries on its next report, while admissions pass immediately once sampling frees space.

---

## 11. Worker Hotspot Detection Rules and Cooling

Worker detection configuration is validated and frozen once at startup. All thresholds are declared in **QPS** and converted at startup to window-count thresholds using the **effective window** (`alignedSlices × sliceMs`). For example, `1s / 16` resolves to `16 × 62 ms = 992 ms`, converting `hot-qps: 100` to `ceil(100 × 992 / 1000) = 100`.

- **Promotion and cooling strategies**: A key promotes immediately on any observation where `windowSum >= hotCount`. Two cooling strategies are supported:
  - `COOL_FOR_LOW_QPS`: Cools after the window sum remains strictly below `cool-qps` for `low-qps-for`. Keys in the hysteresis band (`[coolCount, hotCount)`) keep their `HOT` seat.
  - `COOL_FOR_EXPIRE`: Cools automatically after a fixed `cool-after` duration regardless of traffic. If still hot, the key re-promotes on the next report batch (useful when self-healing from dropped `HOT` messages is desired).
- **Rule matching precedence**: Descending `priority` → match-type specificity (`exact > prefix > regex`) → descending pattern length → declaration order. A key binds to the matched rule upon promotion; unmatched keys fall back to `defaults`.

```yaml
zeta:
  worker:
    detection:
      enabled: true
      window:
        duration: 1s
        slices: 16
        retention: 15s
      defaults:
        hot-qps: 1000
        cool:
          strategy: COOL_FOR_LOW_QPS
          cool-qps: 100
          low-qps-for: 30s
      rules:
        - id: user-prefix
          match:
            type: prefix
            key: "user:"
          hot-qps: 200
          cool:
            strategy: COOL_FOR_EXPIRE
            cool-after: 10m
      cooling:
        low-qps-check-interval: 1s
        sweep-interval: 15s
        threads: 2
      limits:
        max-active-hot-keys: 10000
        max-hot-broadcasts-per-second: 500
        max-cool-broadcasts-per-second: 500
```

> [!NOTE]
> **Built-in default rules are not hardcoded in `application.yml`.** Spring merges property sources at the leaf-key level, meaning built-in `cool-qps`/`low-qps-for` keys would remain active and fail startup when operators switch to `COOL_FOR_EXPIRE`, with no way to unset them via environment variables alone. Instead, `WorkerDetectionDefaults` injects `hot-qps: 1000` / `COOL_FOR_LOW_QPS` (`cool-qps: 100`, `low-qps-for: 30s`) at lowest precedence **only when no `zeta.worker.detection.defaults.*` key is configured at all**. As soon as any key in that block is provided—whether a full rule or a switch to `COOL_FOR_EXPIRE`—the entire block is operator-owned and validated as-is.

| Property                                                      | Default                                            | Validation & Description                                                                                                                                                                                                                             |
| ------------------------------------------------------------- | -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.detection.enabled`                               | `true`                                             | When `false`, keeps report listeners active but skips evaluation and increments `zeta.worker.detection.disabled.dropped`; `defaults` is not required when disabled.                                                                                  |
| `zeta.worker.detection.window.duration`                       | `1s`                                               | Target sliding-window duration; logs a WARN at startup if not evenly divisible by the aligned slice count.                                                                                                                                           |
| `zeta.worker.detection.window.slices`                         | `16`                                               | `1..65536`. Number of window slices; rounded up to a power of 2 at startup.                                                                                                                                                                          |
| `zeta.worker.detection.window.retention`                      | `15s`                                              | Idle-window reclamation threshold (memory bound); must be `>=` the effective window (`alignedSlices × sliceMs`).                                                                                                                                     |
| `zeta.worker.detection.defaults.hot-qps`                      | Built-in `1000` (required when overriding block)   | Default rule `HOT` threshold. Uses built-in fallback when `defaults.*` is completely omitted; required when any child key is configured, failing startup if missing.                                                                                 |
| `zeta.worker.detection.defaults.cool.strategy`                | Built-in `COOL_FOR_LOW_QPS` (required on override) | `COOL_FOR_LOW_QPS` or `COOL_FOR_EXPIRE`. Uses built-in fallback when omitted entirely; required when overriding `defaults`.                                                                                                                          |
| `zeta.worker.detection.defaults.cool.cool-qps`                | Built-in `100` (required on `LOW_QPS` override)    | Cooling-band ceiling; converted `coolCount` must be strictly less than `hotCount`. Configuring this under `EXPIRE` fails startup.                                                                                                                    |
| `zeta.worker.detection.defaults.cool.low-qps-for`             | Built-in `30s` (required on `LOW_QPS` override)    | Sustained duration below the cooling band; must be `>=` the effective window (992 ms for default 1 s / 16 slices). Configuring this under `EXPIRE` fails startup.                                                                                    |
| `zeta.worker.detection.defaults.cool.cool-after`              | Required for `EXPIRE`                              | Fixed hot lifetime, at least `1s`. Configuring this under `LOW_QPS` fails startup.                                                                                                                                                                   |
| `zeta.worker.detection.rules[].id`                            | `rule-<1-based-index>` (`rule-1`, `rule-2`, …)     | Stable rule identifier (used as a metric tag); must be unique and cannot use the reserved name `defaults`.                                                                                                                                           |
| `zeta.worker.detection.rules[].match.type`                    | Required                                           | `exact` (`key.equals(pattern)`), `prefix` (business-key prefix; a trailing `*` is stripped, so `users:*` becomes `PREFIX("users:")`), or `regex` (full-string match). `exact` rules use a direct lookup index without consuming match-cache entries. |
| `zeta.worker.detection.rules[].match.key`                     | Required                                           | Match pattern; empty strings or invalid regexes fail startup.                                                                                                                                                                                        |
| `zeta.worker.detection.rules[].priority`                      | `0`                                                | Rule priority; higher values take precedence.                                                                                                                                                                                                        |
| `zeta.worker.detection.rules[].hot-qps` / `.cool.*`           | Required                                           | Every rule must be fully specified and **does not inherit from `defaults`**.                                                                                                                                                                         |
| `zeta.worker.detection.cooling.low-qps-check-interval`        | `1s`                                               | `LOW_QPS` re-check interval; must lie between one slice duration and the configured window duration. Ignored in pure `EXPIRE` configurations.                                                                                                        |
| `zeta.worker.detection.cooling.sweep-interval`                | `15s`                                              | `>= 1s`. Scan interval for reclaiming idle windows and repairing overdue cooling timers.                                                                                                                                                             |
| `zeta.worker.detection.cooling.threads`                       | `2`                                                | `1..128`. Number of sharded cooling timing wheels (each driven by a single thread); non-powers of 2 are rounded up at startup with a WARN (e.g., `3 → 4`).                                                                                           |
| `zeta.worker.detection.limits.max-active-hot-keys`            | `10000`                                            | `>= 1`. Cap on active `HOT` seats; when full, new promotions are rejected (`zeta.worker.hot.rejected`) without evicting existing hot keys.                                                                                                           |
| `zeta.worker.detection.limits.max-hot-broadcasts-per-second`  | `500`                                              | `>= 1`. Token-bucket rate limit for `HOT` broadcasts per second.                                                                                                                                                                                     |
| `zeta.worker.detection.limits.max-cool-broadcasts-per-second` | `500`                                              | `>= 1`. Token-bucket rate limit for `COOL` broadcasts per second.                                                                                                                                                                                    |

> [!WARNING]
> **Startup validation summary**:
>
> - **Fail-fast errors (blocks startup)**: Invalid window geometry (`duration < alignedSlices`, `retention < effectiveWindow`, or `slices` outside `1..65536`), `hot-qps < 1` or converted `hotCount < 1`, `coolCount >= hotCount`, `low-qps-for < effectiveWindow`, `low-qps-check-interval` outside `[sliceDuration, configuredDuration]`, strategy/field mismatch (`EXPIRE` with `cool-qps`/`low-qps-for`, or `LOW_QPS` with `cool-after`), `cool-after < 1s`, incomplete `defaults` when `detection.enabled=true` (`detection.defaults` is waived when `detection.enabled=false`), incomplete or invalid `detection.rules[]` entries (always strictly validated at startup even when `detection.enabled=false`), duplicate rule IDs or use of `defaults`, empty `match.key` or invalid regex, a blank pattern, a bare `*` or a `*` anywhere but the pattern's end, `sweep-interval < 1s`.
> - **Startup risk warnings (WARN)**: `max-active-hot-keys > max-tracked-keys`, estimated window table exceeding half of max heap, aligned `slices < 4`, `LOW_QPS` re-check rate exceeding `200,000 × threads`/s, effective promotion threshold below 10 QPS (vulnerable to Poisson noise), cooling band within 10% of `hot-qps`, `EXPIRE` churn rate exceeding `min(max-hot-broadcasts-per-second, max-cool-broadcasts-per-second)`, `duration` not evenly divisible by aligned slices, non-power-of-2 `threads`.

---

## 12. Shared Scheduling Thread Pool

On the App side, Zeta runs periodic maintenance tasks (Sketch decay, expelled-queue cleanup, and the 5 s `cleanUpMaintenance` tick running `l1Cache.cleanUp()`, `heatDirectory.cleanUp()`, and `keepWarm.cleanUp()`) on a single shared scheduling thread pool. Same-type tasks never overlap, and individual exceptions are reported through `ZetaExceptionHandler` without halting subsequent runs. When background keep-warm is disabled, it occupies no scheduling slots.

```yaml
zeta:
  scheduling:
    enabled: true
  local:
    scheduler-pool-size: 8
```

| Property                         | Default | Validation & Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| -------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.scheduling.enabled`        | `true`  | Enables the three periodic maintenance tasks registered by `ZetaSchedulingConfiguration` (which also requires `@ConditionalOnBean(TopK.class)`): Sketch decay (`cleanHotKeys`, 20 s), expelled-queue cleanup (`drainExpelled`, 10 s), and the 5 s `cleanUpMaintenance` tick (`l1Cache.cleanUp()`, `heatDirectory.cleanUp()`, `keepWarm.cleanUp()`). Setting `false` disables only these three tasks; the shared `hotKeyScheduler` pool (used by `AccessCounter` and `KeepWarm`) is still created unless overridden by a custom bean. |
| `zeta.local.scheduler-pool-size` | `8`     | `>= 1`. Size of the App-side shared scheduling thread pool. The Worker uses two independent single-threaded schedulers (`workerControlScheduler` for heartbeats and `workerSweepScheduler` for repair sweeps) and is unaffected.                                                                                                                                                                                                                                                                                                     |
