[← Back to Home](../README.md) · [Monitoring guide →](MONITOR.md)

# Configuration Reference

Every Zeta setting lives under the `zeta.*` prefix and is grouped by deployment role:

- **Shared by both ends**: `zeta.app-name` (the tenant key) and `zeta.transport.*` (the gRPC stream transport)
- **App side**: `zeta.local.*`, `zeta.report.*`, `zeta.worker-listener.*`, `zeta.sync.*`
- **Worker side**: `zeta.worker.*`

> [!NOTE]
> When a value takes effect: TTL, refresh and breaker settings are read live at runtime; construction-time values (sketch geometry, pool sizes, queue capacities, Worker detection rules and window geometry) are read when their bean is created, and completeness is validated at startup.

---

## 1. Deployment and tenant identity

`zeta.app-name` is the only tenant key in the whole path. The tenant check the Worker applies to each call's handshake metadata, the `appName` field on decision and sync frames, the App-side check on each inbound frame, and the Worker-side report ownership check all rely on it, so **both ends must configure exactly the same value**.

`zeta.worker.enabled` decides whether the process runs as an App or a Worker-only node; `zeta.worker-listener.enabled` decides whether an App consumes the `HOT`/`COOL` decisions and `HOT` snapshots a Worker sends. Heartbeats are consumed by the downlink dispatcher into `HealthView` regardless of that flag, and reporting is unaffected by it.

**App-side basics**:

```yaml
zeta:
  app-name: order
  local:
    instance-id: ${HOSTNAME} # unique per replica; the node id is derived from it
  report:
    enabled: true
  worker-listener:
    enabled: true # required whenever a Worker cluster is deployed
```

**Worker-side basics**:

```yaml
zeta:
  app-name: order
  worker:
    enabled: true
    node-id: worker-1
    epoch-file: /data/zeta/epoch # must live on storage that survives restarts
```

| Property                                | Default   | Validation and notes                                                                                                                                                                                                                                                                |
| --------------------------------------- | --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.app-name`                         | `default` | Non-blank, must match `^[A-Za-z0-9_-]+$`. Applications sharing one Worker cluster must each set a unique value; keeping the default `default` disables cross-application isolation and logs a startup WARN.                                                                         |
| `zeta.local.instance-id`                | `""`      | Instance identity used for session naming and default `node-id` derivation. When blank it is derived per application context as `<server.port / SERVER_PORT / instance>-<HOSTNAME / local>-<random 8 hex>`, so two instances on one host or two contexts in one JVM cannot collide. |
| `zeta.local.node-id`                    | unset     | 10-bit version-stamp node id (`0..1023`). When unset it is the stable CRC32 of `instance-id`. In a multi-instance cluster assign a unique value per instance so two nodes cannot mint equal stamps in the same millisecond.                                                         |
| `zeta.local.clock-max-forward-drift-ms` | `60000`   | `>= 0`. How far a peer's version stamp may lead local physical time. A stamp past the bound does not raise the local logical clock (so one broken clock cannot poison the cluster), but its message is still applied; `0` accepts only stamps not later than local time.            |
| `zeta.worker.enabled`                   | `false`   | `true` selects Worker-only mode: the App-side beans — the `Zeta` facade, L1 cache, reporter and sync plane — are not registered at all, so a Worker application has no `Zeta` bean to inject.                                                                                       |
| `zeta.worker-listener.enabled`          | `false`   | `true` makes the App consume `HOT`/`COOL` decisions and connection-time `HOT` snapshots. Heartbeats, Worker liveness and report routing are wired independently, so turning this off disables decision-driven prewarm/keep-warm only.                                                  |
| `zeta.monitor.redact-keys`              | `false`   | `true` renders business keys in the Actuator diagnostics endpoints as process-local HMAC tokens (`k#…(len=N)`) instead of verbatim. The token is stable within one process and cannot be reversed offline; the endpoints still need their own access control.                       |

---

## 2. Local hot-key detection (HeavyKeeper TopK)

The App maintains a local Top-K ranking with HeavyKeeper (a Count-Min Sketch variant). A key that enters the Top-K set becomes **local-hot**, which drives local prewarm/keep-warm (when the trigger includes `LOCAL` or `ANY`) and the observability meters.

> [!TIP]
> The local Top-K **never rewrites a TTL the application declared**; it is only a lightweight local heat signal. The authoritative cluster-wide `HOT`/`COOL` leases belong to the Worker.

```yaml
zeta:
  local:
    top-k: 100
    width: 50000 # aligned up to a power of two at creation (65,536 in practice)
    depth: 5
    decay: 0.92
    min-count: 10
    sketch-window-count: 4
    expelled-queue-capacity: 10000
```

| Property                             | Default | Validation and notes                                                                                                                                                                                  |
| ------------------------------------ | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.top-k`                   | `100`   | `>= 1`. Capacity of the local Top-K set.                                                                                                                                                              |
| `zeta.local.width`                   | `50000` | `1..200000`. Sketch width; aligned up to the nearest power of two when the bean is created (65,536 in practice) so bucket indexing uses the bit-mask fast path.                                       |
| `zeta.local.depth`                   | `5`     | `1..10`. Sketch depth (number of hash functions). The local layer only needs a fast heuristic, so the default five rows suffice.                                                                      |
| `zeta.local.decay`                   | `0.92`  | `(0.0, 1.0]`. Base of the collision-decay probability: a colliding unit decrements an occupant with probability `decay^count`. Larger values decay faster; smaller values protect established counts. |
| `zeta.local.min-count`               | `10`    | `>= 1`. Minimum access count for a key to enter the local Top-K.                                                                                                                                      |
| `zeta.local.sketch-window-count`     | `4`     | `2..10`. Ring of sliding windows per bucket (aligned up to a power of two at creation) that smooths hotspot drift.                                                                                    |
| `zeta.local.expelled-queue-capacity` | `10000` | `>= 1`. Staging queue for keys expelled from the Top-K, bounding memory while the sketch scales or traffic swings.                                                                                    |

---

## 3. L1 cache, TTL and background warming

Every cache namespace shares one Caffeine table, and `cache.max-size` is the process-wide bound on that table. Each entry follows exactly one TTL declaration:

- **Hard TTL**: Caffeine's real eviction bound; an expired entry can no longer serve.
- **Soft TTL**: the stale-while-revalidate window; past it the stale value is served while one asynchronous refresh runs.
- **One-sided random jitter**: `ttl-jitter-ratio` applies a **strictly subtractive** offset — by default an entry may expire up to 5% early and never late — which desynchronizes expiry storms.

```yaml
zeta:
  local:
    cache:
      max-size: 100000
      tombstone-maximum-size: 10000
      tombstone-ttl-seconds: 600
    hard-ttl-ms: 300000 # 5 minutes by default
    soft-ttl-ms: 0 # background soft refresh off by default
    ttl-jitter-ratio: 0.05 # subtractive jitter, up to 5% early
    key-format: TYPED
    key-formats: {} # per-namespace overrides, e.g. {products: PLAIN}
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
```

### L1 and TTL settings

| Property                                  | Default          | Validation and notes                                                                                                                                                                                                                                |
| ----------------------------------------- | ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.cache.max-size`               | `100000`         | `>= 1`. Maximum entries in the global L1 table, shared by every namespace.                                                                                                                                                                          |
| `zeta.local.cache.tombstone-maximum-size` | `10000`          | `>= 1`. Maximum per-key invalidation tombstones; they stop a stale load from resurrecting an entry and bound memory during a mass invalidation.                                                                                                     |
| `zeta.local.cache.tombstone-ttl-seconds`  | `600`            | `>= 1`. Tombstone retention in seconds; it only has to outlive one in-flight load.                                                                                                                                                                  |
| `zeta.local.hard-ttl-ms`                  | `300000` (5 min) | `0` and `-1` both fall back to the built-in `300000`; a finite positive value is capped at `2147483647000` ms; for "never expire" set `Long.MAX_VALUE` (`9223372036854775807`) explicitly.                                                          |
| `zeta.local.soft-ttl-ms`                  | `0` (off)        | `0` and `-1` disable background soft refresh; a finite positive value is capped at `2147483647000` ms; `Long.MAX_VALUE` means never stale. Off by default because a background refresh runs outside the caller's transaction and security context.  |
| `zeta.local.ttl-jitter-ratio`             | `0.05`           | `[0.0, 1.0]`. Subtractive jitter ratio; the random offset falls in `[-(ttl * ratio), 0]` and never extends an expiry; `0` disables it.                                                                                                              |
| `zeta.local.key-format`                   | `TYPED`          | `TYPED` (type-tagged, length-prefixed, `U+0000`-separated, collision-safe) or `PLAIN` (`cache:value`; a namespace must not use the default multi-argument key).                                                                                     |
| `zeta.local.key-formats.<namespace>`      | empty            | Per-namespace format override. This is the only place a namespace's format is declared; annotations and `ZetaWarmConfigurer` registrations read it. A namespace with `selfWarmLoader` and another `@ZetaCached` method under `PLAIN` fails startup. |

### Prewarm and keep-warm settings

| Property                                  | Default  | Validation and notes                                                                                                                                                                                                                      |
| ----------------------------------------- | -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.warm.enabled`                 | `true`   | Global switch for background prewarm and keep-warm.                                                                                                                                                                                       |
| `zeta.local.warm.max-cluster-leases`      | `50000`  | `>= 1`. Upper bound on the cluster lease and COOL tombstone records `HeatDirectory` retains.                                                                                                                                              |
| `zeta.local.warm.cool-tombstone-ms`       | `60000`  | `>= 1000`. Retention of a COOL tombstone, which rejects a late, lower-version HOT decision from the network.                                                                                                                              |
| `zeta.local.warm.prewarm.trigger`         | `OFF`    | Cold-load prewarm trigger: `OFF` / `LOCAL` / `CLUSTER` / `ANY`. Registering a loader does not enable prewarming; the namespace or the global default must opt in.                                                                         |
| `zeta.local.warm.keep-warm.trigger`       | `OFF`    | Resident-entry renewal trigger: `OFF` / `LOCAL` / `CLUSTER` / `ANY`. Fully orthogonal to `soft-ttl-ms`: a namespace with only a hard TTL can still enable renewal.                                                                        |
| `zeta.local.warm.keep-warm.max-tasks`     | `100000` | `>= 1`. Maximum scheduled renewal tasks; excess admissions are dropped.                                                                                                                                                                   |
| `zeta.local.warm.keep-warm.min-window-ms` | `2000`   | `>= 1`. A TTL window shorter than this is not worth a background renewal.                                                                                                                                                                 |
| `zeta.local.warm.keep-warm.lead-max-ms`   | `30000`  | `>= 1`. Maximum lead time before the deadline; the actual lead is also capped at a quarter of the remaining window.                                                                                                                       |
| `zeta.local.warm.overrides`               | `{}`     | Operator override of `prewarm` / `keepWarm` keyed by bare namespace (an annotation `cache` name or a programmatic key prefix). Only a trigger can be overridden, never a TTL or a loader. Naming an unregistered namespace fails startup. |

---

## 4. Source loading, executors and refresh

On a read miss, `SingleFlight` coalesces concurrent loads of the same key into one execution, and `in-flight-timeout-seconds` bounds one load (queue wait excluded). Zeta maintains a refresh fan-out pool, an interruptible load pool (`load-executor`) and a broadcast send pool (`send-executor`); the latter two inherit the shared pool settings by default and can be resized independently.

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
    refresh-max-pools: 0 # 0 = half the effective load-pool maximum (at least 1)
    refresh-timeout-ms: 30000
```

| Property                               | Default       | Validation and notes                                                                                                                                                                                                                                                                                             |
| -------------------------------------- | ------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.in-flight-max-size`        | `50000`       | `>= 1`. Maximum entries in the SingleFlight deduplication table.                                                                                                                                                                                                                                                 |
| `zeta.local.in-flight-ttl-seconds`     | `5`           | `>= 1`. Retention of a deduplication entry; keep it above the slowest data source's response time. The effective retention is `max(in-flight-ttl-seconds, timeout + 1)`.                                                                                                                                         |
| `zeta.local.in-flight-timeout-seconds` | `3`           | `>= 1`. Execution timeout of one load in seconds. On timeout the outcome is `SUPPRESSED_TIMEOUT`: a stale value still inside its hard TTL is returned instead, otherwise `ZetaSuppressedException` is thrown.                                                                                                    |
| `zeta.local.executor-core-pool-size`   | `8`           | `>= 1`. Default core size of the refresh fan-out pool and of both dedicated pools.                                                                                                                                                                                                                               |
| `zeta.local.executor-max-pool-size`    | `32`          | Must be `>= executor-core-pool-size`. Default maximum size.                                                                                                                                                                                                                                                      |
| `zeta.local.executor-queue-capacity`   | `2000`        | `>= 1`. Default queue capacity.                                                                                                                                                                                                                                                                                  |
| `zeta.local.executor-rejection`        | `abort`       | `abort` (throw a rejection) or `caller-runs` (run on the submitting thread). **Only the refresh fan-out pool honours it**; the load and send pools always abort. A load-pool rejection takes the `SUPPRESSED_EXECUTOR` path: stale fallback or `ZetaSuppressedException`.                                        |
| `zeta.local.load-executor-*`           | `0` (inherit) | `core-pool-size` / `max-pool-size` / `queue-capacity`. Enlarging the load pool for a slow data source does not resize the broadcast send pool; the effective `max` must be `>=` the effective `core`.                                                                                                            |
| `zeta.local.send-executor-*`           | `0` (inherit) | `core-pool-size` / `max-pool-size` / `queue-capacity`. Overrides for the broadcast send pool; the effective `max` must be `>=` the effective `core`.                                                                                                                                                             |
| `zeta.local.refresh-max-pools`         | `0` (auto)    | `>= 0`. Maximum concurrent background soft refreshes. `0` means half the effective load-pool maximum (at least 1); a value above the pool maximum converges to it, so background refreshes cannot starve foreground read misses.                                                                                 |
| `zeta.local.refresh-timeout-ms`        | `30000`       | `>= 1`. Execution budget of one background reload: a soft refresh, a hard renewal or a peer `REFRESH`. The load is interrupted at that budget and degrades to a local invalidation; the refresh permit and the key's dedup slot stay held for the whole budget, so keep it below the shortest business hard TTL. |

---

## 5. Circuit breaker

The breaker acts on `SingleFlight`'s source-load execution, sharded by namespace/prefix (`SingleFlight` takes each shard's verdict from `CircuitBreakerRegistry`). When a shard is open, new loads are suppressed immediately with `SUPPRESSED_BREAKER`, and the read path returns a stale entry that is still inside its hard TTL when one exists; otherwise it throws `ZetaSuppressedException` (never pretending the value is simply absent).

Because enabling it changes how the read path fails, it is **off by default**; turn it on where a downstream data source is prone to timeout cascades.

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

| Property                                                   | Default | Validation and notes                                                                                                                                                                                                                        |
| ---------------------------------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.circuit-breaker.enabled`                       | `false` | Whether the sliding-window breaker is enabled.                                                                                                                                                                                              |
| `zeta.local.circuit-breaker.window-time-ms`                | `10000` | `>= 1`, and must be `>= window-buckets`. Length of the sliding statistical window (advanced by request traffic; there is no background rotation thread).                                                                                    |
| `zeta.local.circuit-breaker.window-buckets`                | `10`    | `>= 1`. Bucket count of the window (at least 1 ms each).                                                                                                                                                                                    |
| `zeta.local.circuit-breaker.fail-threshold`                | `0.5`   | `[0.0, 1.0]`. Failure-rate threshold; exceeding it opens the breaker.                                                                                                                                                                       |
| `zeta.local.circuit-breaker.request-volume-threshold`      | `20`    | `>= 0`. Minimum requests in the window before the failure rate is evaluated.                                                                                                                                                                |
| `zeta.local.circuit-breaker.single-test-interval-ms`       | `5000`  | `>= 1`. Half-open probe interval, and also the no-progress timeout of a `HALF_OPEN` episode (a hung probe cannot pin the breaker half-open forever).                                                                                        |
| `zeta.local.circuit-breaker.half-open-max-probes`          | `3`     | `>= 1`. Maximum concurrent probes allowed in the half-open state; beyond it requests are refused.                                                                                                                                           |
| `zeta.local.circuit-breaker.consecutive-success-threshold` | `3`     | `>= 1`. Consecutive successes required to close the breaker, so one lucky probe does not cause flapping.                                                                                                                                    |
| `zeta.local.circuit-breaker.log-enabled`                   | `true`  | Whether `OPEN` / `HALF_OPEN` / `CLOSED` transitions are logged.                                                                                                                                                                             |
| `zeta.local.circuit-breaker.exclude-exceptions`            | `[]`    | Fully qualified names of exceptions that do not count as failures (matching either the exception or its `cause` counts as a success; this check runs before `include-exceptions`).                                                          |
| `zeta.local.circuit-breaker.include-exceptions`            | `[]`    | When non-empty, only these exceptions count as failures; empty means every exception counts. A class name that cannot be loaded matches nothing.                                                                                            |
| `zeta.local.circuit-breaker.max-prefixes`                  | `64`    | `>= 1`. Maximum live breaker shards (an annotated key uses the namespace before `U+0000`, a programmatic key the segment before the first `:`, and a key with neither shares one bucket), so one sick data source trips only its own shard. |

---

## 6. Report cadence and queues

The App read path accumulates access counts in a shared counter and reports them to the Worker in batches on a "tide" cadence.

### Adaptive report cadence (feed loop)

`zeta.local.report-interval-tuning` controls whether the flush cadence is fixed or adapts to traffic density:

| Mode               | Behaviour                                                                                                       |
| ------------------ | --------------------------------------------------------------------------------------------------------------- |
| `off`              | No tuning; the cadence stays at `report-interval-ms`; `min-ms` / `max-ms` / `target-batch` have no effect.      |
| `shadow` (default) | The target interval is computed and exposed through the `zeta.reporter.feedloop.*` gauges, without applying it. |
| `on`               | Every flush (including an empty window) applies the computed interval, clamped into `[min-ms, max-ms]`.         |

**Dynamic tuning example** (100–800 ms adaptive, matching a 1 s Worker window):

```yaml
zeta:
  report:
    enabled: true
  local:
    report-interval-ms: 200 # initial seed (clamped into [min, max])
    report-interval-min-ms: 100
    report-interval-max-ms: 800 # worst-case idle first report is 2 × 800 = 1600 ms, still under two Worker windows
    report-interval-target-batch: 512
    report-interval-tuning: on
    queue-capacity: 1024
    queue-offer-timeout-ms: 100
    consumer-count: 0 # 0 = max(4, CPU cores / 2)
```

> [!NOTE]
> When no reporter is active (`zeta.report.enabled=false`, the transport module is missing, or Worker-only mode), the shared counter feeds the local HeavyKeeper directly on `detect-interval-ms`, skipping network reporting.

| Property                                  | Default  | Validation and notes                                                                                                                                                                                                                        |
| ----------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.report.enabled`                     | `false`  | Whether App-to-Worker count aggregation and reporting is enabled. Off by default: turn it on for an App that feeds the Worker cluster.                                                                                                      |
| `zeta.local.report-interval-ms`           | `50`     | `>= 1`. Base report cadence (the initial seed in `on` mode). The WaveCounter scheduler floor is 50 ms, so values below 50 ms still run at 50 ms.                                                                                            |
| `zeta.local.detect-interval-ms`           | `500`    | `>= 1`. Maximum interval between two local sketch ingests; also the tide base when no reporter is wired.                                                                                                                                    |
| `zeta.local.report-interval-tuning`       | `shadow` | `off` / `shadow` / `on`, see the table above.                                                                                                                                                                                               |
| `zeta.local.report-interval-target-batch` | `512`    | `>= 1`. Target keys per flush for the tuner: sparse batches lengthen the interval, dense batches shorten it.                                                                                                                                |
| `zeta.local.report-interval-min-ms`       | `50`     | `>= 1`. Lower bound of the tuned interval (bounded by the WaveCounter 50 ms cadence; below 50 ms is effectively 50 ms).                                                                                                                     |
| `zeta.local.report-interval-max-ms`       | `1000`   | `>= 1`, and `>= min-ms` when `shadow`/`on`. Upper bound of the tuned interval; it also bounds a new hot key's first report (at most `max-ms` under traffic, `2 × max-ms` while idle).                                                       |
| `zeta.local.queue-capacity`               | `1024`   | `>= 1`. Capacity of the report dispatch queue, in batches. A full queue is the only back-pressure on the reporting side; a batch waiting more than 5 s is dropped on dequeue without retry. Raise it when many Workers fan out in one tide. |
| `zeta.local.queue-offer-timeout-ms`       | `100`    | `>= 1`. Enqueue wait budget (ms) shared by one flush; when it expires the rest of that flush's batches are dropped.                                                                                                                         |
| `zeta.local.consumer-count`               | `0`      | `>= 0`. Report consumer threads; `0` derives `max(4, availableProcessors / 2)`.                                                                                                                                                             |

---

## 7. gRPC stream transport and discovery

Every App instance opens one **persistent gRPC connection** to every Worker, carrying two unidirectional HTTP/2 streams: the **uplink** (reports, cache-sync frames) App→Worker and the **downlink** (decisions, heartbeats, relayed cache-sync frames, connection-time `HOT` snapshots) Worker→App. Frame tags: `report`=1, `sync`=2, `decision`=3, `heartbeat`=4, `hot_snapshot`=5.

- **Discovery modes**: `discovery: dns` by default resolves the SRV records of a Kubernetes headless Service on a cadence (the first label of the target host is the node id), so scaling Workers needs no configuration. Outside Kubernetes, switch to `discovery: static` and list `workers[]`. Either way the connection model stays **one direct channel per Worker** (which keeps key routing deterministic) — no load-balanced connection pool.
- **Two queues with priority and isolated back-pressure**: each Worker session keeps a **control queue** (decisions, heartbeats and `HOT` snapshots, bounded by `outbound-queue` frames) and a **sync queue** (bounded by both `outbound-queue` frames and `outbound-queue-bytes` bytes), and always drains the control queue first. A session that exceeds either bound drops and counts, so a slow client can neither stall the Worker nor block healthy instances. On the inbound side the Worker disables automatic flow control and pulls four frames up front, requesting two more after every two consumed, so a burst cannot swamp the executor.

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
    discovery: static # dns by default; use static when you list workers[]
    workers: # App side only, static mode
      - node-id: zeta-worker-0
        address: zeta-worker-0.zeta-worker:9090
```

| Property                                   | Default   | Validation and notes                                                                                                                                                                                                                                                                       |
| ------------------------------------------ | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.transport.port`                      | `9090`    | `0..65535`. Listen port of the Worker's stream endpoint; `0` binds an ephemeral port.                                                                                                                                                                                                      |
| `zeta.transport.max-inbound-message-bytes` | `8388608` | `1024..67108864`. Largest frame either end accepts (8 MiB by default); it must fit one report batch or sync frame. The App refuses to send a larger frame rather than letting the Worker reset the whole shared stream. The 64 MiB ceiling is the frame marshaller's own hard bound.       |
| `zeta.transport.outbound-queue`            | `256`     | `>= 1`. Maximum queued frames in each of the Worker session's control and sync queues; a full queue drops.                                                                                                                                                                                 |
| `zeta.transport.outbound-queue-bytes`      | `1048576` | `>= 1024`. Maximum payload bytes in the Worker session's sync queue (1 MiB by default), so a large sync frame cannot multiply by the instance count.                                                                                                                                       |
| `zeta.transport.sync-targets`              | `1`       | `>= 1`. How many Worker links one sync frame is offered to before the send is declared failed. `1` suffices in a full mesh; raise it only for partially connected topologies.                                                                                                              |
| `zeta.transport.flow-control-window`       | `262144`  | `>= 65535`. HTTP/2 flow-control window per stream (256 KiB by default). The floor is the protocol's default connection window, which a lower per-stream value cannot shrink.                                                                                                                |
| `zeta.transport.keep-alive-time`           | `30s`     | `>= 10s`. Ping interval on an idle connection. **Both ends must set the same value**: the Worker refuses a client ping faster than three quarters of its own interval, otherwise it answers `GOAWAY too_many_pings`. grpc-netty clamps a smaller value up to 10 s, so startup rejects it instead of letting the two ends disagree. |
| `zeta.transport.keep-alive-timeout`        | `10s`     | `>= 10ms`. How long a ping may stay unanswered before the connection is dropped and rebuilt; grpc-netty clamps a smaller value up to 10 ms, so startup rejects it.                                                                                                                          |
| `zeta.transport.keep-alive-without-calls`  | `true`    | Whether to keep pinging while no call is active, so a half-open connection after a network partition is detected.                                                                                                                                                                          |
| `zeta.transport.discovery`                 | `dns`     | App endpoint source: `dns` (headless Service SRV records) or `static` (read `workers[]`).                                                                                                                                                                                                  |
| `zeta.transport.workers[]`                 | `[]`      | App side only, `static` mode. Each entry has `node-id` (must equal that Worker's `zeta.worker.node-id`) and `address` (`host:port`; an IPv6 literal needs brackets, e.g. `[::1]:9090`). An empty list with `discovery: static` fails startup: the list is the topology that mode declares. |
| `zeta.transport.dns.service`               | `""`      | Required with `discovery: dns`: the headless Service's fully qualified name (e.g. `zeta-worker.<ns>.svc.cluster.local`). Missing it fails startup.                                                                                                                                         |
| `zeta.transport.dns.port-name`             | `stream`  | Service port name the SRV query uses; must match the Kubernetes Service definition.                                                                                                                                                                                                        |
| `zeta.transport.dns.refresh-interval`      | `30s`     | `>= 1ms`. SRV re-resolution cadence. A failed lookup or an empty answer keeps the existing live connections untouched. While no Worker is known the retry starts at 1s and doubles up to this value, so a cold start connects in seconds.                                                  |

---

## 8. Worker listener, heartbeat and the hash ring

The App receives `HOT`/`COOL` decisions, heartbeats, relayed sync frames and `HOT` snapshots on the downlink, and aggregates the heartbeats into `HealthView`, which decides report routing and whether cluster heat leases are trustworthy. The Worker checks the App's tenant in `startCall` on both RPCs, and the App checks the `appName` of every decision and heartbeat it receives, so Workers belonging to another `app-name` never enter this instance's hash ring.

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

### Decision listener

| Property                                   | Default  | Validation and notes                                                                                                                                                    |
| ------------------------------------------ | -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker-listener.enabled`             | `false`  | Enables `HOT`/`COOL` decision listening and `HOT` snapshot consumption. Heartbeats and `HealthView` are wired independently of this flag, so it only gates decision-driven prewarm/keep-warm. |
| `zeta.worker-listener.jitter-ms`           | `50`     | `>= 0`. Maximum random delay before a HOT broadcast is applied (spreads cold prewarms); `0` applies immediately. COOL is a control message and is not jittered.         |
| `zeta.worker-listener.scheduler-pool-size` | `4`      | `>= 1`. Size of the scheduled pool that runs the jittered tasks.                                                                                                        |
| `zeta.worker-listener.max-pending-units`   | `200000` | `>= 1`. Global weighted budget of pending tasks in the ordered decision dispatcher; beyond it a task is dropped and converges through a hard TTL or a later transition. |

### Heartbeat and liveness

| Property                                 | Default | Validation and notes                                                                                                                                                                                        |
| ---------------------------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.heartbeat.timeout-ms`        | `10000` | `>= 1`. Heartbeat timeout; with adaptive liveness on, it becomes the warm-up value and the ceiling.                                                                                                         |
| `zeta.local.heartbeat.adaptive-timeout`  | `true`  | Derives each Worker's timeout from its heartbeat inter-arrival with a Jacobson/Karels estimate (`SRTT + 4×RTTVAR`) clamped into `[adaptive-floor-ms, timeout-ms]`; `false` restores the fixed timeout.      |
| `zeta.local.heartbeat.adaptive-floor-ms` | `3000`  | `>= 1`, and `<= timeout-ms` when adaptive liveness is on. Keep it above a few heartbeat intervals (the Worker's default cadence is 1 s) so one lost beat or a short GC pause does not flap the Worker dead. |
| `zeta.local.heartbeat.min-alive-workers` | `0`     | `>= 0`. Minimum alive Workers for cluster health. `0` derives `max(1, ceil(observed / 3))` (3 Workers → 1, 5 → 2, 9 → 3); a positive value is an absolute threshold.                                        |

### Consistent-hash ring

| Property                                      | Default | Validation and notes                                                                                                                                             |
| --------------------------------------------- | ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.local.consistent-hashing.enabled`       | `true`  | **Only controls whether the `/actuator/hotkeyring` inspection endpoint is registered.** Report routing always uses the ring, so `false` does not change routing. |
| `zeta.local.consistent-hashing.virtual-nodes` | `500`   | `>= 1`. Virtual nodes per physical Worker on the ring.                                                                                                           |

---

## 9. Multi-node cache sync

With `zeta.sync.enabled`, `put(..., PutPolicy.synced())`, `refresh(..., sync = true)`, `invalidate` and `clearAll` broadcast `INVALIDATE` / `REFRESH` events to the other instances of the same `app-name`.

- **Payload-free sync works with permanent TTLs**: a sync frame never carries a business value — a synced write only tells peers to drop the old copy by version — so a **permanent hard TTL (`Long.MAX_VALUE`) is fully compatible with synced writes**. `refresh` instead tells peers to reload through their own loader.
- **Missing-value `REFRESH` rule**: if the peer holds no entry, the reload only runs when the namespace's `prewarm` trigger admits it and a static TTL baseline exists; otherwise it degrades to a versioned `INVALIDATE`. A resident entry is simply refreshed under its existing TTL policy.
- **Default behaviour**: `refresh(key, loader)` and `refreshAll(loaders)` update locally only; pass `sync = true` to broadcast.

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

| Property                         | Default | Validation and notes                                                                                                                                                                                   |
| -------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.sync.enabled`              | `false` | Enables cross-instance cache sync (requires `zeta-transport-grpc`).                                                                                                                                    |
| `zeta.sync.flush-delay-ms`       | `50`    | `>= 0`. Coalescing window for pending sync records, measured from the first record and not sliding: consecutive writes of one key merge, and a single record waits at most this long.                  |
| `zeta.sync.dedup-window-seconds` | `10`    | `>= 1`. Sender-side deduplication window: a `REFRESH`/`INVALIDATE` whose version does not outrank the key's last recorded claim is skipped (an equal-version `INVALIDATE` still replaces a `REFRESH`). |
| `zeta.sync.dedup-max-size`       | `10000` | `>= 1`. Maximum entries in the sender-side deduplication cache.                                                                                                                                        |
| `zeta.sync.jitter-ms`            | `50`    | `>= 0`. Maximum random delay before a peer's first dispatch of a broadcast, spreading `REFRESH` reload storms (only `REFRESH` parks; the reload itself runs on the dedicated `peerRefreshExecutor`).   |
| `zeta.sync.scheduler-pool-size`  | `6`     | `>= 1`. Size of the pool that runs the ordered sync dispatch (the O(1) `INVALIDATE`/`CLEAR` work and the jittered parking).                                                                            |
| `zeta.sync.max-pending-units`    | `50000` | `>= 1`. Global pending budget of the sync dispatcher (roughly 1 KB of payload per unit); beyond it a task is dropped. Single-key and clear `INVALIDATE` messages are control messages and are exempt.  |

---

## 10. Worker basics and broadcast control

A Worker-only process (`zeta.worker.enabled=true`) receives App reports, maintains the sliding windows and broadcasts `HOT`/`COOL` decisions.

**Deployment shapes**:

| Shape       | `zeta.worker.enabled` | Components activated                                                                                               |
| ----------- | --------------------- | ------------------------------------------------------------------------------------------------------------------ |
| App mode    | `false` (default)     | L1 cache, local TopK, reporter, sync plane, App Actuator endpoints                                                 |
| Worker mode | `true`                | Only the Worker detection and broadcast plane; the App-side beans (including the `Zeta` facade) are not registered |

```yaml
zeta:
  app-name: order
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

| Property                                             | Default                                   | Validation and notes                                                                                                                                                                                                                                          |
| ---------------------------------------------------- | ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.enabled`                                | `false`                                   | Whether this process starts in Worker mode.                                                                                                                                                                                                                   |
| `zeta.worker.node-id`                                | `""` (auto)                               | Stable Worker node id; must match the App's `workers[].node-id`. Resolution order: this property → `INSTANCE_ID` → a value generated per start (which breaks epoch continuity).                                                                               |
| `zeta.worker.epoch-file`                             | `${java.io.tmpdir}/zeta-epoch-<workerId>` | Restart-epoch file (one binary `long`, updated atomically with a sidecar `.lock`). Each start takes `max(previous + 1, wall clock × 1000)`, so a clock step back or a very fast restart cannot regress the epoch. **Mount persistent storage in production.** |
| `zeta.worker.max-tracked-keys`                       | `1000000`                                 | `>= 0` (`0` disables the cap). Soft admission cap on distinct keys the window table tracks, as an OOM guard. See the memory and eviction note below.                                                                                                          |
| `zeta.worker.report-consumer.staleness-threshold-ms` | `0` (off)                                 | `>= 0`. Consumer-side stale-report filter (a cross-host wall-clock comparison). Only positive lateness beyond the bound is dropped; a negative age (a sender whose clock leads) always passes.                                                                |
| `zeta.worker.broadcast.hot-queue-capacity`           | `10000`                                   | `>= 1`. Pending HOT queue capacity. A drop on a full queue rolls the promotion back and returns its seat (a send failure, expiry or shutdown drop returns it too).                                                                                            |
| `zeta.worker.broadcast.cool-queue-capacity`          | `10000`                                   | `>= 1`. Pending COOL queue capacity (a burst buffer; the seat is released before enqueue). A lost COOL converges through the App's hard TTL.                                                                                                                  |
| `zeta.worker.broadcast.cool-burst`                   | `32`                                      | `>= 1`. Most COOL decisions sent in one drain round before yielding to HOT. The token-bucket ceiling is `max(max-cool-broadcasts-per-second, cool-burst)`.                                                                                                    |
| `zeta.worker.broadcast.hot-burst`                    | `8`                                       | `>= 1`. Most HOT decisions sent in one drain round, so a COOL flood cannot starve HOT. The token-bucket ceiling is `max(max-hot-broadcasts-per-second, hot-burst)`.                                                                                           |
| `zeta.worker.broadcast.max-decision-age-ms`          | `30000`                                   | `1..3600000` (1 ms–1 h). Maximum time a decision may wait in its queue; past it the decision is dropped as expired (an expired HOT returns its seat).                                                                                                         |
| `zeta.worker.heartbeat.ping-interval-ms`             | `1000`                                    | `>= 100`. Structured heartbeat period.                                                                                                                                                                                                                        |

> [!TIP]
> **`max-tracked-keys`: memory estimate and admission**:
>
> - **Memory**: the startup estimate assumes the worst case, one ring window per key: `2 × alignedSlices × 8 B + 96 B` (the 96 B covers the window object, the map node and the key string). At the default 16 slices that is **352 B per key**, so the `1,000,000` cap projects roughly **336 MiB** for the window table alone; a projection above half the max heap logs a WARN. A key that only appears in one slice holds a single count, so the real table is smaller.
> - **Soft cap**: the cap is compared against the window table's own size. At the cap one admission samples the table (up to 32 entries) to reclaim a window idle for more than a full window; if the pass finds nothing reclaimable, a **50 ms saturation window** rejects new keys without another pass. Every other admission at the cap is refused too — the pass's own key and the ones that lose the sampler lock to it — so a flood cannot grow the table one entry per report thread while it lasts. A refusal is temporary: the key's next report retries, and a pass that reclaimed entries has already made room.

---

## 11. Worker detection rules and cool-down

The Worker's detection configuration is validated once and frozen at startup. Every threshold is declared in **QPS** and converted to a window count against the **window actually in force** (`alignedSlices × sliceMs`). For example, `1s / 16` is `16 × 62 ms = 992 ms`, and `hot-qps: 100` converts to `ceil(100 × 992 / 1000) = 100`.

- **Promotion and cool-down**: a window sum reaching `hotCount` promotes on a single observation. Two cool-down strategies exist:
  - `COOL_FOR_LOW_QPS`: cools once the window sum stays strictly below `cool-qps` for `low-qps-for`; a key inside the hysteresis band (`[coolCount, hotCount)`) keeps its seat.
  - `COOL_FOR_EXPIRE`: cools after a fixed `cool-after` lifetime, independent of traffic; a key that is still hot re-promotes on the next reports (the "drop the HOT and self-heal" style).
- **Rule precedence**: `priority` descending → match specificity (`exact` > `namespace` > `prefix` > `regex`) → pattern length descending → declaration order. A promoted key binds the rule that promoted it, and a key that matches no rule falls back to `defaults`.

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

> **The default rule is not packaged in `application.yml`.** Spring merges configuration sources per leaf key, so a shipped `cool-qps`/`low-qps-for` would survive an operator's switch to `COOL_FOR_EXPIRE` and fail startup, and a container driven only by environment variables has no way to unset them. `WorkerDetectionDefaults` therefore injects `hot-qps: 1000` / `COOL_FOR_LOW_QPS` (`cool-qps: 100`, `low-qps-for: 30s`) as the lowest-precedence source **only when the deployment configures no `zeta.worker.detection.defaults.*` at all**. As soon as any of those keys is written — the complete rule, or a `COOL_FOR_EXPIRE` switch — the block is the operator's own and is validated exactly as written.

| Property                                                      | Default                                        | Validation and notes                                                                                                                                                                                                         |
| ------------------------------------------------------------- | ---------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.detection.enabled`                               | `true`                                         | `false` keeps the report listener but skips every evaluation and counts the dropped reports in `zeta.worker.detection.disabled.dropped`; `defaults` is not required then.                                                    |
| `zeta.worker.detection.window.duration`                       | `1s`                                           | Target sliding-window length; a WARN is logged when the aligned slice count cannot divide it evenly.                                                                                                                         |
| `zeta.worker.detection.window.slices`                         | `16`                                           | `>= 1`. Slice count, aligned up to a power of two at startup.                                                                                                                                                                |
| `zeta.worker.detection.window.retention`                      | `15s`                                          | Idle-window reclamation threshold (memory bound); must be `>=` the effective window (`alignedSlices × sliceMs`). Keep it near the sweep interval: a window that has summed to zero for a whole window length is dead weight. |
| `zeta.worker.detection.defaults.hot-qps`                      | required                                       | HOT threshold of the default rule. With detection on, a missing value fails startup.                                                                                                                                         |
| `zeta.worker.detection.defaults.cool.strategy`                | required                                       | `COOL_FOR_LOW_QPS` or `COOL_FOR_EXPIRE`.                                                                                                                                                                                     |
| `zeta.worker.detection.defaults.cool.cool-qps`                | required (`LOW_QPS`)                           | Upper bound of the cool band; the converted `coolCount` must be strictly below `hotCount`. Setting it under `EXPIRE` fails startup.                                                                                          |
| `zeta.worker.detection.defaults.cool.low-qps-for`             | required (`LOW_QPS`)                           | How long the window must stay below the cool band; must be `>=` the effective window (992 ms for the default 1s/16).                                                                                                         |
| `zeta.worker.detection.defaults.cool.cool-after`              | required (`EXPIRE`)                            | Fixed HOT lifetime, at least `1s`. Setting it under `LOW_QPS` fails startup.                                                                                                                                                 |
| `zeta.worker.detection.rules[].id`                            | `rule-<1-based-index>` (`rule-1`, `rule-2`, …) | Stable rule identifier (metric tag); must be unique and may not use the reserved id `defaults`.                                                                                                                              |
| `zeta.worker.detection.rules[].match.type`                    | required                                       | `exact`, `namespace` (a bare cache name, matching keys followed by `:` or `U+0000`), `prefix`, or `regex` (whole-key match). `exact` and leading `namespace` rules use a direct index and no match cache.                    |
| `zeta.worker.detection.rules[].match.key`                     | required                                       | The match pattern; an empty string or an invalid regex fails startup.                                                                                                                                                        |
| `zeta.worker.detection.rules[].priority`                      | `0`                                            | Rule priority; higher wins.                                                                                                                                                                                                  |
| `zeta.worker.detection.rules[].hot-qps` / `.cool.*`           | required                                       | Every rule must be complete; **nothing is inherited from `defaults`**.                                                                                                                                                       |
| `zeta.worker.detection.cooling.low-qps-check-interval`        | `1s`                                           | `LOW_QPS` re-check period; must sit between one slice and the configured window. Ignored by an `EXPIRE`-only configuration.                                                                                                  |
| `zeta.worker.detection.cooling.sweep-interval`                | `15s`                                          | `>= 1s`. Period of the timer-repair scan that reclaims idle windows and re-links overdue cool-down checks.                                                                                                                   |
| `zeta.worker.detection.cooling.threads`                       | `2`                                            | `1..128`. Striped cool-down wheels (one advancing thread each); a non-power-of-two value is aligned up at startup with a WARN (e.g. `3 → 4`).                                                                                |
| `zeta.worker.detection.limits.max-active-hot-keys`            | `10000`                                        | `>= 1`. HOT seat capacity; new promotions are refused when full (`zeta.worker.hot.rejected`) and an existing hot key is never evicted.                                                                                       |
| `zeta.worker.detection.limits.max-hot-broadcasts-per-second`  | `500`                                          | `>= 1`. Token-bucket rate for HOT broadcasts per second.                                                                                                                                                                     |
| `zeta.worker.detection.limits.max-cool-broadcasts-per-second` | `500`                                          | `>= 1`. Token-bucket rate for COOL broadcasts per second.                                                                                                                                                                    |

> [!WARNING]
> **Startup validation summary**:
>
> - **Fails startup (Error)**: invalid timing or window geometry (`duration < aligned slices`, `retention < effective window`), `hot-qps < 1` or a converted `hotCount < 1`, `coolCount >= hotCount`, `low-qps-for < effective window`, `low-qps-check-interval` outside `[one slice, configured window]`, a strategy/field mismatch (`EXPIRE` with `cool-qps`/`low-qps-for`, or `LOW_QPS` with `cool-after`), `cool-after < 1s`, incomplete `defaults` or rules while detection is on, a duplicate rule id or one that reuses `defaults`, a blank `match.key` or invalid regex, a `namespace` pattern containing `:`/`U+0000`, or `sweep-interval < 1s`.
> - **Startup warnings (Warn)**: `max-active-hot-keys > max-tracked-keys`, a window-table projection above half the max heap, fewer than 4 slices after alignment, a `LOW_QPS` re-check rate above `200,000 × threads`/s, a rule's effective promotion threshold below 10 QPS (Poisson noise dominates), a cool band within 10% of `hot-qps`, an `EXPIRE` refresh rate above `min(max-hot-broadcasts-per-second, max-cool-broadcasts-per-second)`, a `duration` not divisible by the aligned slice count, and a non-power-of-two `threads`.

---

## 12. Shared scheduler pool

On the App side Zeta uses one shared scheduled pool for periodic maintenance (sketch decay, expelled-queue cleanup, retention scans). Tasks of the same kind never overlap, and an exception is reported through `ZetaExceptionHandler` without cancelling later runs. When keep-warm is off, no scheduler slot is spent on it.

```yaml
zeta:
  scheduling:
    enabled: true
  local:
    scheduler-pool-size: 8
```

| Property                         | Default | Validation and notes                                                                                                                                                                                                                                                 |
| -------------------------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.scheduling.enabled`        | `true`  | Enables `ZetaSchedulingConfiguration`'s periodic maintenance tasks (HeavyKeeper decay, expelled-queue drain, L1 `cleanUp`). `false` disables those three tasks; the shared `hotKeyScheduler` bean (`AccessCounter` / `KeepWarm`) is still created unless overridden. |
| `zeta.local.scheduler-pool-size` | `8`     | `>= 1`. Size of the App-side shared scheduled pool. The Worker control plane uses its own single-thread scheduler.                                                                                                                                                   |
