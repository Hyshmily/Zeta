[← Back to Home](../README.md) · [← Configuration reference](CONFIG.md)

# Monitoring

Zeta offers two complementary observability surfaces:

- **Spring Boot Actuator diagnostic endpoints**: for live troubleshooting — the Top-K ranking, cluster health, hash-ring routing and a Worker's per-rule hit details.
- **Micrometer meters**: for Prometheus / Grafana dashboards and alerting rules.

---

## 1. Endpoint exposure and health probes

### Prerequisites

- **Endpoints**: add `spring-boot-starter-actuator`.
- **Meters**: add `micrometer-core` plus the registry for your backend (e.g. `micrometer-registry-prometheus`). Without a `MeterRegistry` the Worker silently runs in meter-less mode instead of failing to start. The Worker image already ships `micrometer-registry-prometheus`, but its packaged configuration exposes `health` only — add `prometheus` to `management.endpoints.web.exposure.include` to scrape it (the bundled `worker/kubernetes.yaml` does).

Zeta's diagnostic endpoints are ordinary Actuator `@Endpoint` / `@WebEndpoint` beans, so they obey the whole `management.*` system (port, exposure whitelist, Spring Security roles).

### Example exposure configuration

```yaml
# App process
management:
  endpoints:
    web:
      exposure:
        include: health,hotkey,hotkeyring
  endpoint:
    hotkey:
      roles: ADMIN                # only effective with Spring Security on the classpath
    hotkeyring:
      roles: ADMIN

# Worker process (the distribution exposes health only by default)
management:
  endpoints:
    web:
      exposure:
        include: health
  endpoint:
    health:
      probes:
        enabled: true
      group:
        liveness:
          include: livenessState,ping
        readiness:
          include: readinessState

# To enable the read-only Worker detection view, change the include above to health,hotkeyworker
# and add the mapping and roles below:
# management:
#   endpoints:
#     web:
#       path-mapping:
#         hotkeyworker: hotkey-worker
#   endpoint:
#     hotkeyworker:
#       roles: ADMIN
```

> [!NOTE]
> The endpoints return real business keys, traffic figures and topology addresses. Set
> `zeta.monitor.redact-keys=true` to render keys as process-local tokens (`k#9f2c1ab7d4e0(len=13)`)
> instead, and keep the endpoints on a separate management port or behind Spring Security
> (`management.endpoint.hotkey.roles=ADMIN`).

### The Worker's two probes

The Worker splits health checking into two clearly separated probes:

- **Liveness (`/actuator/health/liveness`)**: only `livenessState,ping`, deliberately with no external network dependency. A brief transport hiccup must not restart the container (a restart discards the in-memory sliding windows and raises the epoch). The official Docker image's `HEALTHCHECK` probes this path.
- **Readiness (`/actuator/health/readiness`)**: reflects Spring context readiness. The gRPC stream port binds during context refresh, and a failed bind aborts startup, so a ready Worker can always accept streams. Kubernetes and load balancers should probe this path, not the aggregated `/actuator/health`.

### Endpoint overview

| Path                      | Method | Process | Registration condition                                              | Purpose                                                          | Related configuration                                                |
| ------------------------- | ------ | ------- | ------------------------------------------------------------------- | ---------------------------------------------------------------- | -------------------------------------------------------------------- |
| `/actuator/hotkey`        | `GET`  | App     | Actuator present (each sub-section appears per available component) | Live snapshot of detection, L1 cache, reporting, health and sync | [CONFIG §6](CONFIG.md#6-report-cadence-and-queues)                   |
| `/actuator/hotkeyring`    | `GET`  | App     | `zeta.local.consistent-hashing.enabled=true` (default) + Actuator   | Hash-ring topology and single-key ownership                      | [CONFIG §8](CONFIG.md#8-worker-listener-heartbeat-and-the-hash-ring) |
| `/actuator/hotkey-worker` | `GET`  | Worker  | Worker mode + Actuator + `hotkeyworker` exposed and path-mapped     | Rule summary, seat state and per-key window diagnostics          | [CONFIG §11](CONFIG.md#11-worker-detection-rules-and-cool-down)      |

---

## 2. Application runtime diagnostics: `/actuator/hotkey`

Call this endpoint first when a production key turns unexpectedly hot or cold, reports back up, or reads return stale data.

### 2.1 Common queries

```bash
APP=http://localhost:8080

# full diagnostic snapshot (topK returns at most 100 entries by default)
curl -s "$APP/actuator/hotkey" | jq

# limit the TopK entries (valid range 1..1000; below 1 returns 400 Bad Request)
curl -s "$APP/actuator/hotkey?limit=20" | jq

# extract the fields worth alerting on
curl -s "$APP/actuator/hotkey" | jq '{
  health: .worker.health,
  heartbeatAgeMs: .worker.msSinceLastAnyHeartbeat,
  hotKeys: [.local.topK[].key],
  reportDepth: .local.reportQueueDepth,
  reportDropped: .local.reportQueueFullCount
}'
```

### 2.2 Example response

The structure below assumes every plane is enabled; a disabled component's section or field is omitted (see §2.4).

```jsonc
{
  "instanceId": "a1b2c3d4", // zeta.local.instance-id (or its derived value)
  "nodeId": 412, // 10-bit dataVersion node id (0..1023)
  "jvmId": 7263819201938475, // process-wide random JVM identifier
  "local": {
    "topK": [{ "key": "cache:shop:17", "count": 1523 }], // local HeavyKeeper ranking; a token when zeta.monitor.redact-keys=true
    "totalRequests": 158392,
    "cacheSize": 87, // estimated L1 entry count
    "inFlightSize": 3, // loads currently executing
    "reportQueueDepth": 0,
    "reportQueueFullCount": 0,
    "reportPublishFailedCount": 0,
    "reportPendingKeys": 0, // keys buffered in the shared access counter
    "refreshPoolAvailable": 16,
    "versionClockSkewMillis": 12,
  },
  "worker": {
    "health": "healthy",
    "msSinceLastAnyHeartbeat": 1234, // -1 means no heartbeat since startup
    "foreignAppDrops": 0,
    "lastForeignApp": "appB", // present only after a cross-tenant drop
    "coolDispatchRejections": 0,
  },
  "sync": {
    "foreignAppDrops": 0,
    "lastForeignApp": "appB", // present only after a cross-tenant drop
    "dispatchRejections": 0,
    "nodeIdCollisions": 0,
  },
}
```

### 2.3 Field reference

**Instance identity**

| Field        | Meaning                                                                                                   | Related configuration                            |
| ------------ | --------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| `instanceId` | Instance identity used for session naming and version-stamp derivation; follows `zeta.local.instance-id`. | [§1](CONFIG.md#1-deployment-and-tenant-identity) |
| `nodeId`     | 10-bit `dataVersion` node identifier (`0..1023`), explicit or CRC32-derived from `instanceId`.            | [§1](CONFIG.md#1-deployment-and-tenant-identity) |
| `jvmId`      | Process-wide random identifier, regenerated on every restart.                                             | —                                                |

**`local`: local detection, cache and loading**

| Field           | Meaning                                                                                                            | Related configuration                                      |
| --------------- | ------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------- |
| `topK[]`        | Current local hot-key ranking (descending by count), each entry `{"key": ..., "count": ...}`, bounded by `?limit`. | [§2](CONFIG.md#2-local-hot-key-detection-heavykeeper-topk) |
| `totalRequests` | Decay-adjusted local tracked access volume; it falls as traffic falls, so it is **not** a monotonic total.         | [§2](CONFIG.md#2-local-hot-key-detection-heavykeeper-topk) |
| `cacheSize`     | Estimated entry count of the single L1 Caffeine table.                                                             | [§3](CONFIG.md#3-l1-cache-ttl-and-background-warming)      |
| `inFlightSize`  | Number of loaders currently executing (not the SingleFlight table's capacity).                                     | [§4](CONFIG.md#4-source-loading-executors-and-refresh)     |

**`local`: reporting pipeline**

| Field                      | Meaning                                                                                                                                          | Related configuration                       |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------- |
| `reportQueueDepth`         | Batches waiting to be sent in the report dispatch queue; a steady climb means production outpaces sending.                                       | [§6](CONFIG.md#6-report-cadence-and-queues) |
| `reportQueueFullCount`     | Cumulative batches the dispatcher did not accept (enqueue timeout, persistent fullness, shutdown withdrawal, or a failed health probe).          | [§6](CONFIG.md#6-report-cadence-and-queues) |
| `reportPublishFailedCount` | Cumulative batches whose transport send threw (network error, timeout). If the queue has room but this climbs, the bottleneck is the connection. | [§6](CONFIG.md#6-report-cadence-and-queues) |
| `reportPendingKeys`        | Keys currently buffered in the shared access counter, waiting for the next tide.                                                                 | [§6](CONFIG.md#6-report-cadence-and-queues) |

**`local`: refresh and clock skew**

| Field                    | Meaning                                                                                                                                                                                      | Related configuration                                  |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------ |
| `refreshPoolAvailable`   | Permits currently available to the background refresh limiter; `0` means soft-expiry refreshes are queueing.                                                                                 | [§4](CONFIG.md#4-source-loading-executors-and-refresh) |
| `versionClockSkewMillis` | How far the latest known version stamp (the local clock, or an observed peer stamp including a refused outlier) leads local physical time; sustained growth means clock drift between nodes. | [§1](CONFIG.md#1-deployment-and-tenant-identity)       |

**`worker`: cluster health and decision isolation**

| Field                     | Meaning                                                                                                                                                                                                         | Related configuration                                         |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------- |
| `health`                  | `healthy` when the heartbeat view meets `min-alive-workers`, otherwise `unhealthy`.                                                                                                                             | [§8](CONFIG.md#8-worker-listener-heartbeat-and-the-hash-ring) |
| `msSinceLastAnyHeartbeat` | Milliseconds since the last heartbeat from any Worker; `-1` when none has ever arrived.                                                                                                                         | [§8](CONFIG.md#8-worker-listener-heartbeat-and-the-hash-ring) |
| `foreignAppDrops`         | Cumulative `TAG_DECISION` and `TAG_HOT_SNAPSHOT` frames dropped because the `appName` carried inside the binary frame did not match this application's tenant.                                                    | [§8](CONFIG.md#8-worker-listener-heartbeat-and-the-hash-ring) |
| `lastForeignApp`          | The most recently blocked foreign `appName` (only present after a drop).                                                                                                                                        | [§8](CONFIG.md#8-worker-listener-heartbeat-and-the-hash-ring) |
| `coolDispatchRejections`  | COOL decisions refused by the ordered dispatcher (per-key queue full or closed). A refused COOL runs inline on the consumer thread, so nothing is lost, but sustained growth means the dispatcher is saturated. | [§8](CONFIG.md#8-worker-listener-heartbeat-and-the-hash-ring) |

**`sync`: multi-node sync diagnostics**

| Field                | Meaning                                                                                                                                                     | Related configuration                   |
| -------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------- |
| `foreignAppDrops`    | Cumulative sync messages dropped because `appName` did not match.                                                                                           | [§9](CONFIG.md#9-multi-node-cache-sync) |
| `lastForeignApp`     | The most recent foreign sync sender's `appName` (only present after a drop).                                                                                | [§9](CONFIG.md#9-multi-node-cache-sync) |
| `dispatchRejections` | Sync messages the ordered dispatcher refused and the consumer thread settled without hooks; sustained growth means the sync dispatcher is saturated.        | [§9](CONFIG.md#9-multi-node-cache-sync) |
| `nodeIdCollisions`   | Inbound messages from a peer that shares this instance's `dataVersion` node id; sustained growth means `zeta.local.node-id` needs an explicit unique value. | [§9](CONFIG.md#9-multi-node-cache-sync) |

### 2.4 When each field appears

| Field / section                                                              | Present when                                                                              |
| ---------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `local`                                                                      | At least one App-side component exists (a Worker-only process never returns it)           |
| `local.topK`, `local.totalRequests`                                          | The App-side HeavyKeeper is enabled (`zeta.worker.enabled=false`)                         |
| `local.cacheSize` / `local.inFlightSize`                                     | The L1 cache / SingleFlight is wired                                                      |
| `local.reportQueueDepth`, `reportQueueFullCount`, `reportPublishFailedCount` | The reporter is wired (`zeta.report.enabled=true` + the gRPC transport + not Worker mode) |
| `local.reportPendingKeys`                                                    | A shared access counter exists (otherwise the reporter's own count is read)               |
| `local.refreshPoolAvailable`                                                 | The background refresher is wired                                                         |
| `worker.health`, `worker.msSinceLastAnyHeartbeat`                            | `HealthView` exists (always on the App side)                                              |
| `worker.foreignAppDrops`, `lastForeignApp`, `coolDispatchRejections`         | `zeta.worker-listener.enabled=true`                                                       |
| `sync.*`                                                                     | `zeta.sync.enabled=true` and the sync listener is wired                                   |

---

## 3. Hash-ring inspection: `/actuator/hotkeyring`

Use this endpoint when you suspect a key is being reported to the wrong Worker, routing did not refresh after a Worker restart, or the `min-alive-workers` degradation fired.

Before answering, the endpoint reconciles the ring against `HealthView`, so the effect of removing a failed node is visible without generating traffic.

- **Switch**: controlled by `zeta.local.consistent-hashing.enabled` (default `true`), which affects only the endpoint, never actual routing.
- **Error statuses**:
  - When the report plane (and therefore the ring) is not wired, the endpoint returns **HTTP 503 Service Unavailable** with an empty body object `{}`.
  - A single-key lookup whose path segment is empty or blank returns **HTTP 400 Bad Request**.

### Request and response examples

```bash
APP=http://localhost:8080

# 1. list the active Worker topology
curl -s "$APP/actuator/hotkeyring" | jq

# 2. ask which Worker owns a key
curl -s "$APP/actuator/hotkeyring/cache:shop:17" | jq

# 3. a key containing '/' is simply appended as further path segments
curl -s "$APP/actuator/hotkeyring/api/v1/product:42" | jq
```

Topology response:

```json
{
  "nodes": ["worker-1", "worker-2", "worker-3"]
}
```

Single-key response (`nodeId` is `null` when no Worker is alive):

```json
{
  "key": "cache:shop:17",
  "nodeId": "worker-2"
}
```

---

## 4. Worker detection diagnostics: `/actuator/hotkey-worker`

This endpoint is a **read-only view**. In a Worker it only answers after `hotkeyworker` is added to the exposure include and a `path-mapping` is configured.

### 4.1 Global detection summary

```bash
WORKER=http://worker:8080
curl -s "$WORKER/actuator/hotkey-worker" | jq
```

```json
{
  "detection": {
    "window": "992ms/16",
    "minHotCount": 100,
    "rulesHash": "1f2a3b4c5d6e7f80"
  },
  "hot": {
    "active": 1234,
    "rejected": 12
  },
  "cooling": {
    "scheduled": 900
  },
  "rules": [
    {
      "id": "user-prefix",
      "effectiveHotQps": 200,
      "matches": 12034,
      "promotions": 10,
      "aborts": 2,
      "cools": 8
    }
  ]
}
```

| Field                     | Diagnostic meaning                                                                                                                     |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `detection.window`        | The window actually in force and the aligned slice count, not the raw configured values.                                               |
| `detection.rulesHash`     | Fingerprint of the effective rule text; compare it across Workers to confirm they judge traffic identically.                           |
| `detection.minHotCount`   | Promotion floor for the default and non-`exact` rules (an `exact` rule uses its own direct index and is checked before the floor).     |
| `hot.active` / `rejected` | Current HOT seats and the refusals at capacity; `active` near the limit with `rejected` climbing means raising `max-active-hot-keys`.  |
| `cooling.scheduled`       | Checks currently linked in the cool-down wheels; normally close to `hot.active`, and far above it means cooling consumption lags.      |
| `rules[].effectiveHotQps` | The effective QPS derived back from the window count against the window in force (rounding may differ from the configured value by 1). |
| `rules[].matches`         | Reports whose window sum reached this rule's `hotCount`.                                                                               |

### 4.2 Single-key window state

```bash
curl -s "$WORKER/actuator/hotkey-worker?key=user:42" | jq
```

```json
{
  "key": "user:42",
  "hot": true,
  "rule": "user-prefix",
  "windowSum": 230,
  "promotedForMs": 720000,
  "belowForMs": null,
  "nextCheckInMs": 800,
  "promotedVersion": 9182
}
```

- **Redacted key**: with `zeta.monitor.redact-keys=true` the echoed `key` is a token; the lookup
  still uses the key from the request.
- **Non-hot key**: when `hot` is `false`, `promotedForMs`, `belowForMs`, `nextCheckInMs` and `promotedVersion` are all `null`.
- **Why two time fields**: `promotedForMs` means "hot for this long" under either strategy; `belowForMs` is set only under `COOL_FOR_LOW_QPS` while the window is actually below the cool band, and is always `null` under `COOL_FOR_EXPIRE`.
- **A negative `nextCheckInMs`**: the check is due but not yet consumed by a wheel (or is waiting for the repair sweep). It reads as "overdue by this much" and is not an error.

---

## 5. Micrometer meter reference

Meters are registered per module:

- **common module (`ZetaMicrometerAutoConfiguration`)**: in non-Worker mode it registers the App-side meters, the L1 Caffeine meters and the decision-listener counters.
- **worker module (`WorkerAutoConfiguration`)**: registers every Worker detection meter.
- **Exception**: `zeta.worker.alive` is registered by the common module from `HealthView`, so cluster liveness is readable from the App side.

Each meter is registered only when its component is wired, so a missing meter means that plane is not enabled in this process.

### 5.1 Common queries and Prometheus mapping

```bash
APP=http://localhost:8080

# list every zeta.* meter in the process
curl -s "$APP/actuator/metrics" | jq -r '.names[] | select(startswith("zeta."))'

# inspect one meter
curl -s "$APP/actuator/metrics/zeta.reporter.queue.depth" | jq '{name, measurements}'

# inspect a tagged Caffeine L1 meter (note the cache.* prefix)
curl -s "$APP/actuator/metrics/cache.gets?tag=cache:zeta.l1&tag=result:hit" | jq '.measurements'

# Prometheus scrape format (requires micrometer-registry-prometheus)
curl -s "$APP/actuator/prometheus" | grep -E '^(zeta_|cache_)'
```

> [!TIP]
> In the Prometheus exposition format a dot `.` becomes an underscore `_`, and a Counter gets a `_total` suffix (e.g. `zeta.worker.decisions.hot` → `zeta_worker_decisions_hot_total`).

### 5.2 L1 cache (`cache.*`, tag `cache=zeta.l1`)

Zeta uses Micrometer's standard `cache.*` namespace rather than `zeta.l1.*`. Because L1 is a plain `Cache` loaded through SingleFlight, the `LoadingCache`-only `cache.load` and `cache.load.duration` meters are not registered. Zeta enables `recordStats()` by default; a custom `Cache` bean that replaces it without statistics exposes only `cache.size`.

| Meter                   | Type            | Tags                                 | Meaning                                                                             |
| ----------------------- | --------------- | ------------------------------------ | ----------------------------------------------------------------------------------- |
| `cache.gets`            | FunctionCounter | `cache=zeta.l1`, `result=hit`/`miss` | Reads by hit result                                                                 |
| `cache.puts`            | FunctionCounter | `cache=zeta.l1`                      | Entries written                                                                     |
| `cache.evictions`       | FunctionCounter | `cache=zeta.l1`                      | Evictions from capacity, expiry or reference collection (not explicit invalidation) |
| `cache.eviction.weight` | FunctionCounter | `cache=zeta.l1`                      | Weight of evicted entries                                                           |
| `cache.size`            | Gauge           | `cache=zeta.l1`                      | Current estimated entry count                                                       |

### 5.3 Local detection, deduplication and the breaker

| Meter                                       | Type            | Tags         | Meaning                                                                 |
| ------------------------------------------- | --------------- | ------------ | ----------------------------------------------------------------------- |
| `zeta.topk.size`                            | Gauge           | `type=local` | Current local Top-K entry count                                         |
| `zeta.topk.count`                           | Gauge           | `type=local` | Decay-adjusted local tracked volume (falls as traffic falls)            |
| `zeta.expelled.queue.size`                  | Gauge           | —            | Backlog of keys expelled from the Top-K                                 |
| `zeta.singleflight.inflight`                | Gauge           | —            | Loaders currently executing                                             |
| `zeta.stall.source.degraded.stopped`        | Gauge           | —            | `1` while the breaker is open (loads fail fast, stale values preferred) |
| `zeta.stall.source.degraded.timeouts.total` | FunctionCounter | —            | Leader loads that hit the per-load timeout                              |

### 5.4 Reporting and adaptive tuning

| Meter                                      | Type            | Meaning                                                                                                                              |
| ------------------------------------------ | --------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `zeta.reporter.queue.depth`                | Gauge           | Batches waiting in the report dispatch queue (`-1` when the dispatcher is not started)                                               |
| `zeta.reporter.queue.dropped.total`        | FunctionCounter | Cumulative batches dropped by a full queue, shutdown withdrawal or a failed health probe                                             |
| `zeta.reporter.publish.failed.total`       | FunctionCounter | Cumulative batches whose transport publish threw                                                                                     |
| `zeta.reporter.queue.expired.dead.total`   | FunctionCounter | Cumulative batches expired because their target Worker was gone                                                                      |
| `zeta.reporter.queue.expired.stale.total`  | FunctionCounter | Cumulative batches expired after waiting more than 5 s in the queue                                                                  |
| `zeta.reporter.pending.keys`               | Gauge           | Keys buffered in the shared access counter                                                                                           |
| `zeta.reporter.feedloop.interval`          | Gauge           | Tuned base interval (ms); in `shadow` mode the suggested value (registered only when `tuning != off`)                                |
| `zeta.reporter.feedloop.score`             | Gauge           | Tuner score in basis points (`10000` means exactly on the target batch size)                                                         |
| `zeta.reporter.feedloop.batch`             | Gauge           | Projected keys per batch at the current interval                                                                                     |
| `zeta.stall.broadcast.storm.stopped.total` | FunctionCounter | Refresh broadcasts lost to buffer saturation, a refusing send pool or a transport error                                              |
| `zeta.sync.invalidate.dropped.total`       | FunctionCounter | `INVALIDATE`-family messages whose publisher failed or returned `false` (a refusing send pool falls back inline; messages, not keys) |

### 5.5 Refresh, clock skew and multi-node sync

| Meter                                           | Type            | Meaning                                                                                                         |
| ----------------------------------------------- | --------------- | --------------------------------------------------------------------------------------------------------------- |
| `zeta.expire.refresh.available`                 | Gauge           | Permits currently available to the background refresh limiter                                                   |
| `zeta.version.clock.skew`                       | Gauge           | How far the latest known version stamp (including a refused peer outlier within 60 s) leads local physical time |
| `zeta.sync.send.failed.total`                   | FunctionCounter | Cumulative sync-plane transport publish failures (monitor together with `zeta.sync.invalidate.dropped.total`)   |
| `zeta.sync.dispatch.rejected.total`             | FunctionCounter | Messages the ordered sync dispatcher refused and the consumer thread settled                                    |
| `zeta.sync.nodeid.collision.total`              | FunctionCounter | Inbound messages whose `dataVersion` node id collides with this node's                                          |
| `zeta.worker.decision.cool.rejected.total`      | FunctionCounter | COOL decisions refused by the App dispatcher and run inline (registered when a `WorkerListener` exists)         |
| `zeta.worker.decision.epoch.regress.skip.total` | FunctionCounter | Decisions skipped because the same `nodeId` reported a lower epoch (registered when a `WorkerListener` exists)  |

### 5.6 Worker detection and broadcast plane

| Meter                                                 | Type                         | Meaning                                                                                                                                                                                                     |
| ----------------------------------------------------- | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.alive`                                   | Gauge                        | `1` when cluster heartbeats are healthy (read from the App side)                                                                                                                                            |
| `zeta.worker.detector.keys`                           | Gauge                        | Keys currently holding a live sliding window                                                                                                                                                                |
| `zeta.worker.detector.capacity.evictions`             | FunctionCounter              | Idle windows actually reclaimed by sampling at the `max-tracked-keys` cap                                                                                                                                   |
| `zeta.worker.detector.capacity.rejections`            | FunctionCounter              | New-key admissions refused at the `max-tracked-keys` cap (open 50 ms saturation window, contended sampling pass, or empty pass)                                                                             |
| `zeta.worker.hot.active`                              | Gauge                        | Keys currently holding a HOT seat                                                                                                                                                                           |
| `zeta.worker.hot.capacity`                            | Gauge                        | HOT seat capacity (`detection.limits.max-active-hot-keys`)                                                                                                                                                  |
| `zeta.worker.hot.rejected`                            | FunctionCounter              | Promotions refused because every seat was taken                                                                                                                                                             |
| `zeta.worker.hot.aborted`                             | Counter                      | Promotions withdrawn because the HOT decision never reached an App (publish failure, no receiving session, queue saturation, expiry, shutdown; the seat was returned). A superseded HOT is not counted here |
| `zeta.worker.decisions.hot` / `.cool`                 | Counter                      | HOT / COOL decisions at least one App session accepted                                                                                                                                                      |
| `zeta.worker.decisions.undelivered`                   | Counter (tag `type`)         | Decisions the transport accepted for no session (no connected App, or every session queue full); the cluster's state did not change                                                                         |
| `zeta.worker.decisions.dropped`                       | Counter (tag `type`)         | Decisions that entered delivery but never reached the transport (publish failure, full queue, drain error, shutdown)                                                                                        |
| `zeta.worker.decisions.elided`                        | Counter (tag `type`)         | Decisions elided in memory because nothing would change (a 100 ms same-kind debounce or an accepted-version replay; a new COOL is never elided)                                                             |
| `zeta.worker.decisions.superseded`                    | Counter (tag `type`)         | Older decisions displaced by a newer version, or dropped because the registry no longer holds that HOT promotion                                                                                            |
| `zeta.worker.decisions.expired`                       | Counter (tag `type`)         | Decisions queued longer than `max-decision-age-ms` and dropped as expired                                                                                                                                   |
| `zeta.worker.broadcast.hot.depth` / `.cool.depth`     | Gauge                        | Current depth of the pending HOT / COOL queues                                                                                                                                                              |
| `zeta.worker.cooling.scheduled`                       | Gauge                        | Checks currently linked in the cool-down wheels                                                                                                                                                             |
| `zeta.worker.cooling.lateness`                        | Timer                        | Processing delay of a wheel-fired due cool-down check                                                                                                                                                       |
| `zeta.worker.cooling.recheck`                         | Counter                      | `LOW_QPS` re-checks whose window was still at or above the cool band (not counted for `EXPIRE`)                                                                                                             |
| `zeta.worker.cooling.reason`                          | Counter (tag `reason`)       | Cool-downs by trigger, with two pre-registered series: `low_qps` and `expire`                                                                                                                               |
| `zeta.worker.rule.matches` / `.promotions` / `.cools` | FunctionCounter (tag `rule`) | Per-rule matched reports, promotions and cool-downs (pre-registered once at startup from the immutable rule set)                                                                                            |
| `zeta.worker.reports.epoch.dropped`                   | Counter                      | Report batches dropped by the incarnation fence                                                                                                                                                             |
| `zeta.worker.reports.stale.dropped`                   | Counter                      | Report batches dropped by the optional staleness filter                                                                                                                                                     |
| `zeta.worker.detection.disabled.dropped`              | Counter                      | Reports skipped while `detection.enabled=false`                                                                                                                                                             |
| `zeta.worker.report.eval`                             | Timer                        | Per-batch evaluation latency (monotonic-nanosecond precision; an all-malformed batch never enters the pipeline and is not sampled)                                                                          |
| `zeta.worker.sessions.active`                         | Gauge                        | App instances currently holding a live downlink session on this Worker                                                                                                                                      |
| `zeta.worker.sessions.opened.total`                   | FunctionCounter              | Downlink sessions opened since this Worker started, including reconnects that displaced a predecessor                                                                                                        |
| `zeta.worker.sessions.dropped.total`                  | FunctionCounter              | Frames dropped because a session's control or sync outbound queue was full or already closed                                                                                                                |
