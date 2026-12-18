[← Back to Home](../README.md) · [← Configuration Reference](CONFIG.md)

# Zeta Monitoring Guide

Zeta provides two complementary observability capabilities:

- **Spring Boot Actuator Diagnostic Endpoints**: Ideal for real-time troubleshooting of Top-K keys, cluster health, hash ring routing, and Worker rule hit details.
- **Micrometer Metrics**: Ideal for integrating with Prometheus / Grafana to build dashboards and alerting rules.

## Table of Contents

- [1. Endpoint Exposure and Health Probes](#1-endpoint-exposure-and-health-probes)
- [2. Application Runtime Diagnostics: `/actuator/hotkey`](#2-application-runtime-diagnostics-actuatorhotkey)
- [3. Hash Ring Inspection: `/actuator/hotkeyring`](#3-hash-ring-inspection-actuatorhotkeyring)
- [4. Worker Detection Diagnostics: `/actuator/hotkey-worker`](#4-worker-detection-diagnostics-actuatorhotkey-worker)
- [5. Micrometer Metrics Reference](#5-micrometer-metrics-reference)

---

## 1. Endpoint Exposure and Health Probes

### Prerequisites

- **Endpoints**: Add `spring-boot-starter-actuator`.
- **Metrics**: Add `micrometer-core` and a monitoring backend registry (such as `micrometer-registry-prometheus`). If no `MeterRegistry` is present in the environment, the Worker silently runs in metrics-free mode without affecting startup. The Worker image bundles `micrometer-registry-prometheus`, but its default packaged configuration only exposes `health`; add `prometheus` to `management.endpoints.web.exposure.include` to enable scraping (`worker/kubernetes.yaml` is already configured this way).

All Zeta diagnostic endpoints are standard Actuator `@Endpoint` / `@WebEndpoint` beans, uniformly governed by the `management.*` hierarchy (management port, exposure allowlist, and Spring Security access control).

### Exposure Configuration Examples

**App Process Configuration**:

```yaml
management:
  server:
    port: 8081 # Isolate the management port from the business port and expose it only to internal networks
  endpoints:
    web:
      exposure:
        include: health,hotkey,hotkeyring
```

**Worker Process Configuration** (the official distribution exposes only `health` by default):

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health # Append prometheus,hotkeyworker as needed to scrape metrics or enable the detection view
      # Optional: defaults to /actuator/hotkeyworker when unset; maps to /actuator/hotkey-worker when configured
      # path-mapping:
      #   hotkeyworker: hotkey-worker
  endpoint:
    health:
      probes:
        enabled: true
      group:
        liveness:
          include: livenessState,ping
        readiness:
          include: readinessState
```

> [!NOTE]
> By default, endpoints return actual business keys, traffic counts, and topology addresses. To conceal keys, set `zeta.monitor.redact-keys=true`, which renders keys as per-process HMAC tokens (e.g., `k#9f2c1ab7d4e0(len=13)`). Regardless of redaction, always protect these endpoints in production using a dedicated management port (`management.server.port` + internal network / NetworkPolicy isolation) or Spring Security (restricting roles via `EndpointRequest.to("hotkey", "hotkeyring", "hotkeyworker")` inside `SecurityFilterChain`). Note that Spring Boot Actuator does not support the `management.endpoint.<id>.roles` syntax.

### Worker Dual-Probe Design

The Worker splits health checks into two probes with distinct responsibilities:

- **Liveness (`/actuator/health/liveness`)**: Includes only `livenessState,ping` and intentionally avoids checking external network dependencies, preventing transient transport jitter from triggering container restarts (which clear in-memory sliding windows and bump the Epoch). The official Docker image's `HEALTHCHECK` probes this path by default.
- **Readiness (`/actuator/health/readiness`)**: Reflects Spring application context readiness. The gRPC stream port binds during context refresh and terminates startup if binding fails, so a ready Worker is guaranteed to be able to accept streams. Kubernetes orchestrators and load balancers should probe this path instead of the aggregated `/actuator/health`.

### Endpoint Overview

| Endpoint Path                                                     | Method | Process | Registration Condition                                                                                           | Core Purpose                                                        | Related Config                                                        |
| ----------------------------------------------------------------- | ------ | ------- | ---------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `/actuator/hotkey`                                                | `GET`  | App     | `zeta.worker.enabled=false` (default) + Actuator (sub-sections appear dynamically based on assembled components) | Real-time snapshot of detection, L1 cache, reporting, health, sync  | [CONFIG §6](CONFIG.md#6-reporting-cadence-and-queues)                 |
| `/actuator/hotkeyring`                                            | `GET`  | App     | `zeta.worker.enabled=false` (default) + `zeta.local.consistent-hashing.enabled=true` (default) + Actuator        | Consistent hash ring topology query and per-key routing lookup      | [CONFIG §8](CONFIG.md#8-worker-listener-heartbeat-and-hash-ring)      |
| `/actuator/hotkeyworker` (or mapped to `/actuator/hotkey-worker`) | `GET`  | Worker  | Worker mode + Actuator + explicit exposure of `hotkeyworker` (`path-mapping` optional)                           | Detection rule summary, seat status, and per-key window diagnostics | [CONFIG §11](CONFIG.md#11-worker-hotspot-detection-rules-and-cooling) |

---

## 2. Application Runtime Diagnostics: `/actuator/hotkey`

Start here when troubleshooting unexpected hot/cool key transitions, reporting backlogs, or stale cache reads in production.

### 2.1 Common Query Commands

```bash
# Replace with the actual App management port (avoid colliding with Worker's 8080 during co-located debugging)
APP=http://localhost:8080

# Fetch full diagnostic snapshot (topK returns up to 100 entries by default)
curl -s "$APP/actuator/hotkey" | jq

# Specify the number of TopK entries to return (default 100, cap 1000; values > 1000 are silently clamped to 1000, values < 1 return 400 Bad Request)
curl -s "$APP/actuator/hotkey?limit=20" | jq

# Extract only core alerting fields
curl -s "$APP/actuator/hotkey" | jq '{
  health: .worker.health,
  heartbeatAgeMs: .worker.msSinceLastAnyHeartbeat,
  hotKeys: [.local.topK[].key],
  reportDepth: .local.reportQueueDepth,
  reportDropped: .local.reportQueueFullCount
}'
```

### 2.2 Response Example

The following shows the complete response structure when all planes are enabled. Sections or fields belonging to disabled components are automatically omitted (see §2.4).

```jsonc
{
  "instanceId": "a1b2c3d4", // zeta.local.instance-id (or its auto-derived value)
  "nodeId": 412, // 10-bit dataVersion node ID (0..1023)
  "jvmId": 7263819201938475, // Process-level random JVM identifier
  "local": {
    "topK": [{ "key": "cache:shop:17", "count": 1523 }], // Local HeavyKeeper ranking; redacted token when redact-keys=true
    "totalRequests": 158392,
    "cacheSize": 87, // Estimated L1 cache entry count
    "inFlightSize": 3, // Number of origin loaders currently in flight
    "reportQueueDepth": 0,
    "reportQueueFullCount": 0,
    "reportPublishFailedCount": 0,
    "reportPendingKeys": 0, // Keys buffered in the shared access counter awaiting reporting
    "refreshPoolAvailable": 16,
    "versionClockSkewMillis": 12,
  },
  "worker": {
    "health": "healthy",
    "msSinceLastAnyHeartbeat": 420, // -1 indicates no heartbeat has been received since startup
    "foreignAppDrops": 0,
    "lastForeignApp": "appB", // Appears only after a cross-tenant drop occurs
    "coolDispatchRejections": 0,
  },
  "sync": {
    "foreignAppDrops": 0,
    "lastForeignApp": "appB", // Appears only after a cross-tenant drop occurs
    "dispatchRejections": 0,
    "nodeIdCollisions": 0,
  },
}
```

### 2.3 Field Reference

**Instance Identity**

| Field        | Description                                                                                                  | Related Config                                   |
| ------------ | ------------------------------------------------------------------------------------------------------------ | ------------------------------------------------ |
| `instanceId` | Instance identifier used for session naming and version-stamp derivation; reflects `zeta.local.instance-id`. | [§1](CONFIG.md#1-deployment-and-tenant-identity) |
| `nodeId`     | 10-bit `dataVersion` node identifier (`0..1023`), explicitly configured or derived from `instanceId`.        | [§1](CONFIG.md#1-deployment-and-tenant-identity) |
| `jvmId`      | Process-level random identifier, regenerated on every restart.                                               | —                                                |

**`local`: Local Detection, Cache, and Origin Loading**

| Field           | Description                                                                                                                    | Related Config                                             |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------- |
| `topK[]`        | Current local hotspot ranking (sorted descending by frequency); each item is `{"key": ..., "count": ...}`, capped by `?limit`. | [§2](CONFIG.md#2-local-hotspot-detection-heavykeeper-topk) |
| `totalRequests` | Decay-adjusted local tracked access count; decreases as traffic subsides and is **not** a monotonic cumulative counter.        | [§2](CONFIG.md#2-local-hotspot-detection-heavykeeper-topk) |
| `cacheSize`     | Estimated entry count in the single L1 Caffeine table.                                                                         | [§3](CONFIG.md#3-l1-cache-ttl-and-background-warming)      |
| `inFlightSize`  | Number of origin loaders currently executing (note: not the total capacity of the SingleFlight deduplication table).           | [§4](CONFIG.md#4-origin-loading-thread-pools-and-refresh)  |

**`local`: Reporting Pipeline**

| Field                      | Description                                                                                                                                                                                                                                                                                                                                                              | Related Config                                 |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------- |
| `reportQueueDepth`         | Number of batches waiting to be sent in the report dispatch queue; steady growth indicates sending is falling behind production.                                                                                                                                                                                                                                         | [§6](CONFIG.md#6-reporting-cadence-and-queues) |
| `reportQueueFullCount`     | Cumulative batches not accepted by the dispatcher (including enqueue timeouts, sustained queue saturation, shutdown withdrawals, or failed health probes).                                                                                                                                                                                                               | [§6](CONFIG.md#6-reporting-cadence-and-queues) |
| `reportPublishFailedCount` | Cumulative batches where `ReportSink.publish(...)` returned `false` (disconnected or missing link, closed flow-control/backpressure window, oversized frame, or transport-caught runtime failure), rather than thrown exceptions in `DefaultKeyReporter`. Rising counts with queue headroom point to link/backpressure or frame-size issues rather than the local queue. | [§6](CONFIG.md#6-reporting-cadence-and-queues) |
| `reportPendingKeys`        | Number of keys currently buffered in the shared access counter waiting for the next periodic flush.                                                                                                                                                                                                                                                                      | [§6](CONFIG.md#6-reporting-cadence-and-queues) |

**`local`: Refresh and Clock Skew**

| Field                    | Description                                                                                                                                                                                                                                                                     | Related Config                                            |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------- |
| `refreshPoolAvailable`   | Currently available permits in the background refresh rate limiter; dropping to `0` means soft-expiry refreshes are queuing.                                                                                                                                                    | [§4](CONFIG.md#4-origin-loading-thread-pools-and-refresh) |
| `versionClockSkewMillis` | Milliseconds by which the latest known version stamp (local clock or observed peer stamp, including out-of-bounds rejected outliers retained for a 60 s window via `REFUSED_PEER_RETENTION_MS`) leads local physical time; sustained growth indicates clock drift across nodes. | [§1](CONFIG.md#1-deployment-and-tenant-identity)          |

**`worker`: Cluster Health and Decision Isolation**

| Field                     | Description                                                                                                                                                                                                                                                                                                                                   | Related Config                                            |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------- |
| `health`                  | `healthy` when the heartbeat view meets the `min-alive-workers` threshold; otherwise `unhealthy`.                                                                                                                                                                                                                                             | [§8](CONFIG.md#8-worker-listener-heartbeat-and-hash-ring) |
| `msSinceLastAnyHeartbeat` | Milliseconds elapsed since the most recent heartbeat from any Worker; `-1` if none has ever been received.                                                                                                                                                                                                                                    | [§8](CONFIG.md#8-worker-listener-heartbeat-and-hash-ring) |
| `foreignAppDrops`         | Cumulative count of hotspot decision (`TAG_DECISION`) and `HOT` snapshot (`TAG_HOT_SNAPSHOT`) frames dropped because the binary frame's `appName` did not match this tenant.                                                                                                                                                                  | [§8](CONFIG.md#8-worker-listener-heartbeat-and-hash-ring) |
| `lastForeignApp`          | Most recently intercepted foreign `appName` (returned only if at least one drop has occurred).                                                                                                                                                                                                                                                | [§8](CONFIG.md#8-worker-listener-heartbeat-and-hash-ring) |
| `coolDispatchRejections`  | COOL decisions rejected by the ordered dispatcher (per-key queue full or closed). Rejected COOLs fall back inline on the consumer thread to revoke the lease and cancel keep-warm without invoking `HotKeyHandler.onCool` or `HotKeyListener.onCool`, while refused `HOT` decisions are dropped; steady growth signals dispatcher saturation. | [§8](CONFIG.md#8-worker-listener-heartbeat-and-hash-ring) |

**`sync`: Multi-Node Sync Diagnostics**

| Field                | Description                                                                                                                                                                                                                                                                                                                     | Related Config                                                                                        |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `foreignAppDrops`    | Cumulative count of sync messages dropped due to `appName` mismatch.                                                                                                                                                                                                                                                            | [§9](CONFIG.md#9-multi-node-cache-synchronization)                                                    |
| `lastForeignApp`     | Most recent foreign sync sender's `appName` (returned only if at least one drop has occurred).                                                                                                                                                                                                                                  | [§9](CONFIG.md#9-multi-node-cache-synchronization)                                                    |
| `dispatchRejections` | Sync messages rejected by the ordered dispatcher and executed as an inline local invalidation/clear fallback without firing `SyncHook` on the consumer thread; steady growth indicates sync dispatcher saturation.                                                                                                              | [§9](CONFIG.md#9-multi-node-cache-synchronization)                                                    |
| `nodeIdCollisions`   | Inbound peer messages sharing the same `dataVersion` node ID as this instance. In-memory self-heal runs unconditionally on collision and is process-local (even a pinned `zeta.local.node-id` re-collides after a restart), so a value that keeps climbing means a static ID conflict or a fleet rotating the same derived ids. | [§1](CONFIG.md#1-deployment-and-tenant-identity) / [§9](CONFIG.md#9-multi-node-cache-synchronization) |

### 2.4 Conditional Visibility

| Field / Section                                                              | Visibility Condition                                                                                                                |
| ---------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| `local`                                                                      | At least one App-side component producing a `local.*` field is present (endpoint is not registered when `zeta.worker.enabled=true`) |
| `local.topK`, `local.totalRequests`                                          | App-side HeavyKeeper is enabled (`zeta.worker.enabled=false`)                                                                       |
| `local.cacheSize` / `local.inFlightSize`                                     | L1 cache / SingleFlight is assembled                                                                                                |
| `local.reportQueueDepth`, `reportQueueFullCount`, `reportPublishFailedCount` | Reporter is assembled (`zeta.report.enabled=true` + gRPC transport module + non-Worker mode) and its dispatcher has started         |
| `local.reportPendingKeys`                                                    | Shared access counter is present (falls back to the reporter's own count when absent)                                               |
| `local.refreshPoolAvailable`                                                 | Background refresher is assembled                                                                                                   |
| `local.versionClockSkewMillis`                                               | `StampClock` is assembled (present by default in non-Worker facade contexts)                                                        |
| `worker.health`, `worker.msSinceLastAnyHeartbeat`                            | `HealthView` is present (always present on the App side)                                                                            |
| `worker.foreignAppDrops`, `lastForeignApp`, `coolDispatchRejections`         | `zeta.worker-listener.enabled=true`                                                                                                 |
| `sync.*`                                                                     | `zeta.sync.enabled=true` and sync listener is assembled                                                                             |

---

## 3. Hash Ring Inspection: `/actuator/hotkeyring`

Use this endpoint to inspect the live hash ring whenever you suspect a key is being reported to the wrong Worker, routing did not refresh after a Worker restart, or `min-alive-workers` degradation was triggered.

Before responding, the endpoint proactively rebuilds the hash ring from `HealthView`, allowing you to observe failover eviction directly without generating synthetic traffic.

- **Toggle Behavior**: Controlled by `zeta.local.consistent-hashing.enabled` (default `true`). Affects only the endpoint itself, not actual routing.
- **Redacted Keys**: When `zeta.monitor.redact-keys=true` is enabled, `/actuator/hotkeyring/{key}` redacts the echoed `key` field in the response as an HMAC token while still routing on the raw key from the request path.
- **Error Status Codes**:
  - Returns **HTTP 503 Service Unavailable** (with an empty JSON object `{}`) if the reporting plane (and hash ring) is not assembled.
  - Returns **HTTP 400 Bad Request** if the key path segment in a per-key routing query is empty or blank.

### Request and Response Examples

```bash
APP=http://localhost:8080

# 1. View the current active Worker topology list
curl -s "$APP/actuator/hotkeyring" | jq

# 2. Query the Worker node owning a specific key
curl -s "$APP/actuator/hotkeyring/cache:shop:17" | jq

# 3. Keys containing '/' can be appended directly as subsequent path segments
curl -s "$APP/actuator/hotkeyring/api/v1/product:42" | jq
```

Topology response:

```json
{
  "nodes": ["worker-1", "worker-2", "worker-3"]
}
```

Per-key routing response (`nodeId` is `null` when no live Workers are available):

```json
{
  "key": "cache:shop:17",
  "nodeId": "worker-2"
}
```

---

## 4. Worker Detection Diagnostics: `/actuator/hotkey-worker`

This endpoint is a **read-only view**. Add `hotkeyworker` to `management.endpoints.web.exposure.include` in the Worker process to enable it (accessible at `/actuator/hotkeyworker` by default, or `/actuator/hotkey-worker` when `path-mapping` is configured per §1).

### 4.1 Global Detection Summary

```bash
WORKER=http://worker:8080
# Use /actuator/hotkeyworker if path-mapping is not configured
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
  "detector": {
    "activeWindows": 4321,
    "rejectedNewKeys": 7,
    "capacityEvictions": 3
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

| Field                                            | Diagnostic Meaning                                                                                                                                                                    |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `detection.window`                               | Actual effective window duration and aligned bucket count (rather than raw configured values).                                                                                        |
| `detection.rulesHash`                            | Fingerprint of the active rule definitions; useful for quickly verifying rule consistency across multiple Workers.                                                                    |
| `detection.minHotCount`                          | Lower promotion bound for default and non-`exact` rules (`exact` rules use an independent direct-lookup index evaluated before this bound).                                           |
| `hot.active` / `rejected`                        | Current active HOT seats and rejections due to full capacity; if `active` hovers near the cap while `rejected` climbs, raise `max-active-hot-keys`.                                   |
| `detector.activeWindows`                         | Window-table slots currently tracked; when it sits at `max-tracked-keys` and `rejectedNewKeys` climbs, new keys are being refused.                                                    |
| `detector.rejectedNewKeys` / `capacityEvictions` | Cumulative new-key refusals at the tracking cap and idle-window capacity evictions; a rising refusal count with a full table means `max-tracked-keys` is too small for the key churn. |
| `cooling.scheduled`                              | Check tasks currently scheduled in the cooling timing wheel; normally tracks close to `hot.active`—a noticeably higher value signals cooling lag.                                     |
| `rules[].effectiveHotQps`                        | Effective QPS back-calculated from the window count threshold and effective window (may differ from the configured value by 1 due to rounding).                                       |
| `rules[].matches`                                | Cumulative report evaluations whose window sum met this rule's `hotCount`.                                                                                                            |
| `rules[].promotions` / `aborts` / `cools`        | Cumulative HOT promotions, aborted promotions whose seat was returned because no App received the decision, and completed cools for this rule.                                        |

### 4.2 Per-Key Window State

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

- **Redacted Keys**: When `zeta.monitor.redact-keys=true` is enabled, the echoed `key` in the response is a redacted token, while the lookup still uses the raw key supplied in the query parameter.
- **Non-Hot Keys**: When `hot` is `false`, `promotedForMs`, `belowForMs`, `nextCheckInMs`, and `promotedVersion` are all `null`.
- **Dual Time Fields**: `promotedForMs` indicates "milliseconds spent continuously HOT" under both cooling policies; `belowForMs` is populated only under `COOL_FOR_LOW_QPS` when the current window is below the cooling band, and is always `null` under `COOL_FOR_EXPIRE`.
- **Negative `nextCheckInMs`**: Indicates the cooling check is past due and awaiting timing-wheel consumption (or repair-scan takeover). It represents an intuitive "overdue duration" rather than an error.

---

## 5. Micrometer Metrics Reference

Metrics are registered per module:

- **`common` module (`ZetaMicrometerAutoConfiguration`)**: Registers App-side metrics, L1 Caffeine metrics, and decision listener counters in non-Worker mode.
- **`worker` module (`WorkerAutoConfiguration`)**: Registers Worker detection, broadcast, and transport session (`zeta.worker.sessions.*`) metrics.
- **Special Case**: `zeta.worker.alive` is registered by the `common` module from `HealthView`, making cluster liveness directly readable on the App side.

Each metric is conditionally registered based on whether its backing component is assembled; a missing metric in scrape output indicates that the corresponding plane is not enabled in that process.

### 5.1 Common Queries and Prometheus Mapping

```bash
APP=http://localhost:8080

# List all zeta.* metrics in the process
curl -s "$APP/actuator/metrics" | jq -r '.names[] | select(startswith("zeta."))'

# Inspect a single metric
curl -s "$APP/actuator/metrics/zeta.reporter.queue.depth" | jq '{name, measurements}'

# Inspect tagged Caffeine L1 metrics (note the cache.* prefix)
curl -s "$APP/actuator/metrics/cache.gets?tag=cache:zeta.l1&tag=result:hit" | jq '.measurements'

# Prometheus scrape format (requires micrometer-registry-prometheus)
curl -s "$APP/actuator/prometheus" | grep -E '^(zeta_|cache_)'
```

> [!TIP]
> In Prometheus export format, dots `.` are automatically converted to underscores `_`; `Counter` / `FunctionCounter` metrics automatically receive a `_total` suffix (e.g., `zeta.worker.decisions.hot` → `zeta_worker_decisions_hot_total`), while **metrics whose names already end with `.total` do not get a duplicate suffix**; `Timer` metrics export as three series: `_seconds_count`, `_seconds_sum`, and `_seconds_max`.

### 5.2 L1 Cache (`cache.*`, Tag `cache=zeta.l1`)

Follows Micrometer's standard `cache.*` namespace rather than `zeta.l1.*`. Because L1 is backed by a plain `Cache` (loaded via SingleFlight), `LoadingCache`-specific metrics `cache.load` and `cache.load.duration` are not registered. Zeta enables `recordStats()` by default; if you supply a custom Cache bean without stats enabled, only `cache.size` is exposed.

| Metric Name             | Type            | Tags                                 | Description                                                                                                                                                                                                                        |
| ----------------------- | --------------- | ------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `cache.gets`            | FunctionCounter | `cache=zeta.l1`, `result=hit`/`miss` | Read count partitioned by hit/miss result                                                                                                                                                                                          |
| `cache.puts`            | FunctionCounter | `cache=zeta.l1`                      | Micrometer binds `cache.puts` to Caffeine's `CacheStats.loadCount()`, which stays `0` on `zeta.l1` because all writes enter via `asMap().compute(...)` (`SingleFlight`/`EntryMutations`) rather than Caffeine's `get(key, loader)` |
| `cache.evictions`       | FunctionCounter | `cache=zeta.l1`                      | Evictions triggered by size, expiry, or reference collection (excludes explicit invalidation)                                                                                                                                      |
| `cache.eviction.weight` | FunctionCounter | `cache=zeta.l1`                      | Total weight of evicted entries                                                                                                                                                                                                    |
| `cache.size`            | Gauge           | `cache=zeta.l1`                      | Current estimated entry count                                                                                                                                                                                                      |

### 5.3 Local Detection, Deduplication, and Circuit Breaking

| Metric Name                                 | Type            | Tags         | Description                                                                                                                                     |
| ------------------------------------------- | --------------- | ------------ | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.topk.size`                            | Gauge           | `type=local` | Current number of local Top-K entries                                                                                                           |
| `zeta.topk.count`                           | Gauge           | `type=local` | Decay-adjusted local tracked access count (decreases as traffic subsides)                                                                       |
| `zeta.expelled.queue.size`                  | Gauge           | —            | Backlog in the staging queue for keys evicted from Top-K                                                                                        |
| `zeta.singleflight.inflight`                | Gauge           | —            | Current number of executing origin loaders                                                                                                      |
| `zeta.stall.source.degraded.stopped`        | Gauge           | —            | `1` when **any per-prefix circuit breaker shard** is `OPEN` or `HALF_OPEN` (origin loads fail fast or throttle probes, preferring stale values) |
| `zeta.stall.source.degraded.timeouts.total` | FunctionCounter | —            | Cumulative leader origin loads that triggered a single-load timeout                                                                             |

### 5.4 Reporting and Adaptive Tuning

| Metric Name                               | Type            | Description                                                                                                                                                                                                                                              |
| ----------------------------------------- | --------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.reporter.queue.depth`               | Gauge           | Batches currently waiting in the report dispatch queue (`-1` when not started)                                                                                                                                                                           |
| `zeta.reporter.queue.dropped.total`       | FunctionCounter | Cumulative batches dropped due to full queue, shutdown withdrawal, or failed health probe                                                                                                                                                                |
| `zeta.reporter.publish.failed.total`      | FunctionCounter | Cumulative batches where `ReportSink.publish(...)` returned `false` (disconnected or missing link, closed flow-control/backpressure window, oversized frame, or transport-caught runtime failure), rather than thrown exceptions in `DefaultKeyReporter` |
| `zeta.reporter.queue.expired.dead.total`  | FunctionCounter | Batches expired because the target Worker was dead                                                                                                                                                                                                       |
| `zeta.reporter.queue.expired.stale.total` | FunctionCounter | Batches expired after lingering in the queue for more than 5 seconds                                                                                                                                                                                     |
| `zeta.reporter.pending.keys`              | Gauge           | Keys buffered in the shared access counter awaiting reporting                                                                                                                                                                                            |
| `zeta.reporter.feedloop.interval`         | Gauge           | Adaptive tuning base interval (ms); displays the recommended value in `shadow` mode (registered only when `tuning != off`)                                                                                                                               |
| `zeta.reporter.feedloop.score`            | Gauge           | Tuning score in basis points (bp; `10000` means exact match to target batch size; registered only when `tuning != off`, reports `-1` before the first flush sample)                                                                                      |
| `zeta.reporter.feedloop.batch`            | Gauge           | Projected key count per batch at the currently evaluated interval (registered only when `tuning != off`, reports `-1` before the first flush sample)                                                                                                     |

### 5.5 Refresh, Clock Skew, Multi-Node Sync, and Decision Listener

| Metric Name                                     | Type            | Description                                                                                                                                                                              |
| ----------------------------------------------- | --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.expire.refresh.available`                 | Gauge           | Currently available permits in the background refresh rate limiter                                                                                                                       |
| `zeta.version.clock.skew`                       | Gauge           | Milliseconds by which the latest known version stamp (including out-of-bounds rejected peer stamps retained for a 60 s window via `REFUSED_PEER_RETENTION_MS`) leads local physical time |
| `zeta.stall.broadcast.storm.stopped.total`      | FunctionCounter | `REFRESH` broadcasts lost due to pending-area saturation, sender thread-pool rejection, or transport errors                                                                              |
| `zeta.sync.invalidate.dropped.total`            | FunctionCounter | `INVALIDATE`-family messages whose publish failed or returned `false` (sender pool rejections fall back to the calling thread; counted per message, not per key)                         |
| `zeta.sync.send.failed.total`                   | FunctionCounter | Cumulative transport publish failures on the sync plane (monitor alongside `zeta.sync.invalidate.dropped.total`)                                                                         |
| `zeta.sync.dispatch.rejected.total`             | FunctionCounter | Messages rejected by the ordered sync dispatcher and executed via consumer-thread fallback                                                                                               |
| `zeta.sync.nodeid.collision.total`              | FunctionCounter | Inbound peer messages whose `dataVersion` node ID collided with this node                                                                                                                |
| `zeta.worker.decision.cool.rejected.total`      | FunctionCounter | COOL decisions rejected by the App ordered dispatcher and revoked inline without hooks (registered when `WorkerListener` is present)                                                     |
| `zeta.worker.decision.epoch.regress.skip.total` | FunctionCounter | Decisions skipped due to Epoch regression for the same `nodeId` (registered when `WorkerListener` is present)                                                                            |

### 5.6 Worker Detection and Broadcast Plane

> [!NOTE]
> Except for `zeta.worker.alive` (registered on the **App side**), all other metrics in this section are exposed by the **Worker process**.

| Metric Name                                           | Type                            | Description                                                                                                                                                                                                                                                                                              |
| ----------------------------------------------------- | ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.alive`                                   | Gauge                           | **(App-side metric)** `1` when cluster heartbeats are healthy; exposed by App-side `HealthView`                                                                                                                                                                                                          |
| `zeta.worker.detector.keys`                           | Gauge                           | Number of keys currently holding active sliding windows                                                                                                                                                                                                                                                  |
| `zeta.worker.detector.capacity.evictions`             | FunctionCounter                 | Idle windows actually reclaimed during sampling triggered at the `max-tracked-keys` limit                                                                                                                                                                                                                |
| `zeta.worker.detector.capacity.rejections`            | FunctionCounter                 | New key admissions rejected at the `max-tracked-keys` limit (including rejections during the 50ms saturation window, failed sampling-lock contention, or sampling with no idle window reclaimed)                                                                                                         |
| `zeta.worker.hot.active`                              | Gauge                           | Number of keys currently holding HOT seats                                                                                                                                                                                                                                                               |
| `zeta.worker.hot.capacity`                            | Gauge                           | Total HOT seat capacity (`detection.limits.max-active-hot-keys`)                                                                                                                                                                                                                                         |
| `zeta.worker.hot.rejected`                            | FunctionCounter                 | Promotions rejected because HOT seat capacity was full                                                                                                                                                                                                                                                   |
| `zeta.worker.hot.aborted`                             | Counter                         | Promotions aborted because the HOT decision never reached any App (publish failure, no receiving sessions, full queue, expiry, shutdown; seat returned). Does not increment when superseded by a newer version                                                                                           |
| `zeta.worker.decisions.hot` / `.cool`                 | Counter                         | HOT / COOL decisions received by at least one App session                                                                                                                                                                                                                                                |
| `zeta.worker.decisions.undelivered`                   | Counter (tag `type=hot`/`cool`) | Decisions that reached the transport layer but were delivered to zero sessions (no connected Apps or all session queues full); cluster state unchanged                                                                                                                                                   |
| `zeta.worker.decisions.dropped`                       | Counter (tag `type=hot`/`cool`) | Decisions submitted for delivery that failed to reach the transport layer (publish failure, full queue, drain error, or shutdown)                                                                                                                                                                        |
| `zeta.worker.decisions.elided`                        | Counter (tag `type=hot`/`cool`) | No-op decisions elided in memory (equal-version pending dedup, replay of an already accepted version, or 100ms same-type debounce applying to **both** `HOT` and `COOL`; a new `COOL` is never elided outside the 100ms debounce window solely because the last confirmed wire state was already `COOL`) |
| `zeta.worker.decisions.superseded`                    | Counter (tag `type=hot`/`cool`) | Stale decisions discarded because a newer version superseded them or the registry no longer holds the HOT promotion                                                                                                                                                                                      |
| `zeta.worker.decisions.expired`                       | Counter (tag `type=hot`/`cool`) | Decisions expired and discarded after queuing longer than `max-decision-age-ms`                                                                                                                                                                                                                          |
| `zeta.worker.broadcast.hot.depth` / `.cool.depth`     | Gauge                           | Current depth of the outbound HOT / COOL broadcast queues                                                                                                                                                                                                                                                |
| `zeta.worker.cooling.scheduled`                       | Gauge                           | Check tasks currently scheduled in the cooling timing wheel                                                                                                                                                                                                                                              |
| `zeta.worker.cooling.lateness`                        | Timer                           | Processing delay for expired cooling checks fired by the timing wheel                                                                                                                                                                                                                                    |
| `zeta.worker.cooling.recheck`                         | Counter                         | Times a `LOW_QPS` recheck found the window still at or above the cooling band (not incremented under `EXPIRE`)                                                                                                                                                                                           |
| `zeta.worker.cooling.reason`                          | Counter (tag `reason`)          | Cooling count by trigger reason; pre-registers two series: `low_qps` and `expire`                                                                                                                                                                                                                        |
| `zeta.worker.rule.matches` / `.promotions` / `.cools` | FunctionCounter (tag `rule`)    | Per-rule threshold matches, promotions, and cools (pre-registered once at startup from the immutable rule set)                                                                                                                                                                                           |
| `zeta.worker.reports.epoch.dropped`                   | Counter                         | Report batches dropped by the epoch fence                                                                                                                                                                                                                                                                |
| `zeta.worker.reports.stale.dropped`                   | Counter                         | Report batches dropped by the optional stale filter                                                                                                                                                                                                                                                      |
| `zeta.worker.detection.disabled.dropped`              | Counter                         | Report entries skipped while `detection.enabled=false`                                                                                                                                                                                                                                                   |
| `zeta.worker.report.eval`                             | Timer                           | Per-batch report evaluation duration (monotonic nanosecond precision; completely malformed batches that never enter the pipeline are not sampled)                                                                                                                                                        |
| `zeta.worker.sessions.active`                         | Gauge                           | Number of App instances currently holding an active downstream session on this Worker                                                                                                                                                                                                                    |
| `zeta.worker.sessions.opened.total`                   | FunctionCounter                 | Total downstream sessions established since Worker startup (including reconnections that replace older sessions)                                                                                                                                                                                         |
| `zeta.worker.sessions.dropped.total`                  | FunctionCounter                 | Frames dropped because a session's control queue or sync queue was full or closed                                                                                                                                                                                                                        |
