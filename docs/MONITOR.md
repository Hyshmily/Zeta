[← Back to Home](../README.md) · [Configuration Reference](CONFIG.md) · [Deployment Guide](DEPLOY.md)

# Zeta Monitoring Guide

Zeta provides two complementary observability surfaces:

- **Spring Boot Actuator Diagnostic Endpoint (`/actuator/zeta`)**: Unified troubleshooting endpoint on both App (`ZetaEndpoint`, read-only) and Worker (`ZetaWorkerEndpoint`, read-only plus authenticated `POST /actuator/zeta` rule reload).
- **Micrometer Metrics**: Normalized Prometheus/Grafana metrics without `.total` suffixes, complete with descriptions, base units, and `Double.NaN` for unsampled gauges.

## Table of Contents

- [1. Endpoint Exposure and Health Probes](#1-endpoint-exposure-and-health-probes)
- [2. App Diagnostics: `/actuator/zeta`](#2-app-diagnostics-actuatorzeta)
- [3. Worker Diagnostics: `/actuator/zeta`](#3-worker-diagnostics-actuatorzeta)
- [4. Micrometer Metrics Reference](#4-micrometer-metrics-reference)

---

## 1. Endpoint Exposure and Health Probes

- **App**: Add `spring-boot-starter-actuator` and expose `health,zeta` (plus `prometheus` with `micrometer-registry-prometheus`).
- **Worker**: Bundled `application.yml` exposes `health,prometheus`. Append `zeta` to `management.endpoints.web.exposure.include` to enable `/actuator/zeta`.

```yaml
management:
  server:
    port: 8081 # Isolate management traffic from business ports
  endpoints:
    web:
      exposure:
        include: health,zeta,prometheus
```

> [!NOTE]
> `zeta.monitor.redact-keys` defaults to `true`, rendering business keys as process-local HMAC tokens (`k#…(len=N)`). Redaction does not replace network/authentication access control: protect management ports via internal networks, Kubernetes `NetworkPolicy`, or Spring Security.

### Worker Dual Probes

- **`/actuator/health/liveness`**: Process liveness only (`livenessState,ping`). Avoids restarting Workers over transient network blips (restarts discard in-memory windows and bump the epoch).
- **`/actuator/health/readiness`**: Reflects context readiness. The gRPC port binds during refresh and fails startup if unavailable; during shutdown, `WorkerGracefulShutdown` flips readiness to `REFUSING_TRAFFIC` for `zeta.worker.shutdown-drain-delay` before gRPC drains.

### Endpoint Overview

| Endpoint Path          | Method | Process | Purpose                                                                                                            | Related Config                                                  |
| ---------------------- | ------ | ------- | ------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------- |
| `/actuator/zeta`       | `GET`  | App     | Local cache hit stats, Top-K ranking, reporter queue, cluster health, hash ring, and sync info                     | [CONFIG §8](CONFIG.md#8-decision-listener-sync-and-diagnostics) |
| `/actuator/zeta?key=…` | `GET`  | App     | Key routing / ring lookup and local diagnostic view (returns HTTP `400` on blank `key`)                            | [CONFIG §8](CONFIG.md#8-decision-listener-sync-and-diagnostics) |
| `/actuator/zeta`       | `GET`  | Worker  | Worker identity, sessions, detection window, `rulesHash`, reload count/file, seats, and per-rule stats             | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta?key=…` | `GET`  | Worker  | Per-key sliding-window state (`Long.MAX_VALUE` serialized as `null`; HTTP `400` on blank `key`)                    | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta`       | `POST` | Worker  | Synchronous rule/auth-token reload from the configured rules file (token-verified when `auth-tokens` is non-empty) | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |

---

## 2. App Diagnostics: `/actuator/zeta`

```bash
APP=http://localhost:8080

# Runtime summary (returns up to 100 entries in local.topKeys)
curl -s "$APP/actuator/zeta" | jq

# Per-key diagnostic view and hash-ring routing lookup (blank ?key= returns HTTP 400)
curl -s "$APP/actuator/zeta?key=users:42" | jq
```

<details>
<summary><strong>Sample JSON response</strong> (<code>GET /actuator/zeta</code>)</summary>

```jsonc
{
  "appName": "order-service",
  "instanceId": "order-service-1",
  "nodeId": 412,
  "local": {
    "cacheSize": 87,
    "cacheHits": 150210,
    "cacheMisses": 8182,
    "cacheHitRate": 0.9483,
    "topKSize": 64,
    "topKCount": 158392,
    "topKeys": [{ "key": "k#9f2c1ab7d4e0(len=8)", "count": 1523 }],
    "policyRules": 4,
    "keepWarmArmed": 12,
    "circuitBreakerOpenShards": 0,
  },
  "report": {
    "enabled": true,
    "queueDepth": 0,
    "dropped": 0,
    "publishFailed": 0,
    "pendingKeys": 0,
  },
  "cluster": {
    "health": "healthy",
    "aliveWorkers": 3,
    "msSinceLastAnyHeartbeat": 420,
    "ringNodes": ["worker-0", "worker-1", "worker-2"],
    "leases": 5,
    "coolDispatchRejections": 0,
    "foreignAppDrops": 0,
  },
}
```

</details>

| Field Group | Key Fields                                                                                                                                                                 | Notes                                                                                                                                                                                                                        |
| ----------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Identity    | `appName`, `instanceId`, `nodeId`                                                                                                                                          | Tenant name, process instance id, and 10-bit stamp node id (`jvmId` is omitted).                                                                                                                                             |
| `local`     | `cacheSize`, `cacheHits`, `cacheMisses`, `cacheHitRate`, `topKSize`, `topKCount`, `topKeys`, `policyRules`, `keepWarmArmed`, `circuitBreakerOpenShards`                    | `topKeys` caps at 100 entries (`{key, count}`). `topKCount` is decay-adjusted (not monotonic). `cacheHitRate` is Caffeine's `stats().hitRate()`.                                                                             |
| `report`    | `enabled`, `queueDepth`, `dropped`, `publishFailed`, `pendingKeys`                                                                                                         | `queueDepth`, `dropped`, and `publishFailed` appear once the reporter dispatcher starts; `pendingKeys` comes from `AccessCounter`.                                                                                           |
| `cluster`   | `health`, `aliveWorkers`, `msSinceLastAnyHeartbeat`, `ringNodes`, `leases`, `coolDispatchRejections`, `foreignAppDrops`                                                    | Renamed from `worker`. `msSinceLastAnyHeartbeat` is `-1` before the first heartbeat; `foreignAppDrops` sums sync and decision planes.                                                                                        |
| `?key=`     | `key`, `resident`, `fresh`, `stale`, `remainingHardMs`, `remainingSoftMs`, `dataVersion`, `localHot`, `clusterHot`, `clusterLease`, `keepWarmArmed`, `policy`, `ringOwner` | `clusterLease` is `{nodeId, epoch, version}` or `null`; `policy` is `{matchedPattern, prewarm, keepWarm, hasLoader}` or `null`. Keys echo redacted when `zeta.monitor.redact-keys=true`, and blank `key` returns HTTP `400`. |

---

## 3. Worker Diagnostics: `/actuator/zeta`

Expose `zeta` on the Worker's management endpoint allowlist (`management.endpoints.web.exposure.include: health,prometheus,zeta`).

```bash
WORKER=http://worker:8080

# Worker summary (includes identity, sessions, detection, hot, detector, cooling, rules)
curl -s "$WORKER/actuator/zeta" | jq

# Per-key sliding-window inspection (blank ?key= returns HTTP 400)
curl -s "$WORKER/actuator/zeta?key=users:42" | jq

# Trigger a synchronous reload from the rules file (omit token only when zeta.transport.auth-tokens is empty)
curl -s -X POST -H "Content-Type: application/json" \
  -d '{"token":"<active-auth-token>"}' "$WORKER/actuator/zeta" | jq
```

<details>
<summary><strong>Sample JSON response</strong> (<code>GET /actuator/zeta</code>)</summary>

```jsonc
{
  "identity": {
    "appName": "order-service",
    "nodeId": "zeta-worker-0",
    "epoch": 1766621991000,
  },
  "sessions": {
    "active": 4,
    "opened": 6,
    "dropped": 0,
  },
  "detection": {
    "window": "992ms/16",
    "minHotCount": 100,
    "rulesHash": "1f2a3b4c5d6e7f80",
    "rulesReloads": 2,
    "rulesFile": "/etc/zeta/application.yml",
  },
  "hot": {
    "active": 1234,
    "rejected": 12,
  },
  "detector": {
    "activeWindows": 4321,
    "rejectedNewKeys": 7,
    "capacityEvictions": 3,
  },
  "cooling": {
    "scheduled": 900,
  },
  "rules": [
    {
      "id": "users-prefix",
      "effectiveHotQps": 2000,
      "hotShare": null,
      "matches": 12034,
      "promotions": 10,
      "aborts": 2,
      "cools": 8,
    },
  ],
}
```

</details>

| Field                     | Meaning                                                                                                                                                                                                           |
| ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `identity`                | Worker tenant (`appName`), `nodeId`, and current monotonic `epoch`.                                                                                                                                               |
| `sessions`                | Active downstream App sessions, cumulative opened sessions, and dropped frames.                                                                                                                                   |
| `detection.rulesHash`     | Rule-set fingerprint; compare across all Worker replicas after rule reloads or ConfigMap rollouts.                                                                                                                |
| `detection.rulesReloads`  | Cumulative count of rule-set reloads whose hash changed since startup.                                                                                                                                            |
| `detection.rulesFile`     | Resolved path of the watched YAML rules file, or `null` when none is configured.                                                                                                                                  |
| `hot.active` / `rejected` | Active `HOT` seats and capacity rejections (`zeta.worker.max-hot-keys`).                                                                                                                                          |
| `detector.*`              | Active sliding windows, cap rejections, and capacity evictions (`zeta.worker.max-tracked-keys`).                                                                                                                  |
| `rules[]`                 | Per-rule `effectiveHotQps`, optional `hotShare` (`null` for static-only rules), `matches`, `promotions`, `aborts`, and `cools`.                                                                                   |
| `?key=`                   | Per-key window sum, hot state, active rule, and timing fields (`Long.MAX_VALUE` serializes as `null`). Keys echo redacted when `zeta.monitor.redact-keys=true`.                                                   |
| `POST /actuator/zeta`     | Runs `RuleReloader.reload()` and returns `{reloaded, rulesHash, rulesCount, reloads}`. Verifies `token` constant-time against active `auth-tokens`; returns HTTP `400` if unconfigured, unauthorized, or invalid. |

---

## 4. Micrometer Metrics Reference

Every meter carries a description and base unit, omits any `.total` suffix (Prometheus appends `_total` automatically for counters), and reports `Double.NaN` for unsampled gauges rather than `-1`.

### 4.1 App Metrics

| Metric Name                           | Type            | Tags                        | Base Unit | Description                                                                    |
| ------------------------------------- | --------------- | --------------------------- | --------- | ------------------------------------------------------------------------------ |
| `zeta.cache.requests`                 | FunctionCounter | `result=hit\|miss`          | requests  | L1 cache lookup count partitioned by hit or miss.                              |
| `zeta.cache.size`                     | Gauge           | —                           | entries   | Estimated entry count in the L1 Caffeine table.                                |
| `zeta.cache.evictions`                | FunctionCounter | —                           | evictions | L1 evictions triggered by size or expiry (excludes explicit invalidations).    |
| `zeta.topk.size`                      | Gauge           | —                           | keys      | Current local HeavyKeeper Top-K entry count.                                   |
| `zeta.topk.count`                     | Gauge           | —                           | requests  | Decay-adjusted local tracked access count (may decrease over time).            |
| `zeta.heat.leases`                    | Gauge           | —                           | leases    | Active cluster `HOT` leases held in `HeatDirectory`.                           |
| `zeta.warm.keepwarm.armed`            | Gauge           | —                           | tasks     | Currently armed `KeepWarm` renewal cycles.                                     |
| `zeta.circuitbreaker.open.shards`     | Gauge           | —                           | shards    | Pattern-sharded circuit breakers currently in `OPEN` state.                    |
| `zeta.load.timeouts`                  | FunctionCounter | —                           | timeouts  | Foreground leader origin loads that exceeded `zeta.load.timeout`.              |
| `zeta.refresh.permits.available`      | Gauge           | —                           | permits   | Available permits in the background reload concurrency limiter.                |
| `zeta.cluster.healthy`                | Gauge           | —                           | state     | `1` when alive Workers meet `zeta.cluster.min-alive-workers`, else `0`.        |
| `zeta.cluster.workers.alive`          | Gauge           | —                           | workers   | Number of Workers currently considered alive in `HealthView`.                  |
| `zeta.decision.cool.rejected`         | FunctionCounter | —                           | decisions | `COOL` decisions refused by the ordered dispatcher and revoked inline.         |
| `zeta.decision.epoch.regress.skipped` | FunctionCounter | —                           | decisions | Decisions skipped because the same Worker `nodeId` sent a lower epoch.         |
| `zeta.sync.refresh.dropped`           | FunctionCounter | —                           | messages  | Outbound `REFRESH` sync hints dropped under buffer or executor pressure.       |
| `zeta.isolation.foreign.dropped`      | FunctionCounter | `plane=sync\|decision`      | messages  | Inbound messages dropped due to `appName` mismatch.                            |
| `zeta.reporter.queue.depth`           | Gauge           | —                           | batches   | Queued report batches waiting to be sent (`Double.NaN` before start).          |
| `zeta.reporter.dropped`               | FunctionCounter | —                           | batches   | Report batches dropped before dispatch (saturation, shutdown, or health gate). |
| `zeta.reporter.publish.failed`        | FunctionCounter | —                           | batches   | Report batches where `ReportSink.publish(...)` returned `false`.               |
| `zeta.reporter.pending.keys`          | Gauge           | —                           | keys      | Distinct keys buffered in the access counter awaiting the next flush.          |
| `zeta.reporter.queue.expired`         | FunctionCounter | `reason=dead_worker\|stale` | batches   | Queued report batches expired because the target Worker died or aged out.      |

### 4.2 Worker Metrics

| Metric Name                              | Type            | Tags                                                                                | Base Unit  | Description                                                                            |
| ---------------------------------------- | --------------- | ----------------------------------------------------------------------------------- | ---------- | -------------------------------------------------------------------------------------- |
| `zeta.worker.decisions`                  | FunctionCounter | `kind=hot\|cool`, `outcome=sent\|undelivered\|dropped\|elided\|superseded\|expired` | decisions  | Outbound Worker decision outcomes across delivery, elision, superseding, and expiry.   |
| `zeta.worker.broadcast.queue.depth`      | Gauge           | `kind=hot\|cool`                                                                    | decisions  | Current outbound `HOT` / `COOL` broadcast queue depth.                                 |
| `zeta.worker.reports.dropped`            | FunctionCounter | `reason=epoch\|disabled`                                                            | reports    | Inbound report batches/entries dropped due to epoch mismatch or disabled detection.    |
| `zeta.worker.window.tracked.keys`        | Gauge           | —                                                                                   | keys       | Distinct keys currently tracked in the sliding-window table.                           |
| `zeta.worker.window.evictions`           | FunctionCounter | `reason=stale\|capacity`                                                            | keys       | Sliding-window entries reclaimed by idle sweeps or `max-tracked-keys` capacity relief. |
| `zeta.worker.window.capacity.rejections` | FunctionCounter | —                                                                                   | admissions | New-key admissions rejected because `max-tracked-keys` was reached.                    |
| `zeta.worker.hot.active`                 | Gauge           | —                                                                                   | keys       | Keys currently holding active `HOT` seats.                                             |
| `zeta.worker.hot.capacity`               | Gauge           | —                                                                                   | seats      | Configured `HOT` seat capacity (`zeta.worker.max-hot-keys`).                           |
| `zeta.worker.hot.capacity.rejected`      | FunctionCounter | —                                                                                   | promotions | Promotions refused because `zeta.worker.max-hot-keys` was reached.                     |
| `zeta.worker.hot.aborted`                | FunctionCounter | —                                                                                   | promotions | Promotions whose `HOT` decision never reached delivery; seat returned.                 |
| `zeta.worker.cooling.scheduled`          | Gauge           | —                                                                                   | checks     | Cool-down checks currently linked in the timer wheels.                                 |
| `zeta.worker.cooling.lateness`           | Timer           | —                                                                                   | —          | How late due wheel-fired cool-down checks were processed (recorded in milliseconds).   |
| `zeta.worker.cooling.recheck`            | FunctionCounter | —                                                                                   | checks     | `LOW_QPS` re-checks whose window stayed at or above the cool band.                     |
| `zeta.worker.cooling.reason`             | FunctionCounter | `reason=low_qps\|expire`                                                            | cools      | Completed cool-downs partitioned by trigger (`low_qps` dwell or fixed `expire`).       |
| `zeta.worker.rule.matched`               | FunctionCounter | `rule=<id>`                                                                         | reports    | Reports clearing the rule's promotion threshold.                                       |
| `zeta.worker.rule.promoted`              | FunctionCounter | `rule=<id>`                                                                         | promotions | Cumulative `HOT` promotions bound to the rule.                                         |
| `zeta.worker.rule.cooled`                | FunctionCounter | `rule=<id>`                                                                         | cools      | Cumulative completed cool-downs bound to the rule.                                     |
| `zeta.worker.rule.aborts`                | FunctionCounter | `rule=<id>`                                                                         | aborts     | Promotions aborted and seats returned because no App received the `HOT` decision.      |
| `zeta.worker.report.eval`                | Timer           | —                                                                                   | —          | Per-report-batch evaluation latency excluding transport queue wait (nanoseconds).      |
| `zeta.worker.sessions.active`            | Gauge           | —                                                                                   | sessions   | Active downstream App gRPC sessions connected to this Worker.                          |
| `zeta.worker.sessions.opened`            | FunctionCounter | —                                                                                   | sessions   | Total downstream App sessions opened since Worker startup.                             |
| `zeta.worker.sessions.dropped`           | FunctionCounter | —                                                                                   | frames     | Frames dropped because a session's outbound control or sync queue was full or closed.  |
