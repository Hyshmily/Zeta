[← Home](../README.md) · [中文](MONITOR.zh.md) · [API](API.md) · [Extensions](EXTENSIONS.md) · [Config](CONFIG.md) · [Deploy](DEPLOY.md)

# Zeta Monitoring Guide

Zeta provides two complementary observability surfaces:

- **Spring Boot Actuator Diagnostic Endpoint (`/actuator/zeta`)**: Unified troubleshooting endpoint on both App (`ZetaEndpoint`, read-only) and Worker (`ZetaWorkerEndpoint`, read-only diagnostics plus authenticated `POST` operations for `/actuator/zeta`, `/actuator/zeta/rules`, and `/actuator/zeta/snapshot`).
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
> `zeta.monitor.redact-keys` defaults to `true`, rendering business keys as process-local HMAC tokens (`k#…(len=N)`). Redaction does not replace network/authentication access control: protect management ports via internal networks, Kubernetes `NetworkPolicy`, or Spring Security (see [SECURITY.md](../SECURITY.md)).

### Worker Dual Probes

- **`/actuator/health/liveness`**: Process liveness only (`livenessState,ping`). Avoids restarting Workers over transient network blips (restarts discard in-memory windows and bump the epoch).
- **`/actuator/health/readiness`**: Reflects context readiness and stays `200 UP` (`ACCEPTING_TRAFFIC`) during join `WARMING` so headless Services expose warming pods to Apps for dual-reporting. The gRPC port binds during refresh and fails startup if unavailable; during shutdown, `WorkerGracefulShutdown` flips readiness to `REFUSING_TRAFFIC`, broadcasts draining heartbeats, runs best-effort shutdown snapshot export (subtracting export duration from the wait), and waits out `zeta.worker.shutdown-drain-delay` before gRPC drains.

### Endpoint Overview

| Endpoint Path                 | Method | Process | Purpose                                                                                                                                                                                             | Related Config                                                  |
| ----------------------------- | ------ | ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| `/actuator/zeta`              | `GET`  | App     | Local cache hit stats, Top-K ranking, reporter queue, cluster health, hash ring, and sync info                                                                                                      | [CONFIG §8](CONFIG.md#8-decision-listener-sync-and-diagnostics) |
| `/actuator/zeta?key=…`        | `GET`  | App     | Key routing / ring lookup and local diagnostic view (returns HTTP `400` on blank `key`)                                                                                                             | [CONFIG §8](CONFIG.md#8-decision-listener-sync-and-diagnostics) |
| `/actuator/zeta`              | `GET`  | Worker  | Worker identity, sessions, detection window, `rulesHash`, reload count/file, seats, `windowTotal`, and per-rule stats (or `tenants` envelope in multi-tenant mode)                                  | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta?app=…&key=…`  | `GET`  | Worker  | Per-key sliding-window state (`app` selects tenant in multi-tenant mode; `nextCheckInMs` is `null` when `Long.MAX_VALUE`, timing/version fields are `null` when not hot; HTTP `400` on blank `key`) | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta?candidates=N` | `GET`  | Worker  | Optional `approachingHot` preview (`N` in `[1, 200]`; redacted keys when `zeta.monitor.redact-keys=true`; requires `?app=` in multi-tenant mode)                                                    | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta`              | `POST` | Worker  | Synchronous rule/auth-token reload from the configured rules file (optional `app` in multi-tenant mode; token-verified when `auth-tokens` is non-empty)                                             | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta/shadow`       | `GET`  | Worker  | Active-vs-shadow live diff (`app`, optional `ruleId`, optional `limit` in `[1, 200]`, redacted key samples)                                                                                         | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta/rules`        | `POST` | Worker  | Authenticated in-memory rule mutation (`action`: `upsert`, `promote`, `discard`; sets `runtimeOverride=true`, `persisted=false`)                                                                    | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta/snapshot`     | `GET`  | Worker  | Redacted snapshot metadata and active/last replay progress (never emits raw unredacted keys; optional `app` in multi-tenant mode)                                                                   | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |
| `/actuator/zeta/snapshot`     | `POST` | Worker  | Authenticated snapshot `export`, `import`, `replay`, or `cancel` (token-verified when `auth-tokens` is non-empty; `includeEntries=true` returns portable JSON on `export`)                          | [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)         |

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
  "group": "default",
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
    "warmingWorkers": 0,
    "drainingWorkers": 0,
    "msSinceLastAnyHeartbeat": 420,
    "ringNodes": ["worker-0", "worker-1", "worker-2"],
    "warmingNodes": [],
    "leases": 5,
    "coolDispatchRejections": 0,
    "subscription": {
      "mode": "AUTO",
      "wildcard": true,
      "prefixes": [],
      "escalated": false,
    },
  },
}
```

</details>

| Field Group | Key Fields                                                                                                                                                                                 | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Identity    | `appName`, `group`, `instanceId`, `nodeId`                                                                                                                                                 | Tenant name, Worker pool group, process instance id, and 10-bit stamp node id.                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `local`     | `cacheSize`, `cacheHits`, `cacheMisses`, `cacheHitRate`, `weightedSize`, `maximumWeight`, `topKSize`, `topKCount`, `topKeys`, `policyRules`, `keepWarmArmed`, `circuitBreakerOpenShards`   | `weightedSize` and `maximumWeight` appear only when a [`ZetaCacheCustomizer`](EXTENSIONS.md#5-customizing-l1-caffeine-zetacachecustomizer--zetacachebuilder) configures `maximumWeight`. `topKeys` caps at 100 entries (`{key, count}`). `topKCount` is decay-adjusted (not monotonic). `cacheHits`, `cacheMisses`, `cacheHitRate`, and `cacheSize` come from `HotKeyCache` request-level statistics (matching `zeta.stats()`), falling back to Caffeine statistics only when `HotKeyCache` is absent. |
| `report`    | `enabled`, `queueDepth`, `dropped`, `publishFailed`, `pendingKeys`                                                                                                                         | `queueDepth`, `dropped`, and `publishFailed` appear once the reporter dispatcher starts; `pendingKeys` comes from `AccessCounter`.                                                                                                                                                                                                                                                                                                                                                                     |
| `cluster`   | `health`, `aliveWorkers`, `warmingWorkers`, `drainingWorkers`, `msSinceLastAnyHeartbeat`, `ringNodes`, `warmingNodes`, `leases`, `coolDispatchRejections`, `subscription`                  | `msSinceLastAnyHeartbeat` is `-1` before the first heartbeat; `ringNodes` lists `ACTIVE ∪ WARMING` and `warmingNodes` lists the warming subset; `subscription` (`{mode, wildcard, prefixes, escalated}`; `prefixes` redacted when `zeta.monitor.redact-keys=true`) appears when a cluster plane is active.                                                                                                                                                                                             |
| `?key=`     | `key`, `resident`, `fresh`, `stale`, `remainingHardMs`, `remainingSoftMs`, `dataVersion`, `localHot`, `clusterHot`, `clusterLease`, `keepWarmArmed`, `policy`, `ringOwner`, `warmingOwner` | `clusterLease` is `{nodeId, epoch, version}` or `null`; `warmingOwner` is the shadow warming target ahead of `ringOwner` or `null`; `policy` is `{matchedPattern, prewarm, prewarmSource, keepWarm, keepWarmSource, hasLoader, hasBatchLoader, warmEnabled, shard}` (`matchedPattern` uses the canonical form, e.g. `"catalog:{0}:{1}"`, for template patterns) or `null`. Keys echo redacted when `zeta.monitor.redact-keys=true`, and blank `key` returns HTTP `400`.                                |

---

## 3. Worker Diagnostics: `/actuator/zeta`

Expose `zeta` on the Worker's management endpoint allowlist (`management.endpoints.web.exposure.include: health,prometheus,zeta`).

```bash
WORKER=http://worker:8080

# Worker summary (includes identity, sessions, detection, hot, detector, cooling, rules;
# returns {identity, tenants: {<app>: ...}} in multi-tenant mode when ?app= is omitted)
curl -s "$WORKER/actuator/zeta" | jq

# Select one tenant and preview top 20 approaching-hot non-hot keys (1..200; keys honor redact-keys)
curl -s "$WORKER/actuator/zeta?app=orders&candidates=20" | jq

# Per-key sliding-window inspection (blank ?key= returns HTTP 400; add &app=<tenant> in multi-tenant mode)
curl -s "$WORKER/actuator/zeta?key=users:42" | jq

# Trigger a synchronous reload from the rules file (omit token only when auth-tokens is empty; add app in multi-tenant mode)
curl -s -X POST -H "Content-Type: application/json" \
  -d '{"token":"<active-auth-token>"}' "$WORKER/actuator/zeta" | jq
```

<details>
<summary><strong>Sample JSON response</strong> (<code>GET /actuator/zeta</code>)</summary>

```jsonc
{
  "lifecycle": {
    "state": "ACTIVE",
    "warmupDurationMs": 2000,
    "warmupRemainingMs": 0,
  },
  "identity": {
    "appName": "order-service",
    "group": "default",
    "nodeId": "zeta-worker-0",
    "epoch": 1766621991000,
  },
  "sessions": {
    "active": 4,
    "opened": 6,
    "dropped": 0,
    "buckets": 1,
    "wildcardSessions": 4,
    "prefixSessions": 0,
  },
  "detection": {
    "window": "1000ms/8",
    "minHotCount": 100,
    "rulesHash": "1f2a3b4c5d6e7f80",
    "rulesReloads": 2,
    "rulesFile": "/etc/zeta/application.yml",
    "runtimeOverride": false,
  },
  "hot": {
    "active": 1234,
    "rejected": 12,
  },
  "shadow": {
    "rules": 1,
    "active": 18,
    "capacity": 10000,
    "rejected": 0,
  },
  "detector": {
    "activeWindows": 4321,
    "rejectedNewKeys": 7,
    "capacityEvictions": 3,
    "windowTotal": 184220,
  },
  "cooling": {
    "scheduled": 900,
  },
  "rules": [
    {
      "id": "users-prefix",
      "mode": "ACTIVE",
      "effectiveHotQps": 2000,
      "hotShare": null,
      "surgeRatio": null,
      "windowTotal": null,
      "shadowActive": null,
      "matches": 12034,
      "promotions": 10,
      "aborts": 2,
      "cools": 8,
    },
  ],
}
```

</details>

| Field                          | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `lifecycle`                    | `{state, warmupDurationMs, warmupRemainingMs}` per tenant (and aggregate minimum-ordinal `state` at the multi-tenant summary root).                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `identity`                     | Worker `nodeId`, current monotonic `epoch`, `group` (pool group, present in both single- and multi-tenant envelopes), and `appName` (in multi-tenant summary envelopes without `?app=`, top-level `identity` omits `appName` and nests each tenant summary under `tenants.<app>`).                                                                                                                                                                                                                                                                      |
| `sessions`                     | Active downstream App sessions, cumulative opened sessions, dropped frames, `buckets` (live `SubscriptionBucket` count), `wildcardSessions`, and `prefixSessions` per tenant.                                                                                                                                                                                                                                                                                                                                                                           |
| `detection.rulesHash`          | Rule-set fingerprint; compare across all Worker replicas after rule reloads or ConfigMap rollouts.                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `detection.rulesReloads`       | Cumulative count of rule-set reloads whose hash changed since startup.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `detection.rulesFile`          | Resolved path of the watched YAML rules file, or `null` when none is configured.                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `detection.runtimeOverride`    | `true` when the active rule snapshot includes an unpersisted `/actuator/zeta/rules` mutation; cleared on the next file reload even if `rulesHash` matches.                                                                                                                                                                                                                                                                                                                                                                                              |
| `hot.active` / `rejected`      | Active `HOT` seats and capacity rejections (`zeta.worker.max-hot-keys`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `shadow.*`                     | Shadow rule count, active shadow-hot keys, seat capacity (`zeta.worker.max-hot-keys`), and capacity rejections.                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `detector.*`                   | Active sliding windows, cap rejections, capacity evictions (`zeta.worker.max-tracked-keys`), and tenant-level active-window access total (`windowTotal`).                                                                                                                                                                                                                                                                                                                                                                                               |
| `rules[]`                      | Per-rule `mode` (`ACTIVE`/`SHADOW`), `effectiveHotQps`, optional `hotShare`, optional `surgeRatio`, `windowTotal` (populated only for share-gated rules), `shadowActive` (populated only for `SHADOW` rules), `matches`, `promotions`, `aborts`, and `cools`.                                                                                                                                                                                                                                                                                           |
| `?candidates=<N>`              | Optional preview (`1..200`, HTTP `400` out of range) returning `approachingHot`: non-hot keys ranked by `windowSum / hotCount` (`{key, rule, windowSum, hotCount, ratio}`), redacted when `zeta.monitor.redact-keys=true`.                                                                                                                                                                                                                                                                                                                              |
| `?key=`                        | Returns `key`, `hot`, `replayHold`, `rule`, `shadowHot`, `shadowRule`, `windowSum`, `promotedForMs`, `belowForMs`, `nextCheckInMs`, and `promotedVersion` (timing/version fields are `null` when not hot, `belowForMs` is `null` when not below band or holding a replay window, and `nextCheckInMs` is `null` when `nextCheckAt == Long.MAX_VALUE`). Keys echo redacted when `zeta.monitor.redact-keys=true`. Requires `?app=<tenant>` in multi-tenant mode.                                                                                           |
| `GET /actuator/zeta/shadow`    | Returns aggregate and per-shadow-rule active-vs-shadow diff (`bothHotCount`, `shadowOnlyCount`, `activeOnlyCount`, redacted `shadowOnlySample`, `activeOnlySample`). Supports optional `app`, `ruleId`, and `limit` (`1..200`, default `20`).                                                                                                                                                                                                                                                                                                           |
| `GET /actuator/zeta/snapshot`  | Returns redacted snapshot configuration, file metadata, `lastExport`, `replayActive`, `replayQueued`, `replayHolding`, and `lastReplay` (never returns raw unredacted business keys).                                                                                                                                                                                                                                                                                                                                                                   |
| `POST /actuator/zeta/snapshot` | Authenticated `export`, `import`, `replay`, or `cancel`: scalar actions take top-level fields (`includeEntries` for `export`, no `payload` for `cancel`), while `import` and `replay` accept an optional JSON-encoded `payload` string (capped at `4 MiB` UTF-8 bytes; Spring Boot Actuator Web MVC binds `@RequestBody Map<String, String>`). Verifies `token` constant-time against active `auth-tokens`, returning HTTP `400` on invalid action/schema, unauthorized token, missing `app`, stale snapshot, no active sessions, or concurrent replay. |
| `POST /actuator/zeta`          | Runs `RuleReloader.reload()` and returns `{appName, reloaded, rulesHash, rulesCount, reloads}`; `reloaded` is `true` when rules, `auth-tokens`, or `allowed-client-identities` changed (`reloads` / `rulesReloads` count rule-set changes only); verifies `token` constant-time against active `auth-tokens`, returns HTTP `400` if unconfigured, unauthorized, missing `app`, or invalid.                                                                                                                                                              |
| `POST /actuator/zeta/rules`    | Authenticated in-memory rule mutation accepting `action` (`upsert`, `promote`, `discard`), optional `app`, and optional `token`. `upsert` takes JSON-object string `payload` (capped at `4 MiB` UTF-8 bytes; defaults `mode` to `SHADOW`, rejects `ACTIVE` mode and existing `ACTIVE` rule ids); `promote` takes top-level `ruleId` and optional `replaceMatchingActive` (default `true`); `discard` takes top-level `ruleId` (refuses `ACTIVE`). Returns `persisted: false`.                                                                           |

---

## 4. Micrometer Metrics Reference

Every meter carries a description and base unit, omits any `.total` suffix (Prometheus appends `_total` automatically for counters), and reports `Double.NaN` for unsampled gauges rather than `-1`.

### 4.1 App Metrics

| Metric Name                           | Type            | Tags                        | Base Unit | Description                                                                                                                                                |
| ------------------------------------- | --------------- | --------------------------- | --------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.cache.requests`                 | FunctionCounter | `result=hit\|miss`          | requests  | L1 request-level lookup count partitioned by hit or miss (matching `zeta.stats()`), falling back to Caffeine statistics only when `HotKeyCache` is absent. |
| `zeta.cache.size`                     | Gauge           | —                           | entries   | Estimated entry count in the L1 Caffeine table.                                                                                                            |
| `zeta.cache.weight`                   | Gauge           | —                           | weight    | Current total weight of L1 entries (Prometheus: `zeta_cache_weight`; bound only when weighted sizing).                                                     |
| `zeta.cache.evictions`                | FunctionCounter | —                           | evictions | L1 evictions triggered by size, weight, or expiry (excludes explicit invalidations).                                                                       |
| `zeta.topk.size`                      | Gauge           | —                           | keys      | Current local HeavyKeeper Top-K entry count.                                                                                                               |
| `zeta.topk.count`                     | Gauge           | —                           | requests  | Decay-adjusted local tracked access count (may decrease over time).                                                                                        |
| `zeta.heat.leases`                    | Gauge           | —                           | leases    | Active cluster `HOT` leases held in `HeatDirectory`.                                                                                                       |
| `zeta.warm.keepwarm.armed`            | Gauge           | —                           | tasks     | Currently armed `KeepWarm` renewal cycles.                                                                                                                 |
| `zeta.circuitbreaker.open.shards`     | Gauge           | —                           | shards    | Pattern-sharded circuit breakers currently in `OPEN` state.                                                                                                |
| `zeta.load.timeouts`                  | FunctionCounter | —                           | timeouts  | Foreground leader origin loads that exceeded `zeta.load.timeout`.                                                                                          |
| `zeta.refresh.permits.available`      | Gauge           | —                           | permits   | Available permits in the background reload concurrency limiter.                                                                                            |
| `zeta.cluster.healthy`                | Gauge           | —                           | state     | `1` when alive Workers meet `zeta.cluster.min-alive-workers`, else `0`.                                                                                    |
| `zeta.cluster.workers.alive`          | Gauge           | —                           | workers   | Number of Workers currently considered alive in `HealthView`.                                                                                              |
| `zeta.cluster.workers.warming`        | Gauge           | —                           | workers   | Number of alive Workers currently in `WARMING` state.                                                                                                      |
| `zeta.cluster.workers.draining`       | Gauge           | —                           | workers   | Number of alive Workers currently in `DRAINING` state.                                                                                                     |
| `zeta.decision.cool.rejected`         | FunctionCounter | —                           | decisions | `COOL` decisions refused by the ordered dispatcher and revoked inline.                                                                                     |
| `zeta.decision.epoch.regress.skipped` | FunctionCounter | —                           | decisions | Decisions skipped because the same Worker `nodeId` sent a lower epoch.                                                                                     |
| `zeta.sync.refresh.dropped`           | FunctionCounter | —                           | messages  | Outbound `REFRESH` sync hints dropped under buffer or executor pressure.                                                                                   |
| `zeta.reporter.queue.depth`           | Gauge           | —                           | batches   | Queued report batches waiting to be sent (`Double.NaN` before start).                                                                                      |
| `zeta.reporter.dropped`               | FunctionCounter | —                           | batches   | Report batches dropped before dispatch (saturation, shutdown, or health gate).                                                                             |
| `zeta.reporter.publish.failed`        | FunctionCounter | —                           | batches   | Report batches where `ReportSink.publish(...)` returned `false`.                                                                                           |
| `zeta.reporter.pending.keys`          | Gauge           | —                           | keys      | Distinct keys buffered in the access counter awaiting the next flush.                                                                                      |
| `zeta.reporter.queue.expired`         | FunctionCounter | `reason=dead_worker\|stale` | batches   | Queued report batches expired because the target Worker died or aged out.                                                                                  |
| `zeta.reporter.dual.keys`             | FunctionCounter | —                           | keys      | Keys dual-reported to warming shadow Workers alongside an active primary.                                                                                  |

### 4.2 Worker Metrics

All Worker Micrometer meters carry the `app=<tenant>` tag in both single-tenant and multi-tenant modes. Ready-to-import Prometheus alert rules and Grafana dashboards live in [prometheus-alerts.yaml](../deploy/observability/prometheus-alerts.yaml) and [grafana-dashboard.json](../deploy/observability/grafana-dashboard.json). The dashboard's p95 cooling-lateness panel queries `zeta_worker_cooling_lateness_seconds_bucket`, which requires `management.metrics.distribution.percentiles-histogram.zeta.worker.cooling.lateness=true` on Workers.

| Metric Name                              | Type            | Tags                                                                                                | Base Unit   | Description                                                                                                                                 |
| ---------------------------------------- | --------------- | --------------------------------------------------------------------------------------------------- | ----------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `zeta.worker.decisions`                  | FunctionCounter | `app=<tenant>`, `kind=hot\|cool`, `outcome=sent\|undelivered\|dropped\|elided\|superseded\|expired` | decisions   | Outbound Worker decision outcomes across delivery, elision, superseding, and expiry.                                                        |
| `zeta.worker.broadcast.queue.depth`      | Gauge           | `app=<tenant>`, `kind=hot\|cool`                                                                    | decisions   | Current outbound `HOT` / `COOL` broadcast queue depth.                                                                                      |
| `zeta.worker.reports.dropped`            | FunctionCounter | `app=<tenant>`, `reason=epoch\|disabled`                                                            | reports     | Inbound report batches/entries dropped due to epoch mismatch or disabled detection.                                                         |
| `zeta.worker.reports.window.total`       | Gauge           | `app=<tenant>`                                                                                      | reports     | Total valid reported accesses for the tenant in the active window (Prometheus: `zeta_worker_reports_window_total_reports`).                 |
| `zeta.worker.window.tracked.keys`        | Gauge           | `app=<tenant>`                                                                                      | keys        | Distinct keys currently tracked in the sliding-window table.                                                                                |
| `zeta.worker.window.evictions`           | FunctionCounter | `app=<tenant>`, `reason=stale\|capacity`                                                            | keys        | Sliding-window entries reclaimed by idle sweeps or `max-tracked-keys` capacity relief.                                                      |
| `zeta.worker.window.capacity.rejections` | FunctionCounter | `app=<tenant>`                                                                                      | admissions  | New-key admissions rejected because `max-tracked-keys` was reached.                                                                         |
| `zeta.worker.hot.active`                 | Gauge           | `app=<tenant>`                                                                                      | keys        | Keys currently holding active `HOT` seats.                                                                                                  |
| `zeta.worker.hot.capacity`               | Gauge           | `app=<tenant>`                                                                                      | seats       | Configured `HOT` seat capacity (`zeta.worker.max-hot-keys`).                                                                                |
| `zeta.worker.hot.capacity.rejected`      | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | Promotions refused because `zeta.worker.max-hot-keys` was reached.                                                                          |
| `zeta.worker.hot.aborted`                | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | Promotions whose `HOT` decision never reached delivery; seat returned.                                                                      |
| `zeta.worker.cooling.scheduled`          | Gauge           | `app=<tenant>`                                                                                      | checks      | Cool-down checks currently linked in the timer wheels.                                                                                      |
| `zeta.worker.cooling.lateness`           | Timer           | `app=<tenant>`                                                                                      | —           | How late due wheel-fired cool-down checks were processed (recorded in milliseconds; Prometheus exports `_seconds_*`).                       |
| `zeta.worker.cooling.recheck`            | FunctionCounter | `app=<tenant>`                                                                                      | checks      | `LOW_QPS` re-checks whose window stayed at or above the cool band.                                                                          |
| `zeta.worker.cooling.reason`             | FunctionCounter | `app=<tenant>`, `reason=low_qps\|expire\|replay_expire`                                             | cools       | Completed cool-downs partitioned by trigger (`low_qps` dwell, fixed `expire`, or un-graduated `replay_expire`).                             |
| `zeta.worker.snapshot.exports`           | FunctionCounter | `app=<tenant>`, `outcome=ok\|empty\|failed`                                                         | exports     | Organic snapshot export attempts (`empty` auto-exports skip overwriting the previous snapshot file).                                        |
| `zeta.worker.snapshot.entries`           | Gauge           | `app=<tenant>`                                                                                      | entries     | Organic entry count in the most recent successful snapshot export (`Double.NaN` before first export).                                       |
| `zeta.worker.replay.promoted`            | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | Keys promoted into `REPLAY_HOLD`.                                                                                                           |
| `zeta.worker.replay.graduated`           | FunctionCounter | `app=<tenant>`                                                                                      | graduations | Replay-held keys that graduated seamlessly to normal organic tracking.                                                                      |
| `zeta.worker.replay.skipped`             | FunctionCounter | `app=<tenant>`, `reason=already_hot\|unowned\|filtered\|unsubscribed\|capacity\|stale`              | keys        | Replayed keys skipped due to existing heat, shard ownership, pattern filter, no matching subscriber, capacity/max-entries, or snapshot age. |
| `zeta.worker.replay.queued`              | Gauge           | `app=<tenant>`                                                                                      | keys        | Remaining keys queued in the active paced replay (`0` when idle).                                                                           |
| `zeta.worker.replay.holding`             | Gauge           | `app=<tenant>`                                                                                      | keys        | Live `HOT` seats currently in `REPLAY_HOLD`.                                                                                                |
| `zeta.worker.rule.matched`               | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | reports     | Reports clearing the rule's promotion threshold.                                                                                            |
| `zeta.worker.rule.promoted`              | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | promotions  | Cumulative `HOT` promotions bound to the rule.                                                                                              |
| `zeta.worker.rule.cooled`                | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | cools       | Cumulative completed cool-downs bound to the rule.                                                                                          |
| `zeta.worker.rule.aborts`                | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | aborts      | Promotions aborted and seats returned because no App received the `HOT` decision.                                                           |
| `zeta.worker.rule.window.total`          | Gauge           | `app=<tenant>`, `rule=<id>`                                                                         | reports     | Share-gated rule traffic total in the active window (Prometheus: `zeta_worker_rule_window_total_reports`).                                  |
| `zeta.worker.shadow.active`              | Gauge           | `app=<tenant>`, `rule=<id>`                                                                         | keys        | Keys currently marked shadow-hot by a `SHADOW` rule (unbound on retire or promote).                                                         |
| `zeta.worker.shadow.matched`             | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | reports     | Reports clearing a `SHADOW` rule's promotion threshold (unbound on retire or promote).                                                      |
| `zeta.worker.shadow.promoted`            | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | promotions  | Cumulative shadow promotions bound to a `SHADOW` rule (unbound on retire or promote).                                                       |
| `zeta.worker.shadow.cooled`              | FunctionCounter | `app=<tenant>`, `rule=<id>`                                                                         | cools       | Cumulative shadow cool-downs bound to a `SHADOW` rule (unbound on retire or promote).                                                       |
| `zeta.worker.shadow.window.total`        | Gauge           | `app=<tenant>`, `rule=<id>`                                                                         | reports     | Share-gated `SHADOW` rule traffic total in the active window (separate from live `zeta.worker.rule.window.total`).                          |
| `zeta.worker.shadow.capacity.rejected`   | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | Shadow promotions refused because every shadow seat was taken (`zeta.worker.max-hot-keys`).                                                 |
| `zeta.worker.report.eval`                | Timer           | `app=<tenant>`                                                                                      | —           | Per-report-batch evaluation latency excluding transport queue wait (recorded in nanoseconds; Prometheus exports `_seconds_*`).              |
| `zeta.worker.sessions.active`            | Gauge           | `app=<tenant>`                                                                                      | sessions    | Active downstream App gRPC sessions connected to this Worker.                                                                               |
| `zeta.worker.sessions.opened`            | FunctionCounter | `app=<tenant>`                                                                                      | sessions    | Total downstream App sessions opened since Worker startup.                                                                                  |
| `zeta.worker.sessions.dropped`           | FunctionCounter | `app=<tenant>`                                                                                      | frames      | Frames dropped because a session's outbound control or sync queue was full or closed.                                                       |
| `zeta.worker.lifecycle.state`            | Gauge           | `app=<tenant>`                                                                                      | —           | Worker lifecycle state (`0=WARMING`, `1=ACTIVE`, `2=DRAINING`).                                                                             |
| `zeta.worker.warmup.promoted`            | FunctionCounter | `app=<tenant>`                                                                                      | promotions  | Keys promoted by the post-warm-up activation sweep.                                                                                         |
