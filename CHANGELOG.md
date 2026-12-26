# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [2.0.0] - 2026-12-26

### Added

- **v8 transport batching & sharded downlink fan-out**: `TAG_BATCH = 6` bundles up to 128 non-batch frames (strict all-or-nothing decode, no nesting, no trailing bytes, `frame-batch.hex` golden). `SessionRegistry` shards sessions by instance id with bounded per-shard control/sync queues and a single drainer, encoding burst frames once per shard into a shared `TAG_BATCH` (up to 32 frames / 64 KiB) while low-QPS frames stay unwrapped; reconnect bursts share one HOT snapshot walk/chunk encoding via `HotSnapshotPublisher.publishAll` in batches of 64.
- **Batched sync & opportunistic invalidation coalescing**: Added `REFRESH_BATCH` (`SYNC_WIRE_REFRESH_BATCH = 6`) so a coalesced REFRESH flush sends one batched frame instead of up to 1024 single-key frames; single-key `INVALIDATE` micro-batches through a bounded pending map and drains immediately (inline fallback when saturated), with exact `BroadcastClaim` rollback on failed refresh chunks.
- **4-bit cold-key admission gate & relief sweep**: `SlidingWindowDetector` absorbs cold hits in a two-block rotating 4-bit counting filter (single CAS, 0–14 counters plus `0xF` admitted sentinel, <= 2 MiB), threshold calibrated from `ruleSet.minHotCount()`; exact rules bypass the gate, and `SamplingReclaimer.onRelief` triggers a window-rate-limited sweep.
- **Adaptive relative traffic-share detection**: Added optional `hot-share` on prefix/regex Worker detection rules backed by `SliceTotalWindow` (4-stripe doubled ring allocated only when share mode is enabled) so promotion and cooling track relative rule traffic alongside static `hot-qps` floors.
- **Live Worker rule & config hot reload**: Added `WorkerConfigReloader`, `RuleReloader`, `zeta.worker.rules-file`, and authenticated `POST /actuator/zeta` synchronous reloads (preserving active `HOT` leases and reusing per-rule counters while unbinding retired rule meters).
- **Two-phase Worker graceful shutdown**: Added `WorkerGracefulShutdown` and `zeta.worker.shutdown-drain-delay` to flip readiness to `REFUSING_TRAFFIC` before draining live gRPC streams.
- **App steady-state allocation reductions**: single-decode heartbeat fast path in `GrpcAppLinks`/`ZetaGrpcTransportAutoConfiguration`, idle `WaveCounter` reservoirs reused without new tables, raw-array `TideSnapshot`/`DefaultKeyReporter` admission, flat L1 write paths, `SyncPolicy.DEFAULT` singleton fast path, and set-free `aliveWorkerCount()` gauge. Added `AppSteadyStateAllocBenchmark` and extended `ObjectLayoutAudit` with `KeepWarm.WarmTask`.
- **Unified cluster activation & `WorkerDiscovery` SPI**: Added the public zero-dependency `WorkerDiscovery` SPI (`WorkerEndpoint`, push `subscribe(Runnable)`, `isDynamic()`). Top-level `zeta.workers` accepts static `host:port` / IPv6 entries or a single `dns://<service>[?port=<name>]` URI with `/etc/resolv.conf` search-domain expansion and A/AAAA fallback. Non-empty `zeta.workers` or a `WorkerDiscovery` bean auto-activates the cluster plane (`zeta.cluster.enabled` defaults to auto, with explicit `false` kill-switch).
- **Transport authentication & hot-reloading TLS**: Added `zeta.transport.auth-tokens` (dual-active list for zero-downtime rotation, `x-zeta-auth` metadata header, constant-time verification, `UNAUTHENTICATED` rejection) and `ReloadableTls` hot rotation (`FileWatcher` over PEM files with symlink swap handling plus Spring Boot `SslBundles` `bundle`/`reload` support via `zeta.transport.tls.{enabled,bundle,cert-chain,private-key,trust-cert,reload}`).
- **Programmatic cache customizer & error listener SPI**: Added `ZetaCacheBuilder`, `ZetaCacheCustomizer`, and `ZetaErrorListener` (multi-bean `@Order` fan-out for background executor, scheduler, dispatcher, and refresher failures, falling back to `WARN` logs).
- **Annotation & warming improvements**: Added `WarmTrigger` (`INHERIT`, `OFF`, `LOCAL`, `CLUSTER`, `ANY`) on `@ZetaCached`, auto-derived `pattern` when omitted, repeatable `@ZetaPut`/`@ZetaPuts`, symmetric `keyPrefix()`, `immediate()` on both `@ZetaInvalidate` and `@ZetaPut`, and `zeta.warm.keep-warm-jitter` one-sided subtractive renewal jitter.
- **Unified Actuator endpoint**: Exposed `/actuator/zeta` on both App (`ZetaEndpoint`) and Worker (`ZetaWorkerEndpoint`) with `?key=` inspection and HTTP 400 on blank keys, plus authenticated `POST /actuator/zeta` rule reloads on Worker.
- **Verification suites**: Added Lincheck 4.0 linearizability tests (11 classes) and JCStress 0.16 memory-model tests (5 classes) under `testing/concurrency-verify`, Jazzer 0.30.0 `WireCodec` fuzzing (`-Pfuzz`, 27 seeds), and PIT 1.31.0 mutation testing (`-Pmutation`, 14 core classes).
- **Deployment & OSS governance**: Added `docs/DEPLOY.md`, `docs/DEPLOY.zh.md`, `worker/docker-compose.build.yml`, `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `.editorconfig`, `.gitattributes`, issue/PR templates, and `worker_smoke.py --mode verify`.
- **Multi-arch container publishing**: Worker images target `linux/amd64` and `linux/arm64` with OCI labels, provenance, SBOMs, and release `SHA256SUMS.txt`.

### Changed

- **Duration / DataSize configuration overhaul**: Standardized App and Worker configuration properties on `Duration` and `DataSize`, pruned legacy low-level knobs, flattened `zeta.worker.*` to 18 keys across 13 top-level fields with flat `match:` rules and partial `defaults` overrides, and defaulted `zeta.monitor.redact-keys` to `true`.
- **Adaptive keep-alive & heartbeat**: Enabled Jacobson/Karels adaptive heartbeat RTO by default (internal floor `min(3s, heartbeat-timeout)`) and set Worker `permitKeepAlive` to `min(7.5s, 3/4 * keepAlive)`.
- **Normalized Micrometer meters**: Removed `.total` suffixes, added descriptions and base units, reported `Double.NaN` for unsampled gauges, and consolidated Worker decision, report, window, and rule meters under tagged series.
- **Auto-configuration naming**: Consolidated the 4 core auto-configurations into `ZetaRuntimeAutoConfiguration`, `ZetaAutoConfiguration`, `ZetaSchedulingAutoConfiguration`, and `ZetaGrpcTransportAutoConfiguration` (alongside `ZetaClusterAutoConfiguration`, `ZetaActuatorAutoConfiguration`, `ZetaMicrometerAutoConfiguration`, and `ZetaAnnotationAutoConfiguration`).
- **Public API tightening**: Moved `ZetaDecision` to `io.github.hyshmily.zeta.heat`, made `HeatContext` a `sealed interface`, changed `ZetaSuppressedException` to extend `RuntimeException`, added `TagMode` overloads on `Zeta.Detector` alongside `isClusterHealthy()` / `aliveWorkers()`, added `KeyPolicyView.matchedPattern()`, unified `Class<V>` casts with `ClassCastException`, renamed `@ZetaInvalidate#prefix` to `clearPrefix`, and introduced `PutPolicy.of(Ttl)` / `hardTtl(Duration)` / `permanent([soft])`.
- **Worker container & Kubernetes packaging**: Upgraded `worker/Dockerfile` to Spring Boot 3.5 layered `jarmode=tools` extraction with baked JVM flags, slimmed `worker/docker-compose.yml`, and made `worker/kubernetes.yaml` namespace-agnostic with PSS `restricted` defaults.
- **App Actuator summary**: Removed `jvmId`, renamed `totalRequests` to `topKCount` and `worker` to `cluster`, and added `cacheHits`, `cacheMisses`, and `cacheHitRate`. Worker summary adds `identity` and `sessions` and serializes `Long.MAX_VALUE` as `null`.

### Removed

- Removed `ReportFeedLoop` (dynamic report-interval tuning), `RingEndpoint` (`/actuator/zetaring`), `LookupPolicy`, `CoolStrategy`, `WorkerDetectionDefaults`, `io.github.hyshmily.zeta.model`, `Zeta.Unsafe#raw()`, `worker/.env`, and `jitpack.yml`.
- Removed duplicate fat JAR copy and `.env` generation from GitHub Release archives.

[Unreleased]: https://github.com/Hyshmily/Zeta/compare/v2.0.0...HEAD
[2.0.0]: https://github.com/Hyshmily/Zeta/releases/tag/v2.0.0
