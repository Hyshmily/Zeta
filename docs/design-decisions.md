[← Home](../README.md) · [API](API.md) · [Extensions](EXTENSIONS.md) · [Domain Glossary](../CONTEXT.md)

# Design Decisions

Why Zeta is built the way it is: the invariants each mechanism protects, the trade-off that
justifies it, the concrete bug or failure it prevents, and the class that owns it. Read the
relevant domain document before changing a mechanism — most entries exist because the obvious
alternative was tried and produced a specific failure.

## Documentation Map

| Document                                                                     | Scope                                                                                                                    | Owning Packages                                                             |
| ---------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------- |
| [L1 Cache Engine](design/cache-engine.md)                                    | Cache table, entry & TTL models, expiry/refresh, read/write/invalidation paths, SingleFlight & CircuitBreaker            | `common/cache`                                                              |
| [Heat Plane, Access Counting & WaveCounter](design/heat-and-counting.md)     | Cluster vs. local heat leases, access counting, HeavyKeeper sketch, WaveCounter architecture & measurements              | `common/heat`, `common/hotkeydetector`, `common/counter`                    |
| [Sync, Versioning & Ordering](design/sync-and-versioning.md)                 | Hybrid logical stamps, version comparison, cross-instance sync messages, dedup lifecycle, ordered buffering              | `common/util/version`, `common/util/clock`, `common/sync`                   |
| [Transport, Topology, Health & Reporting](design/transport-and-reporting.md) | Direct gRPC HTTP/2 streams, wire codec, consistent-hash ring, heartbeats/cluster health, reporting pipeline              | `transport-grpc`, `common/transport`, `common/sharding`, `common/reporting` |
| [Standalone Worker Cluster](design/worker.md)                                | Ingest pipeline, sliding-window detection, cool-down timer wheel, HOT/COOL decision delivery & snapshots                 | `worker`                                                                    |
| [Annotations, SpEL Evaluation & Warming](design/annotations-and-warming.md)  | `@ZetaCached` / `@ZetaPut` / `@ZetaInvalidate`, SpEL evaluation, key-policy resolution, background warming               | `common/annotation`, `common/policy`, `common/scheduler`                    |
| [API Surface, Configuration & Runtime](design/api-and-runtime.md)            | Public Java facade API, configuration surface, locking, executors, scheduling, failure behaviour, metrics, class layout  | `common`                                                                    |
| [Ruled Out & Reversed Designs](design/ruled-out.md)                          | Rejected alternatives and reversed designs grouped by subsystem so the same idea is not re-proposed without new evidence | All modules                                                                 |

## Conventions & Authoring Rules

**How code refers to it.** Comments in the source point at a topic instead of restating the
rationale (`design decisions: version comparison`). A comment states the local contract — what the
method guarantees, what a caller must not do. The _why_ belongs in the owning document under
`docs/design/`.

**Every decision records the bug it prevents.** An entry states the current mechanism, the concrete
failure an omission or a previous shape produced, why the current shape closes it, and — when a
change reverses a shipped shape — how the previous shape worked. "For robustness" is not a reason;
the failure is the observable symptom (a stuck hot key, a drain thread burning a core, a demotion
that reaches the wire after the promotion it belonged to). A source comment stays in the present
tense; the design docs carry the failure history and the before/after. Reversed alternatives are
also recorded once under [Ruled Out & Reversed Designs](design/ruled-out.md).

**Every decision settled by measurement records its data.** A benchmark, a sweep, a stress run or a
trace that picked a value leaves its table beside the paragraph that states the decision: the
observable and its unit, the setup that makes the number mean something (hardware, JVM and GC,
threads, heap, harness, workload shape, duration), every point of the sweep rather than the winner,
and the knee the data selected. Where `README.md` publishes the same measurement, cite that block
instead of keeping a second copy. Data that contradicts a shipped value is stated as a finding, not
dropped.

**Where a decision is documented.** Two tiers, used in this order:

1. **Local comment** — the default. A contract that only the neighbouring code needs stays beside it.
2. **Domain design doc (`docs/design/<domain>.md`)** — a decision that spans mechanisms, changes a
   guarantee, or would be re-litigated without its rationale. Place new entries directly in their
   owning domain section; never append chronological review-bucket sections at the bottom.

**Terminology.** "App" is an application instance embedding `zeta` (L1 Caffeine + local TopK +
reporter). "Worker" is the standalone `zeta-worker` cluster. "L1" is the single Caffeine table
owned by one App instance; there is no L2. _Hot_ paths run once per served read; _cold_ paths run
per write, per broadcast or per administrative call.

## System shape

**The read path never waits for the cluster.** Detection, reporting and sync are
fire-and-forget. A read touches L1, appends to one buffered counter, and at most one loader
call. Worker availability changes cluster heat leases (prewarm and cluster-triggered `KeepWarm`),
never entry TTLs or the correctness of a read. This is the property every other decision is
measured against.

**Cluster heat is Worker-owned; local heat stays local.** Only the Worker may grant or revoke
a cluster `HeatLease` — through a HOT/COOL decision or by dying (Decision Validity) — while
the App's local HeavyKeeper TopK tracks instance-local demand independently. Each pattern's
`HeatTrigger` (`LOCAL` / `CLUSTER` / `ANY` / `OFF`) declares which signal authorizes prewarm or
`KeepWarm`, so a local heuristic never silently overrides a cluster lease.

**Every cross-instance guarantee is eventually consistent and bounded by TTL.** No consensus,
no publisher confirms, no cross-instance dedup state. Each mechanism states its own
inconsistency window and backstop; none of them claims more than it delivers.

**Layered modules, one dependency direction.** The root reactor builds seven default modules plus one opt-in verification module: `testing/testkit` (shared test fixtures and doubles), `common` (`zeta`, the starter: facade, cache engine, detection sketch, sync, reporter, annotations, actuator, the transport SPI `ReportSink`/`SyncSink`/`FrameSender`, and the wire format `WireFrame`/`WireCodec`), `transport-grpc` (`zeta-transport-grpc`, depending only on `common` and the sole module that imports gRPC: stream marshallers, App links, Worker server, and session fan-out), `worker` (`zeta-worker`, the standalone Spring Boot app depending on `common` and `zeta-transport-grpc`, published to Maven Central as a composable library JAR and shipped as a container image and `-exec.jar`: ingest, sliding window, rule resolution, HOT registry, decision broadcast, heartbeat), `testing/integration-tests` (cross-module end-to-end tests), `testing/coverage-report` (aggregated JaCoCo report), and `benchmark` (`zeta-benchmark`, JMH benchmarks, `ObjectLayoutAudit` over `jol-core`, and the offline 9-scenario `DetectionAccuracyAudit`, depending on `common`, `transport-grpc`, `worker`, `jol-core`, and JMH; never published and never runs in CI). The opt-in Maven profile `concurrency` adds `testing/concurrency-verify` (Lincheck 4.0 and JCStress 0.16 concurrency verification).
`common` never
imports `worker` or gRPC. The Worker depends on `common` for the shared contracts
(`ZetaDecision`, `ReportMessage`, `WorkerDecision`, `WorkerHeartbeatMessage`, `VersionGuard`, `StampClock`), not for the cache engine. Every
contract that must be visible to both sides lives in `common`; the Worker holds its implementation.

**The dependency set is the product.** Caffeine, Spring, Jackson, and gRPC in the optional
`zeta-transport-grpc` module.
Redis, an external registry, a distributed lock and a rule store were all removed; nothing in
the data plane needs a second stateful service.
