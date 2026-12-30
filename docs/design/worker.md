# Standalone Worker Cluster

[← Design Decisions Index](../design-decisions.md)

Worker ingest pipeline, sliding-window hot-key detection, cool-down timer wheel, and HOT/COOL decision delivery (`worker`).

## Contents

- [Worker pipeline](#worker-pipeline)
- [Worker detection (standalone server)](#worker-detection-standalone-server)
  - [Rule evaluation and caching](#rule-evaluation-and-caching)
  - [Sliding window and slot packing](#sliding-window-and-slot-packing)
- [Worker cooling](#worker-cooling)
- [Decision delivery](#decision-delivery)
  - [Lanes, snapshots and diff checks](#lanes-snapshots-and-diff-checks)
  - [Funnel, version allocation and wire truth](#funnel-version-allocation-and-wire-truth)
  - [Yielding, backpressure and shutdown](#yielding-backpressure-and-shutdown)

## Worker pipeline

**Publishing `io.github.hyshmily:zeta-worker` to Maven Central with isolated standalone defaults.**
`worker` publishes its plain library JAR (`zeta-worker-<version>.jar`), `-sources.jar`, and
`-javadoc.jar` to Maven Central alongside `zeta` and `zeta-transport-grpc`, so downstream services
can embed the Worker inside a custom Spring Boot application (for example with Nacos, Consul, or
Eureka discovery starters) instead of wrapping the container image. `spring-boot-maven-plugin`
sets `<attach>false</attach>` on the `exec` repackage goal so the fat `-exec.jar` stays exclusively
for the container image and GitHub Release archives rather than being uploaded to Maven Central.
Standalone defaults live at `META-INF/zeta-worker/application.yml` and
`META-INF/zeta-worker/logback-spring.xml` and are loaded only by
`WorkerApplication.createApplication()` / `WorkerApplication.loadStandaloneDefaults()` (via
`SpringApplication.setDefaultProperties(...)`), keeping the library JAR inert until a host app
explicitly sets `zeta.worker.enabled=true` to activate `WorkerAutoConfiguration` (which disables
App-side Zeta auto-configurations). Concrete failures prevented: classpath configuration and Logback
hijacking in downstream Spring Boot apps (where root `application.yml` forced `server.port: 8080`,
`spring.application.name: zeta-worker`, and `zeta.worker.enabled: true`, and root
`logback-spring.xml` overrode the host app's logging layout/appenders), and publishing the
repackaged fat `-exec.jar` to Maven Central. Previous shape: `worker/pom.xml` set
`<zeta.publish.skip>true</zeta.publish.skip>`, shipped `application.yml` and `logback-spring.xml`
at the classpath root (`worker/src/main/resources/`), and distributed `zeta-worker` solely as a
container image and `-exec.jar`. Owner: `WorkerApplication`, `worker/pom.xml`,
`WorkerAutoConfiguration`.

**Unified `TenantRuntime` / `TenantRuntimes` with shared `CoolingWheels` (`RuleBinding.coolingTarget()`).**
Single-tenant and multi-tenant Worker deployments share one construction path through
`TenantRuntimes.create` and `TenantRuntime.create`: each tenant owns its detector, rules, hot
registry, broadcaster, dispatcher, reloader, traffic window, report consumer, heartbeat producer,
snapshot publisher, and `app=<tenant>`-tagged meters, while sharing the single `GrpcWorkerServer`,
`WorkerIdentity`, `CoolingWheels`, and schedulers. Rather than storing a per-entry tenant or target
reference on `HE`, each tenant attaches its `(HotKeyRegistry, DecisionDispatcher)` pair as a
`CoolingTarget` on its `RuleBinding` (`RuleBinding.coolingTarget()`), so the shared wheel routes
expired checks to the owning tenant with **0 bytes added to `HE`** (JOL 0.17 verified:
`-XX:+UseCompressedOops` 64 B, 0/0 gaps; `-XX:-UseCompressedOops` 80 B, 0/0 gaps).
When `zeta.worker.tenants` is non-empty, top-level `zeta.app-name` must stay `"default"` to prevent
ambiguous tenant identity. `TenantRuntimes.resolveTenantAccess` builds per-tenant
`GrpcWorkerServer.TenantAccess(authTokens, allowedClientIdentities)` (inheriting from top-level
`zeta.transport.auth-tokens` and `zeta.transport.tls.allowed-client-identities`, with explicit `[]`
disabling inheritance), `GrpcWorkerServer` fails fast at startup if any tenant declares a non-empty
identity allowlist without mTLS, and `WorkerAutoConfiguration.warnUnprotectedMultiTenantMtls` logs a
startup `WARN` for multi-tenant mTLS tenants that lack per-tenant identity allowlists and distinct
`auth-tokens` (see [Transport, Topology, Health & Reporting](transport-and-reporting.md#discovery-reconnects-and-wire-bounds)).
Failure prevented: duplicated single- vs multi-tenant wiring drift,
per-tenant wheel thread proliferation, cross-tenant mTLS spoofing under a shared CA, and +4/+8 B
per-hot-key heap bloat on `HE`. Owner:
`TenantRuntime`, `TenantRuntimes`, `WorkerAutoConfiguration`, `CoolingTarget`, `RuleBinding`,
`CoolingWheels`.

**Explicit `rules-file` paths resolve once at startup with baseline fallback and seeded watching.**
When `zeta.worker.rules-file` (single-tenant) or `zeta.worker.tenants.<app>.rules-file`
(multi-tenant) is explicitly configured, `TenantRuntimes.resolveStartup` builds a single shared
`TenantRuntimes.StartupPlan` bean consumed by both `GrpcWorkerServer` and `TenantRuntimes`: each
present explicit file is read **once** via `Files.readAllBytes`, parsed from a `ByteArrayResource`
into `RuleSet` + optional `auth-tokens` / `allowed-client-identities`, and fingerprinted from those
exact bytes via `FileWatcher.fingerprint(path, rawBytes)`. `DetectionSettings.warnLowThresholds()`
and `DetectionSettings.warn()` run once against the final effective startup `RuleSet` (not against
discarded inline defaults). `WorkerConfigReloader` is seeded with a 3-state `FileWatcher` (unseeded
for `spring.config.additional-location`, seeded-missing `null` for an absent explicit `rules-file`,
or seeded-loaded with the parsed `initialFingerprint` so edits landing between startup parse and
`FileWatcher.start()` trigger immediately without spurious boot reloads) and closes the created
`FileWatcher` if `start()` throws. Omitting `zeta.worker.defaults` or `zeta.worker.rules` in a
watched file (e.g., a credential-only file or empty `{}`) falls back to the startup baseline
(`baseDefaults`/`baseRules` captured from inline/inherited `WorkerProperties`), while explicit
`rules: []` clears rules; `ReloadResult.reloaded()` reports
`rulesReloaded || tokensUpdated || identitiesUpdated` while `reloads` counts rule-set reloads only.
An invalid existing file throws `IllegalStateException` and fails startup fast; a missing file logs
a `WARN` and keeps inline/default settings active until it appears. Concrete failures prevented:
startup double-parse TOCTOU drift between `GrpcWorkerServer` and `WorkerConfigReloader.lastApplied*`,
lost edits between startup parse and watcher start, unwarned hazardous `rules-file` rules (and false
warnings on discarded inline rules), credential-only `rules-file` reloads silently resetting inline
rules to 1000 QPS / `[]`, `POST /actuator/zeta` reporting `reloaded: false` on credential-only
rotations, `WatchService` FD leaks on failed watcher start, and multi-tenant Workers starting on
default rules instead of per-tenant files. Previous shape: `TenantRuntimes.resolveTenantAccess` and
`TenantRuntimes.create` parsed explicit `rules-file` paths twice at separate times, ran
`DetectionSettings.warn()` before applying file rules, fell back to hardcoded 1000 QPS / `[]` when
`defaults`/`rules` were omitted, left `FileWatcher` unseeded, and reported `reloaded` from rule
changes alone. Owner: `WorkerConfigReloader`, `TenantRuntimes`, `DetectionSettings`,
`WorkerAutoConfiguration`, `FileWatcher`.

**Live window observability, `approachingHot`, and `WorkerRuntimeHints`.** Diagnosing near-miss
rules during capacity planning previously required raising log verbosity or guessing thresholds.
Each `TenantRuntime` tracks a tenant-wide `SliceTotalWindow` exposed as
`zeta.worker.reports.window.total` and `detector.windowTotal`, while share-gated rules expose
`zeta.worker.rule.window.total` and `rules[].windowTotal`. Worker `GET /actuator/zeta?candidates=<N>`
(`N` in `[1, 200]`) scans live non-hot windows and returns `approachingHot` ranked by
`windowSum / hotCount` with key redaction honoring `zeta.monitor.redact-keys`, and `rules[]` surfaces
`surgeRatio`. `WorkerRuntimeHints` (registered in `META-INF/spring/aot.factories`) registers static
reflection hints for `WorkerProperties` nested types and `ZetaWorkerEndpoint`. Failure prevented:
blind threshold tuning, unredacted candidate key leaks, and missing reflection metadata under AOT.
Owner: `TenantRuntime`, `WorkerDetectionMetrics`, `ZetaWorkerEndpoint`, `WorkerRuntimeHints`.

**Per-tenant `WorkerLifecycle` serializes `WARMING -> ACTIVE` and `* -> DRAINING` transitions.**
New Workers start in `WARMING` (when `zeta.worker.warmup-duration` resolves `> 0`; default
`2 × effective window`, `0s` disabled) and arm their countdown lazily on the first opened App
session or first valid accepted report (`armWarmup()`) — not at JVM boot, so Kubernetes
`discovery-refresh: 30s` cannot burn warm-up before Apps connect. `/actuator/health/readiness`
remains `200 UP` during `WARMING` because headless Services omit `NotReady` pods from
EndpointSlices/CoreDNS and would deadlock warm-up; it flips to `503 REFUSING_TRAFFIC` only on
`DRAINING`. All transitions run under `transitionLock` splitting volatile `state` (wire) from
`promoteEnabled`: `WARMING -> ACTIVE` sets `state = ACTIVE`, enqueues `Heartbeat(ACTIVE)`
synchronously, and only then sets `promoteEnabled = true` (`ReportConsumer` reads `state` then
`promoteEnabled`, downgrading `(ACTIVE, false)` to `WARMING`), preventing post-activation `HOT`
frames from overtaking `Heartbeat(ACTIVE)` on shard FIFOs (which 2.0.0 Apps would silently drop
while still `UNBOUND`). `promoteWarmKeys()` and `onActivated` hooks offload onto
`workerSweepScheduler` (skipping promotion when the built-in server has zero sessions) so the
1-thread `workerControlScheduler` stays O(1) and cannot miss heartbeat RTO floors. During
`WARMING`, `DetectionPipeline` warms windows via `recordWarmingCountAtSlice` (skipping `sumRange`
while keeping `AdmissionGate` and `max-tracked-keys` enforced against cold-flood OOMs), updates
share/surge trackers, and skips promotions; during `DRAINING`, only already-hot keys and share
denominators update. `markDraining()` and `close()` clear `promoteEnabled`, transition to
`DRAINING`, and cancel any pending warm-up timer. Previous shape: `WorkerHeartbeatProducer` held a
standalone `volatile boolean draining`, emitted `ACTIVE` heartbeats immediately on boot, and had
no start-up warm-up state (the removed boot-anchored `ready-grace-ms` failed because Apps dropped
reports to unready Workers). Owner: `WorkerLifecycle`, `WorkerHeartbeatProducer`, `ReportConsumer`,
`DetectionPipeline`, `WorkerGracefulShutdown`, `TenantRuntimes`.

**Subscriber-gated promotion prevents `hotLane` token-bucket starvation (`DetectionPipeline`).**
When `sessions.size() > 0` and an App (`STRICT` mode or `tag(REPORT_ONLY)`) reports a hot key with
no matching subscriber, promoting unconditionally sends `sendKey == 0` → `WorkerBroadcaster.emit`
burns a `hotLane` rate-limit token → `Delivery.UNDELIVERED` → `HotKeyRegistry.abort` returns the
seat. On the next 50 ms tide the same key repeats promote → encode → burn token → abort (`20×/s/key`),
so 250 unsubscribed hot keys exhaust the entire `5000/s` `hotLane` budget and starve genuinely
subscribed hot keys. `DetectionPipeline` checks `sessions.size() == 0 || sessions.hasSubscriberFor(key)`
(lock-free `RoutingSnapshot` read on `FrameSender`) before `HotKeyRegistry.promote`, keeping
`SlidingWindowDetector` tracking hot counts so promotion happens within one tide once a subscriber
connects (and preserving `sessions.size() == 0` unit tests). Owner: `DetectionPipeline`,
`FrameSender`, `SessionRegistry`.

**Staggered startup replay and `ReplaySkipReason.UNSUBSCRIBED` (`HotspotReplayer`).** Firing
`triggerStartupReplayIfReady()` once on the first opened session (e.g. `user-service` subscribing
`["users:"]`) previously aborted all `orders:*` keys (`sendKey == 0`) while falsely counting them in
`promoted`, leaving `order-service` connecting 1 s later with an empty snapshot. `HotspotReplayer`
checks `Predicate<String> hasSubscriber` and adds `ReplaySkipReason.UNSUBSCRIBED` (`"unsubscribed"`):
manual `startReplay` skips unmatched keys cleanly without burning `hotLane` tokens or inflating
`promoted`; startup replay retains unmatched keys in a bounded `pendingStartupKeys` list (with
`exportedAtMs`) and replays newly-subscribed subsets on subsequent `onSessionOpened` /
`onSubscriptionWidened` callbacks while within `maxAge` and `!isActive()`, clearing the list once
empty or expired (zero extra threads). Owner: `HotspotReplayer`, `ReplaySkipReason`,
`WorkerAutoConfiguration`.

**Worker identity and session telemetry expose `group` and subscription buckets.** `WorkerIdentity`
carries `group` (2-arg convenience constructor defaults `"default"`); `ZetaWorkerEndpoint` emits
`identity.group` in both single-tenant and multi-tenant envelopes and exposes per-tenant
`sessions.{buckets,wildcardSessions,prefixSessions}`. Owner: `WorkerIdentity`, `ZetaWorkerEndpoint`,
`WorkerAutoConfiguration`.

**One detection path.** `ReportConsumer` validates and fences a report batch, then feeds every
`(key, count)` to `DetectionPipeline`: the shared `SlidingWindowDetector` adds the count, the rule
resolver is consulted only when the window sum reaches the promotion floor (or an exact rule's own
threshold), and `HotKeyRegistry` owns the HOT seat, its decision version and the cool-down wheel.
`DecisionDispatcher` drains HOT/COOL decisions through the single `WorkerBroadcaster` funnel.
`SamplingReclaimer` bounds the window table, `RuleSet`/`RuleResolver` own the rules, and the
wheel owns cool-down scheduling. A rule's `hotCount`/`coolCount` and the window sum are the
decision inputs; there is no per-key Bayesian state, momentum history or CV ring between the window
and the decision.

**A report batch is judged by its header, before its keys are decoded.** The ingest gates —
tenant, detection switch, incarnation fence, optional staleness — read only fixed-width fields, so the
decoder applies them through one `ReportGate` immediately after the frame's count (cached on
`ReportConsumer` as a `final` `headerGate` field rather than capturing `this::acceptHeader` per
frame): a refused batch is dropped without allocating the key and count arrays or UTF-8 decoding a
single key. The previous shape decoded the whole batch first and asked afterwards, which cost two
arrays and up to `ReportMessage.MAX_ENTRIES` strings for a fact the header already carried. The one
batch that made that visible was the bulk replay after a restart: every App's dispatcher still held
reports addressed to the previous incarnation, and the Worker decoded all of them only to compare an
epoch it had already read. Owner: `WireCodec.decodeReport`, `WireCodec.ReportGate`,
`ReportConsumer.acceptHeader`.

**The Worker's lifecycle phases follow the report path.** Spring starts `SmartLifecycle` beans
lowest phase first and stops them highest first, and components sharing a phase have no defined
order. The shipped ladder is `WorkerConfigReloader` (`MAX_VALUE - 30`) → `DecisionDispatcher`
(`MAX_VALUE - 20`) → `CoolingScheduler` (`MAX_VALUE - 10`) → the stream endpoint (`MAX_VALUE - 5`) →
`WorkerScheduling` (`MAX_VALUE - 2`) → `WorkerGracefulShutdown` (`Integer.MAX_VALUE`). Starting
therefore readies rule watching, the final drain, and the cool-down wheels before the endpoint binds,
starts heartbeats next, and marks readiness last; stopping reverses it, so `WorkerGracefulShutdown`
publishes `ReadinessState.REFUSING_TRAFFIC` and waits `zeta.worker.shutdown-drain-delay` so DNS and
load balancers drop the pod before `WorkerScheduling` cancels heartbeats, `grpcServerLifecycle` stops
accepting new streams, and the drain stops before the last COOL. A
default-phase consumer and `WorkerScheduling` in the same phase made that order a race in both
directions: on shutdown the heartbeat kept advertising the Worker while the report ingress was still
draining, delaying the App's view of it leaving the ring.

**One phase cannot order both ends of the endpoint, so shutdown is split in two.** The endpoint must
start last (no frame may arrive before its handlers are registered and the planes are running) and
close last (a decision still queued must reach a live downlink). Stopping runs highest first, so the
bean that starts last stops first; closing the server there completed every session _before_
`CoolingScheduler` stopped and before `DecisionDispatcher` made its final drain, which then broadcast
the leftover decisions into an empty session index, counted them `SENT`, and left the last COOLs of
the process undelivered. `grpcServerLifecycle.stop()` now only stops accepting new streams
(`Server.shutdown`: no new calls, established ones keep both directions), and the sessions are
completed by the server bean's `destroyMethod`, which the container runs after every `SmartLifecycle`
has stopped. The endpoint is therefore the first thing to stop taking work and the last thing to let
go of it. Owner: `WorkerAutoConfiguration.GrpcWorkerTransportConfiguration`,
`GrpcWorkerServer.stopAccepting`, `CoolingScheduler.getPhase`, `DecisionDispatcher.getPhase`.

_How the thread owners follow that ladder._ `CoolingScheduler` and `DecisionDispatcher` create and
start their threads in `start()` and stop them in `shutdown()`, never in the constructor. A
constructor-started wheel advanced and a constructor-started drain read decisions before the meter
binder and the remaining beans existed, and a refresh that failed later paid a start/stop cycle for
threads no caller could use; after a container pause/restart sequence `start()` was empty while the
threads were already gone, so every COOL was silently dropped and no wheel advanced. `shutdown()` is
idempotent because Spring calls `stop()` and then `@PreDestroy`: without the guard a transport call
blocked in the drain made context close join the same 6-second bound twice (12 s for the dispatcher,
2 s for the wheels) and log the same WARN twice. Owner: `CoolingScheduler.start/shutdown`,
`DecisionDispatcher.start/shutdown`.

**The admission bound is one locked pass.** `SamplingReclaimer.tryAdmit` owns the cap, the
rejected/evicted counters, the relief signal, the saturation window and the Clock-style sweep
hand. `capacityEvictions` is `@GuardedBy("lock")` and updated with `VarHandle.setRelease` / read
lock-free with `VarHandle.getAcquire` rather than a non-atomic `volatile` increment
(`x = x + reclaimed`), satisfying static concurrency checks while avoiding a `LongAdder`
allocation or atomic RMW inside the lock where writes never contend. The cap is compared against the window map's own size
(`ConcurrentHashMap.mappingCount()`): a second counter has to be kept in step with every creation,
eviction and lost creation race, and a drift in either direction is a table that refuses keys while
it is below its cap or grows past it. Below the cap the size comparison is the whole check. At the
cap one admission takes the sample lock with `tryLock`, walks up to 32 table entries and
applies the caller's eviction predicate inside that section; the predicate re-checks the candidate
under the tombstone CAS that serializes it with mutations and removes it only when idle. The
predicate's first test is a lock-free read of the candidate's `lastSlice`: an active window is
rejected without advancing its slice or taking the map bin lock, so a sample over a table full of
hot keys cannot serialize 32 unrelated report threads on their own entries. Only a stale candidate
CASes its tombstone; its mapping is then removed with an identity-matched
`windows.remove(key, window)` after the CAS, so no object monitor is taken and no `compute` lambda
is allocated per victim. The predicate reports the tombstone, not the removal, as its verdict: a
`remove` that returns false means a concurrent add already replaced the mapping with a fresh
window. One pass both decides and reclaims, so the caller supplies no victim list. The lock order
is reclaimer → tombstone CAS, then the CHM bin lock; no path holds the reclaimer lock from inside a
bin lock, so the two orders cannot deadlock. Because two passes cannot overlap, the newest pass is
the only evidence and the saturation verdict needs no epoch.

Every other admission at the cap is refused, never waved through — both the arrival that loses
`tryLock` to a running pass and the pass's own admission when nothing idle is reclaimed while the
table remains at the cap. The previous shape admitted both, which let `concurrent threads - reclaimed`
entries through on every round of a cold flood and ended in an OOM. The size read before the lock is
a hint, so the admission re-reads it once the lock is held: a pass that just finished or the
lock-free sweep can free seats in between, and walking below the cap would evict live entries for
nothing. The only overshoot left is concurrent arrivals that observed `mappingCount() < cap`
together before inserting — bounded by one entry per thread crossing that boundary rather than
growing round after round, and reclaimed by the next pass or sweep. A refusal costs the key one
report interval, while the pipeline still counts the batch it was handed (`max(windowSum, count)`),
so a batch that clears its threshold on its own is promoted even when its window was refused — the
one signal a full table must never be able to hide. Owner: `SamplingReclaimer.tryAdmit`,
`SlidingWindowDetector`, `DetectionPipeline`.

**A pass that finds nothing opens the saturation window.** A completed pass that reclaims nothing
sets the 50 ms saturation window for the arrivals behind it, and an admission at the cap rejects
without taking the sample lock while it is open: repeating the walk would only burn a scan to learn
the same answer. The window is opened only while the map is still at the cap — the periodic sweep
does not take the sample lock, so it can remove entries during the walk, and a pass over the
survivors must not report a saturation that no longer holds. For the same reason the verdict is
taken after the walk against `mappingCount()`, not against any earlier sample. The window expires on
its own, so a seat freed by the sweep is usable within one report interval, and a pass that reclaims
an entry clears it immediately. An admission that reaches the lock after another pass opened the
window rejects again: the window is the newest evidence. A refusal is recorded after the lock is
released: its DEBUG line builds varargs and reads the rejection counter's `sum()`, and an appender
that stalled under the sampler lock would stretch exactly the section whose contention the `tryLock`
refusal exists to bound. That same empty pass arms the relief signal for the accelerated sweep:
without it, a trickle of new keys slower than one per 50 ms keeps running fruitless sampling passes
and rejecting arrivals while the periodic scan stays at its slow cadence. Owner:
`SamplingReclaimer.tryAdmit`.

**Relief schedules an immediate sweep, rate-limited to one window.** `SamplingReclaimer` exposes a
lock-free edge-triggered `onRelief` callback: the first refusal that flips the relief flag from
false to true invokes it after releasing the sampler lock. `WorkerAutoConfiguration` wires it to
submit a `runSweep(pipeline)` task on the data-plane scheduler, throttled by the window length
(`reliefInterval = windowMs`) with a CAS on the last relief timestamp. Previously relief only
marked a flag for the next periodic sweep, so a table saturated by cold keys could keep rejecting
newhot arrivals for up to the 15 s sweep cadence; the callback shrinks that blind spot to roughly
one window while preserving the lock and frequency bounds. Owner: `SamplingReclaimer.onRelief`,
`WorkerAutoConfiguration.workerScheduling`.

**The sweep hand is a Clock hand over the table.** The walk resumes where the previous pass
stopped and is bounded by an entry budget derived from the size read under the sampler lock; a hand
that runs off the tail wraps to the head once — a pass that already started at the head stops when it
reaches the tail — and a hand that consumed its table is dropped when the pass ends. The previous
shape rebuilt the iterator whenever it ran off the tail, so a resumed pass over a table a concurrent
sweep had shrunk re-created the hand once per remaining step: the same survivor went to the evictor
up to `sampleSize` times, inside the lock, with one iterator allocated per rebuild. It also left the
exhausted hand in the field when a pass ended exactly at the tail, pinning the pre-resize `Node[]`
it was created over and the window it last returned — with that window's `long[]` ring — until the
next pass or the next stale sweep (15 s by default). A CHM iterator pins the table array it was
created over, so the periodic sweep drops the hand with
a volatile clear rather than a `tryLock`: the sweep runs exactly when admissions contend the sample
lock, and a contended drop left the old array pinned for the whole sweep interval, the one case the
release exists for. The sampler reads the field into a local once per pass, not once per step: a
clear between two field reads would restart the walk at the head and could skip the tail, and a
dereference of the cleared field would NPE. The clear therefore never touches a pass in progress. A
contended admission (`tryLock` fails) is refused without waiting on the lock: the table is already at
the cap and the running pass may find nothing idle, so the refused key retries on its next report
once the pass has finished. The detector's `LongAdder` rejection counter
spreads flood-time writes across cells, the relief/saturation flags are read before they are written
because the sweep and the per-admission check would otherwise bounce one cache line to store a value
they already hold, and the rejection line's expensive `sum()` and varargs are built only when DEBUG
is on. Owner: `SamplingReclaimer`, `SlidingWindowDetector`.

**The tombstone is the removal guard.** A
`KeyWindow` is removable for exactly the interval in which `lastSlice != EVICTED`; the eviction CAS
winner returns the tombstone verdict, and the absorbing state means a second pass that finds it
cannot claim the removal a second time. No separate `removed` flag is needed: the entry is three
words — the 64-bit last write, the packed single slot and the ring reference — and a fourth byte
field would round a 32-byte entry up to 40, costing 8 MB at the default one-million tracked-key cap.
A report that sampled the old tombstone reference therefore creates its replacement through the same
admission gate as a first touch. The admission verdict is a `boolean`: `admitAndRecord` installs the
fresh window with `putIfAbsent`/`replace`, and a thread that loses the creation race adds to the live
window instead of replacing it. The admission gate reads only the map's size; the walk reads it once
per pass, where it needs its bound. Owner: `SlidingWindowDetector`, `SamplingReclaimer`.

**The repair re-links only a lost check; the wheel is the only evaluator.** A check still linked in
a wheel is late, not lost: the wheel will detach it when it catches up. An `UNSCHEDULED` node is
different — no wheel owner holds it, because a failed evaluation cleared the `DETACHED` hand-off
and left the deadline in the past — so the sweep re-links it on the next pass. The sweep then calls
`reschedule`, which links a lost node into the due list and wakes the wheel owner; the owner applies
the real verdict and the real cool reason. A node the wheel has already handed to its owner is
`DETACHED`: the scan leaves it alone and does not count it as repaired, because the owner's
evaluation is about to re-link the fresh deadline. Re-linking rather than evaluating keeps one
answer to "who decides a cool-down": a second evaluator could move `nextCheckAt` twice and report
the wrong cause. A wheel owner that dies leaves its buckets without an advancing thread; this pass
cannot replace the owner, and any leases it held end only on reconnect snapshot reconciliation,
lease-table eviction, or Worker restart. Owner: `HotKeyRegistry.repair`, `TimerWheel.reschedule`.

**The failure the linked-node repair closed (sweep amplifying a lagging wheel).** The scan used to
re-link every `SCHEDULED` node whose deadline was more than a second past `now`, on the premise
that a late node was as good as lost. Under a GC pause or a large wheel batch, `nextCheckAt` is
past `now` while `wheel.clockMs` has not reached it yet: the node is still in a future bucket and
the wheel is already catching up. The sweep then took every entry's stripe lock and the wheel lock
to unlink and re-insert it into the _same_ bucket, contending with the very thread making progress
and stretching the pause. The predicate now asks the only question the registry can answer without
the wheel clock: does this entry have an owner at all (`wheelState == UNSCHEDULED`)? The wheel's
`wakeAtMs` protocol does not lose a wake and `reschedule` wakes the owning wheel when a re-linked
node is due, so the sweep need not broadcast to every wheel, yet moves no still-owned node. Owner:
`HotKeyRegistry.needsRepair`, `TimerWheel.reschedule`.

**A cool-down deadline saturates instead of wrapping.** `HotKeyRule` and its published
`RuleBinding` compute every deadline with a saturating add, so a very large `cool-after` or
`low-qps-for` stays at `Long.MAX_VALUE` instead of wrapping negative and firing immediately. The
repair scan reads only the entry's wheel state — it never subtracts the deadline to decide whether
to repair — so a saturated deadline stays future. `ZetaWorkerEndpoint.keyState` likewise keeps
`Long.MAX_VALUE` instead of subtracting a monotonic sample that may be zero or negative (where
`Long.MAX_VALUE - now` would wrap negative and report a live check as long overdue). Owner:
`HotKeyRule`, `RuleBinding`, `ZetaWorkerEndpoint.keyState`.

**A due check is evaluated once, under the stripe lock.** The wheel detaches an entry and calls
`evaluate`; between the detach and the stripe lock, a report can re-arm the same entry. `evaluate`
re-reads `nextCheckAt` after the identity check and re-links the fresh deadline when it is still in
the future. The entry is `UNSCHEDULED` at that point, so the call is a schedule, not a second bucket
move. The lateness sample is taken under the same stripe lock, from the deadline `evaluate` is about
to replace, so a concurrent re-arm cannot move the entry between the check and the metric. Owner:
`HotKeyRegistry.evaluate`.

**A re-arm writes `belowSince` only on change and leaves rollback out of the mutation.** `evaluate`
computes the new deadline and dwell start before mutating the entry; `rearmNextProbe` updates
`nextCheckAt`, writes `belowSince` only when it actually changed (avoiding a needless volatile store
and fence on steady-state `QPS_RECOVERED` re-arms), and calls `wheel.reschedule(entry)`. Neither
`rearmNextProbe` nor `promoteLocked` wraps the link in a per-mutation catch-and-rollback (see
_Catching and rolling back inside every mutation_ in Ruled out): the only throw on that path is an
allocation failure or an internal defect, which propagates to the wheel owner's outer loop while the
repair sweep re-links any entry left `UNSCHEDULED`. Owner: `HotKeyRegistry.evaluate`,
`HotKeyRegistry.rearmNextProbe`.

**A promoted entry is scheduled before it is visible.** `promoteLocked` links the entry into its
wheel before `hotKeys.put`, so a repair sweep that iterates the map lock-free can never observe a
promoted node with no owner. The stripe lock already serializes the two writers, so the order
removes the window from the scan's pre-check without adding a catch/rollback around the insert.
Owner: `HotKeyRegistry.promoteLocked`.

**Seat conservation and entry identity are the registry's two map invariants.**
`permits.availablePermits() + hotKeys.size() == capacity` at every quiescent point: a promotion
acquires a permit before it inserts, and only the call whose two-argument
`hotKeys.remove(key, entry)` returns `true` releases the permit. The two-argument remove is the
single commit point; a one-argument remove would let a swept check and a fired check — both holding
the entry reference — each release the same seat, inflating available permits and admitting more
than `max-hot-keys`. The wheel schedules the entry object itself, and every removal retires
it with the `HE.RETIRED` tombstone under the stripe lock, so an evaluation reads the entry's own
tombstone instead of hashing the key for a second map lookup. A cooled-and-re-promoted key has a
different entry, so a stale wheel event is discarded without a token and without a second release;
without the tombstone it could cool the successor (a ghost COOL) or return a seat twice. The wheel
node is descheduled after the permit is released, so an exception in a later step cannot leak the
seat. `abort` applies the same identity rule through a lock-free `isCurrent` read: versions are
monotonic, an entry's version is final, and a version's insert is visible before any abort of that
version, so a version that is not current can never become current again. Most delivery-path aborts
are no-ops for a superseded or already-cooled key, and those no longer take the stripe lock. Owner:
`HotKeyRegistry.promoteLocked`, `HotKeyRegistry.removeAndRelease`,
`HotKeyRegistry.markTerminal`, `HE.retire`.

**The LOW_QPS dwell clock is a real timestamp; the sentinels are outside the clock.** `belowSince`
stores the instant the key first dropped below the band verbatim, including zero and negative
monotonic coordinates. "Not below" is `Long.MAX_VALUE` and "retired" is `Long.MIN_VALUE`; neither is
a monotonic instant, so a key promoted before the epoch can start its dwell at `-9 900` and cool
after one second instead of waiting for the clock to reach a positive sentinel. A `now` of zero is
equally real. The retired tombstone stays internal to `HE`: the public `belowSince()`
accessor folds it into `NOT_BELOW`, so a diagnostic reader makes one volatile read and can subtract
without knowing the private sentinel; the registry's under-lock path still compares the raw field.
Owner: `HE`, `HotKeyRegistry.evaluate`.

**A shutdown stops the inner batch, not only the outer loop.** A wheel advance can leave a large
detached batch, so the owner checks `running` inside the drain as well as around the wait. One
outer `catch (Throwable)` at the `loop` boundary guards the wheel owner: `VirtualMachineError` is
rethrown, while any other failure is logged at WARN and the loop continues on the next round — any
remaining entries stay at the head of `draining` to be processed first, and an entry whose
evaluation failed before re-linking stays `UNSCHEDULED` for the repair pass while a failed COOL
submission loses only that COOL. An `InterruptedException` observed while `running` is logged and
the loop continues: the only legitimate interrupt is shutdown, which clears `running` first, so
treating every interrupt as terminal let a stray interrupt permanently kill one wheel's owner and
leave every key on it unscheduled until a reconnect snapshot, lease-table eviction, or Worker
restart. Threads are started in `start()` (never in the constructor), and shutdown joins share one
deadline, so the teardown wait is one second rather than one second per wheel. Owner:
`CoolingScheduler`.

## Worker detection (standalone server)

### Rule evaluation and caching

**The detector aggregates a sliding window, not a fixed-window counter.** A fixed-window counter
resets on each boundary, so a burst that straddles two windows is split between them and can stay
below a threshold in both halves even though it is one continuous hot episode.
`SlidingWindowDetector` sums the `windowSize` slices ending at the slice a write just touched (plus
one guard slice), so every sample sees the same trailing interval and the same traffic crosses the
threshold regardless of the millisecond it is sampled. The failure this prevents is a genuinely hot
key that is never promoted because its burst happened to straddle a reset boundary, leaving its load
uncached. Owner: `SlidingWindowDetector`.

**The promotion floor gates only the rules it can gate.** `RuleSet` derives `minHotCount` over the
default rule and every non-`EXACT` rule in its constructor, together with the precedence sort and
the fingerprint, so the three derived facts cannot disagree. Effective `EXACT` rules are indexed by
key in `RuleResolver` and consulted before the floor; a shadowed exact rule — one whose key
is already matched by a higher-priority rule — is omitted from the index because `resolve` would
never return it. Without the split, one 10-QPS exact rule lowered
the floor for the entire key space: every warm key above 10 QPS paid a resolution and the bounded
match cache churned. An exact key below the floor pays one index lookup and its own threshold
decides; below that threshold the report is rejected before the match cache, so cold traffic for a
special key cannot occupy a cache slot or run a scan. An eligible exact key is returned straight from the index as its binding, not
inserted into the bounded match cache: the index is already O(1), and the entry would only evict a
prefix/regex answer that needs the cache. `resolveIfEligible` applies the governing binding's own
`hotCount` and counts exactly one match when it clears, for every rule type: `matches` is "reports
that cleared a rule's promotion threshold", not a cache miss and not a once-per-startup flag.
The cache and the exact index decide only where the binding comes from. All structures for one
published snapshot — its bindings, exact index, non-`EXACT` scan array, optional match cache,
share-mode flag, and derived floors — live on an immutable `RuleResolver.View` swapped atomically
through a single `volatile` reference on reload, so readers capture one consistent view per report
and never observe a torn rule set.
Owner: `DetectionSettings`, `RuleSet`, `RuleResolver`, `DetectionPipeline`.

**A report below every rule's threshold is rejected by one comparison.** `RuleResolver` precomputes
`globalFloor` in its constructor — the lowest `hotCount` of the rules resolution can actually reach,
which is `minHotCount` floored again by the indexed `EXACT` rules — and rejects a below-floor report
before the exact index and before the match cache. The floor is only a shortcut: an exact rule whose
threshold sits below `minHotCount` still promotes its own key at its own value, and every other key
still meets `minHotCount` before a binding is resolved. The failure this prevents is cost, not
correctness: in a long-tail distribution the bulk of reports belong to keys nowhere near promotion,
and each of them used to pay an `exactRules` lookup (an empty-map dispatch when no exact rule is
configured), a `ruleSet` dereference for the floor and a binding threshold test before being
rejected. The report path resolves the key against three maps — `hotKeys`, `windows` and
`exactRules` — and a below-floor report now needs only the first two. With the floor first it pays
one `long` comparison and leaves, and a deployment with no `EXACT` rule configured holds the index as
`null` instead of an empty map, so the branch costs no dispatch at all. Owner: `RuleResolver`.

**Rule equality compares fields, not object identity or allocated text.** A `HotKeyRule` carries a
compiled `Pattern`, and `Pattern` does not override `equals`; two rules built from the same
configuration therefore compared unequal once any rule was `REGEX`. `HotKeyRule.equals` compares
every behavioural field and the configuration order directly, excluding the `Pattern` that `type`
and `pattern` already determine, so equality allocates no canonical string. The length-prefixed
`definition()` remains the fingerprint's canonical text: a delimiter inside an operator-supplied id
or pattern cannot make two different rules collide. Owner: `HotKeyRule`, `RuleSet`.

**The tracked-key cap is priced at startup, and the default window uses 8 power-of-two slices.** A
tracked window costs a window object, a map node and the key string, plus — for a key whose traffic
spans slices — a doubled ring of `2 × alignedSlices` longs (144 B array, ~224 B total overhead at
the default `INTERNAL_SLICES = 8`). `DetectionSettings.INTERNAL_SLICES` is `8` — the largest
power-of-two divisor of the default `1000ms` window (`125ms × 8 = 1000ms` exact, and also exact for
`2s`, `3s`, `5s`, `10s`, `30s`, `60s`), keeping power-of-two ring masking while eliminating the
previous `16`-slice startup `WARN` (`1000ms -> 992ms/16`), eliminating `effectiveHotQps` rounding
drift (`100 -> 101`), and cutting inflated window ring heap by ~35% with `0.0000%` false-HOT across
all 9 measured scenarios below. `DetectionSettings.warn` multiplies the configured cap by
`2 × alignedSlices × 8 + 96` bytes, the worst case in which every key expands, and logs a WARN when
that exceeds half the max heap. Failures prevented: noisy startup alignment warnings and QPS
rounding drift on the default `1s` window, excessive per-window ring heap, and a 1M default on a
512 MB container entering a GC death spiral before the hard cap ever rejects a key. Previous shape:
`INTERNAL_SLICES = 16`, which rounded `1000ms` down to `992ms` (`62ms` slices) and allocated 272 B
rings. Owner: `DetectionSettings`, `WindowGeometry`, `docs/CONFIG.md`.

**A window holds one packed word until it spans slices, and reuses it after expiry.** A tracked
`KeyWindow` starts as a single packed `volatile long` — the absolute slice's low 32 bits and a
saturating count (32 B total, O(1) add via one CAS, O(1) sum) — and only allocates the doubled
`long[]` ring (`2 * windowSize` slots; 144 B at 8 slices, 272 B at 16 slices, 1,040 B at 64) when a
write lands in a _different slice that is still inside_ the window. Two writes in the same slice accumulate with one
CAS; a write whose resident slice has already slid out re-tags the word instead of expanding, so
long-tail or sparsely touched keys never fill the heap with empty rings. Inflation is a one-shot
`synchronized` block per window (never covering a map operation): it freezes the slot with
`getAndSet(INFLATED)` as the linearization point — adders that won before it are in the migrated
word, adders that see `INFLATED` write into the published ring — and writes the frozen word into the
ring slot chosen by its own tag without filtering against the expander's slice. Filtering against
the expander's older slice previously dropped newer counts whenever a concurrent writer had just
re-tagged the slot; leaving the tag intact lets the range check exclude stale slices on read.
Owner: `SlidingWindowDetector.KeyWindow`, `SlidingWindowDetector.inflate`.

**A write the window has already left behind is dropped, not migrated.** The single-slot add answers
a write whose slot tag is newer than the caller's slice against the 64-bit last write: inside the
window, the two slices coexist and the ring is needed; already behind it, the write cannot be summed
by anyone, and taking the expansion for it allocates the ring array and enters the monitor only for
the slot add to reject the word by its tag. The same branch compares the tag difference against
`-windowSize` rather than negating it: a difference of exactly `Integer.MIN_VALUE` is its own negation,
so the negated test reads as "inside the window" for a slice `2^31` away and expands where it must
re-tag. Owner: `SlidingWindowDetector.addToSingleSlot`.

**A cold hit costs four bits in a rotating twin-block gate, not a window.** With
`max-tracked-keys` in force, a brand-new key's count is recorded in a two-block rotating 4-bit
counting filter (`SlidingWindowDetector.AdmissionGate`) instead of the window table, provided its
report delta is within the absorption threshold. Each 64-bit word packs 16 four-bit nibbles:
`0..14` hold absorbed counts and `0xF` is the absorbing `ADMITTED` sentinel. A key hashes to one
word and two distinct nibbles in that word, so the conservative increment and the admission claim
execute as a single CAS with no cross-word race: at most one writer wins the transition to
`ADMITTED` and carries `priorAbsorbed`, and later writers observe `ADMITTED` and contribute only
their own delta. A report that is absorbed returns without creating a window; the admitting writer
creates the window with `priorAbsorbed + delta`, so no absorbed access is lost or double-counted.
Two fixed blocks rotate in place by the window length, with no allocation on rotation, in a total
budget capped at 2 MiB (`MIN_BLOCK_BYTES = 8 KiB`, `MAX_BLOCK_BYTES = 1 MiB` each).

**The absorption threshold is calibrated to the smallest rule floor.** `WorkerAutoConfiguration`
computes the detector's `admitThreshold` with `SlidingWindowDetector.admitThresholdFor(minHotCount)`:
`0` when `minHotCount <= 2`, otherwise `clamp((minHotCount - 1) / 4, 1, MAX_ADMIT_THRESHOLD = 8)`.
The threshold is capped at 8 absorbed accesses, and because `priorAbsorbed + delta <= 2 * threshold
< minHotCount`, even full hash collisions across both blocks cannot push a key over its promotion
floor. It covers both scattered single-access reports and batch reports with `delta <= threshold`,
while a larger delta enters a window directly. The gate is allocated whenever `maxTrackedKeys > 0`
even when the initial threshold is `0` (and `setAdmitThreshold` re-arms it when rules reload), which
closes the previous bug where a startup configuration with a zero threshold never allocated the
gate and later rule reloads could not enable absorption. Owner: `SlidingWindowDetector.AdmissionGate`,
`SlidingWindowDetector.admitThresholdFor`, `WorkerAutoConfiguration.slidingWindowDetector`.

**Exact-match rules bypass the gate without double lookup, and a report batch snapshots one rule view.**
`ReportConsumer.consume` captures `RuleResolver.View` once per batch via
`DetectionPipeline.snapshotView()` instead of re-reading the volatile snapshot on every key. On the
static-threshold path, `DetectionPipeline` fetches `RuleBinding exact = view.exactRule(key)` once,
passes `exact != null` as `bypassGate` to `addCountAtSlice` (so an exact-rule key always creates its
window immediately even when its delta would otherwise be absorbed), and passes `exact` straight to
`view.resolveIfEligible(key, sum, exact)` without a second `exactRules` map lookup; on the
share/surge path it derives `bypassGate` directly from `binding.rule().type() == MatchType.EXACT`
because shadowed exact rules are omitted from the index. Conversely, the gate threshold is derived
solely from `ruleSet.minHotCount()` — ignoring exact rules' potentially lower floors — so a single
exact rule with a low threshold can no longer drag the global gate calibration down for all prefix
rules. Owner: `ReportConsumer`, `DetectionPipeline`, `RuleResolver.View`, `TenantRuntime`.

**The absorbed hit belongs to exactly one window.** A report that finds the gate's nibbles already
set still carries that earlier access into the window it creates, but only the thread that wins the
mapping may start from it. The first shape gave every loser `delta = 2`, so four concurrent
single-access reports of a new key were summed as six and eight as fourteen: each loser replayed the
same absorbed access into the window the winner had published. The admission now takes the initial
count and the caller's own delta separately — the fresh window starts at `initialDelta` (two when the
gate folded an earlier access), and a window another thread already published receives only this
caller's `delta`. A tombstone rebuild passes `(delta, delta)`, because nothing was absorbed for it.
The failure this closes is a false promotion, not a rounding error: a key below its `hotCount` reads
above it for a whole window and takes a HOT seat every App then holds. Owner:
`SlidingWindowDetector.recordCount`, `SlidingWindowDetector.admitAndRecord`.

**A gate probe is one word and one CAS.** Both of a key's nibbles live in the same 64-bit word of
the current block, and one compare-and-set updates the pair while returning the previous word, so
"how much was already absorbed" and "does this report admit the key" share a single linearization
point. The winning CAS that reaches `ADMITTED` marks both nibbles at once and returns its
`priorAbsorbed`, while every losing or later writer observes `ADMITTED` and is admitted with only
its own delta. A read-modify-write pair per nibble would have allowed two concurrent writers to
observe an incomplete state and both create a window that starts one access short or double-counts
the absorbed access.

**The rotation marker only moves forward.** `clearedFor` records which window each block holds, and
`block(index, window)` returns a block only for the slot's current or next window; a batch older
than the slot's marker sees `clearedFor > window`, gets `null` and neither reads nor clears the
newer block. Clearing a block happens once under its rotation lock with `Arrays.fill`, and the
marker is advanced only after the clear, so concurrent report batches from different slices cannot
clear a block that already belongs to a newer window or roll the marker backward. This bounds the
clear cost to one block per rotation rather than repeated sweeps by late batches. Owner:
`SlidingWindowDetector.AdmissionGate`.

**An already-hot report bypasses the tracked-key cap.** The cool-down window is the only evidence that
a key is still being served, so a key that already holds a registry seat is recorded even while a cold
flood keeps the window table at `max-tracked-keys`; only a promotion candidate pays the admission
sample. Without the bypass, a batch promoted by `max(windowSum, count)` while its window was refused
was never inserted, every later already-hot report was refused by the same cap, `windowSumAt` read
zero, and `COOL_FOR_LOW_QPS` cooled a key that never stopped receiving traffic — which re-promoted on
the next report and oscillated promotion/cool for as long as the flood lasted. The seat table bounds
these bypass windows (`HotKeyRegistry.capacity`), so the detector's admission cap remains a memory
bound. Owner: `SlidingWindowDetector.admitAndRecord`, `DetectionPipeline.onReport`.

**A duration that overflows milliseconds is a configuration error, not an exception.**
`Duration.toMillis()` throws `ArithmeticException` for a seconds value near `Long.MAX_VALUE`. The
validator converts inside its error sink, so the operator sees the property name alongside every
other violation instead of a bare arithmetic stack trace escaping the "collect all errors, then
fail" contract. Owner: `DetectionSettings.Validator.millis`.

**Nested configuration groups cannot bind to null; a null rules list joins the startup error list.**
`WorkerProperties` initializes every nested configuration group (`detection`, `window`, `defaults`,
`cooling`, `limits`, `broadcast`, `reportConsumer`, `heartbeat`) as a `final` field holding a live
instance, so an empty YAML block cannot replace a group with `null`. The one nullable collection
property (`detection.rules`) is checked explicitly by `DetectionSettings.Validator.validate` so a
null list joins the collected startup violations instead of throwing a bare `NullPointerException`
that hides the rest. Owner: `WorkerProperties`, `DetectionSettings.Validator.validate`.

**The per-rule totals are `LongAdder`s on `RuleBinding`; Micrometer meters are `FunctionCounter`s over them.**
`RuleResolver.resolveIfEligible` records one match for every report that clears a rule's threshold,
and eight report-consumer threads do that concurrently. When the HOT seats are full, every candidate
key's report lands on the same default rule, so a single shared `volatile long` made all of them
contend on one cache line. `RuleBinding` owns four `LongAdder`s (`matches`, `promotions`, `aborts`,
`cools`) directly; the endpoint reads their cumulative `sum()`, and `RuleBinding.bind` registers
three Micrometer `FunctionCounter`s directly over `matches`, `promotions` and `cools` — one add per
event, with no parallel `Counter.increment()` and no meter handle to null-check. Owner:
`RuleBinding`, `WorkerDetectionMetrics`.

**The failure this closes (a step registry reset the endpoint to zero).** `matches`, `promotions`
and `cools` used to read `Counter.count()`. On a step registry (OTLP, Datadog, StatsD, Influx,
CloudWatch) that value is the increment of the last step window, not a cumulative total, and on a
meter-less construction — the empty `CompositeMeterRegistry` fallback — every `increment()` is a
no-op and the value is always zero. The endpoint then reported `matches/promotions/cools` as zero
while `aborts` (already a `LongAdder`) was correct, and the seat invariant
`promotions == cools + aborts + active` could not hold. Backing both the endpoint and the
`FunctionCounter`s with the same `LongAdder`s makes the endpoint independent of the registry backend
while keeping the scrape series in sync. Owner: `RuleBinding`, `WorkerDetectionMetrics`,
`ZetaWorkerEndpoint`.

**A rule scan is one immutable ordered array, and scrapes read one immutable view.**
`RuleSet.allRules()` is the single default-first list walked by the fingerprint, resolver, and
endpoint. `RuleResolver`'s constructor builds one immutable `RuleBinding` list and a flat
`RuleBinding[]` of non-`EXACT` rules ordered by `priority` descending, specificity
(`EXACT` < `PREFIX` < `REGEX`), and pattern length descending: `PREFIX` rules (parsed once from
`users:*` into literal `"users:"`) arrive longest-prefix-first so the first `startsWith` hit wins
with no trie or delimiter scan (replacing the old disjoint `MatchType.NAMESPACE` table, which flat
keys break because `"users:"` is a prefix of `"users:vip:"`). Effective `EXACT` rules are excluded
from the scan (already served O(1) by the exact index); shadowed `EXACT` rules are excluded from
both. When the scan array is empty — default only, or default plus `EXACT` rules — no match cache is
allocated at all, avoiding a hot-path hash probe and up to `4 * maxActiveHotKeys` retained key
strings. `WindowGeometry.toWindowCount` / `toEffectiveQps` own all QPS↔window-count conversions and
`HotKeyRule.firstDue` / `nextDue` / `describeCool` own cool-down arithmetic; no caller keeps a
private `Math.round`, integer division, or `instanceof` chain. Owner: `RuleSet`, `RuleResolver`,
`MatchType`, `WindowGeometry`, `HotKeyRule`, `RuleBinding`, `ZetaWorkerEndpoint`.

**A promotion captures a rule binding, and reloads swap immutable views atomically.** The resolver
pairs each configured rule with a `RuleBinding`: the immutable rule, its `RuleCounters` (four
`LongAdder`s for its id), and — when `hasShare()` is true — its `SliceTotalWindow`. The entry stores
that binding, so the report path and the cooling check read the retained rule's thresholds by field
access instead of resolving the rule through the rule set, and a promotion, an abort and a cool-down
advance the counters through the captured binding — no second lookup through the rule set, the
active-id set and the metrics maps, and no per-call lambda. An id duplicated across the default and
the precedence list is rejected by `RuleSet.of`; otherwise two bindings would collapse onto one
counter set, so a promotion under one rule would advance the other's counters and the endpoint would
attribute both to one id. Owner: `RuleResolver`, `RuleBinding`, `WorkerDetectionMetrics`.

**Adaptive relative share threshold (`hot-share` and `SliceTotalWindow`).** Static `hot-qps`
thresholds either miss genuine hot keys during off-peak traffic or trigger hot-key storms at 10×
peak traffic. `zeta.worker.defaults.hot-share` (default rule only, not inherited onto explicit
rules) and `zeta.worker.rules[].hot-share` accept a finite ratio in `(0.0, 1.0]` (rejected on
`EXACT` rules). Promotion requires both the static floor and the relative share:
`windowSum >= hotCount && windowSum >= ruleTotal * hotShare`. Cooling derives
`coolShare = (hotShare * coolCount) / hotCount`, preserving hysteresis at every traffic scale with no
extra configuration knob. Only rules with `hasShare()` allocate a lock-free 4-stripe
`SliceTotalWindow` (`long[4][2 * alignedSlices]`); `DetectionPipeline` records every matching
report into `binding.recordTraffic(nowSlice, count)` before the `isHot` early return and before
`addCountAtSlice` so both already-hot keys and admission-gate-absorbed keys contribute to the
denominator, while static-only deployments stay on the zero-overhead fast path. Failure prevented:
missed hot keys off-peak or runaway promotions during traffic surges, and skewed share denominators
that omitted already-hot or gate-absorbed traffic. Owner: `HotKeyRule`, `SliceTotalWindow`,
`DetectionPipeline`, `RuleBinding`.

**Atomic rule, auth-token, and client-identity hot-reload (`RuleResolver.reload` and `WorkerConfigReloader`).**
`WorkerConfigReloader` watches `zeta.worker.rules-file` (or, when blank, the first existing `file:`
entry from `spring.config.additional-location` / `SPRING_CONFIG_ADDITIONAL_LOCATION`, probing
`application.yml` then `application.yaml` for directories) via `FileWatcher`, parses through Spring
Boot's `YamlPropertySourceLoader` + `Binder`, and validates via `DetectionSettings.resolveRuleSet`
as the single validation boundary (an empty `{}` resets to defaults). When
`zeta.transport.auth-tokens` or `zeta.transport.tls.allowed-client-identities` are present in the
YAML, it validates and applies `GrpcWorkerServer.updateAllowedClientIdentities(...)` **before**
mutating `RuleResolver` or calling `GrpcWorkerServer.updateAuthTokens(...)` — so a non-empty
identity allowlist on a non-mTLS Worker aborts cleanly without leaving rules or tokens half-applied,
while live streams stay open on valid updates; omitting either key leaves active credentials
untouched, and token values are never logged. `RuleResolver.reload(RuleSet)` swaps an
immutable `RuleResolver.View` atomically, skips no-op hash matches, reuses `RuleBinding.RuleCounters`
by `rule.id()` (preserving Micrometer monotonicity), reuses `SliceTotalWindow` when
`(id, type, pattern)` match and both rules enable share mode, unbinds retired rule meters via
`WorkerDetectionMetrics.unbindRule`, syncs
`SlidingWindowDetector.setAdmitThreshold(admitThresholdFor(ruleSet.minHotCount()))` when
`maxTrackedKeys > 0`, and preserves active `HOT`
leases in `HotKeyRegistry`. Automatic watcher failures log `WARN` and retain the prior snapshot;
explicit Actuator `POST /actuator/zeta` calls (`ZetaWorkerEndpoint.reload(token)`) verify `token`
constant-time against active `auth-tokens` and throw `InvalidEndpointRequestException` (HTTP 400)
when unconfigured, unauthorized, or invalid. Failure prevented: restarting Workers to tune rules or
rotate tokens/client identities (dropping in-memory windows, bumping epochs, and severing App
streams), half-applied reloads when an identity update fails non-mTLS validation, stale
admission-gate threshold state after rule reloads, and leaked Micrometer meters for retired rule IDs.
Owner: `WorkerConfigReloader`, `RuleResolver`, `WorkerDetectionMetrics`, `SlidingWindowDetector`,
`ZetaWorkerEndpoint`.

**Surge detection (`SurgeTracker`) with window-0 cold-start guard.** Static `hot-qps` promotes
keys that sit steadily above a low threshold even when they never spiked. Optional
`zeta.worker.defaults.surge-ratio` and `zeta.worker.rules[].surge-ratio` (finite `> 1.0`, paired with
`hot-qps` as absolute floor) gate promotion on `windowSum >= baseline * surgeRatio`, backed by a
bounded Caffeine cache of per-key EWMA baselines (`alpha = 0.25`, decayed across idle gaps up to
`MAX_DECAY_STEPS = 64` using a precomputed 64-entry `DECAY_POWERS` table instead of per-call
`Math.pow`). `BaselineSlot` holds `long currentSum` and encodes uninitialized window-0 state with
`ewmaBaseline = Double.POSITIVE_INFINITY` (dropping the separate `boolean initialized` field so the
slot drops from a 32 B aligned payload to 24 B, and indexing directly with
`nowSlice >> windowShift` since `alignedSlices` is always a power of two). Rules without
`surge-ratio` allocate no tracker.

_Concrete bug caught by `scripts/run_accuracy_audit.py`:_ when an uninitialized window-0 slot
returned baseline `0.0`, `windowSum >= 0.0 * surgeRatio` held immediately on every steady 80 QPS key
above `hot-qps=50`, falsely promoting all 50 steady keys and permanently pinning them `HOT` because
they never fell below `cool-qps=20` (`surge-spike` before fix: Precision `0.3169`, Recall `1.0000`,
F1 `0.4813`, False-HOT `20/250 (8.0000%)`). Returning `Double.POSITIVE_INFINITY` until one baseline
window completes closes the cold-start defect (`surge-spike` after fix: Precision `0.9730`, Recall
`1.0000`, F1 `0.9863`, False-HOT `0/250 (0.0000%)`, `20/20` HOT/COOL decisions). `SurgeTracker.currentBaseline(key, nowSlice)` computes the same window-rollover and
`DECAY_POWERS` idle decay read-only (via `slots.getIfPresent`, without mutating or allocating a
slot) so `DetectionPipeline.promoteWarmKeys()` evaluates warm keys accurately upon activation
instead of reading stale un-decayed baselines or window-0 `Infinity`. Owner:
`SurgeTracker`, `HotKeyRule`, `RuleBinding`, `RuleResolver`.

**Shadow rule evaluation isolates candidate rules through candidate precedence, bounded `ShadowTracker`, and sweep-only cooling (`HotKeyRule.Mode.SHADOW`).**
Evaluating a prospective rule (`mode: SHADOW`) must observe live traffic without affecting active
`HOT`/`COOL` decisions, seat limits, `minHotCount`, or wire broadcasts. `RuleSet` separates
`activeRules()` and `shadowRules()` while computing `candidateRules()` (ranking `SHADOW` ahead of
`ACTIVE` only for identical `(priority, type, pattern)` and preserving higher-specificity or
higher-priority `ACTIVE` rules), `minHotCount()` (active floor only), and `admitMinHotCount()`
(active plus non-exact shadow floor for `SlidingWindowDetector.setAdmitThreshold`). `RuleResolver`
extracts a shared immutable `MatchIndex` for both planes, allocates `shadowIndex` only when shadow
rules exist (caching a `NO_SHADOW` sentinel for keys won by an active rule), and folds
`!hasShareRules && !hasSurgeRules && !hasShadowRules` into one `View.isStaticActiveOnly()` fast-path
branch. `ShadowTracker` keeps its own `Semaphore(maxHotKeys)` seat table outside `HotKeyRegistry`,
`CoolingWheels`, `HE`, and wire frames; `DetectionPipeline` writes `SlidingWindowDetector` once per
report, evaluates shadow candidates even for already-active-hot keys, passes
`bypassCap = shadowTracker.isHot(key)` (and `bypassGate = true` for effective exact shadow rules or
already-shadow-hot keys), and runs all shadow cooling solely on `workerSweepScheduler`
(`min(1000ms, windowMs)` with an empty-map short-circuit). `RuleResolver` (`upsert`, `promote`,
`discard`) mutates rules atomically under `reloadLock` (global lock order
`WorkerConfigReloader.reloadLock -> RuleResolver.reloadLock`), resetting `RuleCounters` and swapping
meters on `SHADOW <-> ACTIVE` flips while reusing `SliceTotalWindow` and `SurgeTracker` when
`(id, type, pattern)` match; `RuleResolver.reload(RuleSet, false)` clears `runtimeOverride` even
when `rulesHash` matches. Concrete failures prevented: naive shadow-only scanning attributing
`product:vip:1` to a broader `product:*` shadow rule that `product:vip:*` (ACTIVE) would still
intercept after promotion; a shadow rule shadowing an active `EXACT` rule or lowering active
`minHotCount`; a low-threshold shadow rule being absorbed by `AdmissionGate` (reading `windowSum=0`
on cooling); a cold flood at `max-tracked-keys` erasing a shadow-hot key's window and triggering
oscillatory cool/re-promote cycles; `synchronized(entry)` cooling contention on gRPC ingest threads;
`runtimeOverride` sticking `true` after reverting via `discard` and reloading the matching file; and
double-counting shadow traffic in `zeta.worker.rule.window.total` or cold-starting `hot-share` /
`surge-ratio` baselines after promotion. `ZetaWorkerEndpoint.operate` accepts `payload` as a
JSON-object `String` (capped at 4 MiB and parsed by Jackson) because Spring Boot 3.5 Actuator's
`AbstractWebMvcEndpointHandlerMapping$OperationHandler` binds request bodies as
`Map<String, String>`, rejecting nested JSON objects with HTTP 400 (`HttpMessageNotReadableException`).
Owner: `HotKeyRule`, `RuleSet`, `RuleResolver`, `ShadowTracker`, `DetectionPipeline`,
`SlidingWindowDetector`, `ZetaWorkerEndpoint`.

### Measured Detection Accuracy (Rule 15 — 9-Scenario Offline Audit)

Measured via `python3 scripts/run_accuracy_audit.py` (`io.github.hyshmily.zeta.benchmark.accuracy.DetectionAccuracyAudit`
comparing the real `WaveCounter` → `WireCodec` → `ReportConsumer` → `DetectionPipeline` → `DecisionDispatcher`
replay against `ExactWindowOracle`):

- **Environment:** Windows 11, 16 CPU cores, `OpenJDK 26` (`26+35-2893`), G1GC, `8032 MiB` max heap,
  seed `20260101`
- **Geometry & Cadence:** `1000 ms` configured → `1000 ms` effective window (`8 × 125 ms` slices),
  tick `10 ms`, `reportInterval = 50 ms`, `oracleProbe = 100 ms`, fading `500 ms`,
  `maxHotKeys = 10000`, `maxTrackedKeys = 50000`, `coolFor = 3s`

| Scenario             | Dur (s) | Rule (`hot`/`cool`/`coolFor`) | Share | Surge | Precision | Recall |     F1 | TTD P50/P95/P99 (ms) | TTC P50/P95 (ms) | False-HOT (fp/denom) | Peak Windows | Est. Worker Heap |
| -------------------- | ------: | ----------------------------- | ----: | ----: | --------: | -----: | -----: | -------------------: | ---------------: | -------------------: | -----------: | ---------------: |
| `zipf-0.8`           |      30 | `500/50/3s`                   |  0.00 |   0.0 |    0.9725 | 0.9998 | 0.9860 |    30/110/110 (n=14) |    N/A/N/A (n=0) |     0/9984 (0.0000%) |         9553 |         2.02 MiB |
| `zipf-1.0`           |      30 | `500/50/3s`                   |  0.00 |   0.0 |    0.9988 | 1.0000 | 0.9994 |      20/40/40 (n=23) |    N/A/N/A (n=0) |     0/9974 (0.0000%) |         5128 |         1.14 MiB |
| `zipf-1.2`           |      30 | `500/50/3s`                   |  0.00 |   0.0 |    0.9956 | 1.0000 | 0.9978 |      10/40/40 (n=25) |    N/A/N/A (n=0) |     0/9973 (0.0000%) |         2269 |        591.4 KiB |
| `zipf-1.4`           |      30 | `500/50/3s`                   |  0.00 |   0.0 |    0.9917 | 1.0000 | 0.9958 |      30/40/90 (n=22) |    N/A/N/A (n=0) |     0/9825 (0.0000%) |         1024 |        338.2 KiB |
| `flash-crowd`        |      30 | `1000/100/3s`                 |  0.00 |   0.0 |    0.9884 | 1.0000 | 0.9942 |      10/20/20 (n=20) |   500/500 (n=10) |      0/500 (0.0000%) |          520 |        235.5 KiB |
| `cold-key-flood`     |      30 | `1000/100/3s`                 |  0.00 |   0.0 |    1.0000 | 1.0000 | 1.0000 |      40/40/40 (n=50) |    N/A/N/A (n=0) |  0/1500000 (0.0000%) |           50 |        142.8 KiB |
| `bimodal-drift`      |      45 | `1000/100/3s`                 |  0.00 |   0.0 |    0.9733 | 1.0000 | 0.9865 |      40/40/40 (n=90) |   700/700 (n=60) |      0/200 (0.0000%) |          260 |        186.4 KiB |
| `prefix-storm-share` |      30 | `storm:* 100/10/3s`           |  0.02 |   0.0 |    1.0000 | 1.0000 | 1.0000 |      40/40/40 (n=20) |    N/A/N/A (n=0) |    0/10000 (0.0000%) |        10020 |         2.11 MiB |
| `surge-spike`        |      30 | `50/20/3s`                    |  0.00 |   5.0 |    0.9742 | 1.0000 | 0.9869 |      20/40/40 (n=19) |   300/350 (n=20) |      0/250 (0.0000%) |          270 |        184.7 KiB |

**Rule metadata is not bit-packed, and `HE` is not pooled.** A rule set is an
operator-authored constant (tens of entries), so packing priority, order, match type and strategy
into a `long` would save under a kilobyte while making startup validation and diagnostics opaque;
the compactness that pays is the per-check and per-report path, not the configuration. `HE`
is allocated per promotion and discarded on cool-down: its reference identity is the ABA guard
behind `hotKeys.remove(key, entry)` and the wheel's stale-event discard, so pooling it would let a
delayed event mutate a successor. `HE` is also not bit-packed: `belowSince` and `nextCheckAt` each
need the whole `long` domain because both carry sentinels outside any real monotonic instant, and
the endpoint and the repair scan read them lock-free, so packing would trade a few bytes per seat
for mask-and-sentinel decoding on those readers. The hot-path win comes from retaining the rule in `RuleBinding` —
thresholds are final-field reads, not resolver lookups — and from scanning only non-`EXACT` rules.
Owner: `HotKeyRule`, `RuleBinding`, `HotKeyRegistry`.

### Sliding window and slot packing

**A resident window advances through one slot CAS, not the CHM bin lock.** A slice crossing writes
only the absolute slice number, so re-entering the map would rehash the key and take the bin lock
once per slice for an entry that is already present. `KeyWindow.lastSlice` is a `volatile long`
accessed through a `VarHandle`: the add advances it with `compareAndExchange(lastSlice, nowSlice)`,
and the evictor CASes `Long.MIN_VALUE` from the last observed slice. Only the eviction CAS winner
removes the mapping, with an identity-matched `windows.remove`, and the tombstone is absorbing, so a
concurrent periodic sweep that tombstoned the same window first cannot make a second caller release
the seat. An add that sampled the old reference sees the tombstone and re-creates through the
admission gate; an add that advanced the slice first makes the evictor's CAS miss and keep the
window. Creation takes no bin lock beyond the atomic install: `putIfAbsent` publishes the fresh ring
on an empty bin's lock-free CAS path, the slice advance for an existing window runs outside the map
entirely, and a tombstoned mapping is swapped with `replace`, so no path takes a bin lock while
holding an object monitor. Owner: `SlidingWindowDetector`.

**The failure this closes (an `ObjectMonitor` per hot window).** The slice advance and the
tombstone were `synchronized (window)` sections. With the default eight report consumers and a
62 ms slice, concurrent reports for one hot key reach a boundary together; once two overlapped,
HotSpot inflated the window into a heavy-weight `ObjectMonitor`, and the periodic sweep over up to
`max-tracked-keys` (1,000,000 by default) took the same monitor on every candidate, including the
ones a concurrent add was refreshing. The CAS keeps the single-writer transition (advance or
tombstone, never both) and the exactly-once seat release while adding no monitor and no inflation.
Owner: `SlidingWindowDetector.advance`, `SlidingWindowDetector.removeIfStale`.

**The failure this closes (a first touch under a per-key bin lock).** Creation used to run inside
`windows.compute`. On an empty bin that made the JDK allocate a `ReservationNode` and take its
monitor, because `compute` cannot fall back to a lock-free insert; it also allocated a capturing
lambda per call, cleared the new ring while holding the bin lock, and the existing-window branch took
the entry monitor inside that bin lock. Under a high-cardinality burst — first touches are exactly
what a cold-key flood is — every one of those first touches paid two objects, one lock and a nested
monitor for a mapping only it was going to touch. `putIfAbsent` plus `replace` keeps the atomicity
that matters (exactly one window is installed, and the losers refund their seat) and removes the
nesting; the only cost is that two admissions racing the same brand-new key may both allocate a
ring, and the loser's is dropped immediately. Owner: `SlidingWindowDetector.admitAndRecord`.

**A fresh window is published with its first count already in its slot.** `KeyWindow` takes the
ring slot and the initial count in its constructor and writes the packed word before
`putIfAbsent`/`replace` publishes the window. The map's publication orders that write before any
reader or adder that observes the window, so the fresh install needs no post-publication
`compareAndExchange`, and a concurrent adder finds the count already in place and accumulates on
it. The admitting call returns the `delta` it installed: the add is linearizable at the
publication, and a concurrent batch added afterwards may be included in another reader's sum
without making this call's answer wrong. The previous shape published an all-zero ring, then
called the CAS-based `addToSlot` for the slot its own thread had just created, and walked
`windowSize + 1` slots to re-derive a sum that was exactly the count it had just written. The
constructor call now removes that CAS, the 17-slot walk and the two post-publication `lastSlice`
reads from every new-key install.

| per fresh install (16-slice window at measurement time) | before | after |
| ------------------------------------------------------- | ------ | ----- |
| first-slot `compareAndExchange`                         | 1      | 0     |
| post-publication `lastSlice` volatile reads             | 2      | 0     |
| opaque slot loads (`addToSlot` 1 + `sumRange` 17)       | 18     | 0     |

The shape was checked with a Python differential model across `windowSize` 1, 2, 16 and 64, 20,000
random steps per size (negative, zero and positive slices, late writes, `Integer.MAX_VALUE`
saturation and eviction). The returned sum matched the previous implementation in every step, and
all 12,451 fresh window installs skipped the post-publication CAS and the ring walk. A resident
same-slice add reads
`lastSlice` once for the gate and once for the sum instead of three times, because the
CAS-advance path returns the slice it just wrote. Owner:
`SlidingWindowDetector.KeyWindow`, `SlidingWindowDetector.admitAndRecord`.

**A slice number of zero is a real coordinate.** The window is created with
`lastSlice = now / sliceMs`, so zero — a test clock or a negative `nanoTime` origin — is a previous
write, not "never written". Only the `Long.MIN_VALUE` tombstone is special: no timestamp this
process can observe divides down to it, so it is distinguishable from every real slice. A negative
slice is a real coordinate too, so every comparison is between two absolute slice numbers, not a
truncated elapsed-time quotient: slices `-2` and `0` are two slices apart. Owner:
`SlidingWindowDetector`.

**The slice-gated fast path reads `lastSlice` once and accepts one bounded loss.** The fast path
reads `lastSlice` once to choose between the fast add and the CAS advance, then writes its own
slice. An eviction that tombstones the entry between that read and the slot CAS loses this batch.
The evictor can only target a window its later clock already sees as idle: the default retention is
minutes and a positive value is validated at or above the window, while the capacity sample uses the
window itself. The lost batch is therefore outside every readable range and would not change a sum
even if it were re-admitted; the next report recreates the window through the admission gate. The
previous shape re-read `lastSlice` after the add gate and rebuilt an observed tombstone; that
recovered only the same outside-window batch while putting a second volatile read on every resident
add. An explicit `retention: 0` reduces the idle bound to one slice and widens the race to a batch
still inside the summation range, which is the operator's explicit memory bound and still only one
lost batch. Closing the remaining window entirely would require the add under a per-key lock
(and, for a replacement, the bin lock), exactly the cost the fast path removes. The batch is a
statistical sample, so one lost batch does not move a threshold. Owner:
`SlidingWindowDetector.recordCount`.

**One packed slot carries the count and its absolute slice.** A slot is a `long`: high 32 bits are
the low bits of the slice that wrote it (the tag), low 32 bits the saturating count. The tag is what
lets the add stay lock-free. A writer can sample slice `s`, stall through a later writer's
advance and full rotation, and then land in the slot slice `s + 2 * windowSize` reuses; without a
tag that stale count would be summed as current traffic two windows later. With the tag, the reader
checks the slice it expects and ignores the slot, and the later writer observes the old tag and
starts its count at zero. The stalled writer's CAS retry is the mirror case: when the witness tag is
ahead of its own slice, the slot has already been reused by a newer rotation, so the add drops
itself instead of replacing the newer count — its own slice is outside every reader's range, so
nothing visible is lost, while overwriting would erase a write the current window still sums. A slot
already saturated at `Integer.MAX_VALUE` for the caller's own slice returns before the CAS: the
packed word would be identical, and under a super-hot key every consumer thread would otherwise
contend for the same cache line only to write it back. The tag aliases only after `2^32` slices
(about 49.7 days at 1 ms), but the signed 32-bit difference cannot distinguish a newer rotation
from a tag written between `2^31` and `2^32` slices ago — both subtract to a positive "ahead". The
add resolves the ambiguity on its cold path with the window's 64-bit `lastSlice`: a newer rotation
is at least `2 * windowSize` slices ahead and its writer advanced `lastSlice` before the slot CAS,
while an add that observes `lastSlice - addSlice <= windowSize` proves no newer rotation can have
reused the slot and replaces the half-cycle-old tag from zero. An acquire fence after the slot read
makes the advanced `lastSlice` visible. Without it, a long-lived key whose slot went untouched for
`2^31` slices (about 24.85 days at 1 ms) dropped every write to that slot for the next `2^31`
slices, so its window sum ran low and a hot key could stay unpromoted or be cooled while live. The
doubled ring already guarantees a live slot is not reused inside the `windowSize + 1` summation
range. A parallel tag array would need two independent
updates, so the packed word is the smaller and the atomic shape. Owner: `SlidingWindowDetector`.

**The window slots use opaque access outside the atomic add.** A slice is an independent
statistical counter: the summation needs per-slot atomicity and coherence, not a happens-before
edge between slots. Volatile mode paid an acquire barrier per slot on ARM64; opaque reads keep the
same single-slot guarantee, and a summation that races an add sees either value — exactly the
statistical tolerance the window already documents. The add keeps a CAS loop because the tag and
the count must change together and a `getAndAdd` followed by a MAX repair is not atomic: a
concurrent adder can observe the wrapped value before the repair lands. The slot starts at zero and
every write is positive, so only the upper bound is clamped; `compareAndExchange` returns the value
it observed, so a lost race reuses the witness instead of issuing another volatile read. The write
summation walks `windowSize + 1` slots and includes a slot only when its tag matches the slice it
would represent; the walk runs forward from the oldest slice in at most two contiguous runs, so the
hardware prefetcher sees ascending indexes and the loop pays no per-slot mask. A read-only sum ends
at the key's last write and drops the empty slices after it, so it walks at most that same span and
never the silence that separates the key from now. The read
samples the clock before reading `lastSlice`: a write that lands after that sample makes the range
end at the newer write, while the reverse order could pair an old slice with a new clock reading and
return zero for a key still receiving traffic. Owner: `SlidingWindowDetector`.

**The window stores the absolute slice, and the report batch samples the clock once.** `KeyWindow`
holds `volatile long lastSlice` instead of a millisecond timestamp. `ReportConsumer` samples
`TimeSource.monotonicMillis()` once per message and derives the slice from it once;
`DetectionPipeline` passes only that slice to `addCountAtSlice`/`recordCountAtSlice`, so a 500-key
batch pays one clock read and one `floorDiv`, not 500 of each. A promotion is the exception: its
instant is sampled inside `HotKeyRegistry.promoteLocked` under the stripe lock, because the entry's
lifetime and first cool-down deadline must start at the transition, not at the batch sample. Every
later comparison is integer arithmetic on the slice number:
`lastSlice < nowSlice` is the fast-path gate, `nowSlice & lengthMask` is the add index, `nowSlice -
lastSlice > windowSize` is the idle test, and the sum compares each slot's tag with the absolute
slice it expects. `evictStale(staleAfterMs)` converts the duration once per scan
(`max(1, staleAfterMs / sliceMs)`) and the scan itself only subtracts; the retention is therefore
quantized to whole slices, at most one slice early or late, while every real retention (minutes) is
orders of magnitude larger. The cap-relief scan calls `evictIdle()` instead of converting a duration: it uses
the same slice-aligned idle predicate as the read path and the capacity sampler, so a guard slice a
reader still covers is never reclaimed. The batch sample may be older than a concurrent adder's
sample; the add keeps its own slice tag, and an add that fell behind the whole window is dropped
rather than moved onto the newest slice. Floor division, not truncation, keeps a timestamp before zero
in its own slice: `-1` and `-101` are two slices apart at `sliceMs = 100`, not one. Every write
walks the `windowSize + 1` slots; the ring is too short for a cached sum to be worth the staleness
it would introduce. The write API takes a positive count: `ReportConsumer` drops a non-positive
report at the ingest boundary, `DetectionPipeline` calls with the count it passed that gate, and a
read is `windowSum`, so the detector carries no second check. `evictStale` floors the quantized bound
at one slice instead of using the raw quotient: the floor gives a report sampled in the previous
slice one boundary of grace, where a zero bound would reclaim that window before its in-flight add
lands, and a negative duration quantizes to the same floor rather than to a bound that matches every
live window. The previous shape used the raw quotient, so `evictStale(0)` evicted on the very next
boundary. A slot starts empty, every write is positive, and an overflowing add saturates at
`Integer.MAX_VALUE` — that invariant is what the slot's all-zero word relies on to mean "unwritten".
Owner: `SlidingWindowDetector`, `DetectionPipeline`, `ReportConsumer`.

**The failure this closes (a backdated promotion).** Carrying the batch instant into `promote`
started an entry's `COOL_FOR_EXPIRE` lifetime at the beginning of the batch walk. A large batch or a
GC pause between that sample and the transition shortened the lifetime by the pause; once the pause
exceeded `coolAfter` (validated at one second minimum), `entry.nextCheckAt` was already past, the
wheel fired on its next advance, released the seat and produced a newer COOL before the older HOT
had even been submitted. The App then saw a COOL with no matching HOT, and the promotion was
suppressed as stale. The instant is now sampled in `promoteLocked`, so the entry's lifetime begins
where its version does. Owner: `HotKeyRegistry.promoteLocked`, `DetectionPipeline.onReport`.

**The failure this closes (expired traffic moved to the newest slice).** `recordCount` used to take
`max(nowSlice, window.lastSlice)` as the write slice. A thread that sampled an old slice and then
stalled past the window had its count injected into the current newest slice, inflating the QPS the
rules saw and keeping a dead key's window fresh. The add now writes its real slice when it is still
inside the window and drops itself when it is not; the stored tag already handles a recycled slot,
and `addCountAtSlice` still sums to the later of the two slices so a concurrent advance is reflected.
Owner: `SlidingWindowDetector.recordCount`.

**The detection endpoint's optional parameter keeps `org.springframework.lang.Nullable`.** Every
other type in the Worker is annotated with JSpecify, and the endpoint's `key` is the one exception
that must stay on the framework annotation: on Spring Boot 3.x, Actuator decides whether an
`@ReadOperation` parameter is optional by looking for `org.springframework.lang.Nullable`, and it
does not recognise the JSpecify annotation. Boot 4.0 removes that support in the other direction —
its release notes and migration guide accept `OptionalParameter` or `org.jspecify.annotations.Nullable`
and no longer honour `org.springframework.lang.Nullable` — so the annotation follows the runtime the
module is built against (`spring-boot-dependencies` 3.5.x here), and a migration is a Boot-4 upgrade
step, not a local cleanup. The failure this prevents is a diagnosis-by-null: with the wrong
annotation a parameterless `GET` looks optional in the source, and Actuator treats it as required at
runtime, so every no-argument scrape fails with a missing-parameter error and the class still
compiles. Owner: `ZetaWorkerEndpoint.info`.

**Window inflation always migrates the inline count.** `inflate` writes the frozen single-slice
count into its tagged ring slot whether or not the window has already advanced past that slice. The
tag alone keeps an out-of-range slot out of every newer range, so writing it is safe; skipping it
was not. The failure this closes: a concurrent writer advanced `lastSlice` past the single slice
while a COOL_FOR_LOW_QPS reader still held the older value, the migration was skipped as
unreachable, and the reader summed an empty range — zero QPS for a key that had never stopped
receiving traffic, which is the one input a COOL decision must not get wrong. Owner:
`SlidingWindowDetector.inflate`.

**The detector reuses its candidate window when an evicted mapping loses the replace race.** A
fresh window that was never published is passed to both `putIfAbsent` and `replace`, and a HOT
snapshot chunk buffer is cleared and reused after `HotSnapshot` copies its entries, so neither path
allocates per retry or per chunk.

**Measured layout (`SlidingWindowDetector.KeyWindow`).** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding                             |
| ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | ------------------------------------------------- |
| `-XX:+UseCompressedOops` (ref 4 B) |                32 |         12 |                 0 |                0 | `slices@12(4), lastSlice@16(8), singleSlot@24(8)` |
| `-XX:-UseCompressedOops` (ref 8 B) |                40 |         12 |      4 (`12..16`) |                0 | `lastSlice@16(8), singleSlot@24(8), slices@32(8)` |

Compressed oops packs `slices` into the 4 B header hole (32 B, zero waste); uncompressed oops leaves a 4 B internal gap at `12..16` and puts `slices` at `32` (40 B).

## Worker cooling

**The schedule is a hierarchical timer wheel whose node is the HOT entry.** Five levels of
`64 / 64 / 32 / 4 / 1` buckets with spans of `1 ms / 64 ms / 4096 ms / 131072 ms / 524288 ms`
(the bucket layout follows Caffeine's `TimerWheel`, in milliseconds because the Worker's clocks and
the `cooling.lateness` metric are millisecond-based). Placement uses the XOR prefix of the deadline
and the wheel clock: a deadline goes to the finest level whose enclosing span differs from the
current clock's. Every level therefore holds a disjoint, strictly later span than the level below,
so the first occupied bucket in level order is the earliest, and a cascade can only descend. When
that bucket's turn arrives, still-future entries move into a finer level, so the last hop always
lands on the 1 ms bucket and fires on the exact millisecond. A deadline beyond the horizon stays in
the top bucket and is re-evaluated on its rare rotations, which covers hour-scale `cool-after`
values without another level. Each level's `occupied` word is conservative in the useful direction:
a bit is set only when a deadline lands in that slot and cleared by the cascade that scans it, and a
node that leaves early only leaves a stale bit behind. `advance` therefore skips a level whose word
is zero — the cascade could only clear bits that are already clear — and `cascade` skips any slot
whose bit is `0` before dereferencing `buckets[slot]` / `wheelNext` or clearing the bit, avoiding
walks over empty sentinels on idle wake-ups and sparse cascades. Owner: `TimerWheel`.

**The wheel adds no per-seat object and no deadline field.** The node is the `HE`: two
references and one `int` link state, with `nextCheckAt` reused as the timer's variable time and the
field that held the validation token reused as the link state. The wheel's two links and state word
grew the entry by sixteen bytes. The `int` state word fills the object header's padding, so only
the two links add size. Removing that `int` would not give the four bytes back — the JVM
would insert the same alignment padding before the first `long` — while the link state would share
a word with `belowSince` and make a stripe-lock write and the owner's unlocked hand-off contend on
one CAS. The
value-based `CoolCheck` (32 B) and its queue reference slot (4–8 B) disappear, so the per-seat
footprint drops by roughly 30 B and a re-arm allocates nothing. One entry holds at most one scheduled check — a re-arm moves the node, a cool-down unlinks
it — so the queue's cap, depth counter, rejection metric and stale-check amplification all disappear
with it. Owner: `HE`, `TimerWheel`.

**Measured layout (`HE`).** Windows 11 (`10.0.29728`, `AMD64`), JDK `21.0.11+9-LTS-211` (HotSpot 64-bit, mixed mode, sharing; default VM flags aside from explicit oops mode), JOL 0.17 `ObjectLayoutAudit` over `benchmark/target/benchmarks.jar`:

| Mode                               | Instance Size (B) | Header (B) | Internal Gaps (B) | External Gap (B) | Key Offsets / Padding                                                                                                                                |
| ---------------------------------- | ----------------: | ---------: | ----------------: | ---------------: | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `-XX:+UseCompressedOops` (ref 4 B) |                64 |         12 |                 0 |                0 | `wheelState@12(4), promotedAt@16(8), version@24(8), nextCheckAt@32(8), belowSince@40(8), binding@48(4), key@52(4), wheelPrev@56(4), wheelNext@60(4)` |
| `-XX:-UseCompressedOops` (ref 8 B) |                80 |         12 |                 0 |                0 | `wheelState@12(4), promotedAt@16(8), version@24(8), nextCheckAt@32(8), belowSince@40(8), binding@48(8), key@56(8), wheelPrev@64(8), wheelNext@72(8)` |

`HE` has zero internal or external waste in both modes: `wheelState` fills the 4 B header hole, and the four references widen cleanly from 16 B (`48..64`, one exact 64 B cache line) to 32 B (`48..80`).

**Zero-byte `HE.REPLAY_HOLD` sentinel, graduation, and leak-free `replayHoldCount`.** Predictive
replay entries must stay hot for `replay-hold` (`1s..24h`) without cooling on zero-hit ticks, yet
adding a `boolean` field to `HE` would inflate every hot key by +8 B (+12.5%) and break the 0/0 gap
layout. `HE.REPLAY_HOLD = Long.MIN_VALUE + 1L` reuses `HE.belowSince` (outside every monotonic
instant, alongside `RETIRED = Long.MIN_VALUE` and `NOT_BELOW = Long.MAX_VALUE`), and
`HE.belowSince()` folds both internal sentinels to `NOT_BELOW` while `HE.isReplayHold()` tests the
raw word. `HotKeyRegistry.promoteReplay` schedules `nextCheckAt = saturatedAdd(now, holdMs)`, leaves
organic `rejected` untouched, and calls `binding.recordPromotion()` to preserve
`promotions == cools + aborts + active`. At hold expiry in `HotKeyRegistry.evaluate`: `LOW_QPS`
rules graduate seamlessly when `!rule.belowCoolBand(currentSum, ruleTotal)` (zero COOL/HOT blip)
and otherwise cool immediately with `CoolReason.REPLAY_EXPIRE`; `EXPIRE` rules graduate into one
normal `cool-after` cycle using **2-arg** `rule.eligible(currentSum, ruleTotal)` intentionally
excluding `surgeRatio`, because steady peak traffic arriving during the hold has already raised
the EWMA baseline and re-checking surge would falsely expire live hotspots. `HotKeyRegistry` tracks
`AtomicInteger replayHoldCount`, incremented in `promoteReplayLocked`, decremented in
`removeAndRelease` by checking `entry.isReplayHold()` **before** `entry.retire()`, and decremented
on graduation — closing the concrete failure where an `UNDELIVERED` abort or expiry overwrote
`belowSince = RETIRED` first and permanently leaked `zeta.worker.replay.holding`. Owner: `HE`,
`HotKeyRegistry`.

**Organic-only atomic hotspot snapshots and paced shard-scoped replay (`worker/snapshot`).**
`worker.snapshot` stays strictly acyclic (depending only on `worker.detection`, `worker.metrics`,
`common`, JDK, and Jackson) and uses `HotspotSnapshot` v1 JSON (`4 MiB` byte cap before parse,
tenant `appName` check, `CacheKeysPolicy.invalidCacheKey` filtering, highest-`windowSum` dedup) for
both atomic local-file persistence (`.zeta-snapshot-*.tmp` → `FileChannel.force(true)` →
`ATOMIC_MOVE` with `REPLACE_EXISTING` fallback + best-effort dir fsync under
`zeta-snapshot-<safeWorkerId>-<safeTenant>.json` derived from normalized `epoch-file` parent or
`java.io.tmpdir`) and token-verified `/actuator/zeta/snapshot` (`GET` returns redacted status only,
never raw keys). `SnapshotStore.capture` explicitly skips `entry.isReplayHold()` entries and
auto-exports skip empty sets — closing two concrete failures: re-exporting un-graduated replay
holds refreshing `exportedAtMs` to make dead keys immortal across restarts, and idle overnight
restarts overwriting yesterday's peak snapshot. `HotspotReplayer` paces promotions on
`workerSweepScheduler` every `100ms` with exact integer tenths accumulation (`tokenTenths += rate`),
avoids floating-point drift on low rates (e.g. `1..5 keys/s`), filters multi-worker ownership via
`ConsistentHashRing(ZetaClusterProperties.RING_VIRTUAL_NODES)` (`500`, never hardcoded `150`), and
gates startup replay through idempotent `triggerStartupReplayIfReady()` requiring
`active && sessions > 0`. Periodic snapshot export (`FileChannel.force(true)` and best-effort dir
fsync) runs on the single `workerSweepScheduler` thread alongside replay ticks and shadow sweeps,
which keeps default `1000`-entry exports off an extra executor thread. `WorkerGracefulShutdown.stop()` cancels replays on draining, runs
`onShutdownExport` outside `lock` and **after** `onDraining`, and subtracts export elapsed time
from `drainDelayMs` so fsync never delays `DRAINING` heartbeats or inflates shutdown latency.
Owner: `HotspotSnapshot`, `SnapshotStore`, `HotspotReplayer`, `ZetaWorkerEndpoint`,
`WorkerGracefulShutdown`.

**The wheel state is written under the wheel lock, except the registry's hand-off.** `schedule`,
`reschedule` and `deschedule` move the node and set its state under the wheel lock; `advance`
marks a due node `DETACHED` while it moves it to the pending list. `scheduledCount` is
`@GuardedBy("lock")`, updated under the lock via `VarHandle.setRelease` and read lock-free via
`VarHandle.getAcquire` instead of a non-atomic `volatile` read-modify-write, preventing
lost-update findings under static analysis without adding an `AtomicInteger` or extra RMW inside
the lock. `pollDetached` only unlinks the
node from the owner's private batch and leaves it `DETACHED`; `HotKeyRegistry.evaluate` clears it
to `UNSCHEDULED` under the key's stripe lock before it evaluates or re-arms the entry. The field is
`volatile` so that one-way transition is published to a concurrent `reschedule`/`deschedule` that
reads it under the wheel lock. Every consumer of the state also holds the key's stripe lock (the
evaluation, cool and abort paths), and the batch is owned by the advancing thread, so the node's
links are never read by another thread while the hand-off runs. That stripe ownership is also what
lets `deschedule` check the volatile state before taking the wheel lock: the only paths that set
`SCHEDULED` run under the same stripe, so an entry seen unscheduled cannot become scheduled before
the lock is taken. A fired entry still reads as `DETACHED` after the poll, so a concurrent repair
defers to the owner and does not count it as repaired; the evaluation then clears the state and the
common cool-down path returns without acquiring the wheel lock; the in-lock check remains
authoritative. Owner: `HE`, `TimerWheel`, `HotKeyRegistry.evaluate`.

**The failure this closes (repair stealing the hand-off).** `pollDetached` used to clear the node to
`UNSCHEDULED` before the registry took the stripe lock. A repair that acquired the stripe in that
window saw an unscheduled node, re-linked it into `pending`, and marked it `DETACHED` again; the
owner's evaluation then set the fresh deadline, called `reschedule`, and the `DETACHED` check
skipped the link. The node sat in `pending` with a future deadline, producing a spurious wake and a
second evaluation instead of one scheduled check. Keeping the hand-off `DETACHED` until the stripe
lock makes the two writers serial: repair either sees the detached node and defers, or runs before
the poll. Owner: `TimerWheel.pollDetached`, `HotKeyRegistry.evaluate`, `HotKeyRegistry.repair`.

**A stripe lock may take its wheel's lock; the wheel never takes a stripe lock.** Scheduling,
re-arming and descheduling happen inside the stripe section (stripe → wheel). `advance` detaches due
entries under the wheel lock and the owning thread evaluates them after releasing it, so the wheel
lock is never held while a stripe lock is taken. A detached entry is `DETACHED`: a concurrent
re-arm is deferred (the owner re-evaluates it and links the fresh deadline), and a concurrent
cool-down is discarded by the map identity check. Owner: `HotKeyRegistry`, `TimerWheel`.

**The wheels are striped by key, one advancing thread each.** A wheel's links and clock are
single-owner by construction, so `CoolingWheels(count)` sizes a striped set of independent
wheels rather than a pool of pollers: a key is assigned by its hash, and different wheels advance
in parallel with no shared queue. Each wheel also owns its wakeup semaphore, released when a
schedule lands earlier than the thread's current sleep. The wait drains the permits under the wheel
lock before computing the next delay: a permit released while the owner was awake is already
reflected in that delay, and consuming it would only return immediately and burn a loop iteration.
A schedule arriving after the drain releases a fresh permit, so nothing is lost. Owner:
`CoolingWheels`, `CoolingScheduler`.

**The wheel count is a power of two, so a stripe belongs to one wheel.** The registry's stripe array
is a power of two of at least 256 entries, and both the stripe and the wheel are selected from the
low bits of the same spread hash. With a power-of-two wheel count the wheel index equals
`stripeIndex & (wheelCount - 1)`, so the stripes are partitioned by wheel: two cooling threads never
wait on the same lock, and a key's placement is consistent for the wheel that advances it and the
stripe that evaluates it. A configured count that is not a power of two is aligned up at startup with
a WARN (`3 → 4`, `100 → 128`), and the selection becomes a mask instead of the modulo the old code
used.

The failure this prevents is cross-wheel lock contention. With `threads: 3` the modulo residue had no
relationship to the stripe's low bits, so the three cooling threads' keys were spread over the whole
256-stripe array and two threads regularly serialized on the same stripe — exactly the lock the other
wheel's evaluation needed while it held an entry's stripe for the LOW_QPS window read and the re-arm.
Owner: `CoolingWheels`, `DetectionSettings`.

**A cooling check samples the clock once and reuses its wheel.** The evaluation reads the monotonic
clock for the deadline comparison and the lateness metric, and the LOW_QPS probe used to read it a
second time inside `windowSum`: two samples can land in different slices, so the check judged a window
that the deadline never described, and it also re-selected the wheel from the key hash although the
owner already held the wheel that fired the entry. The probe now takes the evaluation instant
(`windowSumAt(key, now)`), and the owner passes its wheel (`evaluate(entry, wheel)`). The dwell start
is written only when it changes, so the steady-state `QPS_RECOVERED` re-arm no longer issues a
volatile store and its fence for a value that already equals `NOT_BELOW`. Owner:
`HotKeyRegistry.evaluate`, `HotKeyRegistry.rearmNextProbe`, `CoolingScheduler`.

**The seat check runs before the stripe lock.** A promotion whose seat table is full cannot succeed,
so the refusal is decided on `Semaphore.availablePermits()` — one volatile read — before the key's
stripe is taken, and only the rejection counter is updated. The failure this prevents is a lock
convoy at the cap: every report thread of a heat wave queued on the stripes the cooling thread needed
to release those seats, so the recovery was delayed by exactly the traffic it was recovering from.
A key that is already hot is not counted as rejected, matching the in-lock path. Owner:
`HotKeyRegistry.promote`.

**A wake signal is a state, not a count.** `wakeAtMs` is `Long.MIN_VALUE` while the owner is awake
(or a signal is already pending), the current sleep target while it sleeps, and `Long.MAX_VALUE`
when the wheel is idle. Zero and negative monotonic instants are real — `TimeSource` is allowed to
sit below zero, and the wheel's own tests pin that — so the awake sentinel lies outside the clock
domain instead of colliding with a valid deadline. `advance` sets it to `Long.MIN_VALUE` as soon as
the owner takes over, and every schedule that would have released the semaphore first checks that
word. A mass-heat burst therefore collapses to one release: the first schedule releases and
publishes the sentinel, and the rest leave the permit alone instead of paying a CAS that the
owner's next `drainPermits` would throw away. The sentinel also covers the window between
`advance` and `awaitNext`, where the owner is about to recompute its target anyway.
Owner: `TimerWheel`.

**The failure this closes (negative sleep target).** The awake sentinel was `0`, and
`wakeIfAsleep` released only when `wakeAtMs > 0`. A wheel sleeping toward a negative deadline — a
valid monotonic instant before the epoch — therefore ignored a schedule for an earlier entry: the
entry was linked into the wheel, but the owner stayed parked until the old deadline. The check ran
late by up to the previous sleep, not at its scheduled millisecond. `Long.MIN_VALUE` cannot be a
clock instant, so the state test no longer overlaps the value domain. Owner: `TimerWheel`.

**The sleep is calibrated after the batch.** `advance` samples the wheel clock before the due
entries are evaluated, so `nextDelay` is relative to the batch start. `awaitNext` converts that
delay to a real deadline and sleeps only the remaining wall time; sleeping the full delay from the
later instant added the batch's evaluation time to every wait, and `wakeAtMs` described an instant
later than the actual wake, hiding a schedule that landed between them. The sleep target and the
wake state remain the same word. Owner: `TimerWheel`.

**A cascade starts after the previous tick.** On levels 0–3, the slot the previous advance stopped
on was consumed then and is empty by construction: `bucketIndex` never places a deadline in the
slot the wheel is currently consuming. Re-scanning it only pays a sentinel transfer, so the loop
starts at `previousTicks + 1` and scans `min(delta, buckets.length)` slots. Level 4 has one bucket,
so the mask wraps the start to 0 and its single slot is scanned. Owner: `TimerWheel`.

**Occupied bucket bits replace the per-level sentinel walk.** Each level has at most 64 buckets, so
one `long` per level records which slots hold a list. A link sets its bit; a cascade clears the bit
of the bucket it drains; an unlink cannot cheaply reach its bucket, so its bit is cleared lazily by
`nextDelay` when the sentinel is found empty. Because a level never sets a bit at or above its
bucket count, the search is two trailing-zero counts — slots from the current one to the end, then
the wrap to the head — with no mask and no `length == 64` special case. The stale bit is a bounded,
self-healing cost, while a missing bit would hide a deadline, which is why clearing is conservative.
`nextDelay` therefore finds the first occupied slot from the current tick without a pointer walk
over the empty buckets. Owner: `TimerWheel`.

**One wheel lock per due batch.** `advance` moves every due entry into `pending` under the wheel
lock and then appends `pending` to the tail of the owner's private `draining` list (a
`list_splice_tail_init`-shaped append, six reference writes and a sentinel reset). The advancing
thread drains `draining` without the lock: those nodes are `DETACHED`, so a concurrent re-arm or cool
leaves their links alone, and only the owner traverses them. A burst of N due checks therefore pays
one lock acquisition instead of N+1. Appending rather than swapping is what keeps a batch an
evaluation failed to finish at the head: the next advance's entries land behind it in arrival order,
so the following poll drains the remainder and the fresh entries in one traversal instead of
bouncing the remainder back through `pending` for an extra round. `nextDelay` returns zero while
either list is non-empty, so the owner retries an unfinished batch before sleeping toward the next
bucket; without that check, a batch left by a failed evaluation could sleep until the next occupied
bucket, or indefinitely with an otherwise empty wheel. The cascade itself resets the drained
bucket's sentinel and walks
the forward chain once, re-linking each node directly: no
scratch list, no `transfer`, and no per-node `unlink` whose four pointer writes would be overwritten
by the re-link immediately afterwards. Owner: `TimerWheel`, `CoolingScheduler`.

**The startup projection warns at 200,000 cool-down checks per second per wheel.** A wheel insert and fire is O(1) and allocation-free; the per-check cost is the registry evaluation plus the wheel link. At 200k checks/s one wheel still spends only a few percent of a core, so crossing the projection means the deployment is an order of magnitude beyond the design point, not that the wheel is full. `DetectionSettings.warn` divides `max-hot-keys` by the LOW_QPS check interval to project checks/s and compares it with `200_000 × coolingThreads`; the warning names the cooling wheel thread count as the remedy. Without the warning, a configuration that projects millions of checks/s silently saturates the wheel owners' cores, delays cool-downs, and lets hot keys outlive their window until the App's hard TTL. Owner: `DetectionSettings.warn`.

**A due check fires on its millisecond, and the removed machinery is the reason to use the wheel.**
Setup: scratch benchmark on JDK 26 with Epsilon GC, 10k / 100k hot keys re-armed every second,
1 ms simulated clock, comparing the production `TimerWheel` linked against worker classes against
`DelayQueue<CoolCheck>` and an intrusive indexed heap.

| Structure               | Reported Cost (fire+re-arm) | Allocation / Op | Notes                                     |
| ----------------------- | --------------------------: | --------------: | ----------------------------------------- |
| `TimerWheel` (shipped)  |                      ~50 ns |             0 B | No check object, heap, cap, or stale path |
| `DelayQueue<CoolCheck>` |                     ~150 ns |            40 B | Allocates wrapper node per schedule       |
| Intrusive indexed heap  |       ~137 ns (at 10k keys) |               — | Cost grows with seat count                |

At the default 10k checks/s all three are below 0.2 % of one core, so the choice is not the constant
factor: the wheel deletes the check value, the queue heap, the admission cap and the stale-check
path, and its cost does not grow with the seat count. Owner: `TimerWheel`.

**A stop is recorded even when no thread was started.** `CoolingScheduler.shutdown()` used to return
early on an empty thread list — the state `@PreDestroy` sees when a context fails while
initializing — without setting `stopped`, so a later `start()` launched wheel owners into a context
that was already closing: the wheels advance over a registry whose dispatcher has drained, and every
COOL they submit is dropped as submitted after shutdown. The stop now sets both flags before the
empty check and clears the thread list in the same critical section that snapshots it, so a
terminated context is permanently stopped and the finished threads are not retained for the life of
the process. Owner: `CoolingScheduler.shutdown`.

## Decision delivery

### Lanes, snapshots and diff checks

**Each lane is a strict single-consumer queue with one look-ahead slot.** Only the drain thread
removes items, and it removes each one exactly once: `poll` takes the head into the lane's own slot,
and the terminal classification and the send both reuse that slot, so a decision costs one
`ArrayBlockingQueue` lock acquisition instead of a `peek` followed by a `poll`, and a terminal head
leaves by consuming the slot instead of searching the queue for it. A parked drain reads the slot
directly and hands any new head to the next round, so it never runs a second classification on an
item the previous round just judged. The only remaining
queue search — a submission that withdrew its own item after `running` flipped — is gone too: the
submitter claims the item and counts the drop, and the drain recognises the owned item in O(1). The
depth gauges count the slot, so a starved lane that holds a decision still reports one pending.

The failure this prevents is contention and a stall on the only thread that sends. Every peek and
poll takes the queue's global lock, which the report threads and the cooling threads also take on
every submission: a queue of 10,000 items with a token-starved head paid two to three acquisitions per
decision, and a shutdown withdrawal scanned the whole queue under that lock. The slot also carries one
deliberate capacity consequence: a saturated lane holds `capacity + 1` items, the extra one being the
head the drain is currently judging. Owner: `DecisionDispatcher.Lane`, `DecisionDispatcher.drain`.

**A lane starts with one second of its rate budget.** The token bucket used to start empty, so a
deployment configured for a handful of broadcasts per second held its first decisions for up to a
full refill period — the promotion that makes a key hot, delayed by the very rate limit meant to
shape steady-state traffic. Initializing the bucket at `min(rate, burst)` spends exactly the budget a
steady-state bucket would hold after one second and leaves the sustained rate unchanged; shutdown
still spends only the tokens that exist when it begins. Owner: `DecisionDispatcher.drainLoop`.

**A session starts from the Worker's state, not from the next decision.** A decision is broadcast
once and never retried, so an instance that was not connected at that instant never learns it: a Pod
added by the autoscaler and an instance reconnecting after a blip both ran with an empty lease table
while the Worker stayed on the already-hot fast path for the whole lease — hours, under
`COOL_FOR_LOW_QPS`. Refreshing the set on a timer would answer that with steady traffic proportional
to the hot set. The Worker therefore pushes the set to a session the moment its downlink opens: one
heartbeat first (a grant from an incarnation the receiver has not recorded is dropped as dead), then
the HOT set in chunks whose estimated entries stay at most 48 KiB.

The chunk size is counted in exact **UTF-8 bytes**, `ByteWriter.utf8Length(key) + 13`, not UTF-16
chars. A CJK key is three bytes per char on the wire, so the old `key.length() + 9` estimate let a
nominal 48 KiB chunk grow to almost 144 KiB; the `+ 13` is the entry's five-byte length varint and
eight-byte version. The entry size alone is still not a frame bound: the chunk budget is the smaller of 48 KiB and
`zeta.transport.max-frame-size` **minus the fixed frame header**
(`41 + ByteWriter.utf8Length(identity.nodeId())`; wire `v9` dropped per-frame `appName`), because
the transport limits the whole frame, not its payload. A single
key whose real encoding exceeds that budget cannot be published in any frame; it is skipped and logged
rather than sent in a frame the peer must refuse. A configuration whose frame limit leaves no room
for even the snapshot header fails in the constructor instead of publishing an empty snapshot on
every connect while logging one WARN per hot key. The failure this closes is a reconnect loop, not one
lost frame: a snapshot over `zeta.transport.max-frame-size` is answered with `RESOURCE_EXHAUSTED`,
which resets the whole stream pair, and the reconnect produces the same oversize snapshot — every
heartbeat, decision and sync frame on that link stops with it. Owner: `HotSnapshotPublisher`.

**One reconnect burst shares one snapshot walk and groups chunk encoding by subscription.**
`HotSnapshotPublisher.publishAll(List<FrameSender.Target>)` (single-target `publish` delegates to
it; `SessionRegistry.Session` implements `FrameSender.Target` directly, avoiding wrapper allocation
and keeping identity deduplication exact across session open + widen events)
deduplicates identical targets and groups them by canonical `PrefixSubscription` (fast-pathing
wildcard-only batches without allocating a `LinkedHashMap`, and short-circuiting
`PrefixSubscription.NONE` to one empty last chunk without walking `hotEntries()`).
`DecisionDispatcher` drains snapshot targets in batches of at most `SNAPSHOT_BATCH_LIMIT = 64` and
invokes the batch publisher once per round. `publishAll` walks `HotKeyRegistry` once (one `nowMs`,
one `fenceVersion`, one `publishedHotVersion` per entry), builds filtered chunks per distinct
subscription group, and delivers chunks directly through each session's `DeliveryShard` (bypassing
`SubscriptionBucket` so `moveSession` cannot split chunks `0..k`). `HotSnapshot` header no longer
carries `appName` (`v9`), reducing frame overhead. Difference-revoke on the App stays exact because
an App only ever holds leases matching its subscription (and live updates are additive-only). A
session that refuses a chunk aborts only its own sequence and logs one warning. Owner:
`HotSnapshotPublisher.publishAll`, `DecisionDispatcher`, `SessionRegistry`,
`WorkerAutoConfiguration`.

**A snapshot publishes only decisions that reached the wire.** A lease carries no expiry, so an entry
the funnel has not accepted yet — the HOT is still queued, or the lane was full and `abort` removed the
promotion without broadcasting anything — would leave the connecting App permanently hot for a key the
Worker no longer holds: no COOL is ever sent for a promotion that never reached the cluster. The walk
therefore asks the accepted ledger for each entry (`publishedHotVersion`): an accepted HOT at or above
the entry's version is published at the entry's own version, an entry folded into the last send by the
100 ms same-type debounce is published at that accepted version, and anything else is skipped. The
decision the funnel then elides changes nothing, so the snapshot and the wire state agree. The read
needs no lock because it runs on the same drain thread that sends the decisions. Owner:
`HotSnapshotPublisher.publish`, `WorkerBroadcaster.publishedHotVersion`.

Two facts make the receiver's difference check safe. **It only runs on a complete sequence**: chunks
carry `(snapshotId, chunkIndex, lastChunk)`, a partial or out-of-order sequence grants what it
received and revokes nothing, because the keys of a lost chunk would otherwise be ended as absent.
**And the walk is produced on the decision drain thread**, which is what makes the fence exact:
`HotKeyRegistry.promote` allocates the version _before_ it publishes the entry, so an entry the walk
missed always owns a version above the `fenceVersion` read just before the walk, and a revocation is
limited to leases at or below that fence. Sampling on a gRPC thread instead let a HOT be sent between
two chunks of the snapshot that described it, and the following chunk then revoked the grant it had
just missed.

The revocation tombstone is written at the lease's **own** version, not at the fence: it is the only
version provably at or below every decision the Worker has yet to send for that key, so it blocks a
duplicate of the HOT being revoked without masking a re-promotion that already happened at the fence.
The failure this closes is the permanent ghost HOT: a HOT lease has no finite lifetime, so a COOL lost
while the App was disconnected left the key cluster-hot on that instance until the Worker restarted.

**The difference check is queued, not performed on the transport thread.** It ends leases with a
business `onCool` and a listener notification, so running it on the downlink thread raced the
per-key dispatcher's `onHot` for the same key: `onCool` could precede the grant it ends, and a
listener that records hot state on `onHot` and clears it on `onCool` was left permanently hot. The
check now submits one `SnapshotRevoke` per key through the same ordered dispatcher as a live HOT,
and the lease is matched again at apply time (owner, epoch, version <= fence), so a re-promotion
that landed in between wins. A refused submission falls back to a lease-only recycle with no user
hook, and `onSnapshot` refuses work after `destroy()`.

**Its candidates include the dispatcher's pending keys, not just the table.** A HOT of the same
incarnation can be queued but not applied when the last chunk arrives — a start-jitter park, a busy
key — and it is invisible in the lease table. Walking the table alone skipped that key and the parked
grant landed afterwards, resurrecting a key the snapshot had proved cold, permanently, because a HOT
lease has no expiry. The candidate set is therefore the table's absent leases **union** the keys that
still own queued work, minus the snapshot's own keys; the revoke is queued after the grant, so it
applies second. The dispatcher's side of that union is a zero-copy pass over its live key set
(`forEachActiveKey`): materialising it with `Set.copyOf` built a full hash table for a reconnect-sized
hot set at the very moment the snapshot walk peaked, and the caller dropped it after one traversal.
Multi-chunk assemblies are concatenated inside `snapshots.compute`, swept when a new assembly is
created and again on the maintenance tick, and cleared on `destroy()`; two overlapping connections
during a DNS pod switch used to mutate the same `seenKeys` set without synchronization, and a
half-delivered assembly was never released.

**A dead incarnation revokes nothing.** The snapshot names an incarnation; if that Worker restarted
between the walk and the apply, its residual leases end through the passive incarnation-death path.
Writing a COOL tombstone for them would report a business `onCool` for a lease that ended by death
and leave a tombstone owned by an incarnation no later decision from that node can outrank. The same
inside-the-bin check closes the grant TOCTOU: probing liveness outside `compute` let a Worker die
between the probe and the CAS, so `resident` became `null`, the version guard was skipped, an old
HOT(v5) overwrote HOT(v10) and a lease for a dead incarnation was installed.

**The difference check is gated on the epoch this node already recorded.** `WorkerListener.onSnapshot`
advances `seenEpochs` before it queues anything and compares the value it found there with the
snapshot's epoch: `previousEpoch == epoch` is the whole exactness argument, because every lease in
the table and every queued task of that incarnation arrived through this listener. A node that never
served the incarnation has nothing to reconcile and scans nothing. The failure this closes: walking
`HeatDirectory.absentLeases` first on a cold start or cluster-wide reconnect of N App pods against
N Workers performed O(N²) full-table scans on the downlink threads for candidates that could never
revoke anything. The epoch is recorded _before_ `applySnapshotEntries` (not after assembly
completes) so a sequence cut off after chunk 0 with grants parked on the start-jitter queue is still
reconciled on reconnect, and `seenEpochs` advances monotonically with `max(existing, epoch)` so a
late frame from an overlapping old DNS pod downlink cannot rewind it. Multi-chunk assembly sweeps
run only when a new assembly is created and on the maintenance tick (never mid-sequence), and a
first chunk whose epoch differs from the recorded one skips allocating a throwaway `SnapshotAssembly`
`HashSet` during cold-start heap peaks.

Owner: `HotSnapshot`, `HotSnapshotPublisher`, `DecisionDispatcher.submitSnapshot`,
`WorkerListener.onSnapshot`, `WorkerListener.recordEpoch`, `WorkerListener.reconcileAbsent`,
`WorkerListener.SnapshotAssembly`, `WorkerListener.maintain`, `KeyDispatcher.forEachActiveKey`,
`HeatDirectory.absentLeases`, `HeatDirectory.grant`, `HeatDirectory.revokeAbsent`.

### Funnel, version allocation and wire truth

**One funnel.** `WorkerBroadcaster` is the only writer to the decision plane; the detection
pipeline and the cool-down scheduler submit through `DecisionDispatcher`, whose single drain thread
publishes through it. That is why the decision counters live there — emitted and dropped alike: the
funnel is the only place that sees whether a send reached the cluster, and counting at call sites
would count the same decision twice. The funnel distinguishes an actual send from an in-memory
suppression (`Delivery.SENT` / `UNDELIVERED` / `ELIDED` / `SUPERSEDED` / `EXPIRED` / `FAILED`), so
"it returned true" no longer means "it reached the peer". `SENT` means at least one session accepted
the frame; the stream has no publisher confirm, so a peer acknowledgement is a stronger claim than
the Worker can make.

**Only the send call can turn SENT into FAILED.** The accepted-record update and the sent meter run
after the publish call. Neither is exception-guarded: `AcceptedStore.put` is infallible for a valid
key and
value, and a Micrometer counter under a live registry does not throw, so a catch could only turn a
diagnostics error into a delivery failure — the dispatcher would then abort a promotion the cluster
already received, and no later cool-down could be produced from that removed entry, leaving those
instances hot until a reconnect snapshot, lease-table eviction, or Worker restart. A publish failure
itself keeps the last confirmed version and wire type and clears only the confirmation/debounce
anchor: the ordering watermark must survive a send the transport may or may not have delivered,
while the next same-type decision must not be debounced by that uncertain send. A missing record
still makes a later COOL conservative (it is sent), and a missing meter is a diagnostics loss, not a
correctness failure. If a future collaborator can throw, the dispatcher's round catch owns it and
returns the HOT seat; `emit` owns only the sink call. Owner: `WorkerBroadcaster.emit`.

**The decision version is allocated where the transition happens.** A decision's version is taken
by `HotKeyRegistry` inside the per-key lock that performed the transition, not by the broadcaster
at send time. Submission order is not transition order: a report-consumer or wheel thread commits the
transition (and its wheel re-arm) under the lock, then queues the decision, and the dispatcher's drain
thread sends it. Versioning at the send site let the thread that reached the wire first
win, so an older decision could overwrite a newer one on every App — the Worker believing the key
cold while the cluster kept its lease active until a reconnect snapshot, lease-table eviction, or
Worker restart. With the version fixed at the transition, a
decision that arrives with a version **at or below** the last one **accepted** for that key is
simply dropped at the funnel: an **equal** version is an elided replay of the state the cluster
already holds (`ELIDED`), while a **strictly lower** one was overtaken by a newer accepted decision
(`SUPERSEDED`); neither is a send failure. The two cases are distinguished because the caller must
not return a seat for the first: the newer transition owns the key's current seat, so the
dispatcher's rollback is identity-guarded for `SUPERSEDED` and skipped entirely for `ELIDED`.
An elided decision advances the version watermark but never changes the recorded wire state: it never
travelled the wire, so it cannot make a HOT key cold or a COOL key hot. Leaving the elided version out
of the watermark let an older COOL queued ahead of it through — the Apps demoted a key the Worker had
just re-promoted, and nothing else would have corrected it. A decision that never reached `emit`
(dropped at submission, superseded, or expired) does not touch the accepted record; it cannot have
changed the cluster's state. A send failure keeps the last confirmed version and wire type and clears
the confirmation/debounce anchor, so a stale decision below the watermark stays suppressed while a
newer decision travels. A COOL with no accepted record at all is not a ghost: it is the
only demotion signal a locally promoted App can receive, and an earlier lifecycle's COOL may have
been lost, so it is sent. A cool-down COOL gets its version the same way: allocated under the same
per-key lock that removes the entry, so a re-promotion that lands afterwards outranks it.

**A HOT is coalesced against a queued decision and the registry's current promotion; an older COOL
is always retained as the fallback.** The two queues can hold a COOL that has not been drained and
a HOT from a re-promotion of the same key. `DecisionDispatcher` keeps the newest queued **Pending**
per key; an older **HOT** with a strictly newer decision already pending is dropped under the bin
lock _before_ the offer, counted as superseded and charged neither a queue slot nor a token. An
older **COOL** is queued behind the newer decision without taking ownership of the map: if the newer
decision reaches the wire, the version watermark drops the COOL as `SUPERSEDED`; if the newer send
fails, the COOL is still there as the corrective demotion. The one-slot cost buys the fallback. The identity-guarded
abort needs no accepted-record read: a newer decision proves a later transition for the key already
ran, so the entry this HOT created is gone or replaced. The registry is the second, independent
proof, applied by the drain: a report thread can stall between the promotion and its submission
while the key cools — or cools and re-promotes — and the demotion's own decision may be refused,
expired or failed, so neither the pending map nor the accepted record is guaranteed to remember it.
A HOT whose `version` no longer owns the key's entry is therefore dropped before the send (and at a
token-starved head), exactly like one behind a newer pending decision; without that probe the stale
promotion would be broadcast and nothing would ever cool the App until a reconnect snapshot,
lease-table eviction, or Worker restart.
The registry does not track whether the dispatcher queued a promotion. A COOL for a promotion that
cooled before its submission is sent as a ghost; the window is the microsecond-scale gap between
the promotion and its submission, and a ghost COOL is a no-op for an App that is already cold. The
tracking required a per-entry flag and a late-HOT mark to cover the same window, and the flag still
missed the App's local promotion — a locally promoted App is hot without any Worker HOT, so the
funnel's empty record is not proof the cluster is cold. The drain keeps only the two facts the
funnel cannot observe: a newer pending decision (`SUPERSEDED_BY_PENDING`) and the registry's
currency probe.
The value in the per-key record is the queue item itself: a displaced item is marked through a bit
in its own hand-off state, so the drain reads one field instead of hashing the key a second time,
and the map does not box a `long` per submission. The bit is assembled under the bin lock and
published by the one plain write that precedes the offer. The item is invisible before that offer,
so a bit written there cannot race the drain and needs no atomic OR; a later `supersede` on an
already-visible item uses one. The state is a plain `volatile int` updated through a `VarHandle`
rather than an `AtomicInteger` (the item stays one small allocation). The bits are orthogonal: a
`QUEUED`/`OWNED` lifecycle pair, `SUPERSEDED_BY_PENDING` and `DROPPED_ELIDED`, so taking ownership is
one `getAndBitwiseOr(OWNED)` with no retry loop, and a concurrent `supersede` cannot invalidate it.
The cool head's one-round yield mark is a plain `boolean` written and read only by the drain: a
processed head is collectible as soon as it leaves the queue, and the drain has no field to clear on
every exit path. It used to be a fourth atomic bit, costing an RMW on every token-starved head.
Claiming for the drain and withdrawing at shutdown are the same take: both only decide who reports
the terminal outcome. The queue offer and the map publication happen inside one per-key `compute`:
publishing after a separate offer left a window in which an older HOT was queued but not yet in the
map, so a newer COOL saw no predecessor, sent a demotion the funnel should have elided, and the
older HOT could still drain. The bin lock serializes submissions for the key, so a newer decision always sees the
older item before it can replace it; a refused offer returns the previous record untouched, so a
decision that never entered a queue cannot suppress one already on its way. The entry is removed
when the newest decision reaches a terminal outcome, so the map is bounded by the two queues. The
drain's removal is identity-matched, so it never erases a newer item, and the superseded bit lets
an older item skip the map removal entirely. An equal-version duplicate is elided in memory before it enters the queue (`current.elide()` sets
`DROPPED_ELIDED` and `offer` returns `previous` untouched), so a duplicate never consumes a queue
slot and never displaces `previous` in the pending map. The submitter needs no post-publication
re-check: the drain's remove cannot pass the bin lock that the offering compute holds, so it either
runs after the publication and removes the item, or the item was already displaced by a newer
submission.

**The supersede bit gates the cool yield before any map probe.** Because equal-version duplicates
are elided before reaching the map, `SUPERSEDED_BY_PENDING` is exact: a set bit proves a strictly
newer decision displaced the head. `hasNewerHotPending` therefore checks `!head.superseded()` (and
`hotLane.tokens < 1.0d`) first, paying zero map lookups for the common un-superseded COOL, and only
then reads `queued.get(head.key)` to confirm the newest pending decision is still a HOT with
`latest.version > head.version`. Owner: `DecisionDispatcher.hasNewerHotPending`,
`DecisionDispatcher.offer`.

**A decision no session accepted is counted, not called sent — and it still spends the budget.** The
Worker's frame channel returns the number of sessions that accepted the frame.
`WorkerBroadcaster.emit` turns a zero count into `Delivery.UNDELIVERED`, increments
`zeta.worker.decisions{kind=hot|cool,outcome=undelivered}` and leaves the accepted record unconfirmed. The
distinction is the difference between "the Worker decided" and "the cluster was told": folding both
into `decisions.hot`/`decisions.cool` made a Worker with no connected App look healthy while every
HOT was rolled back and re-promoted on the next report. An undelivered HOT returns its seat — the
cluster never learned of it, and under `COOL_FOR_LOW_QPS` it would never cool — and the next report
re-promotes it, which is the retry the fire-and-forget plane otherwise lacks. Unlike a failed send,
an undelivered frame does not stop the round: there is no transport fault to back off from.

The attempt is charged like a send: one token and one burst slot. The frame was encoded and walked the
session fan-out, so a Worker whose cluster is disconnected, or whose every App downlink queue is full,
must not get that work for free. The previous shape refunded it — the token was spent only for an
accepted send — and that made the drain a spin: each undelivered HOT returned its seat, the next
report re-promoted the key, and the loop encoded and fanned it out again with no bound, pre-empting
every session monitor and stripe lock the threads that were draining the backlog needed. The same
refund drained a backlog of tens of thousands of decisions — COOLs included — in milliseconds whenever
all sessions reconnected at once or filled for a few tens of milliseconds, and since a `HeatLease`
never expires on its own, the dropped COOLs left ghost hot keys instead of a backlog that resumes at
`max-hot-broadcasts-per-second` / `max-cool-broadcasts-per-second`. Rate and burst are what bound the
attempt; `sendFailed` still stops the round, because there the transport itself is broken. Owner:
`WorkerAutoConfiguration.frameSender`, `WorkerBroadcaster.emit`, `DecisionDispatcher.drain`.

**Every funnel outcome is counted in one place.** All six outcomes of `Delivery` — SENT, UNDELIVERED,
ELIDED, SUPERSEDED, EXPIRED, FAILED — are metered by `WorkerBroadcaster`, the component that owns the
decision's fate. `EXPIRED` used to be charged by `DecisionDispatcher.applyOutcome` while the other five
lived in the funnel, so a caller that drove `WorkerBroadcaster.send` directly (or a path added later)
counted an expired decision nowhere. Moving it into `settle` closed that gap and let the dispatcher's
blanket "delivery loss" DEBUG line go: it aggregated send failures, saturation drops and expiries into
one message with no key, no kind and no cause, and the FAILED path printed it next to the funnel's own
per-decision line. Each outcome now reports itself once, with the decision that was lost. Owner:
`WorkerBroadcaster.settle`, `DecisionDispatcher.applyOutcome`.

**The accepted record is wire truth, and only the drain thread writes it.** `WorkerBroadcaster`
keeps `(version, sentAtMs, updatedAtMs, flags)` per key: `flags` packs the last confirmed wire type, a
confirmation bit and the long-retention bit; `sentAtMs` is the monotonic send instant and
`updatedAtMs` the instant of the record's own write. `emit` writes
the record only after a send **at least one session accepted**: the frame channel returns the
receiver count, and a zero count is not wire truth — the transport may have enqueued the frame for
nobody, or every session queue may have been full. Such a send keeps the previous version and wire
type but clears the confirmation, so the key is not treated as told; `settle`
advances `version` for an elided decision and leaves the recorded HOT/COOL state alone, because that
decision never touched the transport; the one exception is the long retention, which a debounced HOT
takes back. An expired COOL gave it up because the Worker stopped being hot, but a re-promotion
inside the 100 ms window is a real HOT seat that simply never travelled, so the record must not
expire after `2 * maxDecisionAgeMs` while the cluster still sees HOT. A same-version replay does not
restore it — a replay says nothing new about the key. A send failure keeps the last confirmed
version and
wire type but clears the confirmation bit, because the transport may or may not have delivered the
failure. `decide` therefore suppresses a decision
only by the version watermark (`ELIDED` for an equal version, `SUPERSEDED` for a lower one) and by
the 100 ms same-type debounce anchored at the last real send. A COOL is never suppressed because
the last wire state is COOL: a COOL after a COOL outside the debounce window travels. A HOT that
never reached `emit` — dropped at submission, superseded, or expired — does not mutate the accepted
record, because it cannot have changed the cluster's state. This is what makes the accepted
record single-threaded: `DecisionDispatcher.submit` and `applyOutcome` no longer touch the funnel's
state, and `discardHeadIfTerminal` / `settleIfTerminal` need no CAS or retry because classification
and settlement run on the same drain thread with no interleaving writer.

**The failure this closes (a failed COOL erased the HOT watermark).** A publish failure used to
invalidate the whole record. With HOT(10) confirmed and COOL(11) failing, the record vanished, so an
older COOL at or below version 10 still queued found no watermark and was sent after the Worker had
already moved past it; the App's version guard rejects it only if that App saw HOT(10), which the
failed send may have dropped. Keeping version 10 and the HOT wire type, and clearing only the
confirmation bit, suppresses the stale decision while still letting COOL(12) travel immediately.
Owner: `WorkerBroadcaster.emit`, `WorkerBroadcaster.AcceptedDecision`.

**The failure this closes (cross-thread cold state).** The previous shape stored a `COLD`/`UNKNOWN`
record and let the submission thread call `clearCold` when it dropped an older HOT. That created two
races. First, the drain could read `COLD(v0)`, decide a newer COOL was redundant, the submission
could turn the record into `UNKNOWN`, and the drain's `settle` could then write back a stale
`COLD(vN)` derived from the old read. Second, the drain could finish the elision before the clear
happened at all; the clear then saw a record at the COOL's newer version, the version guard refused
it, and the COOL was already lost. A Pending side-channel or a per-key CAS closes only the first
window, not the second, and the token-starved `commit` path has already removed and claimed the item
when a retry would need to send it without a token. The cold state was also self-contradictory:
`clearCold` replaced a `COLD(v2)` with `UNKNOWN(v2)`, and a following `markCold` was a `putIfAbsent`
no-op, so the HOT that was merely superseded destroyed the cold knowledge instead of preserving it.
It was largely unnecessary too: `coolLane` drains before `hotLane`, and a pending COOL already made
`markCold` skip, so the tombstone only covered the microsecond window where a HOT was superseded
before the COOL was submitted. Removing the cold state deletes both races, the `UNKNOWN` state and
the submission-thread mutation. Owner: `WorkerBroadcaster`, `DecisionDispatcher`.

**The cost is one extra COOL for a dropped-HOT/local-promotion lifecycle, not a redundant send.**
If the last wire state was COOL and the next lifecycle's HOT never reached `emit`, the next COOL is
sent instead of elided. That is exactly the case where an App may have promoted locally after the
previous COOL, so the message is the only demotion signal; the old cold record was betting against
that local promotion. The rate is bounded by HOTs that fail before the wire and by the 100 ms
same-type debounce, and each extra COOL consumes one cool token and one fan-out publish. No memory
is added; the accepted record is three `long`s (`sentAtMs`, `updatedAtMs`, `version`) plus one `int`
flag word (40 bytes with compressed oops) and the cold tombstone entries disappear.

**A queued HOT never suppresses a COOL.** Suppressing the demotion on the evidence of a HOT that is
merely queued was a split-brain bug: the HOT can still expire, fail its publish or be discarded at
shutdown, and then the Worker has released the seat while every App keeps the key's lease active
until a reconnect snapshot, lease-table eviction, or Worker restart, with no later decision left to
correct it. At the funnel a COOL may be dropped only when
the broadcaster's accepted record already covers it — proof that a newer decision actually reached
the funnel. Submission never drops a COOL: it is queued behind the newer decision as the fallback
demotion, and the version watermark suppresses it if the newer decision reaches the wire. A COOL
that merely wins over a still-pending HOT is not elided: that HOT may still fail, and the demotion is
then the conservative correction for whatever state the cluster already holds. A hot accepted record
never expires, so the first case cannot
degrade into a redundant send as a long hot episode ages. The cost is a demote-then-promote pair
only when the COOL is drained before its re-promotion is submitted; once the HOT is pending, the
drain lets it be accepted first (see the next paragraph) and the COOL is dropped as superseded.
Version order still converges every App to the Worker's final state, and a pair is cheaper than a
permanently split cluster. Owner: `DecisionDispatcher`, `WorkerBroadcaster.send`.

**The synchronous refusal's rollback belongs to the dispatcher.** `DetectionPipeline` hands the
`HE` to `DecisionDispatcher.submit(HE)`, which calls the abort when the queue offer is refused or
when the submission itself throws before the caller can own an outcome. The pipeline never
interprets a boolean and never calls `registry.abort` itself: a caller that ignored the return value
leaked a seat — eventually filling the seat cap and silently disabling detection. An unexpected
`RuntimeException` or `Error` after the promotion committed but before the queue accepted it had
the same effect, and under `COOL_FOR_LOW_QPS` a key that keeps receiving traffic never cools, so
the leaked seat was permanent. The abort is identity-guarded, so the exception path and the refused
path cannot release the same seat twice. The drain's own terminal-drop rollbacks are unchanged;
only the synchronous branch belongs to the component that accepts or refuses the offer. Owner:
`DecisionDispatcher.submit(HE)`, `DetectionPipeline.onReport`.

### Yielding, backpressure and shutdown

**A superseded COOL yields one round to its newer HOT.** The drain normally sends COOL before HOT,
because a mass-heat wave must not delay the demotions that free seats. A COOL that is already
superseded by a newer pending HOT is not one of those needed demotions: the Worker's newest state is
promotion, and the accepted record would drop the COOL as soon as that HOT is accepted. Draining the
COOL first would therefore demote every App and immediately re-promote it in the same round. When
the cool head is superseded, the newest pending decision for its key is that HOT, and the hot lane
has a token, the cool head yields once. The HOT is accepted first; the next pass finds the COOL
below the accepted version and removes it without spending a cool token. The yield is bounded to
one round per head by the item's plain `boolean yielded` flag: if the HOT is deeper than the hot
lane's burst, a second round sends the COOL instead of letting one key block every unrelated
demotion behind it. If the HOT expires or fails,
its pending entry disappears and the COOL is sent on a later round as the correction. Owner:
`DecisionDispatcher.drain`, `DecisionDispatcher.hasNewerHotPending`.

**The failure this closes (COOL-first churn).** The previous drain loop always ran the cool lane to
its burst before touching HOT. With COOL(v10) queued behind a re-promotion HOT(v11), that sent the
demotion first and the promotion in the same round. Every App evicted the key and rebuilt it for a
state that never changed, and the Worker paid a cool token for a decision the accepted record would
have dropped one instant later. The fix is deliberately narrow: only a COOL that is already
superseded by the newest pending HOT yields, and only when the HOT lane has a token, so a normal
COOL wave still drains first and a starved HOT lane cannot hold the demotions behind it.

**The funnel's in-memory state machine also clears the token-starved head, and it owns the age
bound.** The pending record ends when a decision reaches a terminal outcome, so a COOL drained
before an older HOT in the other queue left nothing behind to say the HOT was obsolete. The HOT then
sat at its head through every token-starved round — holding back every decision behind it — and was
dropped by the funnel only once a token arrived. The drain therefore calls
`WorkerBroadcaster.settleIfTerminal` on any head the lane cannot send — an empty bucket, or a COOL
that must yield to its newer HOT — before the token gate, passing the item's ownership `claim` so
the settlement commits only when ownership succeeds. That method runs the same classify-plus-elide
state machine the send path uses: an exact-version replay and a same-type decision inside the
debounce window are `ELIDED`, and a strictly lower version is `SUPERSEDED`. An elision advances only
the version watermark; it never changes the recorded wire state. Both paths apply the queue's age
bound in the same pass, _after_ the state machine: only a decision that would otherwise be sent can
be `EXPIRED`, so an obsolete decision the funnel would elide is never reported as expired — the old
order checked age before classification on the send path and polluted the expired meter (and its
WARN) with decisions that were already no-ops. Every one of those outcomes leaves the head without a
token, and each uses the same meter bucket on both paths — an exact duplicate is elided, not
misreported as superseded. The send path now makes the same one pass: one accepted-decision lookup
and one clock sample classify the decision and apply the bound, and an `EXPIRED` HOT returns its
seat through the unguarded abort because classification proved no accepted record at or above its
version exists. The head check exists for the starved case; the send path pays no extra lookup to
perform the same classification. `acceptedVersion` remains for a pre-funnel rollback with no funnel
outcome of its own — the shutdown drain and an unexpected round failure. Owner:
`DecisionDispatcher.discardHeadIfTerminal`, `WorkerBroadcaster.settleIfTerminal`.

**Shutdown spends only the budget that exists at that instant.** The drain spent a round's burst,
then refilled and continued, so a transport send slower than one token interval kept minting
replacement tokens and the thread drained the whole backlog until the join timeout — exactly the
opposite of the documented shutdown contract. `refill` is now a no-op once `running` is false; the
remaining queue is counted as dropped and HOT seats are returned synchronously. A submission that
passed the pre-compute check but waited for the per-key bin lock while shutdown began is refused
inside `offer` before it can touch its predecessor; the submitter reports the drop synchronously.
A drain-round failure after shutdown breaks to the final drain instead of sleeping through the join.
Owner: `DecisionDispatcher.refill`, `DecisionDispatcher.offer`, `DecisionDispatcher.drainLoop`.

**A drain round counts every settled item, and `awaitWork` parks only when no lane can act.**
`drain` returns `processed > 0` — covering both sends and terminal items settled without a token —
so a lane carrying more than one work-budget of elided, superseded or expired items immediately
loops instead of parking on a token those items never spend. When a round makes no progress,
`awaitWork` checks `hotLane.peeked` and `coolLane.peeked` (polling via `peek()` only when a slot is
empty) plus `!snapshots.isEmpty()`: if a new head or snapshot arrived it returns immediately; if
both lanes are empty it parks indefinitely on the semaphore; otherwise it waits only for
`nanosToNextEvent(hotAfter, coolAfter)` — the minimum of each non-empty lane's token refill delay
and head expiry bound (returning immediately without parking when `waitNanos <= 0`). Owner:
`DecisionDispatcher.drain`, `DecisionDispatcher.awaitWork`.

**A submission wakes the parked drain only when it satisfies a wait condition.** `awaitWork`
publishes `wakeMask` — one bit per fact only a producer can supply: `WAKE_HOT` when the hot lane is
empty, `WAKE_COOL` when the cool lane is empty, `WAKE_SUPERSEDE` when the hot lane holds a head that
a newer submission can displace, and `WAKE_SNAPSHOT` for a newly connected session's hot snapshot —
and then re-checks the lanes, the snapshot queue, and the hot head. Only a HOT coalesces on a
pending supersede: a displaced COOL is still the fallback demotion, so a COOL supersede sets no wake
bit. While the drain is active or backing off the mask is `0`, so `submit` pays one plain read and
touches no semaphore; a matching submission claims the mask with one CAS (clearing it) and releases
once, so a burst of any size produces at most one wakeup. The failure this prevents is a wake storm
(e.g., a 20,000-entry startup backlog releasing 20,000 permits while token-starved, spinning
`tryAcquire` and contending on AQS state during every heat wave).

Two Dekker-pair invariants make the post-mask re-check lossless. First, `awaitWork` re-reads the
underlying queues via `Lane.peek()` — not the drain-owned `Lane.peeked` look-ahead slot — so a
producer's offer into `ArrayBlockingQueue` that raced mask publication is caught. Second,
`awaitWork` re-runs `supersededHot(hotHead)` (covering both the volatile state word marked by a
concurrent submitter and the registry currency probe for a refused COOL/rollback), so a
token-starved HOT head made terminal before mask publication cannot block the lane until the next
refill or age bound. Owner: `DecisionDispatcher.submit`, `DecisionDispatcher.offer`,
`DecisionDispatcher.signalIfNeeded`, `DecisionDispatcher.awaitWork`.

**The funnel answers every per-key question from one accepted-decision read.** Both `send` and
`settleIfTerminal` read the key's `AcceptedDecision` once and decide the supersede, duplicate,
debounce and send outcomes through the shared `decide`; `settle` is the one place an elision
advances the accepted version. The token-starved head therefore pays one accepted-decision lookup
per head, and the send path pays one per decision, not one per concern: keeping `decide`, the
ownership claim and `settle` inside `settleIfTerminal` ensures the head step performs exactly one
read instead of a second lookup that could observe a ledger expiry and regress the accepted version.
The old shape probed the ledger separately for "any accepted record" and "the accepted version"
before and after the send, so one decision paid up to three lookups and could still discard the
exact fact — whether the accepted version was equal to or strictly above the decision's — that
decides whether a HOT seat may be returned. `Delivery` has six outcomes (`SENT`, `UNDELIVERED`,
`ELIDED`, `SUPERSEDED`, `EXPIRED`, `FAILED`); `DecisionKind` has only `HOT` and `COOL`, so no
non-decision kind can enter delivery. Owner: `WorkerBroadcaster`, `DecisionDispatcher`.

**The accepted record is time-bounded while COOL, long-lived while HOT, and size-bounded.** The
record keeps one `long` version, one `long` send instant, one `long` write instant and one `int` flag
word (wire type, confirmation, long-retention); every replacement is immutable. `sentAtMs` is a full
monotonic instant: the previous 30-bit field wrapped every 12.4 days, and a real decision inside the
100 ms alias window at the wrap was wrongly elided even though the record itself lived for years.
`sentAtMs` anchors the debounce and `updatedAtMs` anchors the COOL retention, and both are samples of
`TimeSource.monotonicMillis()` — the same clock as the queue age bound, the cool-down wheel and every
other deadline in the Worker. The ledger is two insertion-ordered tiers: a record whose last wire
state is HOT lives in the `hot` tier and has no time bound, because `COOL_FOR_LOW_QPS` can keep a busy
seat indefinitely and `COOL_FOR_EXPIRE` is configurable in minutes; a COOL-state, unconfirmed or
retention-limited record lives in the `cool` tier and expires after `2 * maxDecisionAge`, which
is strictly longer than the residency of any decision that can still be compared against it. Because
the drain thread's samples are non-decreasing and every write re-inserts at the tail, the `cool` tier
is ordered by `updatedAtMs`, so expiry is a head walk that stops at the first live record. The tier
caches `oldestCoolAtMs`, a lower bound on the head's write instant while the tier is non-empty: an
access creates the head iterator only once that bound reaches the retention, and a walk that stops at
a live record refreshes the bound to that record's exact instant. Removing or moving the head leaves the
bound older than the new head, so it can cost one redundant walk but cannot hide an expired record.
The failure this prevents is a per-send allocation: `send` reads the key (`get`) and then writes the
outcome (`put`) at the same instant, so the unconditional head walk allocated two `LinkedEntryIterator`s
per broadcast even when the tier was minutes from expiry, and the churn scaled with the broadcast
rate. A synthetic 50,000-step randomized `get`/`put` run (single thread, `maxEntries` 20, retention
100 ms, negative monotonic start) exercised the head walk 50,000 times before and 890 times after —
a shape check, not a throughput measurement. The tier move probes `hot` first and only then `cool`,
because a key lives in exactly one tier, so a HOT update pays one hash probe instead of two. The cap —
`max(65_536, 4 × (max-hot-keys + hot-queue-capacity + cool-queue-capacity))`, 120 000 at the
defaults — is the backstop for a COOL dropped at queue saturation, which never reaches the funnel and
so never updates the record. Owner: `WorkerBroadcaster.AcceptedStore`, `DecisionDispatcher.submit`.

**The cap evicts the oldest COOL record before any HOT record.** A cap is unavoidable — the
saturation case above leaves one record per key and no update ever arrives to release it — but
_which_ record it takes is not: the `hot` tier is touched only once the `cool` tier is empty. The
failure this prevents is the reverse order. Under a recency-and-frequency policy, a key that stays hot
for hours under `COOL_FOR_LOW_QPS` produces no new decision at all, so its record is the least
recently touched entry in the ledger, while a COOL wave from short-lived keys produces thousands of
the most recent ones; the cap then evicts exactly the record that still matters. `acceptedVersion`
answers `0` for a key the cluster was told is hot, and the next pre-funnel rollback — the shutdown
drain or an unexpected round failure — compares a version against nothing and aborts a live HOT seat
on every App. Evicting a `cool` record instead costs one redundant send, which the App's version guard
absorbs. The key's previous record is removed before the cap is applied, so an in-place update never
costs another key its record, and the cap is applied before the insert, so the record being written
can never be the one it evicts: with a cap of one, inserting first would evict the COOL record that
was just written. `WorkerBroadcasterTest#aCoolFloodCannotEvictASilentHotRecord` pins the property at
the default order of magnitude: 100 silent HOT records all keep their watermark while 50 000 COOL
records flow through a 1 000-entry ledger. Owner: `WorkerBroadcaster.AcceptedStore`.

**The failure this closes (wasted replay after a long hot episode).** An accepted record used to be
retained for a flat `2 * maxDecisionAge` whatever its wire state. A key could stay hot for 65 s;
its record expired; a stale HOT or an old COOL then found an empty record and was re-sent. The App's
version guard makes the replay harmless, and a COOL with no record is sent as the correction, so an
expired hot record costs a redundant send, not a stuck key; the `hot` tier keeps the watermark for the
whole episode and avoids that send. The cost is a record per key the cluster may still hold hot,
bounded by the HOT population plus lost first COOLs, not by the queue.

**Bounded buffer, drop on saturation.** `DecisionDispatcher` decouples ingestion from sending:
a mass-heat event must not stall the report consumer behind synchronous publishes. One drain thread
serializes the sends (ordering is carried by the decision version, not by dequeue order), a bounded
`ArrayBlockingQueue` stops a sustained disconnect from growing without limit, and the handoff is one
value object plus one `offer` — no task object per decision and no `RejectedExecutionException`
built on the saturation path. A refused enqueue is counted by the buffer; a failed send is counted
by the broadcaster, and the per-type meters carry the volume. Each lost decision reports itself once,
with the decision it was: the funnel logs a failed or expired decision with its kind and key, and the
dispatcher logs a pre-funnel drop with its kind. One aggregated "delivery loss" line used to repeat
those events without naming any of them, twice on the failure path. Both producers — the report
consumer and the cool-down scheduler —
submit through one `DecisionDispatcher`, which owns the buffered-versus-inline choice, so neither
carries a second send path. The detection-plane meters
are a non-null collaborator: a meter-less construction is a no-op instance rather than a `null`
every caller has to branch on. Bean validation on `WorkerProperties` enforces positive capacities,
rates, bursts and the age bound at startup, and the drain thread is started in `start()` rather than
in the constructor.

**A dispatcher that stopped cannot be started again, and a shutdown before start still stops it.**
Both lifecycle flags are set inside the one monitor, before the thread handle is checked. A
`@PreDestroy` that runs on a context which failed while initializing has no drain thread to join, and
the previous shape returned early from that branch without setting `stopped`: the same object then
answered a later `start()` by raising a consumer on a dispatcher the container had already discarded.
`start()` refuses when either `stopped` or `drainThread != null` is set, which closes the second half
of the boundary — a drain thread that died on an `Error` leaves the handle behind, and a second
`start()` would have raised a second consumer on the same queues. Owner: `DecisionDispatcher.start`,
`DecisionDispatcher.shutdown`.

**A failed COOL round does not spend a HOT on the same outage.** The drain sends COOL first, and a
transport failure there is global: pulling a HOT only to lose it in the same outage is a second drop
for no progress. The failure branch therefore skips the HOT drain, backs off 10 ms even when earlier
sends in the round succeeded, and exits immediately at shutdown. A queued item has a claimed /
withdrawn hand-off between `submit` and the final drain: whoever wins the CAS owns the terminal
outcome, so `submit` cannot report success for an item the shutdown drain silently discarded.

**An unexpected drain-round failure does not kill the delivery thread.** The broadcast's own
failure handling covers transport errors, but a runtime failure from a future collaborator or a poisoned
decision would otherwise escape the loop while `running` stayed true: submissions would keep filling
the queues, every HOT would be aborted on refusal and every COOL lost. The round is caught and logged
with its stack, the in-flight decision is charged to `zeta.worker.decisions{kind=...,outcome=dropped}`,
the HOT returns its seat, and the loop retries after the send-failure backoff. An exception after the
funnel returned an outcome does not count a second outcome or roll back a delivered promotion. Owner:
`DecisionDispatcher`.

**A suppressed or expired decision costs no send budget.** The drain consumes a token, and a burst
slot, only when the funnel attempts a fan-out (`SENT` or `UNDELIVERED`). A decision elided by the
100 ms debounce, dropped as superseded, or expired by the decision-age ceiling never touches the wire;
charging it against `max-hot-broadcasts-per-second` / `max-cool-broadcasts-per-second` or against
the per-round burst made a queue of stale versions starve the decisions that would actually be
delivered. An expired queue head is removed before the token gate, so a starved bucket cannot delay
the HOT seat hand-back, and the funnel's in-memory state machine clears a duplicate or debounced
same-type head for the same reason: none of those can ever reach the wire, so leaving one at the
head would block a sendable decision behind it while the bucket refills. Terminal items do consume
a per-round work slot: a continuously refilled lane of elided heads would otherwise hold the single
drain thread inside one lane and delay the other lane indefinitely. The work bound is a fixed
per-round item budget, separate from the lane's send burst; it does not consume a send token or a
token-bucket budget. The idle drain blocks on a
semaphore instead of sleeping 10 ms per empty round; the release comes only from a submission that
satisfies a published wait condition (see the wake entry) or from shutdown, so a backlog that cannot
be sent accumulates no permits to spin through. A bucket-starved round still waits for the
next refill or the head's age bound while the Worker is running. The wait bound is zero for a lane
that already holds a token and a head: only the other lane is starved in that round, and charging
this head its full age bound would let the drain sleep through a sendable decision. At shutdown the
drain is woken
immediately, spends the tokens already available, and breaks on the next starvation instead of
waiting for a refill; a
failed send while `running == false` also exits the retry loop, so the thread cannot spin until the
join timeout — the remainder is counted by the final drain. The retry pace itself is a bounded wait on
the submission semaphore, not `Thread.sleep`: the wake mask is zero during a backoff, so no submission
can consume the permit and shutdown's release ends the wait at once. A sleep would run out the full
interval and then drive one more round that is certain to fail again. Shutdown covers the decision
lanes only: a snapshot still queued when it begins describes a session that is about to close, so
`drainLoop` skips the publication and `drainRemaining` clears the queue — publishing it would render a
whole hot set, in 48 KiB chunks, into a peer that is already going away, and it once kept the drain
busy until the join timeout while real decisions waited behind it. Owner:
`DecisionDispatcher.drainLoop`, `DecisionDispatcher.backoff`, `DecisionDispatcher.drainRemaining`.

**The wait bound uses saturating arithmetic.** An expiry of `Long.MAX_VALUE` (the unbounded sentinel)
minus a negative monotonic sample overflows to a negative remainder; clamping that with
`max(0, diff)` turns an effectively infinite wait into zero, and a token-starved lane then calls
`tryAcquire(0)` in a loop until the next refill, pinning one core. The remaining milliseconds are
saturated at both ends before the conversion to nanoseconds. Owner:
`DecisionDispatcher.Lane.saturatedRemainingMs`.

**The token bucket's ceiling is the larger of one second's rate and the per-round burst.** A bucket
capped at `rate` makes a configured `burst > rate` unreachable: the round stops at the rate even
though the operator asked for the larger burst, and the setting silently does nothing. The ceiling is
therefore `max(rate, burst)`, which keeps the usual one-second allowance for every default
(`burst <= rate`) and makes a larger configured burst effective; the sustained refill rate and the
queue capacity remain the real bounds. A token is spent as soon as the funnel reports `SENT` or
`UNDELIVERED`, before `applyOutcome` runs, so a metrics or rollback exception cannot refund a
fan-out attempt that already ran. Owner: `DecisionDispatcher.Lane`, `DecisionDispatcher.drain`.

**A HOT that never reaches the transport returns its seat.** A decision is still sent once and never
retried, but the Worker's seat is not a published App state. If a HOT is refused at saturation,
expires in the queue, fails its publish, or is discarded by the shutdown drain, the promotion is
undone through `HotKeyRegistry.abort` — the same path a synchronous enqueue refusal
already used. A HOT superseded by a newer COOL needs no hand-back: that COOL's transition already
removed the entry and released the seat, so the identity-guarded abort is a no-op and the seat
ledger counts the COOL, not an abort. The abort is identity-guarded by the entry's `version`, so a later
promotion or COOL for the same key is untouched; a HOT that did reach the transport but was reported as
failed self-corrects on the next report's newer version. A duplicate submission whose exact version
already reached the funnel is not an undelivered promotion, so the accepted-version check leaves its
seat alone. Without the hand-back, `COOL_FOR_LOW_QPS` holds the entry
forever: its window stays above the cool band, every cooling check re-arms it, and the
already-hot fast path suppresses the next promotion — a permanent seat leak. The rollback is not a
retry loop; while a transport outage lasts, reports can re-promote, and the bounded hot queue is the
bound. Owner: `DecisionDispatcher`, `HotKeyRegistry`.

**Eviction goes through the same buffer.** The COOL the wheel produces is enqueued like every other
decision, so the cooling thread performs no transport I/O: a stalled session costs one failed `offer`, not a
blocked scheduler thread. The repair pass only re-links overdue checks; it neither evaluates nor
sends. The version is allocated under the per-key lock that removed the entry, so a re-promotion
that overtakes the queued COOL outranks it and the broadcaster drops the stale one. A refused
enqueue or a failed send is counted, the state stays removed — nothing restores it, no retry is
scheduled — and any App that missed it converges on its next reconnect snapshot, lease-table
eviction, or Worker restart.

**A refused COOL is applied inline, never dropped.** The App-side `KeyDispatcher` can
refuse a decision (per-key queue full, global budget, closed). A refused HOT stays dropped — the
Worker never re-sends it, and inlining it would run the cluster-loader load on the report-consumer
thread. A COOL has no re-send either, and dropping it would leave the key's `HeatLease` active
indefinitely (until reconnect snapshot, lease eviction, or Worker restart), so the App applies it
inline (`WorkerListener.onDispatchRejected` applies it via `HeatDirectory.revoke` — the same
in-memory compute the dispatched path uses; hooks are skipped so the consumer thread never waits on
user code). Rejections are counted (`zeta.decision.cool.rejected`,
`/actuator/zeta` → `coolDispatchRejections`): a saturation signal, not data loss.

**The Worker's senders encode their own frames.** `WorkerBroadcaster` and `WorkerHeartbeatProducer`
hold a `FrameSender` and encode the bytes themselves; the `DecisionSink` / `MembershipSink`
interfaces and their two gRPC adapters are gone. _The failure it removes:_ both adapters were pure
pass-throughs — one built a `DecisionStamp` and a `WorkerDecision` per broadcast before calling the
encoder, the other forwarded a single line — so a decision cost two temporary objects and a second
method hop with no policy in between, and a policy that has to be added later had no obvious home.
_What holds it now:_ the broadcaster owns the decision ledger and the debounce and is the only
component that knows how a decision reaches the wire; the transport owns the fan-out behind one
shared bound method reference (`server::broadcast`), which is also the seam a unit test
replaces. The App-side `ReportSink` and `SyncSink` stay interfaces: they carry routing, target
rotation and failover, and they gate the single-node and cluster bean graphs. Owner:
`WorkerBroadcaster`, `WorkerHeartbeatProducer`,
`WorkerAutoConfiguration.GrpcWorkerTransportConfiguration`.
