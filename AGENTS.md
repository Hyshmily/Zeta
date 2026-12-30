# AGENTS.md

Guidance for AI coding assistants working in this repository.

## Project

Zeta — a Spring Boot Starter for automatic hot-key detection and cache warming: HeavyKeeper local
TopK + Caffeine L1 + a Worker cluster running a sliding-window detector with rule-based HOT/COOL
decisions, connected by direct gRPC connections — one uplink and one downlink stream each, no broker.
Coordinates:
`io.github.hyshmily:zeta:2.0.0`.

| Module                        | Ships                                     | Contains                                                                                                                                                                               |
| ----------------------------- | ----------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `testing/testkit/`            | never                                     | shared JUnit 5 annotations, deterministic clock/concurrency helpers (`VirtualClock`, `RaceGate`, `RecordingExecutor`, `Await`), hygiene extensions, and `ZetaArchitectureRules`        |
| `common/`                     | Maven Central (`zeta`)                    | facade, cache engine, detection sketch, sync, reporter, annotations, actuator, the transport SPI (`ReportSink`/`SyncSink`/`FrameSender`) and the wire format (`WireFrame`/`WireCodec`) |
| `transport-grpc/`             | Maven Central (`zeta-transport-grpc`)     | the stream transport: frame marshallers, App links, Worker endpoint and session fan-out                                                                                                |
| `worker/`                     | Maven Central & container (`zeta-worker`) | ingest, sliding window, rule resolution, HOT registry, decision broadcast, heartbeat                                                                                                   |
| `testing/integration-tests/`  | never                                     | cross-module E2E/simulation tests, `IntegrationArchitectureRulesTest`, and repo-wide `TestHygieneTest`                                                                                 |
| `testing/coverage-report/`    | never                                     | aggregated JaCoCo coverage report (`testing/coverage-report/target/site/jacoco-aggregate/`)                                                                                            |
| `testing/concurrency-verify/` | never (`-Pconcurrency` only)              | Lincheck 4.0 linearizability/invariant tests and JCStress 0.16 memory-model tests                                                                                                      |
| `benchmark/`                  | never                                     | JMH throughput/latency benchmarks, `ObjectLayoutAudit` (JOL 0.17), and the offline 9-scenario detection-accuracy audit (`DetectionAccuracyAudit`)                                      |

`common` never imports `worker`; `transport-grpc` depends on `common` and is the only module that
imports gRPC. The shared wire contracts (`ZetaDecision`, `ReportMessage`,
`WorkerDecision`, `WorkerHeartbeatMessage`), the process-wide stamp source (`StampClock`) and the
utilities both modules use (`NodeIdentity`, `TimeSource`, `PeriodicScheduler`) live in
`common`.

**Core shape:** `Zeta` facade → `DefaultZeta` → `HotKeyCache` (one Caffeine table, `CacheEntry`
values, SingleFlight dedup, TTL/expiry) → `AccessCounter` (access counting, feeding `HotKeyDetector`
and `KeyReporter`), `BroadcastBuffer` / `CacheSyncPublisher` / `SyncReceiver` (sync), and
`KeepWarm` (local hard renewal). The Worker evaluates reported counts and broadcasts HOT/COOL
decisions, which the App tracks as `HeatLease`s in `HeatDirectory` behind epoch/version guards for
prewarm and `KeepWarm` (heat never rewrites entry TTLs). Read paths never wait for the cluster.

## Build

```bash
mvn clean package                                                   # all modules
mvn clean package -P release -Dmaven.test.skip=true -pl .,common,transport-grpc,worker -am  # GPG signing for Maven Central
mvn test                                                            # unit + contract tests across default modules
mvn verify                                                          # full verification, JaCoCo check & aggregate report
mvn -pl common -am test                                             # common module, reactor build
mvn -pl transport-grpc -am test                                     # stream transport, reactor build
mvn -pl worker -am test                                             # worker module, reactor build
mvn -Pgrpc-loopback verify -pl transport-grpc -am                   # real-socket gRPC loopback (Netty PARANOID)
mvn -Pconcurrency test -pl testing/concurrency-verify -am           # Lincheck 4.0 concurrency verification
mvn -Pconcurrency -DskipTests package -pl testing/concurrency-verify -am # shade JCStress 0.16 harness jar
java -jar testing/concurrency-verify/target/jcstress.jar -m quick   # JCStress 0.16 quick memory-model run
mvn -Pmutation test-compile org.pitest:pitest-maven:mutationCoverage -pl common,transport-grpc,worker -am  # PIT 1.31.1 (14 core classes across 3 modules)
mvn -Pfuzz test -pl common -am                                      # Jazzer 0.30.0 WireCodec fuzzing
mvn package -P artifacts -Dmaven.test.skip=true -pl common,transport-grpc,worker -am  # sources & Javadoc jars for published modules
mvn clean package -DskipTests; mvn clean package -P release -Dmaven.test.skip=true -pl .,common,transport-grpc,worker -am  # release without re-running tests
mvn -q -DskipTests package -pl benchmark -am
java -jar benchmark/target/benchmarks.jar HotHitBenchmark           # manual, never CI
python3 scripts/verify_release.py                                   # check release jars, flattened POMs & Java 17 bytecode
python3 scripts/ci_summary.py                                       # summarize Surefire & JaCoCo XML reports
python3 scripts/worker_smoke.py --mode process                      # Worker exec-jar startup & shutdown smoke check
python3 scripts/run_jol_audit.py                                    # dual-mode JOL object-layout audit (+/-UseCompressedOops)
python3 scripts/run_accuracy_audit.py                               # offline 9-scenario detection accuracy audit
python3 -m unittest discover -s scripts -p "test_*.py" -v           # stdlib unit & repo-contract tests for scripts/
```

Java 17. Format before committing: `npx prettier --write .` (plugins and width live in
`.prettierrc.yaml`). Published benchmark numbers and the machine/JVM behind them are in `README.md`.
`mvn -pl worker test` without `-am` resolves `zeta` from the local repository instead of the
reactor and fails with `NoClassDefFoundError` for anything the working tree added.

NullAway runs through Error Prone on every main compilation (`default-compile`). Its default
severity is `ERROR`; pass `-Dnullaway.severity=WARN` for a non-gating local run. Test sources turn
NullAway off in `default-testCompile` (keeping Error Prone bug checks active), and `benchmark` opts
out. Building requires **OpenJDK / Eclipse Temurin 21.0.8+** or **JDK 22+** — the compiler still
targets Java 17 through `--release 17`, and `.mvn/jvm.config` opens the javac packages Error Prone
reads. Oracle JDK 21 lacks the `-XDaddTypeAnnotationsToSymbol=true` behavior required by NullAway
JSpecify mode.

## Documentation map

| Document                                        | Answers                                                                                                                                                                                                                                                                                |
| ----------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `README.md` / `README.zh.md`                    | project overview, benchmarks, Quick Start routing, and documentation/community index                                                                                                                                                                                                   |
| `docs/API.md` / `docs/API.zh.md`                | programmatic `Zeta` facade, policy options, `zeta.async()`, loaders, `ZetaKeyPolicyConfigurer`, and declarative annotations (`@ZetaCached` / `@ZetaPut` / `@ZetaInvalidate`)                                                                                                           |
| `docs/EXTENSIONS.md` / `docs/EXTENSIONS.zh.md`  | `HeatListener`, `SyncListener`, `ZetaErrorListener`, `HeatPolicy`, `SyncPolicy`, `ZetaCacheCustomizer`, `WorkerDiscovery` SPI, and test utilities (`ZetaTestClock` / `ZetaWorkerContainer`)                                                                                            |
| `CONTEXT.md`                                    | domain glossary — Local-Hot vs Cluster-Hot, HeatLease, dataVersion, Decision Validity, lease                                                                                                                                                                                           |
| `docs/CONFIG.md` / `docs/CONFIG.zh.md`          | every property, its default and its effect                                                                                                                                                                                                                                             |
| `docs/MONITOR.md` / `docs/MONITOR.zh.md`        | unified `/actuator/zeta` endpoints (App & Worker) and normalized Micrometer meters                                                                                                                                                                                                     |
| `docs/DEPLOY.md` / `docs/DEPLOY.zh.md`          | Day-1/Day-2 Docker, Compose, Kubernetes, auth-tokens/TLS, rolling rules, and smoke verification                                                                                                                                                                                        |
| `docs/TESTING.md`                               | test tiers, capability annotations, verification profiles, CI tracks, Python harnesses, and hygiene gates                                                                                                                                                                              |
| `docs/design-decisions.md` + `docs/design/*.md` | **why** each mechanism is built this way, the concrete bug/failure it prevents, and the previous shape it replaced; `docs/design-decisions.md` holds System Shape and the domain index, while each subsystem lives in `docs/design/<domain>.md` (including `docs/design/ruled-out.md`) |

## Workflow Rules

1.  **Evaluate before change.** Re-read the related sources. Consider performance, memory,
    concurrency, distributed correctness, caller UX, edge cases and failure modes; state the
    suggestion, reason, impact and approach before modifying.
2.  **Read-only git is allowed; no git writes without asking.** Inspection commands (`status`,
    `diff`, `log`, `show`) are fine; never mutate git state (`add`, `commit`, `push`, `branch`,
    `tag`, `rebase`, `merge`) or run destructive git commands (`checkout`, `restore`, `reset`)
    without asking.
3.  **Cross-check the docs before execution.** Walk the _Documentation map_ and resolve
    contradictions before changing code.
4.  **Design decisions.** Record at the smallest tier that carries it: a local comment for the
    invariant or a pointer, and the owning domain doc under `docs/design/<domain>.md` (indexed by
    `docs/design-decisions.md`) for the rationale (bold claim + why + owner class; `docs/design/ruled-out.md`
    for a reversal). Place every new entry directly in its owning domain section — never append
    chronological review-bucket sections at the bottom. Every design-decision entry must also state
    **the concrete bug or failure the guard prevents** (the observable symptom — a stuck hot key, a
    drain thread burning a core, a ghost COOL — never "for robustness"), why this shape closes it,
    and, when the change reverses a shipped shape, **how the previous shape worked**. The rationale
    and that failure history never sit in the source — see 10. Never create numbered ADR files or an
    ADR directory.
5.  **CONTEXT.md on term clarification.** Add or fix domain terms immediately.
6.  **Read `docs/TESTING.md`, prefer the narrowest test scope, and run relevant script tests.**
    Before writing, classifying, or running tests, consult `docs/TESTING.md` (tiers, capability
    annotations, deterministic helpers, profiles, and hygiene gates). When changing code, always
    start with the narrowest test scope that covers the change — name the covering test classes
    (e.g. `TopK`, `SingleFlight`, `HotKeyCache`, `VersionGuard`, `CacheSyncPublisher/SyncReceiver`,
    `WorkerListener`, `DetectionPipeline`, `KeyReporter`) and run only those
    (`mvn -pl common -am test -Dtest=ZetaReadWriteVerbsTest,HotKeyCacheBatchReadTest,SingleFlightCoalescingTest`),
    not the whole suite. Reserve `mvn test` for architectural changes (a shared contract, a
    cross-module signature, the sync/decision wire, or the build); widen a narrow run only when it
    leaves a named risk uncovered. Pure Javadoc or formatting edits may skip JVM tests, but whenever
    a change touches `scripts/`, `.github/workflows/`, `pom.xml`, `junit-platform.properties`,
    `additional-spring-configuration-metadata.json`, `wire-golden/*.hex`, `WireFrame.java`, Worker
    packaging/Docker/K8s files, or release/layout-audited paths, run the relevant script tests
    (`python3 -m unittest discover -s scripts -p "test_*.py" -v`, plus `verify_release.py`,
    `ci_summary.py`, `worker_smoke.py`, or `run_jol_audit.py` when applicable).
7.  **Doc sync on every code change.** Skim the _Documentation map_ for affected references.
    `README.md`, `API.md`, `EXTENSIONS.md`, `CONFIG.md`, `MONITOR.md` and `DEPLOY.md` each have a `*.zh.md` counterpart — update it in the
    same change, with matching semantics. A `@ConfigurationProperties` change also updates that
    module's `META-INF/additional-spring-configuration-metadata.json` and both `CONFIG` files.
8.  **Code-taste pass.** Re-read the touched methods: drop dead checks and unused parameters, merge
    repeated passes, extract duplicated logic, flatten branches. Separate logically distinct
    blocks inside a method with a blank line so the code breathes instead of reading as one solid
    wall. Re-run the affected tests.
9.  **Validation lives at the boundary; internal APIs assume validated input.** A key, option or
    argument check belongs to the public entry point that owns the contract (`DefaultZeta`,
    `CacheKeysPolicy`, `SyncEvent` / `WireCodec` on the wire) — never repeated inside `HotKeyCache`,
    `AccessCounter`, `KeyReporter`, `BroadcastBuffer`, `CacheSyncPublisher`, `SyncReceiver`,
    the detection pipeline or any other internal collaborator. Before adding a
    guard, ask whether the caller already guarantees it: if it does, drop the guard and state the
    guarantee in the callee's Javadoc instead; if the caller does not, move the check up rather
    than copying it down. One rule, one owner — a duplicated check drifts, and the inner copy
    usually answers a different question than the outer one. Record a relocated contract in
    `docs/design-decisions.md` (design decisions: api surface).
10. **Source comments state the present; history belongs to the docs.Do this when you Read/Write/Review.**
    Source code keeps the **current** invariants and contracts and simple&readable — nothing else.
    A comment says what is true now: the contract, the invariant, units, ordering and visibility constraints, and why a non-obvious line exists. It never narrates how the code got here: no "previously", "used to", "the former
    shape", "legacy", "was replaced by", no before/after diagram of two designs, no
    rejected-alternative or measurement essay, no "why we abandoned X" (the fanout→direct
    decision exchange, the two-map CAS in the sliding window, the in-place decay array are the
    pattern to remove). That narrative lives in `docs/design-decisions.md`: the mechanism's
    section when it explains the current design, the _Ruled out_ entry when it records a
    reversal. Migrate first, then delete it from the source and leave at most a one-line pointer
    (`design decisions: <topic>`). The rule holds for a class header, a method Javadoc and a
    `@param` alike: describe the parameter's contract, not the field it replaced. Runtime
    compatibility wording that a reader must act on (a rolling-upgrade header, a frame field that
    cannot change meaning in place) is a contract, not history — keep it, stated in the present tense.

    _How to apply it on an existing file._ Grep for the markers — `previously`, `used to`, `the former`, `legacy`, `was replaced`, `no longer`, `had been`, `the old`, `the previous design` — and for before/after shapes ("X then Y", "the two-map", "the in-place array"). For each hit, classify before rewriting: (1) does it explain **why the current code is shaped this way**? move it to that mechanism's section of `docs/design-decisions.md`; (2) does it record a **reversal**? move it to _Ruled out_ (a Reversal keeps the claim, the reason it failed and the owner); (3) is it a **contract a reader must act on**? keep it, restated in the present tense. Then delete it from the source, leaving at most `design decisions: <topic>`. A Javadoc that shrinks to one sentence is the correct outcome, not a regression. The same pass applies to test Javadoc: a test comment states the property being pinned, not the bug that motivated it — the bug belongs in the design-doc paragraph the test cites.

11. **Tests earn their place.** Do not test for testing's sake: add a test only when it pins a
    contract, an invariant, a regression, or a boundary that can actually fail, and delete one
    that merely restates the implementation or duplicates another. Never add production code —
    hooks, accessors, seams, flags, or setters — solely to make a test possible. Test through the
    surface the production caller already uses; if that is not enough, the missing seam is a
    design question, not a test helper.
12. **A declaration group reads top to bottom as a staircase: length only increases or only
    decreases.** Fields, parameters and a method's locals are declared so that each line is at
    least as long as the one above it (or at most as long) — one direction per group, no zig-zag.
    Apply it to new code; never reorder a group whose existing shape carries meaning (immutable
    before mutable, wire order, an overload family) or a published signature callers already bind
    to. `ClusterHealth.onHeartbeat`'s outcome locals (`joined`, `rejoined`, `invalidate`,
    `previousEpoch`) are the anchor. Statements keep
    their data-flow order and are never sorted by length; Prettier only wraps lines, so this is a
    review concern.
13. **Subagent review gate.** Before starting a code change — especially a large refactor — ask
    the owner whether to run a post-completion subagent review. Unless the owner narrows it, the
    review brief is: code taste; short, intent-revealing API and method names (rule 14); removal of
    dead, duplicated or over-layered code; whether a ternary or nested expression can replace an
    if/else without hurting readability; the declaration-group staircase (rule 12); whether
    process-wide or long-lived state fields can be bit-packed, weighing the saved footprint
    against the added decoding complexity; and whether every touched design-decision entry states
    the concrete failure it prevents and, for a reversal, how the previous shape worked. The
    subagent must not undo an agreed design decision: it applies only safe, behavior-preserving
    simplifications, reruns the narrowest covering tests, and reports what it deliberately left.
14. **Names follow Caffeine's economy: short, never cryptic, and intent-revealing.** One word when
    one word is exact (`get`, `put`, `invalidate`, `cleanUp`, `estimatedSize`), a qualifier only
    when it changes the answer (`getIfPresent`, `getAllPresent`), and never a word that carries no
    meaning. Name the domain thing (`HotKeyCache`, `KeyReporter`, `VersionGuard`), never the
    pattern or layer around it — no `*Manager`, `*Handler`, `*Helper`, `*Util`, and no `*Impl` on
    the only implementation. Abbreviate only as `CONTEXT.md` already does. A name that needs the
    Javadoc to be understood is not finished: rename it, don't caption it.
15. **A decision settled by measurement carries its data into the design doc.** When a benchmark, a
    sweep, a stress run or a production trace picked a value or a shape — a buffer size, a stride,
    a threshold, a data structure — the owning `docs/design/<domain>.md` keeps the table beside the
    paragraph that states the decision (the mechanism's section, or a `###` under it): the
    observable and its unit, the setup without which the number means nothing
    (hardware, JVM and GC, threads, heap, harness, workload shape, duration), **every** sweep point
    rather than the winning one, and the knee or boundary the data selected. A verdict without its
    table — "consistently fastest", "reduced excess by 51%" — is not evidence: the next reader
    cannot tell a knee from a noise floor, cannot re-run it, and cannot check whether the shipped
    value still matches the data. Cite the `README.md` benchmark block instead of pasting a second
    copy of the same numbers; two tables drift. The source keeps the invariant and at most
    `design decisions: <topic>` (rule 10). Data that contradicts a shipped value is a finding the
    entry states, never a footnote dropped because the change has already landed. The shape to
    follow is _Parameters are measured decisions, not operator knobs_ (WaveCounter).
16. **README edits modify existing text; adding new prose requires asking first.** In
    `README.md` and `README.zh.md`, change existing sentences, table cells and code comments in
    place — do not add new paragraphs, notes, sections or lines. If a change genuinely needs new
    explanatory text with no existing line to modify, ask the owner before adding it.

## Commit messages

Use the structured body style already established in the repository (see `46f36a32`): a
Conventional-Commit subject, then a blank line, area headings with `-` bullets, and a closing
`Verification:` paragraph with the exact commands and counts.

```text
<type>(<scopes>): <imperative summary under ~72 chars>

<Area heading> (one per touched concern, e.g. Documentation / Deployment, CI & examples /
Runtime (common, transport-grpc, worker))

- <bullet: what changed and why, with concrete class, property, endpoint, or command names>
- ...

Verification: <commands run> PASS (<modules, tests, failures/errors, coverage>), ...
```

- Types: `feat`, `fix`, `perf`, `refactor`, `docs`, `test`, `build`, `ci`, `chore`; scopes list the
  touched areas (`common`, `transport-grpc`, `worker`, `testing`, `deploy`, `examples`, `scripts`,
  `docs`) or `all`.
- Group bullets by area instead of one flat list, and keep each bullet self-contained: name the
  concrete class, property, endpoint, or command it changes.
- End with a `Verification:` line listing every command actually run and its pass counts; never
  claim a check that was not executed. A single-concern change may keep the body short, but the
  subject convention and the `Verification:` line still apply.

## Design Principles

- **Authority and degradation.** Heat never rewrites entry TTLs: every L1 fill, write, refresh, and
  `KeepWarm` renewal resolves lifetimes solely from the caller's declaration. Cluster heat lives in
  `HeatDirectory` as `HeatLease`s granted/revoked by Worker decisions behind epoch/version guards;
  a lease authorizes cluster actions only while its Worker incarnation is current
  (`HealthView.isCurrentIncarnation(workerId, epoch)`). A dead or restarted Worker's leases stop
  authorizing prewarm and cluster-scoped business actions while local TopK-driven `KeepWarm`
  continues, and recovery resumes them on the next valid lease. `isClusterHealthy()` is an
  operational health indicator (`zeta.cluster.healthy` / `cluster.health`), not a lease guard.
- **SingleFlight is dedup, not a cache.** The leader removes its flight when the load settles; a
  later miss re-runs the reader. Any L1 write or removal kills an in-flight load.
- **No stateful dependency.** Caffeine in-process; the cluster plane is direct streams. A feature that needs Redis, a
  registry, a distributed lock, a rule store or an L2 is a design change, not a dependency addition.
- **Explicit outcomes.** `LoaderOutcome` distinguishes empty source, failure and three suppression
  causes; `HotKeyCache` owns the throw policy, and a failed load is never a miss.
- **A TTL override of `0` is resolved before entry construction.** `HotKeyCache` and the
  facade/annotation boundaries resolve declarations through `TtlPolicy` (`0` = inherit, `-1` =
  disable soft); `CacheEntry.create` rejects a `0` hard TTL (`Long.MAX_VALUE` is permanent; `0` disables
  soft TTL).
- **Auto-configurations.** Core 4: `ZetaRuntimeAutoConfiguration`, `ZetaAutoConfiguration` (folded
  facade bean registration), `ZetaSchedulingAutoConfiguration`, and
  `ZetaGrpcTransportAutoConfiguration` (alongside `ZetaClusterAutoConfiguration`,
  `ZetaActuatorAutoConfiguration`, `ZetaMicrometerAutoConfiguration`, and
  `ZetaAnnotationAutoConfiguration`). Unified `/actuator/zeta` serves both App (`ZetaEndpoint`)
  and Worker (`ZetaWorkerEndpoint`).
- **Metrics: monotonic totals are `FunctionCounter`, live or decaying values are `Gauge`.**
  No `.total` suffixes on Micrometer names; unsampled gauges report `Double.NaN`.
  `zeta.topk.count` is a gauge because `TopK.total()` is decay-adjusted and moves down. A counter
  never reports `-1`.
- **Concurrency is annotated, not narrated.** A field guarded by a lock carries
  `@GuardedBy("<lock expression>")` (`com.google.errorprone.annotations.concurrent`), so the lock is
  machine-checkable and greppable. The javadoc keeps _why_ the field exists and any ordering or
  visibility argument; it does not repeat which lock. Use `this` for `synchronized` instance
  methods.
- **Merge related code into existing files; do not split by default.** Prefer adding a method,
  helper, inner type, or section to the class that owns the concept over creating a new source
  file. Create a new file only for a distinct domain concept, a published SPI/wire type, or when an
  existing file would otherwise mix unrelated responsibilities; never split purely for line count.
- **Logging.** ERROR for genuine failures, WARN for operational risks, DEBUG for expected edges.
  Never WARN/INFO on a hot path; never log inside `forEach`; a load rejection or designed degradation
  logs at DEBUG and the counter/meter carries the volume.
