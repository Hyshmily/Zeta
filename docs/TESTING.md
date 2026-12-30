[← Home](../README.md) · [API](API.md) · [Extensions](EXTENSIONS.md) · [Config](CONFIG.md) · [Deploy](DEPLOY.md) · [Monitor](MONITOR.md) · [Contributing](../CONTRIBUTING.md)

# Testing Guide

Practical reference for writing, classifying, and running tests in Zeta.

## 1. Five-Tier Meta-Annotation Decision Tree

Pick the lightest tier that covers the behavior under test:

```text
Pure logic, no global clock/threads/static state?
  └─ yes ─► @ZetaUnitTest         (tag: unit, parallel CONCURRENT, shared GLOBAL_THREADS read lock)

Touches TimeSource or spawns a small owned thread?
  └─ yes ─► @ZetaContractTest     (tag: contract, serial, VirtualClock + ThreadLeak + Diagnostics)

Needs Spring context, multi-component wiring, or scoped pools?
  └─ yes ─► @ZetaIntegrationTest  (tag: integration, parallel CONCURRENT, ScopedThreadLeak + Diagnostics)

Opens real loopback sockets (gRPC/Netty)?
  └─ yes ─► @ZetaLoopbackTest     (tag: grpc-loopback, serial, opt-in via -Pgrpc-loopback, Netty PARANOID leak detection, *IT classes only)

Stress / high-contention / race-hunting loop?
  └─ yes ─► @ZetaConcurrencyTest  (tag: concurrency, serial, opt-in via -Pconcurrency)
```

For jqwik property tests (`@Property`), annotate the class with `@net.jqwik.api.Tag("unit")` instead of `@ZetaUnitTest` because the jqwik engine does not run Jupiter extensions.

## 2. Capability Annotations

| Annotation                                    | Effect                                                                                                                                                 |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `@WithVirtualClock`                           | Injects `VirtualClock` and holds exclusive `ZetaLocks.TIME_SOURCE` (`READ_WRITE`).                                                                     |
| `@Quarantined(issue, owner, expires, reason)` | Replaces raw `@Disabled` with `@Tag("quarantined")` and mandatory tracking metadata. **14-day SLA**: `TestHygieneTest` fails CI once `expires` passes. |
| `@AllowRealSleep(reason = "...")`             | Explicitly documents a method that must call `Thread.sleep`, `TimeUnit.*.sleep`, or `LockSupport.parkNanos` (repository-wide budget: `<= 5`).          |
| `@WithSeededRandom`                           | Injects a deterministic, seed-reproducible `RandomGenerator`.                                                                                          |
| `@AssertCleanLogs`                            | Fails the test on unexpected `WARN`/`ERROR` logs from the test thread or any Netty `ResourceLeakDetector` `LEAK:` event.                               |

Always assert with AssertJ (`org.assertj.core.api.Assertions`); never use `org.junit.jupiter.api.Assertions`.

## 3. Deterministic Concurrency & Time

Helpers live in `io.github.hyshmily.zeta.testkit`:

- **`VirtualClock`**: Deterministic wall and monotonic clock forwarded to `ClockControl` providers. Prefer `clock.advanceMono(Duration)` and `clock.nanoSource()` over wall-clock delays. For zero or negative monotonic coordinates, use `clock.setMonoMillis(monoMillis)`; `TimeSource.freeze(wallMs, monoMs)` / `TimeSource.unfreeze()` remain available for direct deterministic pinning. (`TimeSource.setTimeOffsetForTest` is removed and banned by `TestHygieneTest`.)
- **`RaceGate`**: Named, one-shot latch registry for staging interleavings without sleeps (`awaitArrivals`, `arriveAndWait`, `release`, `assertBlocked`). Always wrap in try-with-resources so failures never deadlock waiters.
- **`RecordingExecutor`**: Controllable `Executor` supporting `DIRECT` and `MANUAL` stepping (`runNext()`, `runAll()`), fault/rejection injection (`failAt`, `rejectAt`, `rejectAll`), optional `RaceGate` hooks, and failure capture (`assertNoErrors()`).
- **`ManualScheduledExecutor`**: Deterministic `ScheduledExecutorService` driven by an explicit virtual clock (`advance(Duration)`, `advanceMillis(long)`, `runDue()`, `runAllPending()`) with no background threads.
- **`Await`**: Bounded `LockSupport.parkNanos` polling (`Await.until`, `Await.untilAsserted`) replacing `Thread.sleep` loops.
- **`ZetaTestClock`** (`common`, public API; usage examples in [EXTENSIONS §7](EXTENSIONS.md#7-application-testing-utilities-zetatestclock--zetaworkercontainer)): Try-with-resources deterministic clock (`ZetaTestClock.fixed()`, `advance(Duration)`, `customizer()`) that freezes `TimeSource` and doubles as a Caffeine `Ticker` for application tests outside `testing/testkit`.
- **`ZetaWorkerContainer`** (`transport-grpc`, optional Testcontainers; usage examples in [EXTENSIONS §7](EXTENSIONS.md#7-application-testing-utilities-zetatestclock--zetaworkercontainer)): Wraps `ghcr.io/hyshmily/zeta-worker:2.0.0` (exposing gRPC `9090` and management `8080`, waiting on `/actuator/health/readiness`) with `withAppName`, `withGroup`, `withAuthToken`, `withRulesFile`, `workerEndpoint()`, and `managementBaseUrl()`.
- **`ZetaLocks`**: Shared JUnit 5 `@ResourceLock` constants coordinating JVM-global test state: `TIME_SOURCE` (`zeta.time-source`), `VERSION_GUARD` (`zeta.version-guard`), and `GLOBAL_THREADS` (`zeta.global-threads`).

When a background thread is expected to throw a fatal `Error` (captured by `GlobalUncaughtExceptionListener`), consume the expected record explicitly with `GlobalUncaughtExceptionListener.consumeMatching(threadPrefix, predicate)`.

## 4. `WireCodec` `.hex` Golden Workflow

Wire-format compatibility is pinned by checked-in `.hex` fixtures under `common/src/test/resources/wire-golden/`.
The set covers report/decision/heartbeat (including `heartbeat-warming.hex`)/hot-snapshot/sync frames, `TAG_BATCH` (`frame-batch.hex`), `TAG_SUBSCRIBE` (`subscribe-*.hex`), and `REFRESH_BATCH` (`sync-refresh-batch.hex`), plus malformed-input vectors (27 `.hex` files total).

- Normal test runs compare encoded bytes verbatim against the golden `.hex` files.
- Regenerate fixtures locally only when intentionally evolving the wire format by passing `-Dzeta.golden.update=true`, then inspect the binary/hex diff carefully before committing.
- `TestHygieneTest.ciRejectsGoldenUpdateSystemProperty` fails if `zeta.golden.update=true` is ever set while `CI` is truthy.

## 5. Local Command Cheat Sheet

Always include `-am` when selecting a module with `-pl` so reactor classes are resolved cleanly.

On **Windows PowerShell 5.1**, quote `-D` properties containing spaces or `|` (for example `"-Dzeta.surefire.groups=unit | contract"`), and invoke Java via `& "$env:JAVA_HOME\bin\java"` when `JAVA_HOME` differs from `PATH`.

```bash
# Track 1 fast subset (unit + contract)
mvn -T 1C test "-Dzeta.surefire.groups=unit | contract" --no-transfer-progress

# Track 2 full unit + contract + integration + JaCoCo check & aggregate report
mvn -T 1C verify --no-transfer-progress

# Narrow single-module / single-class run
mvn -pl worker -am test -Dtest=HotKeyRegistryTest,TimerWheelTest

# Track 3 real-socket gRPC loopback (with Netty PARANOID leak detection)
mvn -Pgrpc-loopback verify -pl transport-grpc -am --no-transfer-progress

# Track 4 release dry-run (no GPG signing, verifies published artifacts & Java 17 bytecode)
mvn clean -P release -pl .,common,transport-grpc,worker -am -Dmaven.test.skip=true -Dgpg.skip=true package --no-transfer-progress
python3 scripts/verify_release.py

# Stage 4 concurrency verification: Lincheck 4.0 + JCStress 0.16 (testing/concurrency-verify module)
mvn -Pconcurrency test -pl testing/concurrency-verify -am --no-transfer-progress
mvn -Pconcurrency -DskipTests package -pl testing/concurrency-verify -am --no-transfer-progress
java -jar testing/concurrency-verify/target/jcstress.jar -m quick

# Stage 4 mutation testing: PIT 1.31.1 (14 core classes across common, transport-grpc, and worker; HTML + CSV, no <withHistory>)
mvn -Pmutation test-compile org.pitest:pitest-maven:mutationCoverage -pl common,transport-grpc,worker -am --no-transfer-progress

# Stage 4 fuzzing: Jazzer 0.30.0 (28 checked-in binary seeds under common/src/fuzz/resources/)
mvn -Pfuzz test -pl common -am --no-transfer-progress

# Dual-mode JOL 0.17 object-layout audit (+UseCompressedOops and -UseCompressedOops)
mvn -q -DskipTests package -pl benchmark -am --no-transfer-progress
python3 scripts/run_jol_audit.py

# Offline 9-scenario detection accuracy audit (Precision / Recall / F1 / TTD / TTC / False-HOT)
mvn -q -DskipTests package -pl benchmark -am --no-transfer-progress
python3 scripts/run_accuracy_audit.py

# Manual App steady-state allocation profile (idle/active tide, single-Worker flush, local put)
java -jar benchmark/target/benchmarks.jar AppSteadyStateAllocBenchmark -prof gc

# Stdlib unit & repo-contract tests for scripts/
python3 -m unittest discover -s scripts -p "test_*.py" -v
```

Notes on the Stage 4 profiles:

- **`-Pconcurrency`** activates `testing/concurrency-verify` (11 Lincheck 4.0 test classes under `src/test/java`: `CircuitBreakerLincheckTest`, `EntryLifecycleLincheckTest`, `SingleFlightLincheckTest`, `WaveCounterCeilsLincheckTest`, `HeavyKeeperLincheckTest`, `KeyDispatcherLincheckTest`, `SessionStateLincheckTest`, `MonotonicStampClockLincheckTest`, `HotKeyRegistryLincheckTest`, `SlidingWindowDetectorLincheckTest`, `DecisionDispatcherPendingLincheckTest`; and 5 JCStress 0.16 tests under `src/main/java`). `maven-shade-plugin` produces `testing/concurrency-verify/target/jcstress.jar`.
- **`-Pmutation`** runs PIT 1.31.1 (`pitest-junit5-plugin` 1.2.3) scoped to 14 core classes across three modules: `common` (`VersionGuard`, `TtlPolicy`, `CircuitBreaker`, `WireCodec`, `HeavyKeeper`), `transport-grpc` (`SessionRegistry`, `ZetaGrpcTransportAutoConfiguration$DownlinkDispatcher`, `GrpcTransport`), and `worker` (`SlidingWindowDetector`, `RuleResolver`, `RuleSet`, `TimerWheel`, `HotKeyRegistry`, `DecisionDispatcher`). Reports land in `<module>/target/pit-reports/` in `HTML` and `CSV` format (`<timestampedReports>false</timestampedReports>`, no `<withHistory>` because history support requires ArcMutate).
- **`-Pfuzz`** adds `common/src/fuzz/java` and `common/src/fuzz/resources` via `build-helper-maven-plugin` and runs `WireCodecFuzzTest` (`@Tag("fuzz")`) with Jazzer 0.30.0 against 28 checked-in binary seeds under `common/src/fuzz/resources/io/github/hyshmily/zeta/transport/wire/WireCodecFuzzTestInputs/`.
- Transport auto-configuration tests split around `ZetaGrpcTransportAutoConfiguration` (`ZetaGrpcTransportAutoConfigurationTest` for Spring bean wiring and condition gates; dedicated link/auth/TLS/DNS tests for transport runtime behavior).

## 6. CI Tracks & Nightly Jobs

**CI (`.github/workflows/ci.yml`)** — docs-only diffs (`*.md`, `docs/**`, `LICENSE`) skip heavy jobs via `changes`:

| Track / Job                 | Command / Responsibility                                                                                                                                                                                                                                                                               |
| --------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `lint`                      | Runs `npx prettier --check .` and `python3 -m unittest discover -s scripts -p "test_*.py" -v` on every push and PR, including docs-only diffs.                                                                                                                                                         |
| `k8s-validate`              | Runs `helm lint --strict`, `kubeconform -strict`, and `python3 scripts/verify_helm.py` across `worker/kubernetes.yaml` and 6 Helm values scenarios (`single-tenant-default`, `single-tenant-rules-list`, `multi-tenant`, `tls-pem-mtls`, `tls-ssl-bundle`, `servicemonitor-and-networkpolicy`).        |
| `examples`                  | Installs reactor artifacts (`-DskipTests -Djacoco.skip=true`) and runs `mvn test` across the three standalone example projects (`examples/standalone`, `examples/cluster-compose`, `examples/worker-nacos`).                                                                                           |
| Track 2 (`verify`)          | `mvn -T 1C verify --no-transfer-progress`, `python3 scripts/ci_summary.py --enforce-aggregate`, uploads `failure-diagnostics-verify` on failure, uploads `jacoco-report` (`common`, `transport-grpc`, `worker`, and `testing/coverage-report/target/site/jacoco-aggregate/`), and publishes Coveralls. |
| Track 4 (`release-dry-run`) | `mvn clean -P release -pl .,common,transport-grpc,worker -am -Dmaven.test.skip=true -Djacoco.skip=true -Dgpg.skip=true package --no-transfer-progress && python3 scripts/verify_release.py`.                                                                                                           |
| `finish`                    | Closes the parallel Coveralls build for `common,transport-grpc,worker`.                                                                                                                                                                                                                                |

Automated dependency and workflow-action updates are configured in `.github/dependabot.yml` (weekly grouped updates for `maven`, `github-actions`, and `docker` under `/worker`; monthly grouped updates for `npm`).

**Nightly (`.github/workflows/nightly.yml`)** — runs daily at `03:00 UTC` (plus manual `workflow_dispatch`):

| Job                       | Command / Responsibility                                                                                                                                                                                                                                                         |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `jdk17-runtime`           | Runs full `mvn -T 1C verify -Djacoco.skip=true "-Dzeta.test.jvm=${JDK17_JAVA}" --no-transfer-progress` on a JDK 17 test JVM, then `python3 scripts/worker_smoke.py --mode process` and `python3 scripts/worker_smoke.py --mode docker --remove-image`.                           |
| `grpc-loopback` (Track 3) | `mvn -Pgrpc-loopback verify -Djacoco.skip=true "-Dzeta.surefire.excludedGroups=unit,contract,integration,grpc-loopback,concurrency,quarantined" -pl transport-grpc -am --no-transfer-progress` with Netty `PARANOID` leak detection (Failsafe `*IT` only).                       |
| `grpc-compat`             | `mvn test -Djacoco.skip=true -Denforcer.skip=true -Dgrpc.version=1.72.0 -pl transport-grpc -am --no-transfer-progress` (downlevel gRPC 1.72.0 compatibility check).                                                                                                              |
| `concurrency`             | Runs Lincheck and shades JCStress (`mvn -Pconcurrency package -pl testing/concurrency-verify -am --no-transfer-progress`), then JCStress quick mode (`java -jar testing/concurrency-verify/target/jcstress.jar -m quick`).                                                       |
| `mutation`                | `mvn -Pmutation test-compile org.pitest:pitest-maven:mutationCoverage -pl common,transport-grpc,worker -am --no-transfer-progress`; uploads `common/target/pit-reports/`, `transport-grpc/target/pit-reports/`, and `worker/target/pit-reports/` (14-day retention).             |
| `fuzz`                    | Runs on every scheduled nightly (`github.event_name == 'schedule'` or `inputs.run_fuzz != false`; manual dispatch defaults to `true`, opt out via `run_fuzz=false`): `mvn -Pfuzz test -pl common -am --no-transfer-progress`.                                                    |
| `jol-layout`              | `mvn -q -DskipTests package -pl benchmark -am --no-transfer-progress && python3 scripts/run_jol_audit.py --output target/jol-layout-report.md`; uploads `jol-layout-report`.                                                                                                     |
| `accuracy-audit`          | `mvn -q -DskipTests package -pl benchmark -am --no-transfer-progress && python3 scripts/run_accuracy_audit.py --output target/accuracy-audit-report.md` (9 deterministic scenarios); uploads `accuracy-audit-report`.                                                            |
| `quarantined-probe`       | Non-blocking run of `@Tag("quarantined")` tests across Surefire and Failsafe (`mvn verify -Djacoco.skip=true "-Dzeta.surefire.groups=quarantined" -Dzeta.surefire.excludedGroups= "-Dzeta.failsafe.groups=quarantined" -Dzeta.failsafe.excludedGroups= --no-transfer-progress`). |

**Publish (`.github/workflows/publish.yml`)** — runs on `v*` tag pushes (plus `workflow_dispatch`, where only `verify` runs as a dry run):

| Job               | Command / Responsibility                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `verify`          | On tags, checks the tag equals the `pom.xml` version (single gate for both publish jobs); runs `mvn -T 1C verify --no-transfer-progress` and `python3 -m unittest discover -s scripts -p "test_*.py" -v`; builds `mvn clean -P artifacts package -Dmaven.test.skip=true -Dzeta.testjar.skip=true -pl .,common,transport-grpc,worker -am --no-transfer-progress`; runs `python3 scripts/verify_release.py`; smoke-tests the Worker Docker image; and scans the locally built Worker image with Trivy (`aquasecurity/trivy-action`, `severity: CRITICAL,HIGH`, `ignore-unfixed: true`, `exit-code: "1"`, `trivyignores: .trivyignore.yaml`) before publishing. |
| `publish`         | Tag-push gated (`environment: release`); deploys `zeta-parent`, `zeta`, `zeta-transport-grpc`, and `zeta-worker` to GitHub Packages (`-P artifacts,github-packages`), pushes multi-arch (`linux/amd64,linux/arm64`) `ghcr.io/hyshmily/zeta-worker:<version>` with OCI labels, provenance, and SBOM, and creates the GitHub Release with JARs, sources, Javadocs, Worker archives (bundling `worker/`, `deploy/`, and `docs/`), and `SHA256SUMS.txt`.                                                                                                                                                                                                         |
| `publish-central` | Tag-push gated (`environment: maven-central`); imports `secrets.GPG_PRIVATE_KEY` and runs `mvn clean -P release deploy -pl .,common,transport-grpc,worker -am -Dmaven.test.skip=true -Djacoco.skip=true -Dmdep.analyze.skip=true --batch-mode --no-transfer-progress`. `setup-java` supplies the `central` credentials from `secrets.CENTRAL_USERNAME` / `secrets.CENTRAL_PASSWORD` (Central Portal user token), and `maven-gpg-plugin` reads `MAVEN_GPG_PASSPHRASE` from `secrets.GPG_PASSPHRASE`; `autoPublish=true` publishes after validation.                                                                                                           |

## 7. Polyglot Python Harness Scripts

All scripts under `scripts/` use Python 3 stdlib only:

| Script                           | Purpose                                                                                                                                                                                                                                                                                                                                                                                                         |
| -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `scripts/harness.py`             | Shared helper module providing the repository root, namespace-agnostic POM queries (`pom_version`, `pom_artifact_id`, `reactor_modules`), `java` lookup (`JAVA_HOME` then `PATH`), and `$GITHUB_STEP_SUMMARY` appending.                                                                                                                                                                                        |
| `scripts/verify_release.py`      | Verifies published artifacts (`common`, `transport-grpc`, `worker`), checks reactor JARs exclude `junit-platform.properties`, validates flattened POMs (no `<modules>`, internal artifacts, `test` scope, profiles, or unresolved properties), and verifies Java 17 bytecode (`major <= 61`) in published JARs and Worker classes.                                                                              |
| `scripts/ci_summary.py`          | Aggregates Surefire/Failsafe XML and per-module JaCoCo XML across reactor modules declared in `pom.xml` plus the aggregate JaCoCo report into a Markdown table, appends to `$GITHUB_STEP_SUMMARY` when set, and fails under `--enforce-aggregate` if the aggregate report is missing, unreadable, empty, or below the line/branch floors.                                                                       |
| `scripts/worker_smoke.py`        | Runtime smoke & verification harness for the packaged Worker artifact (`--mode process`, `--mode docker`, or `--mode verify --http ... --grpc ...`) with health/metrics checks, TCP gRPC checks, early-exit detection, and graceful shutdown (`POST /actuator/shutdown` on Windows, `SIGTERM` on POSIX).                                                                                                        |
| `scripts/verify_helm.py`         | Lints `deploy/helm/zeta-worker/` with `helm lint --strict`, validates `worker/kubernetes.yaml` and 6 rendered Helm scenarios against Kubernetes and CRD schemas via `kubeconform -strict`, and checks the rendered ConfigMap `application.yml` structure and fragments.                                                                                                                                         |
| `scripts/run_jol_audit.py`       | Dual-mode JOL 0.17 object-layout audit harness for `ObjectLayoutAudit` under `-XX:+UseCompressedOops` and `-XX:-UseCompressedOops`.                                                                                                                                                                                                                                                                             |
| `scripts/run_accuracy_audit.py`  | Offline deterministic detection-accuracy audit harness executing `DetectionAccuracyAudit` (no `-Djol.magicFieldOffset=true` flag) across 9 scenarios against `ExactWindowOracle` and emitting a Markdown report.                                                                                                                                                                                                |
| `scripts/test_scripts.py`        | Stdlib `unittest` suite covering `harness.py`, `verify_release.py`, `ci_summary.py`, `worker_smoke.py`, `verify_helm.py`, `run_jol_audit.py`, and `run_accuracy_audit.py`.                                                                                                                                                                                                                                      |
| `scripts/test_repo_contracts.py` | Stdlib `unittest` repo-contract suite checking `wire-golden/*.hex` vectors, `additional-spring-configuration-metadata.json` integrity/uniqueness, Worker packaging/K8s/Compose contracts, workflow/Dependabot/Trivy/`k8s-validate` hardening, `examples/` POM parity, `junit-platform.properties` parity, Markdown links/anchors/tables, EN/ZH parity (`DOC_PAIR_FILES`), and metadata-to-`CONFIG.md` coverage. |

## 8. Dual-Track `junit-platform.properties`

Test modules carry `src/test/resources/junit-platform.properties` with deterministic defaults (`concurrent` class execution, 30 s timeouts with thread dumps, `ClassOrderer$ClassName`, `ReplaceUnderscores`, `jqwik.database=target/jqwik-database`, `jqwik.failures.report=failure`). Using the forward-slash relative path `target/jqwik-database` keeps jqwik's database inside each module's ignored `target/` directory without triggering backslash escaping in `.properties` parsing on Windows.

Surefire and Failsafe mirror those parameters in the root `pom.xml`, allowing Maven properties such as `-Dzeta.parallel.classes=same_thread` or `-Dzeta.surefire.groups=...` to override them in CI without rewriting resource files. `maven-jar-plugin` excludes `**/junit-platform.properties` from every packaged JAR, and `TestHygieneTest` + `scripts/verify_release.py` enforce that no published artifact leaks it.

## 9. Architecture & Source Hygiene Gates

`ZetaArchitectureRules` (enforced with empty allowlists in `CommonArchitectureRulesTest`, `TransportArchitectureRulesTest`, `WorkerArchitectureRulesTest`, and `IntegrationArchitectureRulesTest`) verifies:

- **7 bytecode test-hygiene rules**: `noJunitAssertions`, `noReflectionInTests`, `noConsoleOutputInTests`, `noBareNewThreadInTests`, `noPerClassLifecycleInTests`, `noRawDisabledInTests`, and `noUncontrolledRandomInUnitTests`.
- **Layered tier annotation**: `topLevelTestsHaveLayeredAnnotation` (five `@Zeta*Test` annotations for Jupiter classes; `@net.jqwik.api.Tag` for jqwik `@Property` classes).
- **Loopback naming**: `loopbackAnnotationOnlyOnITClasses` (enforced in `common`, `transport-grpc`, `worker`, and `testing/integration-tests` so `@ZetaLoopbackTest` runs under Failsafe).
- **Production boundaries** (per module): `noInternalLeakOnPublicApi`, `slicesFreeOfCycles`, `coreCacheAndAlgorithmsIndependentOfSpringAndGrpc`, `noCurrentTimeMillisOutsideTimeSource`, and `noNanoTimeOutsideAllowed`.

`TestHygieneTest` (scanning all eight modules' `src/test/java` including `testing/concurrency-verify`, plus `common/src/fuzz/java` and `testing/concurrency-verify/src/main/java`) enforces:

- Zero `@Tag("flaky")` occurrences in test sources.
- Complete, unexpired `@Quarantined` metadata (14-day SLA).
- No `Thread.sleep`, `TimeUnit.*.sleep`, or `LockSupport.parkNanos` without `@AllowRealSleep`, and at most 5 `@AllowRealSleep` methods repository-wide (currently 4).
- No `TimeSource.setTimeOffsetForTest` in tests (method removed from `TimeSource`).
- Test source file size gate: warn > 25 KiB, fail > 30 KiB.
- Non-publish modules (`testing/testkit`, `testing/integration-tests`, `testing/coverage-report`, `benchmark`, `testing/concurrency-verify`) declare `<zeta.publish.skip>true</zeta.publish.skip>`, and no packaged JAR contains `junit-platform.properties`.
- `CI` runs fail if `zeta.golden.update=true` is set.
- `qodana.yaml` defines the baseline static-analysis configuration (`qodana.starter` profile on `jetbrains/qodana-jvm:2026.3`, `projectJDK: "21"`); hand-maintained `additional-spring-configuration-metadata.json` omits `"type"` on inner-class generic maps/lists so generated metadata owns the `$` binary name.
