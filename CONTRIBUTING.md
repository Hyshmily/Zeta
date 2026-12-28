[← Home](README.md) · [Code of Conduct](CODE_OF_CONDUCT.md) · [Security](SECURITY.md) · [Testing](docs/TESTING.md) · [PR Template](.github/PULL_REQUEST_TEMPLATE.md)

# Contributing to Zeta

Thank you for contributing to Zeta. By participating in this project, you agree to abide by the [Code of Conduct](CODE_OF_CONDUCT.md). This guide covers repository layout, environment setup, local verification, coding conventions, and the pull request workflow.

## Prerequisites

- **Build JVM**: **OpenJDK / Eclipse Temurin 21.0.8+** or **JDK 22+**.
  - Maven compiles with `--release 17`, so published bytecode always targets Java 17.
  - **Oracle JDK 21 warning**: Oracle JDK 21 does not match the `-XDaddTypeAnnotationsToSymbol=true` behavior required by NullAway JSpecify mode in this build; use Eclipse Temurin / OpenJDK 21.0.8+ or JDK 22+.
  - `.mvn/jvm.config` opens the `jdk.compiler` packages required by Error Prone and NullAway.
- **Maven**: **3.9.0+** (enforced by `maven-enforcer-plugin`).
- **Node.js**: **22** (for Prettier formatting checks via `npx prettier --check .`).
- **Python 3**: stdlib only (for harness scripts and repository-contract tests under `scripts/`).

## Repository Layout

| Path                         | Purpose                                                                                       |
| ---------------------------- | --------------------------------------------------------------------------------------------- |
| `common`                     | Core App L1 cache, HeavyKeeper detector, annotations, Spring Boot starter (`zeta`)            |
| `transport-grpc`             | Bidirectional gRPC HTTP/2 stream transport and Worker discovery (`zeta-transport-grpc`)       |
| `worker`                     | Standalone Worker cluster server, Dockerfile, Compose, and Kubernetes manifests               |
| `testing/testkit`            | Deterministic test utilities (`VirtualClock`, `RaceGate`, `RecordingExecutor`, `Await`)       |
| `testing/integration-tests`  | Cross-module integration verification                                                         |
| `testing/concurrency-verify` | Lincheck 4.0 linearizability and JCStress 0.16 memory-model suite (`-Pconcurrency`)           |
| `testing/coverage-report`    | Aggregated JaCoCo coverage report (`testing/coverage-report/target/site/jacoco-aggregate/`)   |
| `benchmark`                  | JMH microbenchmarks, JOL object-layout audit, and 9-scenario offline `DetectionAccuracyAudit` |
| `deploy/`                    | Helm chart (`deploy/helm/zeta-worker/`) and Prometheus/Grafana observability manifests        |
| `examples/`                  | Runnable `standalone`, `cluster-compose`, and `worker-nacos` sample applications              |
| `scripts/`                   | Stdlib-only Python harness scripts and repository-contract tests                              |
| `docs/`                      | Bilingual API, extensions, config, monitoring, deploy, testing, and design documentation      |

## Build and Verification

Always include `-am` when selecting a module with `-pl` so reactor dependencies resolve from the working tree instead of `~/.m2`.

```bash
# Fast unit + contract subset
mvn -T 1C test "-Dzeta.surefire.groups=unit | contract" --no-transfer-progress

# Full verification (unit, contract, integration, JaCoCo checks, dependency analysis)
mvn -T 1C verify --no-transfer-progress

# Narrow single-module / test-class run
mvn -pl common -am test -Dtest=HotKeyCacheBatchReadTest,SingleFlightCoalescingTest

# Downlevel gRPC compatibility check (when touching transport-grpc)
mvn test -Djacoco.skip=true -Denforcer.skip=true -Dgrpc.version=1.72.0 -pl transport-grpc -am --no-transfer-progress

# Formatting check / auto-format
npx prettier --check .
npx prettier --write .

# Python harness and repository-contract checks
python3 -m unittest discover -s scripts -p "test_*.py" -v
```

NullAway runs at `ERROR` severity on all main compilations via Error Prone. For temporary local exploration, `-Dnullaway.severity=WARN` downgrades it to warnings; pull requests must pass at `ERROR`.

Additional verification profiles (`-Pgrpc-loopback`, `-Pconcurrency`, `-Pmutation`, `-Pfuzz`, and JOL layout audits) are documented in [docs/TESTING.md](docs/TESTING.md).

## Test Tiers and Hygiene

Consult [docs/TESTING.md](docs/TESTING.md) before adding or classifying tests:

- `@ZetaUnitTest` — pure logic, parallel, no global clock or threads.
- `@ZetaContractTest` — `VirtualClock` or small owned threads, serial.
- `@ZetaIntegrationTest` — Spring context or multi-component wiring.
- `@ZetaLoopbackTest` — real-socket gRPC/Netty `*IT` tests (`-Pgrpc-loopback`, Netty `PARANOID`).
- `@ZetaConcurrencyTest` — stress / race-hunting loops (`-Pconcurrency`).

Use AssertJ for assertions, deterministic helpers from `testing/testkit` (`VirtualClock`, `RaceGate`, `RecordingExecutor`, `Await`), and avoid sleeping unless explicitly justified with `@AllowRealSleep`.

## Code and Documentation Standards

- **Validation at the boundary**: validate inputs at public entry points (`DefaultZeta`, `CacheKeysPolicy`, `SyncEvent`, `WireCodec`); internal collaborators assume validated input.
- **Present-tense source comments**: source comments state current contracts and invariants; rationale, failure history, and reversals live in `docs/design/*.md` (indexed by [docs/design-decisions.md](docs/design-decisions.md)).
- **Concurrency annotations**: guard locked fields with `@GuardedBy("<lock>")`.
- **Naming**: keep names short, exact, and domain-oriented (avoid `*Manager`, `*Handler`, `*Helper`, `*Util`, and `*Impl` on single implementations).
- **Documentation & metadata sync**: any change to public APIs or annotations updates [docs/API.md](docs/API.md) + [docs/API.zh.md](docs/API.zh.md) (and [docs/EXTENSIONS.md](docs/EXTENSIONS.md) + [docs/EXTENSIONS.zh.md](docs/EXTENSIONS.zh.md) for listeners, policies, customizers, discovery SPI, or test helpers). Any change to `@ConfigurationProperties` updates the module's `META-INF/additional-spring-configuration-metadata.json` and both [docs/CONFIG.md](docs/CONFIG.md) and [docs/CONFIG.zh.md](docs/CONFIG.zh.md). Any change to endpoints or Micrometer meters updates both [docs/MONITOR.md](docs/MONITOR.md) and [docs/MONITOR.zh.md](docs/MONITOR.zh.md). Any change to deployment, packaging, or upgrade steps updates both [docs/DEPLOY.md](docs/DEPLOY.md) and [docs/DEPLOY.zh.md](docs/DEPLOY.zh.md). Keep English and Chinese counterparts semantically aligned.
- **Domain terms**: update [CONTEXT.md](CONTEXT.md) when introducing or clarifying a domain concept.

## Pull Request Process

1. For large public API, configuration, wire protocol (`WireCodec`), or architectural changes, open an issue first to align on design before writing code.
2. Keep pull requests focused on a single concern; avoid unrelated formatting churn.
3. Run the narrowest covering Maven tests, `npx prettier --check .`, and `python3 -m unittest discover -s scripts -p "test_*.py" -v` when touching scripts, workflows, POMs, metadata, wire fixtures, packaging, or docs.
4. Fill out the [pull request template](.github/PULL_REQUEST_TEMPLATE.md) with what changed, why, linked issues (`Closes #<id>`), any breaking changes, and the exact verification commands run.
5. Follow the commit-message structure in [AGENTS.md](AGENTS.md#commit-messages): a Conventional-Commit subject, an area-grouped bullet body, and a closing `Verification:` line with the commands actually run.
6. For security vulnerabilities, **do not** open a public issue or pull request — follow [SECURITY.md](SECURITY.md).

## License

By contributing to Zeta, you agree that your contributions will be licensed under the [Apache License 2.0](LICENSE).
