[← Home](../../README.md) · [中文](README.zh.md) · [Deploy Guide](../../docs/DEPLOY.md) · [Next: worker-nacos →](../worker-nacos/README.md)

# Zeta Cluster Compose Demo

Two App instances (`app-1` on `:8081`, `app-2` on `:8082`) and two Zeta Workers (`worker-1`, `worker-2`)
running locally via Docker Compose. Low Worker thresholds (`hot-qps: 20`, `cool-qps: 5`, `cool-for: 10s`)
let the demo complete `HOT -> peer prewarm -> Keep-Warm -> cross-node invalidation -> COOL` in seconds.
The App demonstrates pattern TTL inheritance (`ZetaKeyPolicyConfigurer`), batch `zeta.getAll` (`GET /items?ids=a,b`),
`HeatListener`, `SyncListener`, `ZetaErrorListener`, shared stream auth tokens (`zeta.transport.auth-tokens`),
readiness/liveness probes, and hardened non-root layered containers.

See the real-time QPS and cross-node hit-rate charts at the top of the [repository README](../../README.md).

## Prerequisites

- JDK 17+ and Maven 3.9+ (building with OpenJDK/Temurin 21.0.8+ or JDK 22+ from a source checkout)
- Docker with Compose v2
- Python 3 (stdlib only; no extra packages required)

## Launch and Run

### Option A: Published Worker Image (GHCR)

```bash
cd examples/cluster-compose
mvn package -DskipTests
docker compose up -d --build
python3 demo.py
```

### Option B: Local Source-Build Overlay

When running from a local source checkout instead of the published `2.0.0` artifacts (Maven Central and GHCR), install the reactor
modules and build the Worker exec-jar from the repository root first, then layer `docker-compose.local.yml`:

```bash
# From the repository root
mvn clean install -pl worker -am -DskipTests

cd examples/cluster-compose
mvn package -DskipTests
docker compose -f docker-compose.yml -f docker-compose.local.yml up -d --build
python3 demo.py
```

### Auth Token and Batch Read

`docker-compose.yml` wires a shared stream auth token across both Workers (`ZETA_TRANSPORT_AUTH_TOKENS_0`)
and both Apps (`ZETA_TRANSPORT_AUTH_TOKEN`, default `demo-dev-token`). Override it before starting:

```bash
ZETA_TRANSPORT_AUTH_TOKEN=replace-with-strong-secret docker compose up -d --build
```

In production, rotate tokens without downtime using ordered secrets (`ZETA_TRANSPORT_AUTH_TOKENS_0` +
`ZETA_TRANSPORT_AUTH_TOKENS_1`), and never pass an empty string `""` (blank tokens fail startup validation).

Try the programmatic batch endpoint on either App:

```bash
curl -s "http://127.0.0.1:8081/items?ids=a,b"
```

## Expected Output

```text
[1/5] Waiting for app-1 and app-2 health plus 2 connected Workers...
      app-2 before burst (hot-1700000000): resident=False originLoads=0
[2/5] Bursting GET http://127.0.0.1:8081/items/hot-1700000000 until Worker broadcasts HOT...
      app-1 clusterHot=True keepWarmArmed=True originLoads=1
      app-2 clusterHot=True resident=True keepWarmArmed=False originLoads=1
[3/5] Reading prewarmed item on app-2 (expecting L1 hit with zero extra origin load)...
      app-2 item={'id': 'hot-1700000000', 'name': 'Item hot-1700000000'} originLoads=1 cacheHits=1 keepWarmArmed=True
[4/5] Updating item on app-1 and verifying cross-node invalidation on app-2...
      app-1 wrote {'id': 'hot-1700000000', 'name': 'Updated by app-1'}; app-2 peek confirmed resident=False
[5/5] Waiting for COOL broadcast (cool-for=10s)...
      PASS: both app-1 and app-2 returned to clusterHot=False
```

## Test

Runs offline with `zeta.cluster.enabled=false` to verify context wiring, pattern TTL inheritance, batch `getAll`,
listener beans, auth token binding, and Actuator probes:

```bash
cd examples/cluster-compose
mvn test
```

## Tear Down

```bash
docker compose down -v
```

## Next Steps

- Customize heat/sync hooks via [Extensions & SPI Guide](../../docs/EXTENSIONS.md).
- Add dynamic service discovery with [worker-nacos](../worker-nacos/README.md).
