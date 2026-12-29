[← Home](../../README.md) · [中文](README.zh.md) · [Deploy Guide](../../docs/DEPLOY.md) · [Next: worker-nacos →](../worker-nacos/README.md)

# Zeta Cluster Compose Demo

Two App instances (`app-1` on `:8081`, `app-2` on `:8082`) and two Zeta Workers (`worker-1`, `worker-2`)
running locally via Docker Compose. Low Worker thresholds (`hot-qps: 20`, `cool-qps: 5`, `cool-for: 10s`)
let the demo complete `HOT -> peer prewarm -> Keep-Warm -> cross-node invalidation -> COOL` in seconds.
The App demonstrates unified multi-parameter `@ZetaCached` templates (`catalog:{categoryId}:{page}`),
Meet-in-the-Middle decoding (`tenants:{tenantId}:{region}:{itemId}` with embedded colons such as `org:acme`),
explicit Spring-managed `KeyDecoder` (`orders:{tenant}:{orderId}`), pattern TTL inheritance (`ZetaKeyPolicyConfigurer`),
batch `zeta.getAll` (`GET /items?ids=a,b`), `HeatListener`, `SyncListener`, `ZetaErrorListener`, shared stream
auth tokens (`zeta.transport.auth-tokens`), readiness/liveness probes, Prometheus metrics (`/actuator/prometheus`),
and hardened non-root layered containers.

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
[0/3] Waiting for app-1 and app-2 health plus 2 connected Workers...
[composite 1/5] Confirming all 3 composite keys are cold on app-2...
                catalog-template: key=catalog:1700000000:2 resident=False clusterHot=False
                tenant-meet-in-middle: key=tenants:org:acme:EU:1700000000 resident=False clusterHot=False
                order-key-decoder: key=orders:org:acme:ord-1700000000 resident=False clusterHot=False
[composite 2/5] Bursting app-1 for all 3 composite keys until Worker promotes HOT & app-2 prewarms...
                catalog-template: HOT + app-2 auto-prewarmed (key=catalog:1700000000:2 loads=1 gen=1)
                tenant-meet-in-middle: HOT + app-2 auto-prewarmed (key=tenants:org:acme:EU:1700000000 loads=1 gen=1)
                order-key-decoder: HOT + app-2 auto-prewarmed (key=orders:org:acme:ord-1700000000 loads=1 gen=1)
[composite 3/5] Reading each prewarmed key once on app-2 (expecting L1 hit with 0 extra origin load)...
                catalog-template: L1 HIT ok loads=1 gen=1 keepWarmArmed=True
                tenant-meet-in-middle: L1 HIT ok loads=1 gen=1 keepWarmArmed=True
                order-key-decoder: L1 HIT ok loads=1 gen=1 keepWarmArmed=True
[composite 4/5] Keeping keys HOT via app-1 only; proving 2 keepWarm cycles on app-2 (1 L1-hit read per cycle for local-read gate)...
                catalog-template: cycle #1 refreshed (loads 1 -> 2, gen=2); gate L1-hit OK
                tenant-meet-in-middle: cycle #1 refreshed (loads 1 -> 2, gen=2); gate L1-hit OK
                order-key-decoder: cycle #1 refreshed (loads 1 -> 2, gen=2); gate L1-hit OK
                catalog-template: cycle #2 refreshed (loads 1 -> 3, gen=3, clusterHot=True)
                tenant-meet-in-middle: cycle #2 refreshed (loads 1 -> 3, gen=3, clusterHot=True)
                order-key-decoder: cycle #2 refreshed (loads 1 -> 3, gen=3, clusterHot=True)
[composite 5/5] Stopping app-1 traffic; waiting for COOL and asserting 0 post-COOL keepWarm loads...
                all COOL & disarmed; baseline loads={'catalog-template': 3, 'tenant-meet-in-middle': 3, 'order-key-decoder': 3}; waiting 12s (> hardTtl 8s + softTtl 3s)...
                catalog-template: post-COOL OK (loads=3, resident=False)
                tenant-meet-in-middle: post-COOL OK (loads=3, resident=False)
                order-key-decoder: post-COOL OK (loads=3, resident=False)
[items] Bursting GET http://127.0.0.1:8081/items/hot-1700000000 until HOT, prewarm, PUT invalidation, and COOL...
        prewarm+hit OK item={'id': 'hot-1700000000', 'name': 'Item hot-1700000000'} originLoads=1 cacheHits=10
        cross-node PUT invalidation OK (app-2 resident=False)
        items COOL OK
PASS: composite (template, Meet-in-the-Middle, KeyDecoder) and items lifecycles verified end-to-end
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
