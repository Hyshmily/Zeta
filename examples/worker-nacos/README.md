[← Home](../../README.md) · [中文](README.zh.md) · [Deploy §4](../../docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging) · [Extensions §6](../../docs/EXTENSIONS.md#6-custom-worker-service-discovery-workerdiscovery-spi)

# Zeta Worker + Nacos Discovery Example

Production-ready custom Spring Boot Worker packaging `io.github.hyshmily:zeta-worker:2.0.0` alongside
Alibaba Nacos Discovery, explicit liveness/readiness probe groups, graceful shutdown timing, hot-reloadable
external rules (`config/application.yml`), and a layered non-root Docker image + Compose stack.
See [Deployment Guide §4](../../docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging)
for Consul, Eureka, external config centers, and custom `WorkerDiscovery` SPI details.

> To run against a local source checkout instead of the published `2.0.0` artifacts, run
> `mvn clean install -pl worker -am -DskipTests` from the repository root first.

## 1. Run Locally Against Nacos

Start a local Nacos 3.x server on `127.0.0.1:8848` (or set `NACOS_ADDR`), then launch the Worker:

```bash
cd examples/worker-nacos
NACOS_ADDR=127.0.0.1:8848 \
  ZETA_APP_NAME=order-service \
  ZETA_WORKER_NODE_ID=worker-1 \
  SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:./config/ \
  mvn spring-boot:run
```

By default, local runs persist the epoch file under `${java.io.tmpdir}/zeta-epoch-<id>` (set
`ZETA_WORKER_EPOCH_FILE=./target/worker-1-epoch` if you want a project-local file without dirtying git).
The Worker registers as service `zeta-worker` with metadata `"zeta.grpc.port": "9090"` and exposes
`/actuator/health` (`/liveness`, `/readiness`) and `/actuator/prometheus` on port `8080`.
Set `MANAGEMENT_EXPOSURE=health,prometheus,zeta` only on private/internal networks when you want
`/actuator/zeta` enabled.

## 2. Run with Docker Compose (Nacos + Worker)

```bash
cd examples/worker-nacos
mvn package -DskipTests
docker compose up -d --build
```

`docker-compose.yml` starts standalone Nacos (`nacos/nacos-server:v3.0.3`, HTTP `:8848`, gRPC `:9848`,
console `:8880`) and bind-mounts `./config` read-only at `/etc/zeta` plus a persistent epoch volume at
`/var/lib/zeta`. The image sets `SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/etc/zeta/` so Spring loads
`/etc/zeta/application.yml` at startup and `WorkerConfigReloader` watches the directory across atomic swaps.

## 3. External Rules Hot-Reload and Production Security

`config/application.yml` demonstrates `hot-qps`, relative `hot-share`, EWMA `surge-ratio`, and fixed-expire
`cool-after` rules. Edits to `config/application.yml` hot-reload `defaults`/`rules`, `auth-tokens`, and
`allowed-client-identities` automatically via `WorkerConfigReloader` without restarting the Worker.

Before deploying to production:

- Enable `zeta.transport.auth-tokens` (dual-active rotation) and/or TLS/mTLS (`zeta.transport.tls.*` with
  `allowed-client-identities` per tenant when sharing a CA; see the commented template in
  `config/application.yml` and [Deployment Guide §5](../../docs/DEPLOY.md#5-security-auth-token-and-tls--mtls)).
- Enable Nacos authentication (`NACOS_AUTH_ENABLE=true`) and replace all dev secrets.

## 4. Point Apps at Nacos

Add `org.springframework.cloud:spring-cloud-commons` and `com.alibaba.cloud:spring-cloud-starter-alibaba-nacos-discovery`
to your App (alongside `io.github.hyshmily:zeta-transport-grpc:2.0.0`), then configure:

```yaml
zeta:
  app-name: order-service
  workers:
    - "discovery://zeta-worker?port-meta=zeta.grpc.port&default-port=9090"
```

Every App connects directly to every live Worker instance in an `N×M` mesh (never behind a single VIP).

## Test

Runs offline with Nacos registration disabled and an ephemeral gRPC port, verifying Worker bean wiring,
probe groups, `/actuator/prometheus`, shutdown phase, and `config/application.yml` loading/reloading:

```bash
cd examples/worker-nacos
mvn test
```

## Tear Down

```bash
docker compose down -v
```

## Next Steps

- Review Consul, Eureka, and custom `WorkerDiscovery` setups in [Deployment Guide §4](../../docs/DEPLOY.md#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging) and [Extensions §6](../../docs/EXTENSIONS.md#6-custom-worker-service-discovery-workerdiscovery-spi).
