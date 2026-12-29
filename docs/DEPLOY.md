[← Home](../README.md) · [中文](DEPLOY.zh.md) · [API](API.md) · [Extensions](EXTENSIONS.md) · [Config](CONFIG.md) · [Monitor](MONITOR.md)

# Zeta Deployment Guide

Day-1 deployment and Day-2 operations guide for the standalone Zeta Worker (`ghcr.io/hyshmily/zeta-worker:2.0.0`) and custom Spring Boot Workers (`io.github.hyshmily:zeta-worker:2.0.0`) across Docker, Docker Compose, Kubernetes, service registries (Nacos / Consul / Eureka / Spring Cloud), and bare-metal/VM runtimes.

## Table of Contents

- [1. Runtime Requirements and Image Layout](#1-runtime-requirements-and-image-layout)
- [2. Docker and Docker Compose](#2-docker-and-docker-compose)
- [3. Kubernetes StatefulSet](#3-kubernetes-statefulset)
- [4. Service Registry Integration (Nacos / Consul / Eureka) and Custom Worker Packaging](#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging)
- [5. Security: Auth Token and TLS / mTLS](#5-security-auth-token-and-tls--mtls)
- [6. Rolling Rule Updates and `rulesHash` Verification](#6-rolling-rule-updates-and-ruleshash-verification)
- [7. Post-Deploy Smoke Verification](#7-post-deploy-smoke-verification)
- [8. Day-2 Operations](#8-day-2-operations)

---

## 1. Runtime Requirements and Image Layout

- **Ports**: `9090` (gRPC stream endpoint: App uplinks in, decisions/heartbeats/snapshots out), `8080` (Spring Boot Actuator management: `health,prometheus` exposed by bundled `META-INF/zeta-worker/application.yml`, loaded only by standalone `WorkerApplication`).
- **Shutdown**: `spring.lifecycle.timeout-per-shutdown-phase: 15s` (drain streams and final decision queues cleanly on `SIGTERM`).
- **Container image (`worker/Dockerfile`)**:
  - Multi-stage Spring Boot 3.5 layered extract (`java -Djarmode=tools -jar app.jar extract --layers --destination extracted`).
  - Runs as non-root user `zeta` (UID/GID `10001`) on `eclipse-temurin:17-jre`.
  - Preconfigured env defaults: `ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch`, `SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/etc/zeta/`, `JAVA_OPTS=""`.
  - Baked JVM flags: `-XX:MaxRAMPercentage=65 -XX:MaxDirectMemorySize=256m -XX:+ExitOnOutOfMemoryError`.
  - Multi-arch images published for `linux/amd64` and `linux/arm64` with OCI labels, provenance, and SBOMs.
- **Identity & Epoch persistence**:
  - `zeta.worker.node-id` resolves in order: explicit property → `INSTANCE_ID` → non-ephemeral `HOSTNAME` → random `worker-<uuid8>`.
  - Mount a persistent volume at `/var/lib/zeta` so `epoch` stays strictly monotonic across NTP clock steps and sub-millisecond restarts.
  - Set `ZETA_APP_NAME` (or `zeta.app-name`) to match every App instance exactly; leaving `"default"` logs a startup warning. Set `ZETA_GROUP` (or `zeta.group`, default `"default"`) to partition physical Worker pools per business or namespace — orthogonal to `zeta.app-name` tenant isolation. For multi-tenant deployments serving multiple Apps on one gRPC port within a pool, keep top-level `zeta.app-name: default` and configure `zeta.worker.tenants.<appName>` blocks (see [CONFIG §9](CONFIG.md#9-worker-configuration-and-rules)).

---

## 2. Docker and Docker Compose

### Single Container

```bash
docker run -d --name zeta-worker \
  -p 9090:9090 \
  -e ZETA_APP_NAME=order-service \
  -e ZETA_GROUP=default \
  -e ZETA_WORKER_NODE_ID=worker-1 \
  -v zeta_worker_epoch:/var/lib/zeta \
  ghcr.io/hyshmily/zeta-worker:2.0.0
```

Override JVM options via `JAVA_OPTS` (for example `-e JAVA_OPTS="-XX:MaxRAMPercentage=60"`). Supply external rules by mounting a **directory** containing `application.yml` at `/etc/zeta` (read-only, e.g. `-v ./config:/etc/zeta:ro`). Do not bind-mount a single file (such as `./rules.yml:/etc/zeta/application.yml:ro`) when relying on live `WorkerConfigReloader` hot-reloads: Docker pins single-file bind mounts to the original inode, so atomic-rename saves on the host will not propagate into the container. Stable `X.Y.Z` releases also advance the `latest` tag to the same image; pin the explicit version tag in production.

### Docker Compose

`worker/docker-compose.yml` pulls `ghcr.io/hyshmily/zeta-worker:${ZETA_WORKER_TAG:-2.0.0}`, sets `hostname: worker-1` / `worker-2` with separate epoch volumes, and applies container hardening defaults (`stop_grace_period: 30s`, `read_only: true`, `tmpfs: [/tmp]`, `cap_drop: [ALL]`, `security_opt: [no-new-privileges:true]`):

```bash
# Single Worker (localhost:9090)
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml up -d

# Two-Worker cluster (adds worker-2 on localhost:9091)
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml --profile cluster up -d

# Local build overlay (after `mvn clean package -pl worker -am`)
docker compose -f worker/docker-compose.yml -f worker/docker-compose.build.yml --profile cluster up -d --build

# Stop and remove containers (keep epoch volumes unless decommissioning permanently)
docker compose -f worker/docker-compose.yml --profile cluster down
```

Point Apps at the compose host or service names:

```yaml
zeta:
  app-name: order-service
  workers:
    - worker:9090
    - worker-2:9090
```

For an end-to-end runnable local demo (2 Apps + 2 Workers + automated `demo.py` exercising `HOT` → peer prewarm → Keep-Warm → cross-node invalidation → `COOL`), see [examples/cluster-compose/](../examples/cluster-compose/README.md).

### Bare-Metal / VM Executable JAR

```bash
# Build from the repository root (or download zeta-worker-2.0.0-exec.jar from GitHub Releases)
mvn clean package -pl worker -am -DskipTests

ZETA_APP_NAME=order-service \
  ZETA_WORKER_NODE_ID=worker-1 \
  ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch \
  java -jar worker/target/zeta-worker-2.0.0-exec.jar \
  --spring.config.additional-location=optional:file:/etc/zeta/
```

---

## 3. Kubernetes StatefulSet

`worker/kubernetes.yaml` is **namespace-agnostic** (no `kind: Namespace`, no hardcoded `namespace:`) and conforms to Pod Security Standards **`restricted`**:

- `automountServiceAccountToken: false`
- `runAsNonRoot: true`, `runAsUser: 10001`, `runAsGroup: 10001`, `fsGroup: 10001`, `seccompProfile.type: RuntimeDefault`
- `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`
- Dedicated `emptyDir` mounted at `/tmp`, ConfigMap mounted read-only at `/etc/zeta`, PVC mounted at `/var/lib/zeta`
- `persistentVolumeClaimRetentionPolicy: { whenDeleted: Retain, whenScaled: Retain }`
- `terminationGracePeriodSeconds: 45`, `lifecycle.preStop` `sleep 5`, `readinessProbe.periodSeconds: 5`, and `ZETA_WORKER_SHUTDOWN_DRAIN_DELAY: "3s"` so `WorkerGracefulShutdown` flips readiness to `REFUSING_TRAFFIC`, broadcasts an immediate draining heartbeat (`WorkerState.DRAINING`) so App hash rings shift new reports off the terminating Worker while existing `HeatLease`s remain valid, and lets CoreDNS / EndpointSlices drop the pod before gRPC drains
- `startupProbe`, `livenessProbe`, and `readinessProbe` with `timeoutSeconds: 3` (`readinessProbe` stays `200 UP` during join `WARMING` so CoreDNS / EndpointSlices expose warming pods for dual-reporting; see [MONITOR §1](MONITOR.md#1-endpoint-exposure-and-health-probes))
- Headless Service exposes both `stream` (`9090`) and `management` (`8080`) with Prometheus scrape annotations
- `NetworkPolicy` admits port `9090` from same-namespace pods (`podSelector: {}`) and port `8080` from the `monitoring` namespace

Deploy into any namespace:

```bash
kubectl -n orders apply -f worker/kubernetes.yaml
kubectl -n orders set env statefulset/zeta-worker ZETA_APP_NAME=order-service
kubectl -n orders rollout status statefulset/zeta-worker
```

Configure Apps in the same namespace with a single DNS URI (auto-expands `/etc/resolv.conf` search domains to `<ns>.svc.cluster.local`, falling back to A/AAAA + `:9090`):

```yaml
zeta:
  app-name: order-service
  workers:
    - dns://zeta-worker
```

For cross-namespace access, use `dns://zeta-worker.orders.svc.cluster.local?port=stream` and widen the `NetworkPolicy` `ingress.from` selector accordingly. For Spring Cloud (`discovery://`), Nacos, Consul, Eureka, custom `WorkerDiscovery`, and embedding `io.github.hyshmily:zeta-worker` in your own Spring Boot Worker, see [§4 Service Registry Integration and Custom Worker Packaging](#4-service-registry-integration-nacos--consul--eureka-and-custom-worker-packaging).

A Helm chart matching these PSS `restricted` defaults lives at `deploy/helm/zeta-worker/` (supporting `tenants`, `rules` as map or list, `auth.existingSecret`, `auth.secondarySecretKey` for dual-active token rotation, `tls` with `trustCertKey` for mTLS CA roots, `allowedClientIdentities` for mTLS SAN/CN identity allowlists, or `bundle` for a Spring Boot SSL bundle mutually exclusive with PEM files, `podAnnotations`, `nodeSelector`, `tolerations`, `terminationGracePeriodSeconds`, `preStopSleepSeconds`, `pdb`, `networkPolicy` including `appNamespaceSelector`, and optional Prometheus Operator `serviceMonitor`; validated in CI with `helm lint --strict` and `kubeconform` via `scripts/verify_helm.py`), alongside ready-to-import Prometheus alert rules and Grafana dashboards under `deploy/observability/` (`prometheus-alerts.yaml`, `grafana-dashboard.json`). The StatefulSet template intentionally omits `checksum/config` so `WorkerConfigReloader` hot-reloads ConfigMap updates without pod restarts:

```bash
helm install zeta-worker deploy/helm/zeta-worker -n orders --set appName=order-service
kubectl -n monitoring apply -f deploy/observability/prometheus-alerts.yaml
```

### Splitting Worker Pools (`zeta.group` / `ZETA_GROUP`)

Each Worker pool serves its own `zeta.group` (default `"default"`), bounding connection count `N` and event rate `M` per pool while preserving unique-Worker consistent-hash key convergence inside each pool and keeping `zeta.app-name` / `zeta.worker.tenants` tenant isolation orthogonal. Handshake validation (`x-zeta-group-bin`) fails closed with `PERMISSION_DENIED` if an App dials the wrong pool:

```bash
# Dedicated orders pool via Helm (set zeta.group: orders on matching Apps)
helm install zeta-worker-orders deploy/helm/zeta-worker -n orders \
  --set appName=order-service --set group=orders

# Raw manifest pool override
kubectl -n orders set env statefulset/zeta-worker ZETA_GROUP=orders
```

Point Apps at the pool via `dns://zeta-worker-orders`, static endpoints, or `discovery://zeta-worker?group=orders&group-meta=zeta.group` (when `zeta.group` is `"default"`, instances omitting `group-meta` or tagged `"default"` match; non-default groups match strictly).

---

## 4. Service Registry Integration (Nacos / Consul / Eureka) and Custom Worker Packaging

Integrating Zeta with a service registry has two halves: **Workers register their gRPC port** (in instance metadata under `zeta.grpc.port`) and **Apps discover every live Worker instance directly**.

### 4.1 Worker Registration — Path A (Recommended): Custom Spring Boot Worker

`io.github.hyshmily:zeta-worker` is published to Maven Central as a composable library JAR so you can bundle any Spring Cloud discovery starter (Nacos, Consul, Eureka, or internal registry SDK) into your own Worker service. Match your Spring Cloud release train to Spring Boot 3.5.x (`spring-cloud-commons` 4.3.x).

```xml
<dependencies>
  <dependency>
    <groupId>io.github.hyshmily</groupId>
    <artifactId>zeta-worker</artifactId>
    <version>2.0.0</version>
  </dependency>

  <!-- Pick one discovery starter matching your Spring Boot 3.5.x Spring Cloud release train: -->
  <!-- Nacos:  com.alibaba.cloud:spring-cloud-starter-alibaba-nacos-discovery -->
  <!-- Consul: org.springframework.cloud:spring-cloud-starter-consul-discovery -->
  <!-- Eureka: org.springframework.cloud:spring-cloud-starter-netflix-eureka-client -->
</dependencies>
```

Minimal entry point:

```java
@SpringBootApplication
public class CustomWorkerApplication {

  public static void main(String[] args) {
    SpringApplication.run(CustomWorkerApplication.class, args);
  }
}
```

**Classpath safety**: The library JAR isolates its standalone defaults under `META-INF/zeta-worker/application.yml` and `META-INF/zeta-worker/logback-spring.xml`. Those files are loaded only by `WorkerApplication` (the official container image and `-exec.jar`), so they never override your host app's `application.yml`, `server.port`, or Logback configuration. Set `zeta.worker.enabled: true` explicitly to activate `WorkerAutoConfiguration`, which automatically disables all App-side Zeta auto-configurations.

#### Nacos

See [examples/worker-nacos/](../examples/worker-nacos/README.md) for a minimal runnable `io.github.hyshmily:zeta-worker:2.0.0` + Nacos Discovery project.

```yaml
spring:
  application:
    name: zeta-worker
  lifecycle:
    timeout-per-shutdown-phase: 15s
  cloud:
    nacos:
      discovery:
        server-addr: 127.0.0.1:8848
        metadata:
          "zeta.grpc.port": "9090"

server:
  port: 8080

management:
  endpoints:
    web:
      exposure:
        include: health,prometheus
  endpoint:
    health:
      probes:
        enabled: true
      group:
        liveness:
          include: [livenessState, ping]
        readiness:
          include: [readinessState]

zeta:
  app-name: order-service
  transport:
    port: 9090
  worker:
    enabled: true
    node-id: ${ZETA_WORKER_NODE_ID:} # Leave blank unless explicit so Zeta's INSTANCE_ID -> non-ephemeral HOSTNAME guard filters 12-hex Docker container IDs
    epoch-file: /var/lib/zeta/epoch
    shutdown-drain-delay: 3s
```

When running a custom Nacos Worker inside a read-only rootfs container (`readOnlyRootFilesystem: true` in Kubernetes or `read_only: true` with `/tmp` tmpfs in Compose), pass `-DJM.LOG.PATH=/tmp/nacos/logs -DJM.SNAPSHOT.PATH=/tmp/nacos/snapshot` in `JAVA_OPTS` so `nacos-client` writes logs and naming snapshots under `/tmp`.

#### Consul

```yaml
spring:
  application:
    name: zeta-worker
  lifecycle:
    timeout-per-shutdown-phase: 15s
  cloud:
    consul:
      host: 127.0.0.1
      port: 8500
      discovery:
        service-name: zeta-worker
        prefer-ip-address: true
        health-check-path: /actuator/health/readiness
        health-check-interval: 10s
        metadata:
          "zeta.grpc.port": "9090"

server:
  port: 8080

management:
  endpoints:
    web:
      exposure:
        include: health,prometheus
  endpoint:
    health:
      probes:
        enabled: true
      group:
        liveness:
          include: [livenessState, ping]
        readiness:
          include: [readinessState]

zeta:
  app-name: order-service
  transport:
    port: 9090
  worker:
    enabled: true
    node-id: ${ZETA_WORKER_NODE_ID:} # Leave blank unless explicit so Zeta's INSTANCE_ID -> non-ephemeral HOSTNAME guard filters 12-hex Docker container IDs
    epoch-file: /var/lib/zeta/epoch
    shutdown-drain-delay: 3s
```

#### Eureka

```yaml
spring:
  application:
    name: zeta-worker
  lifecycle:
    timeout-per-shutdown-phase: 15s

eureka:
  client:
    service-url:
      defaultZone: http://127.0.0.1:8761/eureka/
  instance:
    prefer-ip-address: true
    metadata-map:
      "zeta.grpc.port": "9090"

server:
  port: 8080

management:
  endpoints:
    web:
      exposure:
        include: health,prometheus
  endpoint:
    health:
      probes:
        enabled: true
      group:
        liveness:
          include: [livenessState, ping]
        readiness:
          include: [readinessState]

zeta:
  app-name: order-service
  transport:
    port: 9090
  worker:
    enabled: true
    node-id: ${ZETA_WORKER_NODE_ID:} # Leave blank unless explicit so Zeta's INSTANCE_ID -> non-ephemeral HOSTNAME guard filters 12-hex Docker container IDs
    epoch-file: /var/lib/zeta/epoch
    shutdown-drain-delay: 3s
```

**External config centers (Nacos Config / Spring Cloud Config)**: Startup properties bind normally through Spring `Environment`. Live rule and `auth-tokens` hot-reload (`WorkerConfigReloader`) watches a local YAML file (`zeta.worker.rules-file`, falling back to the first existing `file:` entry in `spring.config.additional-location`). When using a dynamic config center, write/sync updates to that local file and optionally call `POST /actuator/zeta` (or invoke `TenantRuntime.reloader()` / `RuleReloader.reload()` synchronously from an internal listener).

### 4.2 Worker Registration — Path B: Official Image with External Registration

If you prefer not to build a custom JAR, run `ghcr.io/hyshmily/zeta-worker:2.0.0` unchanged and register each replica from outside the process using a Consul Agent definition, a Kubernetes-to-Nacos sync controller (such as `nacos-sync`), or a registration sidecar:

- **Address & port**: Worker pod/host IP with gRPC stream port `9090`.
- **Metadata**: `"zeta.grpc.port": "9090"` (matching the App's `port-meta` query parameter) and optional `"zeta.group": "<pool>"` (matching `group-meta`, default `zeta.group`, when splitting pools).
- **Readiness check**: HTTP GET on port `8080`, path `/actuator/health/readiness` (flips to `REFUSING_TRAFFIC` during `WorkerGracefulShutdown`).

### 4.3 App Discovery (`discovery://` and Custom `WorkerDiscovery`)

**Spring Cloud `DiscoveryClient` (`discovery://`)**: Add `org.springframework.cloud:spring-cloud-commons` and your registry's discovery starter (providing a `DiscoveryClient` bean), then point `zeta.workers` at a single URI:

```yaml
zeta:
  app-name: order-service
  workers:
    - "discovery://zeta-worker?port-meta=zeta.grpc.port&default-port=9090"
```

`DiscoveryClientWorkerDiscovery` reads the `port-meta` metadata key (default `zeta.grpc.port`, falling back to `default-port=9090`) and optional `group` / `group-meta` filter (default `zeta.group`, matching `AppProperties.getGroup()`), reacts to Spring Cloud `HeartbeatEvent` and `InstanceRegisteredEvent` notifications for push updates, and keeps `zeta.transport.discovery-refresh` (default `30s`) as a polling fallback. Empty or failed lookups never drop active connections.

**Custom `WorkerDiscovery` SPI (non-Spring-Cloud)**: For native Nacos `NamingService`, Consul clients, or Kubernetes EndpointSlice watches, expose a `@Bean WorkerDiscovery` (full contract in [EXTENSIONS §6](EXTENSIONS.md#6-custom-worker-service-discovery-workerdiscovery-spi)) — registering it automatically activates cluster mode without setting `zeta.workers` (unless `zeta.cluster.enabled=false`):

```java
@Bean
WorkerDiscovery nacosWorkerDiscovery(NamingService naming) {
  return new WorkerDiscovery() {
    @Override
    public List<WorkerEndpoint> resolve() {
      try {
        return naming
          .selectInstances("zeta-worker", true)
          .stream()
          .map((inst) ->
            new WorkerEndpoint(
              inst.getIp(),
              Integer.parseInt(inst.getMetadata().getOrDefault("zeta.grpc.port", "9090"))
            )
          )
          .toList();
      } catch (Exception e) {
        return List.of(); // empty preserves live streams on transient errors
      }
    }

    @Override
    public boolean isDynamic() {
      return true;
    }

    @Override
    public AutoCloseable subscribe(Runnable onChange) {
      EventListener listener = (event) -> onChange.run();
      try {
        naming.subscribe("zeta-worker", listener);
      } catch (Exception e) {
        throw new IllegalStateException("Failed to subscribe to zeta-worker", e);
      }
      return () -> naming.unsubscribe("zeta-worker", listener);
    }
  };
}
```

### 4.4 Topology and Persistence Reminders

- **Full mesh (`N×M`), never a single VIP**: Every App instance must connect directly to every discovered Worker so consistent hashing routes each key to the same sliding window and returns decisions from that owner. Do **not** place Workers behind a single L4/L7 load-balanced VIP or `dns:///` round-robin proxy, which splits one key's counts across separate windows.
- **Stable identity and epoch**: Keep a deterministic `zeta.worker.node-id` (or `INSTANCE_ID` / StatefulSet hostname) and persist `zeta.worker.epoch-file` across restarts so `epoch` stays strictly monotonic.

---

## 5. Security: Auth Token and TLS / mTLS

### Shared Auth Token and Dual-Active Rotation

Configure ordered secrets under `zeta.transport.auth-tokens` on every App and Worker (via Kubernetes Secret or ConfigMap). Apps send the first entry in `x-zeta-auth` on every call; Workers verify against all entries via a non-short-circuiting constant-time `MessageDigest.isEqual` scan and reject missing or mismatched tokens with `UNAUTHENTICATED`:

```yaml
zeta:
  transport:
    auth-tokens:
      - ${ZETA_TRANSPORT_AUTH_TOKEN}
```

To rotate tokens with zero downtime:

1. Add the new token ahead of or behind the current token on all Workers (`auth-tokens: [new, old]`) — either via ConfigMap hot-reload or rolling update. Workers swap accepted tokens atomically without disconnecting live streams.
2. Roll Apps to `auth-tokens: [new, old]` so new calls authenticate with `new`.
3. Remove `old` from Workers (`auth-tokens: [new]`). Note that rule-file hot-reloads leave active tokens untouched whenever `zeta.transport.auth-tokens` is omitted from the YAML, and token values are never logged.

### TLS, Optional mTLS, and Live Rotation

Configure PEM files or a Spring Boot `SslBundles` entry on both sides. `ReloadableTls` uses `SslProvider.JDK` with generation-tagged key managers and delegating trust managers so leaf certificates and mTLS client CA roots rotate live on new handshakes without restarting listeners or dropping established HTTP/2 streams (`zeta.transport.tls.reload` defaults to `true`):

```yaml
# Worker (server TLS; add trust-cert to require client certs for mTLS)
zeta:
  transport:
    tls:
      enabled: true
      reload: true
      cert-chain: /etc/zeta/tls/tls.crt
      private-key: /etc/zeta/tls/tls.key
      trust-cert: /etc/zeta/tls/ca.crt # optional; enables mTLS when set
```

```yaml
# App (client TLS; add cert-chain + private-key for mTLS)
zeta:
  transport:
    tls:
      enabled: true
      reload: true
      trust-cert: /etc/zeta/tls/ca.crt
      cert-chain: /etc/zeta/tls/client.crt # optional; required if Worker enforces mTLS
      private-key: /etc/zeta/tls/client.key # optional; required if Worker enforces mTLS
```

Direct PEM files are watched via `FileWatcher` (handling cert-manager renewals and Kubernetes `..data` symlink swaps with SHA-256 fingerprinting, debouncing, and fallback polling; corrupt or partial writes keep the last valid credentials). Alternatively, reference a Spring Boot `SslBundles` name with `zeta.transport.tls.bundle` (mutually exclusive with `cert-chain`, `private-key`, and `trust-cert`) and enable `reload-on-update: true` on the bundle:

```yaml
spring:
  ssl:
    bundle:
      pem:
        zeta-grpc:
          reload-on-update: true
          keystore:
            certificate: file:/etc/zeta/tls/tls.crt
            private-key: file:/etc/zeta/tls/tls.key
          truststore:
            certificate: file:/etc/zeta/tls/ca.crt
zeta:
  transport:
    tls:
      enabled: true
      bundle: zeta-grpc
```

> [!WARNING]
> **Multi-tenant mTLS shared-CA security boundary**: When multiple tenants under `zeta.worker.tenants` share a single mTLS CA without distinct per-tenant `auth-tokens`, a client holding a CA-signed certificate issued for Tenant A can spoof the `x-zeta-app-name-bin` metadata header to connect to Tenant B unless per-tenant `allowed-client-identities` and/or distinct per-tenant `auth-tokens` are configured. At startup, the Worker logs a `WARN` listing any unprotected multi-tenant mTLS tenants, and fails fast if `allowed-client-identities` is configured without mTLS (`trust-cert` or an SSL bundle truststore).

Restrict which client certificates may connect to each tenant via `zeta.transport.tls.allowed-client-identities` (single-tenant default, also configurable in Helm via `tls.allowedClientIdentities`) or per-tenant `zeta.worker.tenants.<app>.allowed-client-identities` (inherits the top-level list when omitted; explicit `[]` disables inheritance). Entries accept `uri:<spiffe-or-uri>`, `dns:<pattern>` (supporting a leading single-label `*.` wildcard), `cn:<value>`, or an unprefixed SAN (matching DNS/URI/email/IP SANs, with RFC 6125 Subject CN fallback only when the certificate carries no DNS or URI SANs), and can be hot-reloaded via `WorkerConfigReloader`:

```yaml
zeta:
  app-name: default
  transport:
    tls:
      enabled: true
      cert-chain: /etc/zeta/tls/tls.crt
      private-key: /etc/zeta/tls/tls.key
      trust-cert: /etc/zeta/tls/ca.crt
  worker:
    enabled: true
    tenants:
      orders:
        allowed-client-identities:
          - "uri:spiffe://cluster.local/ns/orders/sa/order-service"
          - "dns:*.orders.svc.cluster.local"
      billing:
        allowed-client-identities:
          - "cn:billing-app"
          - "billing.internal.example.com" # unprefixed SAN (RFC 6125 CN fallback when cert has no DNS/URI SANs)
```

See [SECURITY.md](../SECURITY.md) for disclosure SLAs and management-port protection guidance.

---

## 6. Rolling Rule Updates and `rulesHash` Verification

External Worker rules live in `/etc/zeta/application.yml` using the flat `zeta.worker.defaults` and `zeta.worker.rules[]` schema (partial `defaults` overrides are supported):

```yaml
zeta:
  worker:
    defaults:
      hot-qps: 1000
      cool-qps: 100
      cool-for: 30s
    rules:
      - id: users-prefix
        match: "users:*"
        priority: 10
        hot-qps: 2000
        cool-qps: 200
        cool-for: 30s
      - id: feed-prefix
        match: "feed:*"
        hot-qps: 200
        hot-share: 0.05
      - id: session-prefix
        match: "session:*"
        hot-qps: 500
        cool-after: 10m
```

`WorkerConfigReloader` watches `zeta.worker.rules-file` (or, when blank, the first existing `file:` entry from `spring.config.additional-location` / `SPRING_CONFIG_ADDITIONAL_LOCATION`, probing `application.yml` then `application.yaml` for directories). When `zeta.worker.rules-file` (or per-tenant `zeta.worker.tenants.<app>.rules-file`) is explicitly configured and exists at startup, Zeta loads its initial rules, `zeta.transport.auth-tokens`, and `zeta.transport.tls.allowed-client-identities` immediately — failing fast on invalid YAML or configuration — without requiring `spring.config.additional-location` (a missing file logs a `WARN` and uses inline/default settings until it appears). Edit the ConfigMap to hot-reload rules (as well as `zeta.transport.auth-tokens` and `zeta.transport.tls.allowed-client-identities` when present; omitting `zeta.worker.defaults` or `zeta.worker.rules`, for example in a credentials-only rotation or `{}`, preserves the inline/inherited startup baseline, while an explicit `rules: []` clears the rules) with zero restart — kubelet `..data` symlink swaps trigger an atomic `RuleResolver.reload` that preserves active `HOT` leases, reuses rule counters, and keeps the last valid snapshot on parse/validation errors (in Docker/Compose, mount a directory such as `./config:/etc/zeta:ro` rather than a single file so atomic-rename saves are visible across inode replacement):

```bash
kubectl -n orders edit configmap zeta-worker-config
```

You can also trigger an immediate synchronous reload (when `zeta` is exposed on Actuator):

```bash
# Trigger an immediate synchronous reload (add "app":"<tenant>" in multi-tenant mode; omit token only when auth-tokens is empty)
kubectl -n orders exec zeta-worker-0 -- \
  curl -fsS -X POST -H "Content-Type: application/json" \
  -d '{"token":"<active-auth-token>"}' http://localhost:8080/actuator/zeta | jq
```

Restart the StatefulSet only when changing non-reloadable settings (such as `zeta.worker.window`, `zeta.transport.port`, or TLS files with `reload: false`).

Verify that every replica converged on the exact same `rulesHash` (requires `zeta` exposed on `management.endpoints.web.exposure.include`; field reference in [MONITOR §3](MONITOR.md#3-worker-diagnostics-actuatorzeta)):

```bash
for pod in zeta-worker-0 zeta-worker-1; do
  echo -n "$pod: "
  kubectl -n orders exec "$pod" -- curl -fsS http://localhost:8080/actuator/zeta | jq -r '.detection.rulesHash'
done
```

A mismatch indicates a pod has not yet picked up the refreshed ConfigMap (or rejected an invalid YAML update and kept its prior snapshot; check Worker `WARN` logs).

---

## 7. Post-Deploy Smoke Verification

Use the stdlib-only verifier in `scripts/worker_smoke.py` to check liveness, readiness, Prometheus metrics (`zeta_worker_*`), and the gRPC TCP listener:

```bash
python3 scripts/worker_smoke.py --mode verify --http http://127.0.0.1:8080 --grpc 127.0.0.1:9090
```

For Kubernetes pods, port-forward both ports first (or run from a jump pod inside the namespace):

```bash
kubectl -n orders port-forward pod/zeta-worker-0 8080:8080 9090:9090 &
python3 scripts/worker_smoke.py --mode verify --http http://127.0.0.1:8080 --grpc 127.0.0.1:9090
```

Expected output:

```text
[smoke:verify] http://127.0.0.1:8080 health+prometheus UP, gRPC 127.0.0.1:9090 accepting connections
```

---

## 8. Day-2 Operations

- **Scaling**: `kubectl -n orders scale statefulset/zeta-worker --replicas=3`. Apps using `dns://zeta-worker` pick up the new pod on the next `zeta.transport.discovery-refresh` cycle (default `30s`) with no App restart. Static lists (`FixedWorkerDiscovery`) skip background polling; custom `WorkerDiscovery` beans may push updates via `subscribe(Runnable)`.
- **Scale-down and PVCs**: `whenScaled: Retain` keeps orphaned epoch PVCs so re-scaling preserves monotonicity. Delete old PVCs only after confirming permanent decommissioning.
- **Heap sizing**: `zeta.worker.max-tracked-keys: 0` (default) auto-sizes the window cap to 30% of max heap clamped to `[10_000, 1_000_000]`. Watch `zeta.worker.window.evictions{reason="capacity"}` and `zeta.worker.hot.capacity.rejected` in Prometheus before adjusting memory limits or `max-tracked-keys`.
- **Keep-alive**: Workers automatically allow `permitKeepAlive = min(7.5s, 3/4 * keepAlive)`. Apps and Workers do not need identical `keep-alive-time` values to avoid `GOAWAY too_many_pings`.
- **Hotspot snapshots & predictive prewarm**: Enable `zeta.worker.snapshot.enabled=true` to persist top-K organic `HOT` keys atomically under `/var/lib/zeta/zeta-snapshot-<workerId>-<tenant>.json` (compatible with `readOnlyRootFilesystem: true` because `/var/lib/zeta` is already writable). `WorkerGracefulShutdown` runs shutdown export outside its lock after `DRAINING` heartbeats emit and subtracts export duration from `shutdown-drain-delay`. For scheduled peak prewarm without external state, archive `POST /actuator/zeta/snapshot` (`action=export`, `includeEntries=true`) from a CronJob and push `action=replay` with `clusterNodes` so each Worker filters ownership through `ConsistentHashRing(500)`.
- **Release artifact verification**: `zeta-worker-2.0.0.jar`, `-sources.jar`, and `-javadoc.jar` are published to Maven Central alongside `zeta` and `zeta-transport-grpc`. GitHub Releases attach those jars together with `zeta-worker-2.0.0-exec.jar` and release archives (`zeta-worker-v2.0.0.{zip,tar.gz}`) bundling `deploy/` (Helm chart and observability pack), `worker/`, and `docs/`. Verify downloaded GitHub Release archives against `SHA256SUMS.txt` (`sha256sum -c SHA256SUMS.txt`).
