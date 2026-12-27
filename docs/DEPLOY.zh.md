[← 返回首页](../README.zh.md) · [配置参考](CONFIG.zh.md) · [监控指南](MONITOR.zh.md)

# Zeta 部署指南

面向独立 Zeta Worker（`ghcr.io/hyshmily/zeta-worker:2.0.0`）的 Day-1 部署与 Day-2 运维手册，覆盖 Docker、Docker Compose、Kubernetes 与物理机/虚拟机场景。

## 目录

- [1. 运行时要求与镜像结构](#1-运行时要求与镜像结构)
- [2. Docker 与 Docker Compose](#2-docker-与-docker-compose)
- [3. Kubernetes StatefulSet](#3-kubernetes-statefulset)
- [4. 安全配置：Auth Token 与 TLS / mTLS](#4-安全配置auth-token-与-tls--mtls)
- [5. 滚动更新规则与 `rulesHash` 核对](#5-滚动更新规则与-ruleshash-核对)
- [6. 部署后冒烟验证](#6-部署后冒烟验证)
- [7. Day-2 运维要点](#7-day-2-运维要点)

---

## 1. 运行时要求与镜像结构

- **端口**：`9090`（gRPC 流端口：App 上行流入，决策/心跳/快照下行流出）；`8080`（Spring Boot Actuator 管理端口，内置 `application.yml` 默认暴露 `health,prometheus`）。
- **优雅停机**：`spring.lifecycle.timeout-per-shutdown-phase: 15s`，收到 `SIGTERM` 后排空会话与最终决策队列。
- **容器镜像（`worker/Dockerfile`）**：
  - 多阶段 Spring Boot 3.5 分层提取（`java -Djarmode=tools -jar app.jar extract --layers --destination extracted`）。
  - 基于 `eclipse-temurin:17-jre`，以非 root 用户 `zeta`（UID/GID `10001`）运行。
  - 默认环境变量：`ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch`、`SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/etc/zeta/`、`JAVA_OPTS=""`。
  - 内置 JVM 参数：`-XX:MaxRAMPercentage=65 -XX:MaxDirectMemorySize=256m -XX:+ExitOnOutOfMemoryError`。
  - 发布 `linux/amd64` 与 `linux/arm64` 多架构镜像，附带 OCI 标签、provenance 与 SBOM。
- **身份与 Epoch 持久化**：
  - `zeta.worker.node-id` 解析顺序：显式属性 → `INSTANCE_ID` → 非临时 `HOSTNAME` → 随机 `worker-<uuid8>`。
  - 在 `/var/lib/zeta` 挂载持久卷，保证 NTP 时钟回拨或毫秒内重启时 `epoch` 严格单调递增。
  - 将 `ZETA_APP_NAME`（或 `zeta.app-name`）设为与所有 App 实例完全一致的值；保留 `"default"` 会在启动时打印 WARN。若需在单 Worker 单 gRPC 端口上托管多个租户，保持顶层 `zeta.app-name: default` 并配置 `zeta.worker.tenants.<appName>`（见 [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)）。

---

## 2. Docker 与 Docker Compose

### 单容器启动

```bash
docker run -d --name zeta-worker \
  -p 9090:9090 \
  -e ZETA_APP_NAME=order-service \
  -e ZETA_WORKER_NODE_ID=worker-1 \
  -v zeta_worker_epoch:/var/lib/zeta \
  ghcr.io/hyshmily/zeta-worker:2.0.0
```

如需覆写 JVM 参数，可通过 `JAVA_OPTS` 传入（例如 `-e JAVA_OPTS="-XX:MaxRAMPercentage=60"`）；如需外置规则文件，将包含 `application.yml` 的目录只读挂载至 `/etc/zeta`。

### Docker Compose

`worker/docker-compose.yml` 默认拉取 `ghcr.io/hyshmily/zeta-worker:${ZETA_WORKER_TAG:-2.0.0}`，分别为两台副本设置 `hostname: worker-1` / `worker-2` 与独立 epoch 卷，并默认启用容器加固（`stop_grace_period: 30s`、`read_only: true`、`tmpfs: [/tmp]`、`cap_drop: [ALL]`、`security_opt: [no-new-privileges:true]`）：

```bash
# 单台 Worker（localhost:9090）
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml up -d

# 双台集群（追加 worker-2，宿主机端口 9091）
ZETA_APP_NAME=order-service docker compose -f worker/docker-compose.yml --profile cluster up -d

# 本地构建覆盖层（先执行 `mvn clean package -pl worker -am`）
docker compose -f worker/docker-compose.yml -f worker/docker-compose.build.yml --profile cluster up -d --build

# 停止并移除容器（除非永久下线，否则保留 epoch 卷）
docker compose -f worker/docker-compose.yml --profile cluster down
```

App 侧指向 Compose 服务名或宿主机地址：

```yaml
zeta:
  app-name: order-service
  workers:
    - worker:9090
    - worker-2:9090
```

---

## 3. Kubernetes StatefulSet

`worker/kubernetes.yaml` 为**命名空间无关**清单（不含 `kind: Namespace` 与硬编码 `namespace:`），并满足 Pod Security Standards **`restricted`** 要求：

- `automountServiceAccountToken: false`
- `runAsNonRoot: true`、`runAsUser: 10001`、`runAsGroup: 10001`、`fsGroup: 10001`、`seccompProfile.type: RuntimeDefault`
- `allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`、`capabilities.drop: [ALL]`
- `/tmp` 挂载独立 `emptyDir`，`/etc/zeta` 只读挂载 ConfigMap，`/var/lib/zeta` 挂载持久化 PVC
- `persistentVolumeClaimRetentionPolicy: { whenDeleted: Retain, whenScaled: Retain }`
- 配置 `terminationGracePeriodSeconds: 45`、`lifecycle.preStop` `sleep 5`、`readinessProbe.periodSeconds: 5` 与 `ZETA_WORKER_SHUTDOWN_DRAIN_DELAY: "3s"`，使 `WorkerGracefulShutdown` 在排空 gRPC 前先置 `REFUSING_TRAFFIC`、立即广播 draining 心跳标记（`draining=true`，App 哈希环将新上报切离正在退出的 Worker，既有 `HeatLease` 保持有效）并等待 CoreDNS / EndpointSlices 摘除 Pod
- `startupProbe`、`livenessProbe` 与 `readinessProbe` 均配置 `timeoutSeconds: 3`
- Headless Service 同时暴露 `stream`（`9090`）与 `management`（`8080`），并附带 Prometheus 抓取注解
- `NetworkPolicy` 默认允许同命名空间 Pod（`podSelector: {}`）访问 `9090`，以及 `monitoring` 命名空间访问 `8080`

部署至任意命名空间：

```bash
kubectl -n orders apply -f worker/kubernetes.yaml
kubectl -n orders set env statefulset/zeta-worker ZETA_APP_NAME=order-service
kubectl -n orders rollout status statefulset/zeta-worker
```

同命名空间 App 只需一条 DNS URI（自动读取 `/etc/resolv.conf` search 域扩展为 `<ns>.svc.cluster.local`，SRV 不可用时回退 A/AAAA + `:9090`）：

```yaml
zeta:
  app-name: order-service
  workers:
    - dns://zeta-worker
```

跨命名空间访问时使用 `dns://zeta-worker.orders.svc.cluster.local?port=stream`，并相应放宽 `NetworkPolicy` 的 `ingress.from` 选择器。Spring Cloud 应用（引入可选依赖 `org.springframework.cloud:spring-cloud-commons` 并提供 `DiscoveryClient` Bean）可将 `zeta.workers` 设为 `discovery://<serviceId>[?port-meta=zeta.grpc.port&default-port=9090]`，在 Worker 实例元数据中注册 `zeta.grpc.port: "9090"`（自动响应 `HeartbeatEvent` / `InstanceRegisteredEvent`）。接入其他注册中心（如 EndpointSlice Watch、Nacos、Consul）时，注册 `@Bean WorkerDiscovery`（实现 `resolve()`、`isDynamic()` 与可选推送 `subscribe(Runnable)`）即可自动激活集群模式，无需再配置 `zeta.workers`（`zeta.cluster.enabled=false` 仍可显式关闭）。

与上述 PSS `restricted` 默认值一致的 Helm Chart 位于 `deploy/helm/zeta-worker/`（支持 `tenants`、支持映射或列表的 `rules`、`auth.existingSecret`、用于双活令牌轮换的 `auth.secondarySecretKey`、`tls` 下用于 mTLS CA 根证书的 `trustCertKey` 或与 PEM 文件互斥的 Spring Boot SSL Bundle `bundle`、`podAnnotations`、`nodeSelector`、`tolerations`、`terminationGracePeriodSeconds`、`preStopSleepSeconds`、`pdb`、含 `appNamespaceSelector` 的 `networkPolicy` 与可选 Prometheus Operator `serviceMonitor`）；可直接导入的 Prometheus 告警规则与 Grafana 仪表盘位于 `deploy/observability/`（`prometheus-alerts.yaml`、`grafana-dashboard.json`）。StatefulSet 模板刻意省略 `checksum/config`，以便 `WorkerConfigReloader` 直接热更新 ConfigMap 而不触发 Pod 重启：

```bash
helm install zeta-worker deploy/helm/zeta-worker -n orders --set appName=order-service
kubectl -n monitoring apply -f deploy/observability/prometheus-alerts.yaml
```

---

## 4. 安全配置：Auth Token 与 TLS / mTLS

### 共享 Auth Token 与双活无损轮换

在所有 App 与 Worker 上通过 `zeta.transport.auth-tokens` 配置有序密钥列表（建议通过 Kubernetes Secret 或 ConfigMap 注入）。App 每次调用在 `x-zeta-auth` 请求头中发送首项；Worker 对全部项执行非短路常量时间 `MessageDigest.isEqual` 扫描，缺失或不匹配返回 `UNAUTHENTICATED`：

```yaml
zeta:
  transport:
    auth-tokens:
      - ${ZETA_TRANSPORT_AUTH_TOKEN}
```

无损轮换步骤：

1. 先在所有 Worker 上并存新旧密钥（`auth-tokens: [new, old]`），可通过 ConfigMap 热更新或滚动发布生效；Worker 原子切换验收列表，不断开现有长连接。
2. 滚动发布所有 App 为 `auth-tokens: [new, old]`，使新调用改用 `new`。
3. 从 Worker 移除 `old`（`auth-tokens: [new]`）。规则文件热更新若未声明 `zeta.transport.auth-tokens`，会保留当前活跃令牌不变；日志永不打印令牌明文。

### TLS、可选 mTLS 与免重启热轮换

两端均可配置直配 PEM 文件或 Spring Boot `SslBundles`。`ReloadableTls` 基于 `SslProvider.JDK` 与带代际标签的委托 `KeyManager` / `TrustManager`，新握手自动使用新叶证书与 mTLS 客户端 CA 根证书，不重启监听也不中断既有 HTTP/2 流（`zeta.transport.tls.reload` 默认 `true`）：

```yaml
# Worker 端（服务端 TLS；配置 trust-cert 后开启 mTLS 客户端证书校验）
zeta:
  transport:
    tls:
      enabled: true
      reload: true
      cert-chain: /etc/zeta/tls/tls.crt
      private-key: /etc/zeta/tls/tls.key
      trust-cert: /etc/zeta/tls/ca.crt # 可选；配置后启用 mTLS
```

```yaml
# App 端（客户端 TLS；若 Worker 强制 mTLS 需补充 cert-chain 与 private-key）
zeta:
  transport:
    tls:
      enabled: true
      reload: true
      trust-cert: /etc/zeta/tls/ca.crt
      cert-chain: /etc/zeta/tls/client.crt # 可选；Worker 开启 mTLS 时必填
      private-key: /etc/zeta/tls/client.key # 可选；Worker 开启 mTLS 时必填
```

直配 PEM 文件由 `FileWatcher` 监听（支持 cert-manager 续签与 K8s `..data` 软链原子替换，采用 SHA-256 指纹、防抖与兜底轮询；损坏或半写入文件保留上一组有效凭据）。也可改用 Spring Boot `SslBundles`（`zeta.transport.tls.bundle`，与 `cert-chain`/`private-key`/`trust-cert` 互斥）并开启 `reload-on-update: true`：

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

漏洞上报 SLA 与管理端口加固建议见 [SECURITY.md](../SECURITY.md)。

---

## 5. 滚动更新规则与 `rulesHash` 核对

外置规则位于 `/etc/zeta/application.yml`，使用扁平化的 `zeta.worker.defaults` 与 `zeta.worker.rules[]` 结构（支持 `defaults` 局部覆盖）：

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

`WorkerConfigReloader` 自动监听 `zeta.worker.rules-file`（留空时取 `spring.config.additional-location` / `SPRING_CONFIG_ADDITIONAL_LOCATION` 中首个存在的 `file:` 路径，目录按 `application.yml` → `application.yaml` 探测）。编辑 ConfigMap 后无需重启即可热更新规则（及 YAML 中声明的 `zeta.transport.auth-tokens`）—— kubelet 刷新 `..data` 软链后原子切换 `RuleResolver.reload`，保留活跃 `HOT` 租约与规则计数，解析或校验失败时保留上一份有效快照：

```bash
kubectl -n orders edit configmap zeta-worker-config
```

也可通过 Actuator 同步触发热更新（需暴露 `zeta` 端点）：

```bash
# 立即触发同步热更新（多租户模式下补充 "app":"<tenant>"）
kubectl -n orders exec zeta-worker-0 -- \
  curl -fsS -X POST -H "Content-Type: application/json" \
  -d '{"token":"<active-auth-token>"}' http://localhost:8080/actuator/zeta | jq
```

仅修改不可热更新项（如 `zeta.worker.window`、`zeta.transport.port` 或 `reload: false` 下的 TLS 文件）时才需重启 StatefulSet。

核对所有副本的 `rulesHash` 是否一致（需在 `management.endpoints.web.exposure.include` 中暴露 `zeta`）：

```bash
for pod in zeta-worker-0 zeta-worker-1; do
  echo -n "$pod: "
  kubectl -n orders exec "$pod" -- curl -fsS http://localhost:8080/actuator/zeta | jq -r '.detection.rulesHash'
done
```

若出现不一致，说明仍有副本尚未同步刷新 ConfigMap（或因 YAML 非法被拒绝并保留旧快照，请检查 Worker `WARN` 日志）。

---

## 6. 部署后冒烟验证

使用零第三方依赖的 `scripts/worker_smoke.py` 校验存活、就绪、Prometheus 指标（`zeta_worker_*`）与 gRPC TCP 监听：

```bash
python3 scripts/worker_smoke.py --mode verify --http http://127.0.0.1:8080 --grpc 127.0.0.1:9090
```

在 Kubernetes 中可先端口转发（或在同命名空间跳板 Pod 内直接执行）：

```bash
kubectl -n orders port-forward pod/zeta-worker-0 8080:8080 9090:9090 &
python3 scripts/worker_smoke.py --mode verify --http http://127.0.0.1:8080 --grpc 127.0.0.1:9090
```

预期输出：

```text
[smoke:verify] http://127.0.0.1:8080 health+prometheus UP, gRPC 127.0.0.1:9090 accepting connections
```

---

## 7. Day-2 运维要点

- **扩缩容**：`kubectl -n orders scale statefulset/zeta-worker --replicas=3`。使用 `dns://zeta-worker` 的 App 会在下一个 `zeta.transport.discovery-refresh` 周期（默认 `30s`）自动发现新副本，无需重启 App。静态列表（`FixedWorkerDiscovery`）跳过后台轮询；自定义 `WorkerDiscovery` Bean 可通过 `subscribe(Runnable)` 主动推送变更。
- **缩容与 PVC 保留**：`whenScaled: Retain` 会保留旧副本的 epoch PVC，以便重新扩容时延续单调性；仅在确认永久下线后再手动清理。
- **堆与跟踪容量**：`zeta.worker.max-tracked-keys: 0`（默认）自动按最大堆的 30% 估算并钳制在 `[10_000, 1_000_000]`。扩容前重点观察 `zeta.worker.window.evictions{reason="capacity"}` 与 `zeta.worker.hot.capacity.rejected`。
- **Keep-Alive 兼容性**：Worker 自动放宽 `permitKeepAlive = min(7.5s, 3/4 * keepAlive)`，App 与 Worker 无需强行对齐 `keep-alive-time` 即可避免 `GOAWAY too_many_pings`。
- **发行包校验**：发行压缩包（`zeta-worker-v2.0.0.{zip,tar.gz}`）在包含 `worker/` 与 `docs/` 的同时一并打包 `deploy/`（Helm Chart 与可观测套件）。从 GitHub Releases 下载发行资产后，使用 `sha256sum -c SHA256SUMS.txt` 校验完整性。
