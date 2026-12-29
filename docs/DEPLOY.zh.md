[← 返回首页](../README.zh.md) · [English](DEPLOY.md) · [API](API.zh.md) · [扩展点](EXTENSIONS.zh.md) · [配置](CONFIG.zh.md) · [监控](MONITOR.zh.md)

# Zeta 部署指南

面向独立 Zeta Worker（`ghcr.io/hyshmily/zeta-worker:2.0.0`）与自定义 Spring Boot Worker（`io.github.hyshmily:zeta-worker:2.0.0`）的 Day-1 部署与 Day-2 运维手册，覆盖 Docker、Docker Compose、Kubernetes、注册中心（Nacos / Consul / Eureka / Spring Cloud）与物理机/虚拟机场景。

## 目录

- [1. 运行时要求与镜像结构](#1-运行时要求与镜像结构)
- [2. Docker 与 Docker Compose](#2-docker-与-docker-compose)
- [3. Kubernetes StatefulSet](#3-kubernetes-statefulset)
- [4. 注册中心接入（Nacos / Consul / Eureka）与自定义 Worker 打包](#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)
- [5. 安全配置：Auth Token 与 TLS / mTLS](#5-安全配置auth-token-与-tls--mtls)
- [6. 滚动更新规则与 `rulesHash` 核对](#6-滚动更新规则与-ruleshash-核对)
- [7. 部署后冒烟验证](#7-部署后冒烟验证)
- [8. Day-2 运维要点](#8-day-2-运维要点)

---

## 1. 运行时要求与镜像结构

- **端口**：`9090`（gRPC 流端口：App 上行流入，决策/心跳/快照下行流出）；`8080`（Spring Boot Actuator 管理端口，内置 `META-INF/zeta-worker/application.yml` 默认暴露 `health,prometheus`，仅由独立 `WorkerApplication` 加载）。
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
  - 将 `ZETA_APP_NAME`（或 `zeta.app-name`）设为与所有 App 实例完全一致的值；保留 `"default"` 会在启动时打印 WARN。通过 `ZETA_GROUP`（或 `zeta.group`，默认 `"default"`）按业务或命名空间拆分物理 Worker 池（与 `zeta.app-name` 租户隔离正交）。若需在单池单 Worker 单 gRPC 端口上托管多个租户，保持顶层 `zeta.app-name: default` 并配置 `zeta.worker.tenants.<appName>`（见 [CONFIG §9](CONFIG.zh.md#9-worker-配置与规则)）。

---

## 2. Docker 与 Docker Compose

### 单容器启动

```bash
docker run -d --name zeta-worker \
  -p 9090:9090 \
  -e ZETA_APP_NAME=order-service \
  -e ZETA_GROUP=default \
  -e ZETA_WORKER_NODE_ID=worker-1 \
  -v zeta_worker_epoch:/var/lib/zeta \
  ghcr.io/hyshmily/zeta-worker:2.0.0
```

如需覆盖 JVM 参数，可通过 `JAVA_OPTS` 传入（例如 `-e JAVA_OPTS="-XX:MaxRAMPercentage=60"`）；如需外置规则文件，请将包含 `application.yml` 的**目录**只读挂载至 `/etc/zeta`（例如 `-v ./config:/etc/zeta:ro`）。若依赖 `WorkerConfigReloader` 实时热更新，切勿使用单文件绑定挂载（例如 `./rules.yml:/etc/zeta/application.yml:ro`）：Docker 会将单文件挂载固定到原始 inode，宿主机上的原子重命名保存无法同步至容器内。每个稳定的 `X.Y.Z` 版本还会同步将 `latest` 标签指向同一镜像；生产环境仍应固定具体版本标签。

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

如需端到端可运行的本地集群演示（2 个 App + 2 个 Worker + 自动化脚本 `demo.py`，验证 `HOT` → 对等节点预热 → Keep-Warm → 跨节点失效 → `COOL`），参见 [examples/cluster-compose/](../examples/cluster-compose/README.zh.md)。

### 物理机 / VM 可执行 JAR

```bash
# 在仓库根目录构建（也可直接从 GitHub Releases 下载 zeta-worker-2.0.0-exec.jar）
mvn clean package -pl worker -am -DskipTests

ZETA_APP_NAME=order-service \
  ZETA_WORKER_NODE_ID=worker-1 \
  ZETA_WORKER_EPOCH_FILE=/var/lib/zeta/epoch \
  java -jar worker/target/zeta-worker-2.0.0-exec.jar \
  --spring.config.additional-location=optional:file:/etc/zeta/
```

---

## 3. Kubernetes StatefulSet

`worker/kubernetes.yaml` 为**命名空间无关**清单（不含 `kind: Namespace` 与硬编码 `namespace:`），并满足 Pod Security Standards **`restricted`** 要求：

- `automountServiceAccountToken: false`
- `runAsNonRoot: true`、`runAsUser: 10001`、`runAsGroup: 10001`、`fsGroup: 10001`、`seccompProfile.type: RuntimeDefault`
- `allowPrivilegeEscalation: false`、`readOnlyRootFilesystem: true`、`capabilities.drop: [ALL]`
- `/tmp` 挂载独立 `emptyDir`，`/etc/zeta` 只读挂载 ConfigMap，`/var/lib/zeta` 挂载持久化 PVC
- `persistentVolumeClaimRetentionPolicy: { whenDeleted: Retain, whenScaled: Retain }`
- 配置 `terminationGracePeriodSeconds: 45`、`lifecycle.preStop` `sleep 5`、`readinessProbe.periodSeconds: 5` 与 `ZETA_WORKER_SHUTDOWN_DRAIN_DELAY: "3s"`，使 `WorkerGracefulShutdown` 在排空 gRPC 前先置 `REFUSING_TRAFFIC`、立即广播 draining 心跳（`WorkerState.DRAINING`，App 哈希环将新上报切离正在退出的 Worker，既有 `HeatLease` 保持有效）并等待 CoreDNS / EndpointSlices 摘除 Pod
- `startupProbe`、`livenessProbe` 与 `readinessProbe` 均配置 `timeoutSeconds: 3`（加入预热 `WARMING` 期 `readinessProbe` 保持 `200 UP` 以确保 CoreDNS / EndpointSlices 将新 Pod 暴露给 App 接收双写上报；详见 [MONITOR §1](MONITOR.zh.md#1-端点暴露与健康探针)）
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

跨命名空间访问时使用 `dns://zeta-worker.orders.svc.cluster.local?port=stream`，并相应放宽 `NetworkPolicy` 的 `ingress.from` 选择器。Spring Cloud（`discovery://`）、Nacos、Consul、Eureka、自定义 `WorkerDiscovery` 以及在自有 Spring Boot 服务中嵌入 `io.github.hyshmily:zeta-worker` 的方案见 [§4 注册中心接入与自定义 Worker 打包](#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)。

与上述 PSS `restricted` 默认值一致的 Helm Chart 位于 `deploy/helm/zeta-worker/`（支持 `tenants`、支持映射或列表的 `rules`、`auth.existingSecret`、用于双活令牌轮换的 `auth.secondarySecretKey`、`tls` 下用于 mTLS CA 根证书的 `trustCertKey`、用于 mTLS 客户端 SAN/CN 身份白名单的 `allowedClientIdentities` 或与 PEM 文件互斥的 Spring Boot SSL Bundle `bundle`、`podAnnotations`、`nodeSelector`、`tolerations`、`terminationGracePeriodSeconds`、`preStopSleepSeconds`、`pdb`、含 `appNamespaceSelector` 的 `networkPolicy` 与可选 Prometheus Operator `serviceMonitor`；并在 CI 中通过 `scripts/verify_helm.py` 执行 `helm lint --strict` 与 `kubeconform` 校验）；可直接导入的 Prometheus 告警规则与 Grafana 仪表盘位于 `deploy/observability/`（`prometheus-alerts.yaml`、`grafana-dashboard.json`）。StatefulSet 模板刻意省略 `checksum/config`，以便 `WorkerConfigReloader` 直接热更新 ConfigMap 而不触发 Pod 重启：

```bash
helm install zeta-worker deploy/helm/zeta-worker -n orders --set appName=order-service
kubectl -n monitoring apply -f deploy/observability/prometheus-alerts.yaml
```

### 按业务/命名空间拆分 Worker 池（`zeta.group` / `ZETA_GROUP`）

每个 Worker 池服务独立的 `zeta.group`（默认 `"default"`），在限制单池连接数 `N` 与事件速率 `M` 的同时保持池内同 Key 唯一 Worker 一致性哈希收敛，并与 `zeta.app-name` / `zeta.worker.tenants` 租户隔离正交。握手校验（`x-zeta-group-bin`）在 App 误连其他池时以 `PERMISSION_DENIED` 快速失败：

```bash
# 通过 Helm 部署独立的 orders 池（接入 App 同步设置 zeta.group: orders）
helm install zeta-worker-orders deploy/helm/zeta-worker -n orders \
  --set appName=order-service --set group=orders

# 原生清单覆盖池分组
kubectl -n orders set env statefulset/zeta-worker ZETA_GROUP=orders
```

App 通过 `dns://zeta-worker-orders`、静态列表或 `discovery://zeta-worker?group=orders&group-meta=zeta.group` 指向对应池（`zeta.group` 为 `"default"` 时匹配缺失或 `"default"` 的 `group-meta`；非 `"default"` 时要求严格精确匹配）。

---

## 4. 注册中心接入（Nacos / Consul / Eureka）与自定义 Worker 打包

将 Zeta 接入注册中心包含两端：**Worker 将 gRPC 端口注册至实例元数据（`zeta.grpc.port`）**，以及 **App 直接发现并直连全部存活 Worker 实例**。

### 4.1 Worker 注册 — 方案 A（推荐）：基于 Maven Central 自定义 Spring Boot Worker

`io.github.hyshmily:zeta-worker` 已作为可组合库 JAR 发布至 Maven Central，可在自有 Worker 服务中直接搭配任意 Spring Cloud 注册中心 starter（Nacos、Consul、Eureka 或内部注册 SDK）。请选用与 Spring Boot 3.5.x 匹配的 Spring Cloud 版本（对应 `spring-cloud-commons` 4.3.x）。

```xml
<dependencies>
  <dependency>
    <groupId>io.github.hyshmily</groupId>
    <artifactId>zeta-worker</artifactId>
    <version>2.0.0</version>
  </dependency>

  <!-- 按需择一引入与 Spring Boot 3.5.x 匹配的 Spring Cloud 注册中心 starter： -->
  <!-- Nacos:  com.alibaba.cloud:spring-cloud-starter-alibaba-nacos-discovery -->
  <!-- Consul: org.springframework.cloud:spring-cloud-starter-consul-discovery -->
  <!-- Eureka: org.springframework.cloud:spring-cloud-starter-netflix-eureka-client -->
</dependencies>
```

最小启动类：

```java
@SpringBootApplication
public class CustomWorkerApplication {

  public static void main(String[] args) {
    SpringApplication.run(CustomWorkerApplication.class, args);
  }
}
```

**类路径隔离说明**：库 JAR 将独立模式默认配置隔离在 `META-INF/zeta-worker/application.yml` 与 `META-INF/zeta-worker/logback-spring.xml`，仅由 `WorkerApplication`（官方容器镜像与 `-exec.jar`）加载，不会覆盖宿主应用的 `application.yml`、`server.port` 或 Logback 配置。需显式设置 `zeta.worker.enabled: true` 以激活 `WorkerAutoConfiguration`（该开关同时自动禁用全部 App 侧 Zeta 自动装配）。

#### Nacos

最小可运行的 `io.github.hyshmily:zeta-worker:2.0.0` + Nacos Discovery 工程参见 [examples/worker-nacos/](../examples/worker-nacos/README.zh.md)。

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
    node-id: ${ZETA_WORKER_NODE_ID:} # 未显式指定时保持留空，让 Zeta 按 INSTANCE_ID -> 非临时 HOSTNAME 规则自动跳过 12 位十六进制 Docker 容器 ID
    epoch-file: /var/lib/zeta/epoch
    shutdown-drain-delay: 3s
```

在只读根文件系统容器（Kubernetes `readOnlyRootFilesystem: true` 或 Compose 带 `/tmp` tmpfs 的 `read_only: true`）中运行自定义 Nacos Worker 时，请在 `JAVA_OPTS` 中传入 `-DJM.LOG.PATH=/tmp/nacos/logs -DJM.SNAPSHOT.PATH=/tmp/nacos/snapshot`，使 `nacos-client` 将日志与服务快照写入 `/tmp`。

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
    node-id: ${ZETA_WORKER_NODE_ID:} # 未显式指定时保持留空，让 Zeta 按 INSTANCE_ID -> 非临时 HOSTNAME 规则自动跳过 12 位十六进制 Docker 容器 ID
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
    node-id: ${ZETA_WORKER_NODE_ID:} # 未显式指定时保持留空，让 Zeta 按 INSTANCE_ID -> 非临时 HOSTNAME 规则自动跳过 12 位十六进制 Docker 容器 ID
    epoch-file: /var/lib/zeta/epoch
    shutdown-drain-delay: 3s
```

**外部配置中心（Nacos Config / Spring Cloud Config）**：启动期属性正常经由 Spring `Environment` 绑定；规则与 `auth-tokens` 的热更新（`WorkerConfigReloader`）监听本地 YAML 文件（`zeta.worker.rules-file`，留空时回退 `spring.config.additional-location` 下首个存在的 `file:` 路径）。使用动态配置中心时，可将变更写入/同步至该本地文件，并按需调用 `POST /actuator/zeta`（或在内部监听器中调用 `TenantRuntime.reloader()` / `RuleReloader.reload()`）触发同步热更新。

### 4.2 Worker 注册 — 方案 B：官方镜像配合外部注册

若不想构建自定义 JAR，可直接运行官方镜像 `ghcr.io/hyshmily/zeta-worker:2.0.0`，通过 Consul Agent、Kubernetes-to-Nacos 同步控制器（如 `nacos-sync`）或注册 Sidecar 从进程外完成注册：

- **地址与端口**：Worker Pod/宿主机 IP 与 gRPC 流端口 `9090`。
- **元数据**：`"zeta.grpc.port": "9090"`（与 App 侧 `port-meta` 参数保持一致），拆池时可选配 `"zeta.group": "<pool>"`（与 `group-meta` 默认键 `zeta.group` 对应）。
- **就绪探针**：HTTP GET `:8080/actuator/health/readiness`（`WorkerGracefulShutdown` 停机阶段自动切为 `REFUSING_TRAFFIC`）。

### 4.3 App 侧服务发现（`discovery://` 与自定义 `WorkerDiscovery`）

**Spring Cloud `DiscoveryClient`（`discovery://`）**：引入 `org.springframework.cloud:spring-cloud-commons` 与对应注册中心 discovery starter（提供 `DiscoveryClient` Bean），将 `zeta.workers` 设为单条 URI：

```yaml
zeta:
  app-name: order-service
  workers:
    - "discovery://zeta-worker?port-meta=zeta.grpc.port&default-port=9090"
```

`DiscoveryClientWorkerDiscovery` 读取 `port-meta` 元数据键（默认 `zeta.grpc.port`，缺失时回退 `default-port=9090`）与可选 `group` / `group-meta` 过滤条件（默认 `zeta.group`，与 `AppProperties.getGroup()` 一致），自动监听 Spring Cloud `HeartbeatEvent` 与 `InstanceRegisteredEvent` 触发推送刷新，并保留 `zeta.transport.discovery-refresh`（默认 `30s`）作为轮询兜底。空列表或查询异常不会断开已有活跃连接。

**自定义 `WorkerDiscovery` SPI（非 Spring Cloud 场景）**：接入原生 Nacos `NamingService`、Consul 客户端或 Kubernetes EndpointSlice Watch 时，注册 `@Bean WorkerDiscovery`（完整契约见 [EXTENSIONS §6](EXTENSIONS.zh.md#6-自定义-worker-服务发现workerdiscovery-spi)）即可自动激活集群模式，无需配置 `zeta.workers`（`zeta.cluster.enabled=false` 仍可显式关闭）：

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
        return List.of(); // 返回空列表以在瞬时故障时保留现有活跃连接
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

### 4.4 拓扑与持久化提醒

- **直连全网格（`N×M`），严禁挂载单一 VIP**：每个 App 实例必须直连每一台发现的 Worker，使一致性哈希将同一个 Key 路由到同一滑动窗口并从该归属节点接收决策。切勿将 Worker 置于单一 L4/L7 负载均衡 VIP 或 `dns:///` 轮询代理之后，否则单 Key 计数会被拆散到多个窗口。
- **稳定身份与 Epoch 持久化**：保持确定性的 `zeta.worker.node-id`（或 `INSTANCE_ID` / StatefulSet 主机名），并持久化 `zeta.worker.epoch-file` 以保证重启后 `epoch` 严格单调递增。

---

## 5. 安全配置：Auth Token 与 TLS / mTLS

### 共享 Auth Token 与双活无损轮换

在所有 App 与 Worker 上通过 `zeta.transport.auth-tokens` 配置有序密钥列表（建议通过 Kubernetes Secret 或 ConfigMap 注入）。App 每次调用在 `x-zeta-auth` 请求头中发送首项；Worker 对全部项执行非短路常量时间 `MessageDigest.isEqual` 扫描，缺失或不匹配返回 `UNAUTHENTICATED`：

```yaml
zeta:
  transport:
    auth-tokens:
      - ${ZETA_TRANSPORT_AUTH_TOKEN}
```

无损轮换步骤：

1. 先在所有 Worker 上将新密钥添加到现有密钥前或后（`auth-tokens: [new, old]`），可通过 ConfigMap 热更新或滚动发布生效；Worker 原子切换验收列表，不断开现有长连接。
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

> [!WARNING]
> **多租户 mTLS 共享 CA 安全边界**：当 `zeta.worker.tenants` 下的多个租户共享同一套 mTLS CA 且未配置各自独立的 `auth-tokens` 时，持有该 CA 签发的租户 A 证书的客户端可伪造 `x-zeta-app-name-bin` 请求头连接租户 B，除非按租户配置 `allowed-client-identities` 和/或各自独立的 `auth-tokens`。Worker 启动时会针对未受保护的多租户 mTLS 租户打印 `WARN`，并在未启用 mTLS（未配置 `trust-cert` 或 SSL Bundle truststore）却声明 `allowed-client-identities` 时快速失败。

可通过 `zeta.transport.tls.allowed-client-identities`（单租户默认值，Helm 中对应 `tls.allowedClientIdentities`）或按租户配置的 `zeta.worker.tenants.<app>.allowed-client-identities`（省略时继承顶层列表，显式设为 `[]` 关闭继承）限定允许接入各租户的客户端证书。规则支持 `uri:<spiffe-or-uri>`、`dns:<pattern>`（支持前导单级 `*.` 通配符）、`cn:<value>` 或无前缀 SAN（匹配 DNS/URI/email/IP SAN，仅在证书不含任何 DNS 或 URI SAN 时按 RFC 6125 回退校验 Subject CN），并支持经 `WorkerConfigReloader` 热更新：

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
          - "billing.internal.example.com" # 无前缀 SAN（证书不含 DNS/URI SAN 时按 RFC 6125 回退校验 CN）
```

漏洞上报 SLA 与管理端口加固建议见 [SECURITY.md](../SECURITY.md)。

---

## 6. 滚动更新规则与 `rulesHash` 核对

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

`WorkerConfigReloader` 自动监听 `zeta.worker.rules-file`（留空时取 `spring.config.additional-location` / `SPRING_CONFIG_ADDITIONAL_LOCATION` 中首个存在的 `file:` 路径，目录按 `application.yml` → `application.yaml` 探测）。当显式配置了 `zeta.worker.rules-file`（或多租户 `zeta.worker.tenants.<app>.rules-file`）且文件在启动时存在，Zeta 会立即加载其中的初始规则、`zeta.transport.auth-tokens` 与 `zeta.transport.tls.allowed-client-identities`（YAML 或配置非法时启动期快速失败），无需重复配置 `spring.config.additional-location`（文件暂不存在时打印 `WARN` 并暂用内联/默认配置直至文件出现）。编辑 ConfigMap 后无需重启即可热更新规则（及 YAML 中声明的 `zeta.transport.auth-tokens` 与 `zeta.transport.tls.allowed-client-identities`；若文件中省略 `zeta.worker.defaults` 或 `zeta.worker.rules`，例如仅轮换凭据或 `{}`，则保留内联/继承的启动基线，显式写 `rules: []` 会清空规则）—— kubelet 刷新 `..data` 软链后原子切换 `RuleResolver.reload`，保留活跃 `HOT` 租约与规则计数，解析或校验失败时保留上一份有效快照（在 Docker/Compose 中请挂载目录如 `./config:/etc/zeta:ro` 而非单文件，以免原子重命名更换 inode 后无法观察到更新）：

```bash
kubectl -n orders edit configmap zeta-worker-config
```

也可通过 Actuator 同步触发热更新（需暴露 `zeta` 端点）：

```bash
# 立即触发同步热更新（仅 auth-tokens 为空时可省略 token；多租户模式下补充 "app":"<tenant>"）
kubectl -n orders exec zeta-worker-0 -- \
  curl -fsS -X POST -H "Content-Type: application/json" \
  -d '{"token":"<active-auth-token>"}' http://localhost:8080/actuator/zeta | jq
```

仅修改不可热更新项（如 `zeta.worker.window`、`zeta.transport.port` 或 `reload: false` 下的 TLS 文件）时才需重启 StatefulSet。

核对所有副本的 `rulesHash` 是否一致（需在 `management.endpoints.web.exposure.include` 中暴露 `zeta`；字段说明见 [MONITOR §3](MONITOR.zh.md#3-worker-诊断actuatorzeta)）：

```bash
for pod in zeta-worker-0 zeta-worker-1; do
  echo -n "$pod: "
  kubectl -n orders exec "$pod" -- curl -fsS http://localhost:8080/actuator/zeta | jq -r '.detection.rulesHash'
done
```

若出现不一致，说明仍有副本尚未同步刷新 ConfigMap（或因 YAML 非法被拒绝并保留旧快照，请检查 Worker `WARN` 日志）。

---

## 7. 部署后冒烟验证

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

## 8. Day-2 运维要点

- **扩缩容**：`kubectl -n orders scale statefulset/zeta-worker --replicas=3`。使用 `dns://zeta-worker` 的 App 会在下一个 `zeta.transport.discovery-refresh` 周期（默认 `30s`）自动发现新副本，无需重启 App。静态列表（`FixedWorkerDiscovery`）跳过后台轮询；自定义 `WorkerDiscovery` Bean 可通过 `subscribe(Runnable)` 主动推送变更。
- **缩容与 PVC 保留**：`whenScaled: Retain` 会保留旧副本的 epoch PVC，以便重新扩容时延续单调性；仅在确认永久下线后再手动清理。
- **堆与跟踪容量**：`zeta.worker.max-tracked-keys: 0`（默认）自动按最大堆的 30% 估算并钳制在 `[10_000, 1_000_000]`。扩容前重点观察 `zeta.worker.window.evictions{reason="capacity"}` 与 `zeta.worker.hot.capacity.rejected`。
- **Keep-Alive 兼容性**：Worker 自动放宽 `permitKeepAlive = min(7.5s, 3/4 * keepAlive)`，App 与 Worker 无需强行对齐 `keep-alive-time` 即可避免 `GOAWAY too_many_pings`。
- **热点快照与预测性预热**：开启 `zeta.worker.snapshot.enabled=true` 可在 `/var/lib/zeta/zeta-snapshot-<workerId>-<tenant>.json` 原子持久化 Top-K 有机 `HOT` Key（复用可写的 `/var/lib/zeta` 卷，兼容 `readOnlyRootFilesystem: true`）。`WorkerGracefulShutdown` 在发出 `DRAINING` 心跳后于锁外执行停机导出，并将耗时从 `shutdown-drain-delay` 中扣除。如需零外部依赖的定时高峰预热，可通过 CronJob 调用 `POST /actuator/zeta/snapshot`（`action=export`、`includeEntries=true`）归档 JSON，再配合 `clusterNodes` 调用 `action=replay`，各 Worker 使用 `ConsistentHashRing(500)` 自动过滤本分片 Key。
- **发行包校验**：`zeta-worker-2.0.0.jar`、`-sources.jar` 与 `-javadoc.jar` 已随 `zeta`、`zeta-transport-grpc` 一并发布至 Maven Central。GitHub Releases 同时附带上述 JAR、`zeta-worker-2.0.0-exec.jar` 以及打包了 `deploy/`（Helm Chart 与可观测套件）、`worker/` 与 `docs/` 的发行压缩包（`zeta-worker-v2.0.0.{zip,tar.gz}`）。下载 GitHub Release 资产后请使用 `sha256sum -c SHA256SUMS.txt` 校验完整性。
