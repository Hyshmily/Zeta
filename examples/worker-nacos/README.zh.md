[← 返回首页](../../README.zh.md) · [English](README.md) · [部署 §4](../../docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包) · [扩展点 §6](../../docs/EXTENSIONS.zh.md#6-自定义-worker-服务发现workerdiscovery-spi)

# Zeta Worker + Nacos 注册中心示例

生产级自定义 Spring Boot Worker 模板，将 `io.github.hyshmily:zeta-worker:2.0.0` 与 Alibaba Nacos Discovery
组合打包，内置显式存活/就绪探针分组、优雅停机超时、可热加载外部规则目录（`config/application.yml`）以及分层非
root Docker 镜像与 Compose 编排。
Consul、Eureka、外部配置中心及自定义 `WorkerDiscovery` SPI 写法请参见[部署指南 §4](../../docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)。

> 在 `2.0.0` 发布到 Maven Central 之前基于源码检出运行时，请先在仓库根目录执行
> `mvn clean install -pl worker -am -DskipTests`。

## 1. 本地直连 Nacos 运行

先启动监听在 `127.0.0.1:8848` 的本地 Nacos 3.x 服务（或通过 `NACOS_ADDR` 指定地址），再启动 Worker：

```bash
cd examples/worker-nacos
NACOS_ADDR=127.0.0.1:8848 \
  ZETA_APP_NAME=order-service \
  ZETA_WORKER_NODE_ID=worker-1 \
  SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:./config/ \
  mvn spring-boot:run
```

本地运行默认将 epoch 文件保存在 `${java.io.tmpdir}/zeta-epoch-<id>`（如需放在项目目录且不污染 git，可指定
`ZETA_WORKER_EPOCH_FILE=./target/worker-1-epoch`）。
Worker 会以服务名 `zeta-worker` 注册到 Nacos，附带元数据 `"zeta.grpc.port": "9090"`，并在 `8080` 端口暴露
`/actuator/health`（`/liveness`、`/readiness`）和 `/actuator/prometheus`。
仅在私有/内网环境需要 `/actuator/zeta` 时再设置 `MANAGEMENT_EXPOSURE=health,prometheus,zeta`。

## 2. 使用 Docker Compose 运行（Nacos + Worker）

```bash
cd examples/worker-nacos
mvn package -DskipTests
docker compose up -d --build
```

`docker-compose.yml` 会启动单机版 Nacos（`nacos/nacos-server:v3.0.3`，HTTP `:8848`、gRPC `:9848`、控制台 `:8880`），
并将 `./config` 目录以只读方式挂载到 `/etc/zeta`，同时为 `/var/lib/zeta` 挂载持久化 epoch 卷。镜像内置
`SPRING_CONFIG_ADDITIONAL_LOCATION=optional:file:/etc/zeta/`，启动即加载 `/etc/zeta/application.yml`，
`WorkerConfigReloader` 会在目录原子替换时自动完成热重载。

## 3. 外部规则热加载与生产安全

`config/application.yml` 演示了 `hot-qps`、相对流量占比 `hot-share`、EWMA 突增倍率 `surge-ratio` 以及固定冷却时间
`cool-after` 规则。修改 `config/application.yml` 后，`WorkerConfigReloader` 会自动热加载 `defaults`/`rules`、
`auth-tokens` 及 `allowed-client-identities` 而无需重启 Worker。

投入生产环境前请务必：

- 启用 `zeta.transport.auth-tokens`（支持双令牌无损轮换）和/或 TLS/mTLS（共享 CA 多租户场景下为每个租户配置
  `allowed-client-identities`；详见 `config/application.yml` 注释参考与[部署指南 §5](../../docs/DEPLOY.zh.md#5-安全配置auth-token-与-tls--mtls)）。
- 开启 Nacos 鉴权（`NACOS_AUTH_ENABLE=true`）并替换所有本地开发密钥。

## 4. 配置 App 通过 Nacos 发现 Worker

在 App 中引入 `org.springframework.cloud:spring-cloud-commons`、`com.alibaba.cloud:spring-cloud-starter-alibaba-nacos-discovery`
以及 `io.github.hyshmily:zeta-transport-grpc:2.0.0`，然后配置：

```yaml
zeta:
  app-name: order-service
  workers:
    - "discovery://zeta-worker?port-meta=zeta.grpc.port&default-port=9090"
```

所有 App 实例会与每个在线 Worker 建立 `N×M` 直连（切勿置于单个 VIP 之后）。

## 测试

测试会禁用 Nacos 注册并使用随机 gRPC 端口离线运行，验证 Worker Bean 装配、健康探针分组、`/actuator/prometheus`、
优雅停机配置以及 `config/application.yml` 加载与重载：

```bash
cd examples/worker-nacos
mvn test
```

## 清理环境

```bash
docker compose down -v
```

## 下一步

- 在[部署指南 §4](../../docs/DEPLOY.zh.md#4-注册中心接入nacos--consul--eureka与自定义-worker-打包)与[扩展点 §6](../../docs/EXTENSIONS.zh.md#6-自定义-worker-服务发现workerdiscovery-spi)中查阅 Consul、Eureka 与自定义 `WorkerDiscovery` 接入方案。
