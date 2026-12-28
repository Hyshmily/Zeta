[← 返回首页](../../README.zh.md) · [English](README.md) · [部署指南](../../docs/DEPLOY.zh.md) · [下一个示例：worker-nacos →](../worker-nacos/README.zh.md)

# Zeta 集群 Compose 示例

通过 Docker Compose 在本地启动两个 App 实例（`app-1` 监听 `:8081`，`app-2` 监听 `:8082`）与两个 Zeta Worker（`worker-1`、`worker-2`）。
借助较低的 Worker 阈值（`hot-qps: 20`、`cool-qps: 5`、`cool-for: 10s`），数秒内即可完整演示
`HOT -> 对等节点预热 -> Keep-Warm -> 跨节点失效 -> COOL`。
App 侧同时演示模式级 TTL 继承（`ZetaKeyPolicyConfigurer`）、编程式批量读取 `zeta.getAll`（`GET /items?ids=a,b`）、
`HeatListener`、`SyncListener`、`ZetaErrorListener`、共享流鉴权令牌（`zeta.transport.auth-tokens`）、
存活/就绪探针以及加固的非 root 分层镜像。

实时 QPS 与跨节点命中率曲线见[仓库首页 README](../../README.zh.md)。

## 前置条件

- JDK 17+ 与 Maven 3.9+（基于源码检出构建需 OpenJDK/Temurin 21.0.8+ 或 JDK 22+）
- Docker 及 Compose v2
- Python 3（仅依赖标准库，无需额外安装第三方包）

## 启动与运行

### 方式 A：使用 GHCR 已发布 Worker 镜像

```bash
cd examples/cluster-compose
mvn package -DskipTests
docker compose up -d --build
python3 demo.py
```

### 方式 B：本地源码构建覆盖层

直接基于本地源码检出（而非已发布的 `2.0.0` Maven Central 与 GHCR 构件）运行时，先在仓库根目录安装各模块并构建 Worker
可执行 JAR，再叠加 `docker-compose.local.yml`：

```bash
# 在仓库根目录执行
mvn clean install -pl worker -am -DskipTests

cd examples/cluster-compose
mvn package -DskipTests
docker compose -f docker-compose.yml -f docker-compose.local.yml up -d --build
python3 demo.py
```

### 鉴权令牌与批量读取

`docker-compose.yml` 默认在两个 Worker（`ZETA_TRANSPORT_AUTH_TOKENS_0`）与两个 App（`ZETA_TRANSPORT_AUTH_TOKEN`，
默认值 `demo-dev-token`）之间启用共享流鉴权令牌；启动前可通过环境变量替换：

```bash
ZETA_TRANSPORT_AUTH_TOKEN=replace-with-strong-secret docker compose up -d --build
```

生产环境应通过有序双令牌（`ZETA_TRANSPORT_AUTH_TOKENS_0` + `ZETA_TRANSPORT_AUTH_TOKENS_1`）完成无损轮换，
且切勿传入空字符串 `""`（空白令牌会在启动校验时失败）。

可在任意 App 实例上体验编程式批量读取接口：

```bash
curl -s "http://127.0.0.1:8081/items?ids=a,b"
```

## 预期输出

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

## 测试

测试会以 `zeta.cluster.enabled=false` 离线启动，验证上下文装配、模式级 TTL 继承、批量 `getAll`、
三类监听器 Bean、鉴权令牌绑定及 Actuator 探针：

```bash
cd examples/cluster-compose
mvn test
```

## 停止与清理

```bash
docker compose down -v
```

## 下一步

- 在[扩展点与 SPI 指南](../../docs/EXTENSIONS.zh.md)中了解热度与同步自定义钩子。
- 前往 [worker-nacos](../worker-nacos/README.zh.md) 接入动态服务发现。
