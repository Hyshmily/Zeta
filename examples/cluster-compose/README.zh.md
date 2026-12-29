[← 返回首页](../../README.zh.md) · [English](README.md) · [部署指南](../../docs/DEPLOY.zh.md) · [下一个示例：worker-nacos →](../worker-nacos/README.zh.md)

# Zeta 集群 Compose 示例

通过 Docker Compose 在本地启动两个 App 实例（`app-1` 监听 `:8081`，`app-2` 监听 `:8082`）与两个 Zeta Worker（`worker-1`、`worker-2`）。
借助较低的 Worker 阈值（`hot-qps: 20`、`cool-qps: 5`、`cool-for: 10s`），数秒内即可完整演示
`HOT -> 对等节点预热 -> Keep-Warm -> 跨节点失效 -> COOL`。
App 侧同时演示统一多参数 `@ZetaCached` 模板（`catalog:{categoryId}:{page}`）、中间汇合解码
（`tenants:{tenantId}:{region}:{itemId}`，支持 `org:acme` 等内嵌冒号）、显式 Spring 托管 `KeyDecoder`
（`orders:{tenant}:{orderId}`）、模式级 TTL 继承（`ZetaKeyPolicyConfigurer`）、编程式批量读取 `zeta.getAll`
（`GET /items?ids=a,b`）、`HeatListener`、`SyncListener`、`ZetaErrorListener`、共享流鉴权令牌
（`zeta.transport.auth-tokens`）、存活/就绪探针、Prometheus 指标（`/actuator/prometheus`）以及加固的非 root 分层镜像。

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
