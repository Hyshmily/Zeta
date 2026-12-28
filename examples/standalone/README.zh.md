[← 返回首页](../../README.zh.md) · [English](README.md) · [API 指南](../../docs/API.zh.md) · [下一个示例：cluster-compose →](../cluster-compose/README.zh.md)

# Zeta 单机示例（零 YAML）

基于 Spring Boot 3.5 与 `io.github.hyshmily:zeta:2.0.0` 的单机示例，无需任何 `application.yml`。
演示 `@ZetaCached`（`condition`）、`@ZetaPut`（`unless`）搭配 `@ZetaInvalidate`、编程式 `zeta.getAll`
批量读取、基于 `ZetaKeyPolicyConfigurer` 的模式级 TTL 继承（`suffixLoader`、`keepWarm(HeatTrigger.LOCAL)`、
单一归属 `Ttl`）、`ZetaErrorListener` 以及 `/actuator/zeta`。

> 在 `2.0.0` 发布到 Maven Central 之前基于源码检出运行时，请先在仓库根目录执行
> `mvn clean install -pl common -am -DskipTests`。

## 运行

```bash
cd examples/standalone
mvn spring-boot:run
```

## 快速体验

```bash
# 1. 首次读取未命中 L1，回源加载（originLoads: 1）；TTL 继承自 products:* 策略
curl -s http://localhost:8080/products/42

# 2. 再次读取命中 L1（originLoads 保持为 1）
curl -s http://localhost:8080/products/42
curl -s http://localhost:8080/stats

# 3. 批量读取通过 zeta.getAll 将缺失 Key 合并为一次回源调用
curl -s "http://localhost:8080/products?ids=1,2,3"
curl -s "http://localhost:8080/products?ids=1,2,3"
curl -s http://localhost:8080/stats

# 4. 写穿透更新直接写入 L1（空白名称会拦截 @ZetaPut 并同步驱逐 L1）
curl -s -X PUT http://localhost:8080/products/42 \
  -H "Content-Type: application/json" \
  -d '{"name":"Mechanical Keyboard"}'
curl -s http://localhost:8080/products/42

# 5. 失效 L1 后，下次读取重新回源加载
curl -i -X DELETE http://localhost:8080/products/42
curl -s http://localhost:8080/products/42
curl -s http://localhost:8080/stats

# 6. 查看 Zeta 诊断信息（Actuator 暴露项通过 SpringApplication.setDefaultProperties 设置）
curl -s http://localhost:8080/actuator/zeta
```

## 测试

```bash
cd examples/standalone
mvn test
```

## 下一步

- 在 [API 与注解指南](../../docs/API.zh.md)中了解全部编程式方法与声明式注解。
- 前往 [cluster-compose](../cluster-compose/README.zh.md) 体验多节点热点治理与跨节点同步。
