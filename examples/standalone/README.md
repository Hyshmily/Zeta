[← Home](../../README.md) · [中文](README.zh.md) · [API Guide](../../docs/API.md) · [Next: cluster-compose →](../cluster-compose/README.md)

# Zeta Standalone Example (Zero YAML)

Single-node Spring Boot 3.5 example using `io.github.hyshmily:zeta:2.0.0` with no `application.yml`.
Demonstrates `@ZetaCached` (`condition`), `@ZetaPut` (`unless`) paired with `@ZetaInvalidate`, programmatic
`zeta.getAll` batch reads, pattern TTL inheritance via `ZetaKeyPolicyConfigurer` (`suffixLoader`,
`keepWarm(HeatTrigger.LOCAL)`, single-owner `Ttl`), `ZetaErrorListener`, and `/actuator/zeta`.

> To run against a local source checkout instead of the published `2.0.0` artifacts, run
> `mvn clean install -pl common -am -DskipTests` from the repository root first.

## Run

```bash
cd examples/standalone
mvn spring-boot:run
```

## Try It

```bash
# 1. First read misses L1 and hits origin (originLoads: 1); TTL inherits from products:* policy
curl -s http://localhost:8080/products/42

# 2. Repeat read hits L1 (originLoads stays 1)
curl -s http://localhost:8080/products/42
curl -s http://localhost:8080/stats

# 3. Batch read coalesces missing keys into one origin call via zeta.getAll
curl -s "http://localhost:8080/products?ids=1,2,3"
curl -s "http://localhost:8080/products?ids=1,2,3"
curl -s http://localhost:8080/stats

# 4. Write-through update populates L1 directly (blank names veto @ZetaPut and evict L1)
curl -s -X PUT http://localhost:8080/products/42 \
  -H "Content-Type: application/json" \
  -d '{"name":"Mechanical Keyboard"}'
curl -s http://localhost:8080/products/42

# 5. Invalidate L1 so the next read reloads from origin
curl -i -X DELETE http://localhost:8080/products/42
curl -s http://localhost:8080/products/42
curl -s http://localhost:8080/stats

# 6. Inspect Zeta diagnostics (Actuator exposure is set via SpringApplication.setDefaultProperties)
curl -s http://localhost:8080/actuator/zeta
```

## Test

```bash
cd examples/standalone
mvn test
```

## Next Steps

- Explore all programmatic verbs and annotations in [API & Annotations Guide](../../docs/API.md).
- Move to multi-node hotkey governance and sync in [cluster-compose](../cluster-compose/README.md).
