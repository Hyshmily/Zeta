package io.github.hyshmily.zeta.example.standalone;

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaCacheStats;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.ZetaKeyPolicyConfigurer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Single-node Zeta example requiring no {@code application.yml}. */
@SpringBootApplication
public class StandaloneApplication {

  private static final Logger log = LoggerFactory.getLogger(StandaloneApplication.class);

  public static void main(String[] args) {
    SpringApplication app = new SpringApplication(StandaloneApplication.class);
    app.setDefaultProperties(Map.of("management.endpoints.web.exposure.include", "health,zeta"));
    app.run(args);
  }

  /** Registers pattern TTL, suffix loader, and local keep-warm policy for {@code products:*}. */
  @Bean
  ZetaKeyPolicyConfigurer productKeyPolicies(ProductService products) {
    return registry ->
      registry.pattern("products:*", rule ->
        rule
          .suffixLoader(products::loadFromOrigin)
          .keepWarm(HeatTrigger.LOCAL)
          .ttl(Duration.ofMinutes(1), Duration.ofSeconds(15))
      );
  }

  /** Logs unexpected failures raised inside Zeta background executors and refreshers. */
  @Bean
  ZetaErrorListener zetaErrorLogger() {
    return (context, error) -> log.warn("Zeta background task failed in {}: {}", context, error.getMessage(), error);
  }

  record ProductRequest(String name) {}

  record StatsResponse(
    long originLoads,
    long cacheHits,
    long cacheMisses,
    double cacheHitRate,
    long cacheSize,
    List<TopKey> topKeys
  ) {}

  @RestController
  static class ProductController {

    private final Zeta zeta;
    private final ProductService products;

    ProductController(Zeta zeta, ProductService products) {
      this.zeta = zeta;
      this.products = products;
    }

    @GetMapping("/products/{id}")
    Product get(@PathVariable String id) {
      return products.findById(id);
    }

    /** Batch read using programmatic {@code zeta.getAll} for SingleFlight-coalesced shard loads. */
    @GetMapping("/products")
    List<Product> getAll(@RequestParam List<String> ids) {
      List<String> keys = ids
        .stream()
        .map(String::trim)
        .filter(id -> !id.isEmpty())
        .map(id -> ProductService.KEY_PREFIX + id)
        .distinct()
        .toList();
      if (keys.isEmpty()) {
        return List.of();
      }
      Map<String, Product> loaded = zeta.getAll(keys, products::loadAllFromOrigin);
      return keys.stream().map(loaded::get).filter(Objects::nonNull).toList();
    }

    @PutMapping("/products/{id}")
    Product put(@PathVariable String id, @RequestBody ProductRequest request) {
      return products.save(id, request.name());
    }

    @DeleteMapping("/products/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void delete(@PathVariable String id) {
      products.delete(id);
    }

    @GetMapping("/stats")
    StatsResponse stats() {
      ZetaCacheStats stats = zeta.stats();
      return new StatsResponse(
        products.originLoads(),
        stats.hitCount(),
        stats.missCount(),
        stats.hitRate(),
        stats.estimatedSize(),
        zeta.detector().localTopKeys(10)
      );
    }
  }
}
