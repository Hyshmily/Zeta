package io.github.hyshmily.zeta.example.cluster;

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.annotation.WarmTrigger;
import io.github.hyshmily.zeta.annotation.ZetaCached;
import io.github.hyshmily.zeta.policy.KeyDecoder;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** Multi-parameter composite {@link ZetaCached} demos covering templates, Meet-in-the-Middle, and {@link KeyDecoder}. */
final class CompositeDemo {

  private CompositeDemo() {}

  enum Region {
    US,
    EU,
    APAC,
  }

  record Product(long categoryId, int page, long generation, String name) {}

  record TenantItem(String tenantId, Region region, long itemId, long generation, String label) {}

  record Order(String tenant, String orderId, long generation, String status) {}

  record CompositePeek(
    String key,
    boolean resident,
    @Nullable Object value,
    boolean localHot,
    boolean clusterHot,
    boolean keepWarmArmed,
    long keyOriginLoads,
    long totalOriginLoads
  ) {}

  private static long nextLoad(Map<String, AtomicLong> perKey, AtomicLong total, String key) {
    total.incrementAndGet();
    return perKey.computeIfAbsent(key, ignored -> new AtomicLong()).incrementAndGet();
  }

  private static long loadsFor(Map<String, AtomicLong> perKey, String key) {
    AtomicLong counter = perKey.get(key);
    return counter == null ? 0L : counter.get();
  }

  /** Pagination template binding {@code catalog:{categoryId}:{page}} with automatic forward and reverse codecs. */
  @Service
  static class CatalogService {

    private final AtomicLong totalLoads = new AtomicLong();
    private final Map<String, AtomicLong> keyLoads = new ConcurrentHashMap<>();

    @ZetaCached(
      pattern = "catalog:{categoryId}:{page}",
      prewarm = WarmTrigger.CLUSTER,
      keepWarm = WarmTrigger.ANY,
      hardTtl = "8s",
      softTtl = "3s"
    )
    public List<Product> listProducts(Long categoryId, int page) {
      String key = "catalog:" + categoryId + ":" + page;
      long generation = nextLoad(keyLoads, totalLoads, key);
      return List.of(
        new Product(categoryId, page, generation, "cat-" + categoryId + "-p" + page + "-0"),
        new Product(categoryId, page, generation, "cat-" + categoryId + "-p" + page + "-1")
      );
    }

    long loadsFor(String key) {
      return CompositeDemo.loadsFor(keyLoads, key);
    }

    long totalLoads() {
      return totalLoads.get();
    }
  }

  /** Multi-tenant template whose {@code tenantId} meeting slot accepts embedded {@code ':'} delimiters (e.g. {@code org:acme}). */
  @Service
  static class TenantResourceService {

    private final AtomicLong totalLoads = new AtomicLong();
    private final Map<String, AtomicLong> keyLoads = new ConcurrentHashMap<>();

    @ZetaCached(
      pattern = "tenants:{tenantId}:{region}:{itemId}",
      prewarm = WarmTrigger.CLUSTER,
      keepWarm = WarmTrigger.ANY,
      hardTtl = "8s",
      softTtl = "3s"
    )
    public TenantItem getResource(String tenantId, Region region, long itemId) {
      String key = "tenants:" + tenantId + ":" + region + ":" + itemId;
      long generation = nextLoad(keyLoads, totalLoads, key);
      return new TenantItem(tenantId, region, itemId, generation, tenantId + "/" + region + "/" + itemId);
    }

    long loadsFor(String key) {
      return CompositeDemo.loadsFor(keyLoads, key);
    }

    long totalLoads() {
      return totalLoads.get();
    }
  }

  /** Spring-managed {@link KeyDecoder} splitting {@code orders:<tenant>:<orderId>} on the final colon. */
  @Component
  static class OrderKeyDecoder implements KeyDecoder {

    static final String PREFIX = "orders:";

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      if (!key.startsWith(PREFIX)) {
        return null;
      }
      String rest = key.substring(PREFIX.length());
      int split = rest.lastIndexOf(':');
      if (split <= 0 || split + 1 >= rest.length()) {
        return null;
      }
      String tenant = rest.substring(0, split);
      String orderId = rest.substring(split + 1);
      if (tenant.isBlank() || orderId.isBlank()) {
        return null;
      }
      return new Object[] { tenant, orderId };
    }
  }

  /** Dual-String composite key using template forward formatting and explicit Spring {@link OrderKeyDecoder} reverse decoding. */
  @Service
  static class OrderService {

    private final AtomicLong totalLoads = new AtomicLong();
    private final Map<String, AtomicLong> keyLoads = new ConcurrentHashMap<>();

    @ZetaCached(
      pattern = "orders:{tenant}:{orderId}",
      decoder = OrderKeyDecoder.class,
      prewarm = WarmTrigger.CLUSTER,
      keepWarm = WarmTrigger.ANY,
      hardTtl = "8s",
      softTtl = "3s"
    )
    public Order findOrder(String tenant, String orderId) {
      String key = "orders:" + tenant + ":" + orderId;
      long generation = nextLoad(keyLoads, totalLoads, key);
      return new Order(tenant, orderId, generation, "PAID");
    }

    long loadsFor(String key) {
      return CompositeDemo.loadsFor(keyLoads, key);
    }

    long totalLoads() {
      return totalLoads.get();
    }
  }

  @RestController
  static class CompositeController {

    private final Zeta zeta;
    private final OrderService orders;
    private final CatalogService catalog;
    private final TenantResourceService tenants;

    CompositeController(Zeta zeta, CatalogService catalog, TenantResourceService tenants, OrderService orders) {
      this.zeta = zeta;
      this.orders = orders;
      this.catalog = catalog;
      this.tenants = tenants;
    }

    @GetMapping("/catalog")
    List<Product> listProducts(@RequestParam Long categoryId, @RequestParam int page) {
      return catalog.listProducts(categoryId, page);
    }

    @GetMapping("/catalog/peek")
    CompositePeek peekCatalog(@RequestParam Long categoryId, @RequestParam int page) {
      String key = "catalog:" + categoryId + ":" + page;
      return peek(key, catalog.loadsFor(key), catalog.totalLoads());
    }

    @GetMapping("/tenants")
    TenantItem getTenantResource(
      @RequestParam String tenantId,
      @RequestParam Region region,
      @RequestParam long itemId
    ) {
      return tenants.getResource(tenantId, region, itemId);
    }

    @GetMapping("/tenants/peek")
    CompositePeek peekTenantResource(
      @RequestParam String tenantId,
      @RequestParam Region region,
      @RequestParam long itemId
    ) {
      String key = "tenants:" + tenantId + ":" + region + ":" + itemId;
      return peek(key, tenants.loadsFor(key), tenants.totalLoads());
    }

    @GetMapping("/orders")
    Order findOrder(@RequestParam String tenant, @RequestParam String orderId) {
      return orders.findOrder(tenant, orderId);
    }

    @GetMapping("/orders/peek")
    CompositePeek peekOrder(@RequestParam String tenant, @RequestParam String orderId) {
      String key = "orders:" + tenant + ":" + orderId;
      return peek(key, orders.loadsFor(key), orders.totalLoads());
    }

    private CompositePeek peek(String key, long keyLoads, long totalLoads) {
      Object value = zeta.peek(key, Object.class);
      return new CompositePeek(
        key,
        value != null,
        value,
        zeta.detector().isLocalHot(key),
        zeta.detector().isClusterHot(key),
        zeta.warm().isKeepWarmArmed(key),
        keyLoads,
        totalLoads
      );
    }
  }
}
