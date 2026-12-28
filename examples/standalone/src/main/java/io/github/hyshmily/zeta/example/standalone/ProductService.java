package io.github.hyshmily.zeta.example.standalone;

import io.github.hyshmily.zeta.annotation.ZetaCached;
import io.github.hyshmily.zeta.annotation.ZetaInvalidate;
import io.github.hyshmily.zeta.annotation.ZetaPut;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Service;

/** In-memory product store guarded by Zeta declarative annotations and batch origin loading. */
@Service
public class ProductService {

  static final String KEY_PREFIX = "products:";

  private final AtomicLong originLoads = new AtomicLong();
  private final Map<String, Product> store = new ConcurrentHashMap<>();

  @ZetaCached(key = "'products:' + #id", condition = "#id != null && !#id.isBlank()")
  public Product findById(String id) {
    return loadFromOrigin(id);
  }

  @ZetaPut(key = "'products:' + #id", unless = "#result.name() == null || #result.name().isBlank()")
  @ZetaInvalidate(key = "'products:' + #id", condition = "#result.name() == null || #result.name().isBlank()")
  public Product save(String id, String name) {
    Product updated = new Product(id, name);
    store.put(id, updated);
    return updated;
  }

  @ZetaInvalidate(key = "'products:' + #id")
  public void delete(String id) {
    store.remove(id);
  }

  /** Unannotated origin read invoked by misses and background {@code suffixLoader} renewals. */
  public Product loadFromOrigin(String id) {
    originLoads.incrementAndGet();
    return store.getOrDefault(id, new Product(id, "Product " + id));
  }

  /** Batch origin read for one cache-miss shard, simulating a single {@code IN} query. */
  public Map<String, Product> loadAllFromOrigin(Set<String> keys) {
    originLoads.incrementAndGet();
    Map<String, Product> loaded = new LinkedHashMap<>(keys.size());
    for (String key : keys) {
      if (!key.startsWith(KEY_PREFIX)) {
        throw new IllegalArgumentException("Expected key starting with '" + KEY_PREFIX + "', got: " + key);
      }
      String id = key.substring(KEY_PREFIX.length());
      loaded.put(key, store.getOrDefault(id, new Product(id, "Product " + id)));
    }
    return loaded;
  }

  public long originLoads() {
    return originLoads.get();
  }
}
