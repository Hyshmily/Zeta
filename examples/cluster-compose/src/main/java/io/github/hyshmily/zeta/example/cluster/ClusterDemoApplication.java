package io.github.hyshmily.zeta.example.cluster;

import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaCacheStats;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.annotation.ZetaCached;
import io.github.hyshmily.zeta.annotation.ZetaInvalidate;
import io.github.hyshmily.zeta.annotation.ZetaPut;
import io.github.hyshmily.zeta.heat.HeatListener;
import io.github.hyshmily.zeta.heat.TopKey;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.ZetaKeyPolicyConfigurer;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncListener;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/** Cluster demo App showcasing Worker HOT/COOL broadcasts, peer prewarm, keep-warm, and sync. */
@SpringBootApplication
public class ClusterDemoApplication {

  private static final Logger log = LoggerFactory.getLogger(ClusterDemoApplication.class);

  public static void main(String[] args) {
    SpringApplication.run(ClusterDemoApplication.class, args);
  }

  /** Enables cluster-driven prewarm, keep-warm, and pattern TTL inheritance for {@code items:*}. */
  @Bean
  ZetaKeyPolicyConfigurer itemKeyPolicies(ItemService items) {
    return registry ->
      registry.pattern("items:*", rule ->
        rule
          .suffixLoader(items::loadFromOrigin)
          .prewarm(HeatTrigger.CLUSTER)
          .keepWarm(HeatTrigger.CLUSTER)
          .ttl(Duration.ofMinutes(1), Duration.ofSeconds(10))
      );
  }

  /** Logs every applied HOT and COOL transition received from Workers. */
  @Bean
  HeatListener heatTransitionLogger() {
    return new HeatListener() {
      @Override
      public void onHot(HotEvent event) {
        log.info(
          "HOT key={} newlyHot={} fromSnapshot={} owner={} epoch={} version={}",
          event.key(),
          event.newlyHot(),
          event.fromSnapshot(),
          event.stamp().nodeId(),
          event.stamp().epoch(),
          event.stamp().version()
        );
      }

      @Override
      public void onCool(CoolEvent event) {
        log.info(
          "COOL key={} reason={} fromSnapshot={} owner={} epoch={} version={}",
          event.key(),
          event.reason(),
          event.fromSnapshot(),
          event.stamp().nodeId(),
          event.stamp().epoch(),
          event.stamp().version()
        );
      }
    };
  }

  /** Logs inbound peer cache-sync outcomes applied on this instance. */
  @Bean
  SyncListener syncOutcomeLogger() {
    return new SyncListener() {
      @Override
      public void afterInvalidate(SyncEvent event) {
        log.info("SYNC INVALIDATE key={} version={}", event.key(), event.version());
      }

      @Override
      public void afterRefresh(SyncEvent event, EntryView entry) {
        log.info("SYNC REFRESH key={} version={} dataVersion={}", event.key(), event.version(), entry.dataVersion());
      }

      @Override
      public void afterRefreshDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {
        log.info(
          "SYNC REFRESH DEGRADED key={} version={} reason={} effect={}",
          event.key(),
          event.version(),
          reason,
          effect
        );
      }
    };
  }

  /** Logs unexpected failures raised inside Zeta background executors and refreshers. */
  @Bean
  ZetaErrorListener zetaErrorLogger() {
    return (context, error) -> log.warn("Zeta background task failed in {}: {}", context, error.getMessage(), error);
  }

  public record Item(String id, String name) {}

  record ItemRequest(String name) {}

  record PeekResponse(
    String id,
    String key,
    boolean resident,
    @Nullable Item value,
    boolean localHot,
    boolean clusterHot,
    boolean keepWarmArmed,
    long originLoads
  ) {}

  record StatsResponse(
    long originLoads,
    long cacheHits,
    long cacheMisses,
    double cacheHitRate,
    long cacheSize,
    boolean clusterHealthy,
    int aliveWorkers,
    List<TopKey> localTopKeys
  ) {}

  @Service
  static class ItemService {

    static final String KEY_PREFIX = "items:";

    private final AtomicLong originLoads = new AtomicLong();
    private final Map<String, Item> store = new ConcurrentHashMap<>();

    @ZetaCached(key = "'items:' + #id")
    public Item findById(String id) {
      return loadFromOrigin(id);
    }

    @ZetaPut(key = "'items:' + #id")
    public Item save(String id, String name) {
      Item updated = new Item(id, name);
      store.put(id, updated);
      return updated;
    }

    @ZetaInvalidate(key = "'items:' + #id")
    public void delete(String id) {
      store.remove(id);
    }

    /** Unannotated origin read invoked by misses, prewarm, and keep-warm renewals. */
    public Item loadFromOrigin(String id) {
      originLoads.incrementAndGet();
      return store.getOrDefault(id, new Item(id, "Item " + id));
    }

    /** Batch origin read for one cache-miss shard, simulating a single {@code IN} query. */
    public Map<String, Item> loadAllFromOrigin(Set<String> keys) {
      originLoads.incrementAndGet();
      Map<String, Item> loaded = new LinkedHashMap<>(keys.size());
      for (String key : keys) {
        if (!key.startsWith(KEY_PREFIX)) {
          throw new IllegalArgumentException("Expected key starting with '" + KEY_PREFIX + "', got: " + key);
        }
        String id = key.substring(KEY_PREFIX.length());
        loaded.put(key, store.getOrDefault(id, new Item(id, "Item " + id)));
      }
      return loaded;
    }

    public long originLoads() {
      return originLoads.get();
    }
  }

  @RestController
  static class ItemController {

    private final Zeta zeta;
    private final ItemService items;

    ItemController(Zeta zeta, ItemService items) {
      this.zeta = zeta;
      this.items = items;
    }

    @GetMapping("/items/{id}")
    Item get(@PathVariable String id) {
      return items.findById(id);
    }

    /** Batch read using programmatic {@code zeta.getAll} for SingleFlight-coalesced shard loads. */
    @GetMapping("/items")
    List<Item> getAll(@RequestParam List<String> ids) {
      List<String> keys = ids
        .stream()
        .map(String::trim)
        .filter(id -> !id.isEmpty())
        .map(id -> ItemService.KEY_PREFIX + id)
        .distinct()
        .toList();
      if (keys.isEmpty()) {
        return List.of();
      }
      Map<String, Item> loaded = zeta.getAll(keys, items::loadAllFromOrigin);
      return keys.stream().map(loaded::get).filter(Objects::nonNull).toList();
    }

    /** Side-effect-free probe inspecting L1 residency and heat state without counting a read. */
    @GetMapping("/items/{id}/peek")
    PeekResponse peek(@PathVariable String id) {
      String key = ItemService.KEY_PREFIX + id;
      Item value = zeta.peek(key, Item.class);
      return new PeekResponse(
        id,
        key,
        value != null,
        value,
        zeta.detector().isLocalHot(key),
        zeta.detector().isClusterHot(key),
        zeta.warm().isKeepWarmArmed(key),
        items.originLoads()
      );
    }

    @PutMapping("/items/{id}")
    Item put(@PathVariable String id, @RequestBody ItemRequest request) {
      return items.save(id, request.name());
    }

    @DeleteMapping("/items/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void delete(@PathVariable String id) {
      items.delete(id);
    }

    @GetMapping("/stats")
    StatsResponse stats() {
      ZetaCacheStats stats = zeta.stats();
      Zeta.Detector detector = zeta.detector();
      return new StatsResponse(
        items.originLoads(),
        stats.hitCount(),
        stats.missCount(),
        stats.hitRate(),
        stats.estimatedSize(),
        detector.isClusterHealthy(),
        detector.aliveWorkers(),
        detector.localTopKeys(10)
      );
    }
  }
}
