/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.github.hyshmily.zeta.endpoint;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.ZetaCacheStats;
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.SubscriptionTracker;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import lombok.Builder;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;

/**
 * Unified Actuator {@code /actuator/zeta} endpoint providing runtime summary and per-key
 * diagnostics without ever exposing cached values.
 */
@Internal
@Builder
@Endpoint(id = "zeta")
public class ZetaEndpoint {

  private static final int DEFAULT_TOP_KEYS = 100;

  @Builder.Default
  private final String appName = "default";

  @Builder.Default
  private final String group = "default";

  private final NodeIdentity identity;
  private final @Nullable KeepWarm keepWarm;
  private final @Nullable TtlPolicy ttlPolicy;
  private final @Nullable TopK hotKeyDetector;
  private final @Nullable HealthView healthView;
  private final @Nullable ConsistentHashRing ring;
  private final @Nullable HotKeyCache hotKeyCache;
  private final @Nullable AccessCounter accessCounter;
  private final @Nullable KeyPolicyStore policyStore;
  private final @Nullable KeyReporter hotKeyReporter;
  private final @Nullable HeatDirectory heatDirectory;
  private final @Nullable WorkerListener workerListener;
  private final @Nullable SubscriptionTracker subscriptionTracker;
  private final @Nullable Cache<String, CacheEntry> caffeineCache;
  private final @Nullable CircuitBreakerRegistry circuitBreakers;

  @Builder.Default
  private final KeyRedactor keyRedactor = KeyRedactor.of(false);

  /**
   * Returns summary diagnostics when {@code key} is omitted, or per-key diagnostics when supplied.
   *
   * @throws InvalidEndpointRequestException when {@code key} is present but blank
   */
  @ReadOperation
  public Map<String, Object> info(@org.springframework.lang.Nullable String key) {
    if (key != null) {
      if (key.isBlank()) {
        throw new InvalidEndpointRequestException(
          "key must not be blank",
          "The 'key' parameter must be non-blank when provided"
        );
      }
      return keyInfo(key);
    }
    return summary();
  }

  private Map<String, Object> summary() {
    Map<String, Object> info = new LinkedHashMap<>();
    info.put("appName", appName);
    info.put("group", group);
    info.put("instanceId", identity.instanceId());
    info.put("nodeId", identity.nodeId());
    info.put("local", buildLocal());
    info.put("report", buildReport());
    info.put("cluster", buildCluster());
    return info;
  }

  private Map<String, Object> buildLocal() {
    Map<String, Object> local = new LinkedHashMap<>();
    if (hotKeyCache != null) {
      ZetaCacheStats stats = hotKeyCache.stats();
      local.put("cacheSize", stats.estimatedSize());
      local.put("cacheHits", stats.hitCount());
      local.put("cacheMisses", stats.missCount());
      local.put("cacheHitRate", stats.hitRate());
    } else if (caffeineCache != null) {
      CacheStats stats = caffeineCache.stats();
      local.put("cacheSize", caffeineCache.estimatedSize());
      local.put("cacheHits", stats.hitCount());
      local.put("cacheMisses", stats.missCount());
      local.put("cacheHitRate", stats.hitRate());
    }
    if (caffeineCache != null) {
      caffeineCache
        .policy()
        .eviction()
        .ifPresent(eviction -> {
          OptionalLong weightedSize = eviction.weightedSize();
          if (weightedSize.isPresent()) {
            local.put("weightedSize", weightedSize.getAsLong());
            local.put("maximumWeight", eviction.getMaximum());
          }
        });
    }
    if (hotKeyDetector != null) {
      local.put("topKSize", hotKeyDetector.estimatedSize());
      local.put("topKCount", hotKeyDetector.total());
      local.put("topKeys", toTopKeyEntries(hotKeyDetector.listTopN(DEFAULT_TOP_KEYS)));
    }
    if (policyStore != null) {
      local.put("policyRules", policyStore.declaredPatternCount());
    }
    if (keepWarm != null) {
      local.put("keepWarmArmed", keepWarm.armedCount());
    }
    if (circuitBreakers != null) {
      local.put("circuitBreakerOpenShards", circuitBreakers.openShardCount());
    }
    return local;
  }

  private Map<String, Object> buildReport() {
    Map<String, Object> report = new LinkedHashMap<>();
    report.put("enabled", hotKeyReporter != null);
    if (hotKeyReporter != null) {
      KeyReporter.DispatcherStats stats = hotKeyReporter.dispatcherStats();
      if (stats != null) {
        report.put("queueDepth", stats.depth());
        report.put("dropped", stats.dropped());
        report.put("publishFailed", stats.publishFailed());
      }
    }
    if (accessCounter != null) {
      report.put("pendingKeys", accessCounter.pendingKeyCount());
    }
    return report;
  }

  private Map<String, Object> buildCluster() {
    Map<String, Object> cluster = new LinkedHashMap<>();
    HealthView hv = healthView;
    if (hv != null) {
      cluster.put("health", hv.isClusterHealthy() ? "healthy" : "unhealthy");
      cluster.put("aliveWorkers", hv.aliveWorkerCount());
      cluster.put("warmingWorkers", hv.warmingWorkerCount());
      cluster.put("drainingWorkers", hv.drainingWorkerCount());
      long last = hv.getLastAnyHeartbeatTime();
      cluster.put("msSinceLastAnyHeartbeat", last == 0L ? -1L : TimeSource.monotonicMillis() - last);
    }
    ConsistentHashRing activeRing = reconciledRing();
    if (activeRing != null) {
      cluster.put("ringNodes", activeRing.getNodes().stream().sorted().toList());
      cluster.put("warmingNodes", activeRing.getWarmingNodes().stream().sorted().toList());
    }
    if (heatDirectory != null) {
      cluster.put("leases", heatDirectory.leaseCount());
    }
    if (workerListener != null) {
      cluster.put("coolDispatchRejections", workerListener.coolDispatchRejections());
    }
    if (subscriptionTracker != null) {
      cluster.put("subscription", buildSubscription(subscriptionTracker));
    }
    return cluster;
  }

  private Map<String, Object> buildSubscription(SubscriptionTracker tracker) {
    PrefixSubscription current = tracker.current();
    List<String> prefixes = current.prefixes();
    List<String> rendered;
    if (prefixes.isEmpty()) {
      rendered = List.of();
    } else {
      rendered = new ArrayList<>(prefixes.size());
      for (String prefix : prefixes) {
        rendered.add(keyRedactor.redact(prefix));
      }
    }
    Map<String, Object> info = new LinkedHashMap<>();
    info.put("mode", tracker.mode().name());
    info.put("wildcard", current.isWildcard());
    info.put("prefixes", rendered);
    info.put("escalated", tracker.isEscalated());
    return info;
  }

  private Map<String, Object> keyInfo(String key) {
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("key", keyRedactor.redact(key));
    long now = TimeSource.monotonicMillis();
    CacheEntry entry = caffeineCache == null ? null : caffeineCache.policy().getIfPresentQuietly(key);
    EntryView view =
      entry == null
        ? null
        : ttlPolicy != null
          ? ttlPolicy.view(entry, now)
          : new EntryView(
              entry.value(),
              entry.dataVersion(),
              entry.getSoftExpireAtMs(),
              entry.getHardExpireAtMs(),
              entry.getSoftExpireAtMs() != Long.MAX_VALUE && entry.getSoftExpireAtMs() <= now,
              entry.getHardExpireAtMs() != Long.MAX_VALUE && now >= entry.getHardExpireAtMs()
            );
    boolean resident = EntryView.isLive(view);
    result.put("resident", resident);
    result.put("fresh", view != null && view.isFresh());
    result.put("stale", view != null && view.isStale());
    result.put("remainingHardMs", view == null ? null : millisOrNull(view.remainingHard()));
    result.put("remainingSoftMs", view == null ? null : millisOrNull(view.remainingSoft()));
    result.put("dataVersion", view == null ? null : view.dataVersion());
    result.put("localHot", hotKeyDetector != null && hotKeyDetector.contains(key));
    HeatLease lease = heatDirectory == null ? null : heatDirectory.leaseOf(key);
    result.put("clusterHot", lease != null);
    result.put("clusterLease", formatLease(lease));
    result.put("keepWarmArmed", keepWarm != null && keepWarm.isArmed(key));
    result.put("policy", formatPolicy(key));
    result.put("ringOwner", locateOwner(key));
    result.put("warmingOwner", locateWarmingOwner(key));
    return result;
  }

  private @Nullable Map<String, Object> formatLease(@Nullable HeatLease lease) {
    if (lease == null) {
      return null;
    }
    Map<String, Object> info = new LinkedHashMap<>();
    info.put("nodeId", lease.stamp().nodeId());
    info.put("epoch", lease.stamp().epoch());
    info.put("version", lease.stamp().version());
    return info;
  }

  private @Nullable Map<String, Object> formatPolicy(String key) {
    if (policyStore == null) {
      return null;
    }
    KeyPolicyView view = policyStore.view(key);
    Map<String, Object> info = new LinkedHashMap<>();
    info.put("matchedPattern", view.matchedPattern());
    info.put("prewarm", view.prewarm().name());
    info.put("prewarmSource", view.prewarmSource().name());
    info.put("keepWarm", view.keepWarm().name());
    info.put("keepWarmSource", view.keepWarmSource().name());
    info.put("hasLoader", view.hasLoader());
    info.put("hasBatchLoader", view.hasBatchLoader());
    info.put("warmEnabled", view.warmEnabled());
    info.put("shard", policyStore.shardOf(key));
    return info;
  }

  private @Nullable String locateOwner(String key) {
    ConsistentHashRing activeRing = reconciledRing();
    if (activeRing == null) {
      return null;
    }
    return healthView != null ? activeRing.locateNode(key, healthView) : activeRing.locateNode(key);
  }

  private @Nullable String locateWarmingOwner(String key) {
    ConsistentHashRing activeRing = reconciledRing();
    return activeRing == null ? null : activeRing.locateWarmingOwner(key);
  }

  private @Nullable ConsistentHashRing reconciledRing() {
    ConsistentHashRing activeRing = ring;
    if (activeRing == null) {
      return null;
    }
    if (healthView != null) {
      activeRing.rebuildIfPossible(healthView);
    }
    return activeRing;
  }

  private static @Nullable Long millisOrNull(@Nullable Duration duration) {
    return duration == null ? null : duration.toMillis();
  }

  private List<Map<String, Object>> toTopKeyEntries(List<Item> items) {
    List<Map<String, Object>> entries = new ArrayList<>(items.size());
    for (Item item : items) {
      Map<String, Object> entry = new LinkedHashMap<>(4);
      entry.put("key", keyRedactor.redact(item.key()));
      entry.put("count", item.count());
      entries.add(entry);
    }
    return entries;
  }
}
