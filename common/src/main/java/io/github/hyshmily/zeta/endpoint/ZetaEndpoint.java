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
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.local.CacheSyncListener;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import lombok.Builder;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.InvalidEndpointRequestException;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;

/**
 * Actuator {@code /actuator/hotkey} endpoint that exposes runtime diagnostics.
 *
 * <p>The response includes the local TopK ranking, L1 cache size, SingleFlight
 * in-flight size, reporter queue state, refresh-pool availability, version-clock skew,
 * identity, and cluster-health/isolation counters. Each section is produced only
 * when the corresponding service is available in the current deployment mode.
 *
 * <p>Runs on the management plane (port, exposure, and roles honored via the
 * standard {@code management.*} configuration), unlike a plain MVC controller.
 *
 * <p><b>Key names.</b> Business keys are returned verbatim by default. Set
 * {@code zeta.monitor.redact-keys=true} to render them through {@link KeyRedactor} as process-local
 * tokens instead — for a management plane that must not carry the keys themselves. Access control
 * through {@code management.endpoint.hotkey.roles} or a separate management port still applies to
 * the topology and traffic figures.
 */
@Internal
@Builder
@Endpoint(id = "hotkey")
public class ZetaEndpoint {

  private static final int DEFAULT_LIMIT = 100;

  private static final int MAX_TOP_K_LIMIT = 1_000;

  /** L1 Caffeine cache instance. */
  @Nullable
  private final Cache<String, CacheEntry> caffeineCache;

  /** Background soft-expire refresh executor (limiter observability). */
  @Nullable
  private final BackgroundRefresher backgroundRefresher;

  /**
   * Sync-plane listener supplying appName-isolation counters for the "sync" section;
   * {@code null} when the sync plane is absent.
   */
  @Nullable
  private final CacheSyncListener syncListener;

  /**
   * Decision-plane listener supplying appName-isolation counters for the "worker" section;
   * {@code null} when Worker mode is off.
   */
  @Nullable
  private final WorkerListener workerListener;

  /**
   * Shared read-path access counter (design decisions: access counting); {@code null} when absent.
   * Its pending-key figure is reported as {@code reportPendingKeys}; without it the reporter's
   * own count is the fallback.
   */
  @Nullable
  @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
  private final AccessCounter accessCounter;

  /** App-to-Worker report router and publisher. */
  @Nullable
  private final KeyReporter hotKeyReporter;

  /** SingleFlight deduplication guard for concurrent source loads. */
  @Nullable
  private final SingleFlight singleFlight;

  /** Node-local data-version stamp clock (skew observability). */
  @Nullable
  @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
  private final StampClock stampClock;

  /** Cluster health view (may be {@code null} in Worker-only mode). */
  @Nullable
  private final HealthView healthView;

  /** App-side TopK detector (HeavyKeeper) for local hot-key frequency tracking. */
  @Nullable
  private final TopK hotKeyDetector;

  /** This context's deployment identity. */
  private final NodeIdentity identity;

  /** Renders business keys for this response under the configured exposure policy. */
  @Builder.Default
  private final KeyRedactor keyRedactor = KeyRedactor.of(true);

  /**
   * Collect all diagnostic metrics into a three-section response map:
   * <ul>
   *   <li><b>local</b> — app-side detection, cache, reporting, refresh-pool availability, version
   *   <li><b>worker</b> — worker-side health and foreign-app isolation
   *   <li><b>sync</b> — appName-isolation counters, node-id collisions
   * </ul>
   *
   * @param limit maximum TopK entries per section; {@code null} (absent query
   *              parameter) means the default of 100, values above 1000 are capped
   * @return a {@link LinkedHashMap} with identity fields and sectioned metrics
   * @throws InvalidEndpointRequestException when {@code limit} is below 1
   */
  @ReadOperation
  public Map<String, Object> hotKeyInfo(@org.springframework.lang.Nullable Integer limit) {
    if (limit != null && limit < 1) {
      throw new InvalidEndpointRequestException(
        "limit must be >= 1",
        "The 'limit' parameter must be a positive integer"
      );
    }
    int topLimit = limit == null ? DEFAULT_LIMIT : Math.min(limit, MAX_TOP_K_LIMIT);
    Map<String, Object> info = new LinkedHashMap<>();

    info.put("instanceId", identity.instanceId());
    // The node id can change at runtime (collision self-heal), so the endpoint reports the current
    // one instead of whatever the configuration resolved at startup.
    info.put("nodeId", identity.nodeId());
    info.put("jvmId", NodeIdentity.getJvmId());

    putIfNotEmpty(info, "local", buildLocalSection(topLimit));
    putIfNotEmpty(info, "worker", buildWorkerSection());
    putIfNotEmpty(info, "sync", buildSyncSection());
    return info;
  }

  /** Adds a section only when the current deployment produced at least one field for it. */
  private static void putIfNotEmpty(Map<String, Object> info, String name, Map<String, Object> section) {
    if (!section.isEmpty()) {
      info.put(name, section);
    }
  }

  /**
   * Append a listener's foreign-application isolation counters (design decisions: sync messages) to its section.
   *
   * @param section        the endpoint section to append to
   * @param drops          cumulative messages dropped for a foreign application name
   * @param lastForeignApp the most recently seen foreign app name, or {@code null}
   */
  private static void putForeignAppStats(Map<String, Object> section, long drops, @Nullable String lastForeignApp) {
    section.put("foreignAppDrops", drops);
    if (lastForeignApp != null) {
      section.put("lastForeignApp", lastForeignApp);
    }
  }

  /**
   * Build the "local" section. The bar for a field is the facade's: it must answer one
   * question an operator can act on. Configuration echoes (TTL values, queue capacities,
   * sketch parameters), derived values ({@code capacity - size}) and internals (the expelled
   * queue's contents, the send-dedup window) fail that bar — they are reconstructible from
   * configuration and the reported values, or already readable elsewhere, and they bury the
   * handful of numbers that move.
   *
   * @param limit maximum TopK entries to include
   * @return a map of local diagnostic metrics (never {@code null})
   */
  private Map<String, Object> buildLocalSection(int limit) {
    Map<String, Object> local = new LinkedHashMap<>();

    if (hotKeyDetector != null) {
      // The detector already owns the bounded, sorted snapshot; doing list()
      // plus a manual subList would sort the whole membership and copy it twice.
      local.put("topK", toTopKEntries(hotKeyDetector.listTopN(limit)));
      local.put("totalRequests", hotKeyDetector.total());
    }

    if (caffeineCache != null) {
      local.put("cacheSize", caffeineCache.estimatedSize());
    }

    if (singleFlight != null) {
      local.put("inFlightSize", singleFlight.estimatedInFlightSize());
    }

    if (hotKeyReporter != null) {
      // Depth against drops: is the reporter behind (depth rising) or already losing work
      // (full rising)? The expiry causes stay as their own meters
      // (zeta.reporter.queue.expired.*); their sum is a derived count this endpoint does not repeat.
      KeyReporter.DispatcherStats stats = hotKeyReporter.dispatcherStats();
      if (stats != null) {
        local.put("reportQueueDepth", stats.depth());
        local.put("reportQueueFullCount", stats.dropped());
        local.put("reportPublishFailedCount", stats.publishFailed());
      }
    }

    if (accessCounter != null) {
      // Pending keys come from the shared access counter (design decisions: access counting).
      local.put("reportPendingKeys", accessCounter.pendingKeyCount());
    } else if (hotKeyReporter != null) {
      local.put("reportPendingKeys", hotKeyReporter.pendingKeyCount());
    }

    if (backgroundRefresher != null) {
      var refreshLimiter = backgroundRefresher.getRefreshLimiter();
      if (refreshLimiter != null) {
        local.put("refreshPoolAvailable", refreshLimiter.availablePermits());
      }
    }

    if (stampClock != null) {
      local.put("versionClockSkewMillis", stampClock.skewMillis());
    }

    return local;
  }

  /**
   * Build the "sync" section of the actuator response containing appName-isolation
   * counters and node-id collisions.
   *
   * @return a map of sync diagnostic metrics (never {@code null}; empty when the
   *         sync plane is absent)
   */
  private Map<String, Object> buildSyncSection() {
    if (syncListener == null) {
      return Map.of();
    }
    Map<String, Object> sync = new LinkedHashMap<>();
    putForeignAppStats(sync, syncListener.foreignAppDrops(), syncListener.lastForeignApp());
    sync.put("dispatchRejections", syncListener.syncDispatchRejections());
    sync.put("nodeIdCollisions", syncListener.nodeIdCollisions());
    return sync;
  }

  /**
   * Build the "worker" section of the actuator response containing worker-side
   * diagnostics (cluster health, foreign-application isolation).
   *
   * @return a map of worker diagnostic metrics (never {@code null})
   */
  private Map<String, Object> buildWorkerSection() {
    Map<String, Object> worker = new LinkedHashMap<>();

    if (healthView != null) {
      worker.put("health", healthView.isClusterHealthy() ? "healthy" : "unhealthy");
      // Heartbeat freshness in elapsed-monotonic form (the raw timestamp is a
      // monotonic-clock value, meaningless outside this process); -1 = no
      // heartbeat ever received. Gives the HealthView#getLastAnyHeartbeatTime
      // signal an observation surface for debugging Reporter routing dropouts.
      long last = healthView.getLastAnyHeartbeatTime();
      worker.put("msSinceLastAnyHeartbeat", last == 0 ? -1 : TimeSource.monotonicMillis() - last);
    }

    if (workerListener != null) {
      putForeignAppStats(worker, workerListener.foreignAppDrops(), workerListener.lastForeignApp());
      worker.put("coolDispatchRejections", workerListener.coolDispatchRejections());
    }

    return worker;
  }

  /**
   * Convert a list of TopK {@link Item} records into a list of key-count maps
   * suitable for JSON serialisation in the actuator response.
   *
   * @param items the TopK items to convert
   * @return a list of maps, each containing {@code "key"} and {@code "count"}
   */
  private List<Map<String, Object>> toTopKEntries(List<Item> items) {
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
