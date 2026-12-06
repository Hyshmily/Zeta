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
package io.github.hyshmily.zeta.autoconfigure;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.exception.ZetaExceptionHandler;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.util.Internal;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

/**
 * Scheduled tasks for periodic TopK maintenance.
 *
 * <p>Handles decaying (fading) the HeavyKeeper counters, draining expelled
 * hot-key entries, and periodically running the L1 cache maintenance so expired
 * entries are physically reclaimed even when the cache is idle (Segcache-style
 * eager expiration). Local renewal scheduling belongs to {@code KeepWarm}, not to
 * this maintenance class. Uses {@link List List&#60;TopK&#62;} injection
 * so every registered TopK implementation is maintained — the app-side
 * {@code HotKeyDetector} is not a {@code TopK} bean, so the sketch is decayed
 * exactly once per tick even when a custom implementation is registered
 * alongside it.
 *
 * <p>A tick is registered only when its collaborator exists: no L1 table means
 * no cleanup tick. The optional collaborators are resolved once at construction,
 * so a registered tick never unpacks a container handle or tests the same absence
 * again.
 *
 * <p>Tasks are submitted directly to the shared {@code hotKeyScheduler} via
 * {@link ScheduledExecutorService#scheduleWithFixedDelay}, so HotKey's
 * maintenance work never shares the host application's global single-threaded
 * {@code taskScheduler}.
 *
 * <p>Enabled by default; controlled via {@code zeta.scheduling.enabled}.
 */
@Internal
@AutoConfiguration(after = ZetaAutoConfiguration.class)
@ConditionalOnProperty(name = "zeta.scheduling.enabled", havingValue = "true", matchIfMissing = true)
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
@ConditionalOnBean(TopK.class)
@Slf4j
public class ZetaSchedulingConfiguration {

  /** Interval between HeavyKeeper decay passes (fixed-delay per instance). */
  private static final long HOT_KEY_DECAY_INTERVAL_SECONDS = 20;

  /** Interval between expelled-key queue drain passes. */
  private static final long EXPEL_DRAIN_INTERVAL_SECONDS = 10;

  /** Interval between L1 expired-entry cleanup passes. */
  private static final long L1_CLEANUP_INTERVAL_SECONDS = 5;

  /** Maximum number of expelled-key samples carried into one DEBUG line. */
  private static final int SAMPLE_LIMIT = 20;

  private final @Nullable Cache<String, CacheEntry> l1Cache;
  private final @Nullable HeatDirectory heatDirectory;
  private final @Nullable KeepWarm keepWarm;
  private final ScheduledExecutorService scheduler;
  private final List<TopK> topKInstances;

  /** The scheduled ticks, cancelled explicitly on shutdown. */
  private final List<ScheduledFuture<?>> futures = new ArrayList<>();

  public ZetaSchedulingConfiguration(
    List<TopK> topKInstances,
    @Qualifier("hotKeyScheduler") ScheduledExecutorService scheduler,
    @Qualifier("hotLocalCache") ObjectProvider<Cache<String, CacheEntry>> l1CacheProvider,
    ObjectProvider<HeatDirectory> heatDirectoryProvider,
    ObjectProvider<KeepWarm> keepWarmProvider
  ) {
    this.scheduler = scheduler;
    this.topKInstances = topKInstances;
    this.l1Cache = l1CacheProvider.getIfAvailable();
    this.heatDirectory = heatDirectoryProvider.getIfAvailable();
    this.keepWarm = keepWarmProvider.getIfAvailable();
  }

  @PostConstruct
  void scheduleTasks() {
    if (!topKInstances.isEmpty()) {
      scheduleGuarded("cleanHotKeys", this::cleanHotKeys, HOT_KEY_DECAY_INTERVAL_SECONDS);
      scheduleGuarded("drainExpelled", this::drainExpelled, EXPEL_DRAIN_INTERVAL_SECONDS);
    }
    if (l1Cache != null || heatDirectory != null || keepWarm != null) {
      // One 5 s maintenance tick owns every bounded structure that cannot reclaim itself: L1's
      // expired entries, the lease table's dead-incarnation leases and expired COOL tombstones, and
      // the renewal scheduler's exhausted placeholders. Splitting them into separate ticks would
      // wake the same pooled thread several times per interval for a handful of reads each.
      scheduleGuarded("cleanUpMaintenance", this::maintain, L1_CLEANUP_INTERVAL_SECONDS);
    }
  }

  /**
   * Register one scheduler tick behind a single failure guard. A failing tick is reported through
   * {@link ZetaExceptionHandler} — the same chain every Zeta executor uses — and never escapes the
   * scheduler thread: on the shared {@link io.github.hyshmily.zeta.util.executor.PeriodicScheduler}
   * the cadence survives by contract, and a substituted plain executor would otherwise silently
   * lose the tick. Routing through the handler keeps one failure policy for the whole engine
   * instead of a private ERROR line here. A {@link VirtualMachineError} is the one exception: it is
   * rethrown so the JVM's own handling sees it.
   *
   * @param tickName the tick's name (for the handler context)
   * @param tick     the tick body
   * @param delay    the fixed delay between runs
   */
  private void scheduleGuarded(String tickName, Runnable tick, long delay) {
    futures.add(
      scheduler.scheduleWithFixedDelay(
        () -> {
          try {
            tick.run();
          } catch (VirtualMachineError fatal) {
            // The JVM is out of heap, out of stack or out of metaspace: a maintenance tick cannot
            // recover from that, and swallowing it hides the failure from the thread's own
            // uncaught-exception path (design decisions: review hardening).
            throw fatal;
          } catch (Throwable e) {
            ZetaExceptionHandler.handleException("Scheduled " + tickName + " failed", e);
          }
        },
        delay,
        delay,
        TimeUnit.SECONDS
      )
    );
  }

  /**
   * Cancel the scheduled ticks explicitly. The shared {@code hotKeyScheduler} is normally
   * destroyed with the context, but a host application may replace it with a longer-lived bean;
   * the tasks must not keep running against a destroyed cache, reporter or sketch.
   */
  @PreDestroy
  void cancelTasks() {
    for (ScheduledFuture<?> future : futures) {
      future.cancel(false);
    }
    futures.clear();
  }

  /**
   * Periodically decay the HeavyKeeper counters for all registered TopK instances.
   */
  void cleanHotKeys() {
    topKInstances.forEach(TopK::fading);
  }

  /**
   * Periodically drain expelled hot keys from all registered TopK instances.
   * Logs a truncated summary of up to {@value #SAMPLE_LIMIT} sample keys when
   * DEBUG is enabled.
   *
   * <p><b>This drain owns the expelled queue.</b> The queue is observable read-only through the
   * {@code /actuator/hotkey} endpoint but is never handed out for consumption: a second consumer
   * would compete with this drain and silently lose items to it. The drain is a memory-protection
   * measure — without it, an undrained queue grows unbounded — and it empties every queue on each
   * pass. Do not build on this queue for guaranteed event delivery.
   */
  void drainExpelled() {
    if (!log.isDebugEnabled()) {
      for (TopK topK : topKInstances) {
        topK.expelled().clear();
      }
      return;
    }
    List<Item> sampleItems = new ArrayList<>(SAMPLE_LIMIT);
    int totalDrained = 0;
    for (TopK topK : topKInstances) {
      var queue = topK.expelled();
      totalDrained += queue.size();
      queue.drainTo(sampleItems, SAMPLE_LIMIT - sampleItems.size());
      queue.clear();
    }
    if (totalDrained > 0) {
      List<String> sampleKeys = sampleItems.stream().map(Item::key).toList();
      log.debug(
        "Drained {} expelled hot keys from {} TopK instance(s): {}{}",
        totalDrained,
        topKInstances.size(),
        String.join(",", sampleKeys),
        totalDrained > sampleKeys.size() ? "..." : ""
      );
    }
  }

  /**
   * Runs the periodic maintenance of every self-bounding structure this configuration owns.
   *
   * <p>A HOT cluster lease never expires on its own, so without this pass the leases of a dead or
   * restarted Worker outlive the Worker: they keep occupying {@code maxClusterLeases} until some key
   * happens to be queried again, and the table finally evicts a healthy Worker's live lease to make
   * room — leaking that key's {@code onCool} and its renewal. The renewal scheduler's exhausted
   * placeholders need the same periodic look: they are only reachable by a newer version or by this
   * pass, and a key that stops being read otherwise pins one.
   */
  void maintain() {
    Cache<String, CacheEntry> cache = l1Cache;
    if (cache != null) {
      cleanUpExpiredEntries(cache);
    }
    HeatDirectory leases = heatDirectory;
    if (leases != null) {
      leases.cleanUp();
    }
    KeepWarm scheduler = keepWarm;
    if (scheduler != null) {
      scheduler.cleanUp();
    }
  }

  /**
   * Periodically run the L1 Caffeine maintenance to physically reclaim
   * expired entries.
   *
   * <p>Reads are served from a logical hard-expire check, so expired entries
   * are never returned; but without a background maintenance trigger the
   * Caffeine timing wheel only reclaims them on cache operations (writes,
   * reads, forced eviction). Under low traffic, entries that expire and are
   * never read again would otherwise linger in memory until the next
   * operation. This task bounds the reclamation delay at
   * {@link #L1_CLEANUP_INTERVAL_SECONDS} — the Segcache-style eager
   * expiration idea — at the cost of an incremental maintenance pass every
   * interval (Caffeine maintenance is amortized O(1) per entry).
   */
  void cleanUpExpiredEntries(Cache<String, CacheEntry> cache) {
    cache.cleanUp();
  }
}
