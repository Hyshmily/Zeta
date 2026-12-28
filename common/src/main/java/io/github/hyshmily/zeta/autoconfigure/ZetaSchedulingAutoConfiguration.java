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
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.executor.TaskErrors;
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
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

/**
 * Registers periodic maintenance ticks on {@code zetaScheduler}: TopK fading, expelled-queue
 * draining, and unified cleanup for L1 expiry, dead leases, snapshot assemblies, and exhausted
 * keep-warm placeholders.
 */
@Internal
@AutoConfiguration(after = { ZetaAutoConfiguration.class, ZetaClusterAutoConfiguration.class })
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
@Slf4j
public class ZetaSchedulingAutoConfiguration {

  private static final long HOT_KEY_DECAY_INTERVAL_SECONDS = 20;
  private static final long EXPEL_DRAIN_INTERVAL_SECONDS = 10;
  private static final long L1_CLEANUP_INTERVAL_SECONDS = 5;
  private static final int SAMPLE_LIMIT = 20;

  private final List<TopK> topKInstances;
  private final @Nullable KeepWarm keepWarm;
  private final ScheduledExecutorService scheduler;
  private final @Nullable HeatDirectory heatDirectory;
  private final @Nullable WorkerListener workerListener;
  private final @Nullable ZetaErrorListener errorListener;
  private final @Nullable Cache<String, CacheEntry> l1Cache;
  private final List<ScheduledFuture<?>> futures = new ArrayList<>();

  public ZetaSchedulingAutoConfiguration(
    ObjectProvider<TopK> topKProvider,
    @Qualifier("zetaScheduler") ScheduledExecutorService scheduler,
    @Qualifier("zetaCache") ObjectProvider<Cache<String, CacheEntry>> l1CacheProvider,
    ObjectProvider<HeatDirectory> heatDirectoryProvider,
    ObjectProvider<KeepWarm> keepWarmProvider,
    ObjectProvider<WorkerListener> workerListenerProvider,
    ObjectProvider<ZetaErrorListener> errorListenerProvider
  ) {
    this.scheduler = scheduler;
    this.topKInstances = topKProvider.orderedStream().toList();
    this.l1Cache = l1CacheProvider.getIfAvailable();
    this.heatDirectory = heatDirectoryProvider.getIfAvailable();
    this.keepWarm = keepWarmProvider.getIfAvailable();
    this.workerListener = workerListenerProvider.getIfAvailable();
    this.errorListener = TaskErrors.compose(errorListenerProvider.orderedStream().toList());
  }

  @PostConstruct
  void scheduleTasks() {
    if (!topKInstances.isEmpty()) {
      scheduleGuarded("cleanHotKeys", this::cleanHotKeys, HOT_KEY_DECAY_INTERVAL_SECONDS);
      scheduleGuarded("drainExpelled", this::drainExpelled, EXPEL_DRAIN_INTERVAL_SECONDS);
    }
    if (l1Cache != null || heatDirectory != null || workerListener != null || keepWarm != null) {
      scheduleGuarded("cleanUpMaintenance", this::maintain, L1_CLEANUP_INTERVAL_SECONDS);
    }
  }

  @PreDestroy
  void cancelTasks() {
    for (ScheduledFuture<?> future : futures) {
      future.cancel(false);
    }
    futures.clear();
  }

  void cleanHotKeys() {
    topKInstances.forEach(TopK::fading);
  }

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
      if (sampleItems.size() < SAMPLE_LIMIT) {
        queue.drainTo(sampleItems, SAMPLE_LIMIT - sampleItems.size());
      }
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

  void maintain() {
    Cache<String, CacheEntry> cache = l1Cache;
    if (cache != null) {
      cache.cleanUp();
    }
    HeatDirectory leases = heatDirectory;
    if (leases != null) {
      leases.cleanUp();
    }
    WorkerListener listener = workerListener;
    if (listener != null) {
      listener.maintain();
    }
    KeepWarm warm = keepWarm;
    if (warm != null) {
      warm.cleanUp();
    }
  }

  private void scheduleGuarded(String tickName, Runnable tick, long delay) {
    futures.add(
      scheduler.scheduleWithFixedDelay(
        () -> {
          try {
            tick.run();
          } catch (VirtualMachineError fatal) {
            // Propagate unrecoverable JVM errors to the thread's uncaught-exception handler.
            throw fatal;
          } catch (Throwable e) {
            TaskErrors.report(errorListener, "Scheduled " + tickName + " failed", e);
          }
        },
        delay,
        delay,
        TimeUnit.SECONDS
      )
    );
  }
}
