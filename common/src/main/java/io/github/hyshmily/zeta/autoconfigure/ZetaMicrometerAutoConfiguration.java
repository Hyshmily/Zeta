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
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.BroadcastBuffer;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.version.VersionGuard;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.ToLongFunction;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configuration binding App-side Zeta meters to Micrometer.
 *
 * <p>Monotonic totals use {@link FunctionCounter} without {@code .total} suffixes; live or decaying
 * quantities use {@link Gauge}, reporting {@link Double#NaN} when unsampled.
 */
@Internal
@AutoConfiguration(
  after = { ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class, ZetaClusterAutoConfiguration.class }
)
@ConditionalOnClass(name = "io.micrometer.core.instrument.binder.MeterBinder")
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
public class ZetaMicrometerAutoConfiguration {

  @Bean
  @ConditionalOnMissingBean(name = "zetaCacheMetrics")
  public MeterBinder zetaCacheMetrics(
    @Qualifier("zetaCache") ObjectProvider<Cache<String, CacheEntry>> zetaCacheProvider,
    ObjectProvider<HotKeyCache> hotKeyCacheProvider
  ) {
    return registry -> {
      HotKeyCache hotKeyCache = hotKeyCacheProvider.getIfAvailable();
      Cache<String, CacheEntry> cache = zetaCacheProvider.getIfAvailable();
      if (hotKeyCache != null) {
        counter(
          registry,
          "zeta.cache.requests",
          "L1 cache request lookups",
          "requests",
          hotKeyCache,
          HotKeyCache::hitCount,
          "result",
          "hit"
        );
        counter(
          registry,
          "zeta.cache.requests",
          "L1 cache request lookups",
          "requests",
          hotKeyCache,
          HotKeyCache::missCount,
          "result",
          "miss"
        );
      } else if (cache != null) {
        counter(
          registry,
          "zeta.cache.requests",
          "L1 cache lookups",
          "requests",
          cache,
          c -> c.stats().hitCount(),
          "result",
          "hit"
        );
        counter(
          registry,
          "zeta.cache.requests",
          "L1 cache lookups",
          "requests",
          cache,
          c -> c.stats().missCount(),
          "result",
          "miss"
        );
      }
      if (cache != null) {
        gauge(registry, "zeta.cache.size", "Estimated L1 cache entries", "entries", cache, Cache::estimatedSize);
        cache
          .policy()
          .eviction()
          .ifPresent(eviction -> {
            if (eviction.isWeighted()) {
              gauge(registry, "zeta.cache.weight", "Current L1 cache total weight", "weight", eviction, e ->
                e.weightedSize().orElse(0L)
              );
            }
          });
        counter(registry, "zeta.cache.evictions", "L1 cache evictions", "evictions", cache, c ->
          c.stats().evictionCount()
        );
      }
    };
  }

  @Bean
  @ConditionalOnMissingBean(name = "zetaCustomMetrics")
  public MeterBinder zetaCustomMetrics(
    ObjectProvider<TopK> topKProvider,
    ObjectProvider<HeatDirectory> heatDirectoryProvider,
    ObjectProvider<KeepWarm> keepWarmProvider,
    ObjectProvider<CircuitBreakerRegistry> breakerRegistryProvider,
    ObjectProvider<SingleFlight> singleFlightProvider,
    ObjectProvider<BackgroundRefresher> backgroundRefresherProvider,
    ObjectProvider<HealthView> healthViewProvider,
    ObjectProvider<WorkerListener> workerListenerProvider,
    ObjectProvider<BroadcastBuffer> broadcastBufferProvider,
    ObjectProvider<SyncReceiver> syncReceiverProvider,
    ObjectProvider<KeyReporter> reporterProvider,
    ObjectProvider<AccessCounter> accessCounterProvider
  ) {
    return registry -> {
      topKProvider.ifUnique(detector -> {
        gauge(registry, "zeta.topk.size", "Current local TopK entries", "keys", detector, TopK::estimatedSize);
        gauge(
          registry,
          "zeta.topk.count",
          "Decay-adjusted local TopK access volume",
          "requests",
          detector,
          TopK::total
        );
      });
      heatDirectoryProvider.ifAvailable(leases ->
        gauge(registry, "zeta.heat.leases", "Live cluster heat leases", "leases", leases, HeatDirectory::leaseCount)
      );
      keepWarmProvider.ifAvailable(warm ->
        gauge(
          registry,
          "zeta.warm.keepwarm.armed",
          "Armed keep-warm renewal tasks",
          "tasks",
          warm,
          KeepWarm::armedCount
        )
      );
      breakerRegistryProvider.ifAvailable(breakers ->
        gauge(
          registry,
          "zeta.circuitbreaker.open.shards",
          "Open circuit-breaker shards",
          "shards",
          breakers,
          CircuitBreakerRegistry::openShardCount
        )
      );
      singleFlightProvider.ifAvailable(sf ->
        counter(
          registry,
          "zeta.load.timeouts",
          "Foreground SingleFlight load timeouts",
          "timeouts",
          sf,
          SingleFlight::loadTimeoutCount
        )
      );
      backgroundRefresherProvider.ifAvailable(refresher ->
        gauge(
          registry,
          "zeta.refresh.permits.available",
          "Available background reload permits",
          "permits",
          refresher,
          BackgroundRefresher::availablePermits
        )
      );
      healthViewProvider.ifAvailable(hv -> {
        gauge(registry, "zeta.cluster.healthy", "Worker cluster health (1=healthy, 0=unhealthy)", "state", hv, v ->
          v.isClusterHealthy() ? 1L : 0L
        );
        gauge(
          registry,
          "zeta.cluster.workers.alive",
          "Currently alive Worker nodes",
          "workers",
          hv,
          HealthView::aliveWorkerCount
        );
        gauge(
          registry,
          "zeta.cluster.workers.warming",
          "Alive Worker nodes currently warming up",
          "workers",
          hv,
          HealthView::warmingWorkerCount
        );
        gauge(
          registry,
          "zeta.cluster.workers.draining",
          "Alive Worker nodes currently draining",
          "workers",
          hv,
          HealthView::drainingWorkerCount
        );
      });
      workerListenerProvider.ifAvailable(wl -> {
        counter(
          registry,
          "zeta.decision.cool.rejected",
          "COOL decisions rejected by the dispatcher and applied inline",
          "decisions",
          wl,
          WorkerListener::coolDispatchRejections
        );
        counter(
          registry,
          "zeta.decision.epoch.regress.skipped",
          "Decisions skipped due to Worker epoch regression",
          "decisions",
          VersionGuard.class,
          ignored -> VersionGuard.epochRegressSkips()
        );
        counter(
          registry,
          "zeta.isolation.foreign.dropped",
          "Inbound messages dropped due to foreign appName",
          "messages",
          wl,
          WorkerListener::foreignAppDrops,
          "plane",
          "decision"
        );
      });
      broadcastBufferProvider.ifAvailable(bb ->
        counter(
          registry,
          "zeta.sync.refresh.dropped",
          "Refresh sync messages dropped on send failure or saturation",
          "messages",
          bb,
          b -> b.sendFailures() + b.saturationDrops()
        )
      );
      syncReceiverProvider.ifAvailable(receiver ->
        counter(
          registry,
          "zeta.isolation.foreign.dropped",
          "Inbound messages dropped due to foreign appName",
          "messages",
          receiver,
          SyncReceiver::foreignAppDrops,
          "plane",
          "sync"
        )
      );
      reporterProvider.ifAvailable(reporter -> registerReporterMeters(reporter, registry));
      accessCounterProvider.ifAvailable(counter ->
        gauge(
          registry,
          "zeta.reporter.pending.keys",
          "Pending keys buffered in the access counter",
          "keys",
          counter,
          AccessCounter::pendingKeyCount
        )
      );
    };
  }

  @Bean
  @ConditionalOnMissingBean(name = "zetaLateMetrics")
  public SmartInitializingSingleton zetaLateMetrics(
    ObjectProvider<MeterRegistry> registriesProvider,
    @Qualifier("zetaCacheMetrics") ObjectProvider<MeterBinder> cacheMetrics,
    @Qualifier("zetaCustomMetrics") ObjectProvider<MeterBinder> customMetrics
  ) {
    return () -> {
      List<MeterRegistry> registries = registriesProvider.orderedStream().toList();
      if (registries.isEmpty()) {
        return;
      }
      Set<MeterRegistry> compositeChildren = new HashSet<>();
      for (MeterRegistry registry : registries) {
        if (registry instanceof CompositeMeterRegistry composite) {
          compositeChildren.addAll(composite.getRegistries());
        }
      }
      for (MeterRegistry registry : registries) {
        if (compositeChildren.contains(registry)) {
          continue;
        }
        cacheMetrics.ifAvailable(binder -> binder.bindTo(registry));
        customMetrics.ifAvailable(binder -> binder.bindTo(registry));
      }
    };
  }

  private static void registerReporterMeters(KeyReporter reporter, MeterRegistry registry) {
    if (registry.find("zeta.reporter.queue.depth").meter() == null) {
      Gauge.builder("zeta.reporter.queue.depth", reporter, r -> {
        KeyReporter.DispatcherStats stats = r.dispatcherStats();
        return stats == null ? Double.NaN : (double) stats.depth();
      })
        .description("Queued reporter shard batches (NaN before start)")
        .baseUnit("batches")
        .register(registry);
    }
    counter(registry, "zeta.reporter.dropped", "Reporter batches dropped", "batches", reporter, r ->
      dispatcherStat(r, KeyReporter.DispatcherStats::dropped)
    );
    counter(
      registry,
      "zeta.reporter.publish.failed",
      "Reporter batches failed during publish",
      "batches",
      reporter,
      r -> dispatcherStat(r, KeyReporter.DispatcherStats::publishFailed)
    );
    counter(
      registry,
      "zeta.reporter.queue.expired",
      "Reporter batches expired before publish",
      "batches",
      reporter,
      r -> dispatcherStat(r, KeyReporter.DispatcherStats::expiredDeadTarget),
      "reason",
      "dead_worker"
    );
    counter(
      registry,
      "zeta.reporter.queue.expired",
      "Reporter batches expired before publish",
      "batches",
      reporter,
      r -> dispatcherStat(r, KeyReporter.DispatcherStats::expiredStale),
      "reason",
      "stale"
    );
    counter(registry, "zeta.reporter.dual.keys", "Keys dual-reported to warming shadow Workers", "keys", reporter, r ->
      routingStat(r, KeyReporter.RoutingStats::dualReportedKeys)
    );
  }

  private static long routingStat(KeyReporter reporter, ToLongFunction<KeyReporter.RoutingStats> extractor) {
    KeyReporter.RoutingStats stats = reporter.routingStats();
    return stats == null ? 0L : extractor.applyAsLong(stats);
  }

  private static long dispatcherStat(KeyReporter reporter, ToLongFunction<KeyReporter.DispatcherStats> extractor) {
    KeyReporter.DispatcherStats stats = reporter.dispatcherStats();
    return stats == null ? 0L : extractor.applyAsLong(stats);
  }

  private static <T> void gauge(
    MeterRegistry registry,
    String name,
    String description,
    String baseUnit,
    T target,
    ToLongFunction<T> value
  ) {
    if (registry.find(name).meter() != null) {
      return;
    }
    Gauge.builder(name, target, t -> (double) value.applyAsLong(t))
      .description(description)
      .baseUnit(baseUnit)
      .register(registry);
  }

  private static <T> void counter(
    MeterRegistry registry,
    String name,
    String description,
    String baseUnit,
    T target,
    ToLongFunction<T> value
  ) {
    if (registry.find(name).meter() != null) {
      return;
    }
    FunctionCounter.builder(name, target, t -> (double) value.applyAsLong(t))
      .description(description)
      .baseUnit(baseUnit)
      .register(registry);
  }

  private static <T> void counter(
    MeterRegistry registry,
    String name,
    String description,
    String baseUnit,
    T target,
    ToLongFunction<T> value,
    String tagKey,
    String tagValue
  ) {
    if (registry.find(name).tag(tagKey, tagValue).meter() != null) {
      return;
    }
    FunctionCounter.builder(name, target, t -> (double) value.applyAsLong(t))
      .description(description)
      .baseUnit(baseUnit)
      .tag(tagKey, tagValue)
      .register(registry);
  }
}
