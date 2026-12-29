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

import static org.assertj.core.api.Assertions.assertThat;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.BroadcastBuffer;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.HeatContextFactory;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatPolicy;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.reporting.DefaultKeyReporter;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.version.VersionGuard;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import io.micrometer.core.instrument.composite.CompositeMeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Zero-Mockito tests for {@link ZetaMicrometerAutoConfiguration} using real {@link SimpleMeterRegistry}
 * and real Zeta collaborators, aligned with the Zeta 2.0 metric contract.
 */
@ZetaUnitTest
@ResourceLock(ZetaLocks.VERSION_GUARD)
class ZetaMicrometerAutoConfigurationTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(ZetaMicrometerAutoConfiguration.class)
  );

  private ZetaMicrometerAutoConfiguration config;
  private SimpleMeterRegistry registry;

  @BeforeEach
  void setUp() {
    config = new ZetaMicrometerAutoConfiguration();
    registry = new SimpleMeterRegistry();
  }

  @AfterEach
  void tearDown() {
    registry.close();
  }

  @Test
  void userMeterBinderDoesNotSuppressZetaBinders() {
    runner.withUserConfiguration(UserMeterBinderConfig.class).run(ctx -> {
      assertThat(ctx).hasBean("zetaCacheMetrics");
      assertThat(ctx).hasBean("zetaCustomMetrics");
    });
  }

  @Test
  void zetaLateMetricsRebindsRegisteredBeansAndSkipsCompositeChildren() {
    CompositeMeterRegistry composite = new CompositeMeterRegistry();
    SimpleMeterRegistry child = new SimpleMeterRegistry();
    try {
      composite.add(child);
      AtomicInteger cacheBinds = new AtomicInteger();
      AtomicInteger customBinds = new AtomicInteger();
      DefaultListableBeanFactory factory = new DefaultListableBeanFactory();
      factory.registerSingleton("composite", composite);
      factory.registerSingleton("child", child);
      factory.registerSingleton("standalone", registry);

      ObjectProvider<MeterBinder> cache = providerOf(MeterBinder.class, r -> cacheBinds.incrementAndGet());
      ObjectProvider<MeterBinder> custom = providerOf(MeterBinder.class, r -> customBinds.incrementAndGet());

      config.zetaLateMetrics(factory.getBeanProvider(MeterRegistry.class), cache, custom).afterSingletonsInstantiated();

      assertThat(cacheBinds).hasValue(2);
      assertThat(customBinds).hasValue(2);
    } finally {
      child.close();
      composite.close();
    }
  }

  @Test
  void cacheMeterBinderRegistersNormalizedZetaCacheMetersAndSkipsDuplicateRegistration() {
    Cache<String, CacheEntry> cache = Caffeine.newBuilder().recordStats().build();
    cache.put("a", plainEntry("v"));
    assertThat(cache.getIfPresent("a")).isNotNull();
    assertThat(cache.getIfPresent("missing")).isNull();

    MeterBinder binder = config.zetaCacheMetrics(cacheProvider(cache), empty(HotKeyCache.class));
    binder.bindTo(registry);
    // Re-binding the same registry (as zetaLateMetrics does after MeterRegistryPostProcessor) is a silent no-op.
    binder.bindTo(registry);

    assertThat(registry.find("zeta.cache.requests").tag("result", "hit").functionCounter().count()).isEqualTo(1.0d);
    assertThat(registry.find("zeta.cache.requests").tag("result", "miss").functionCounter().count()).isEqualTo(1.0d);
    assertThat(registry.find("zeta.cache.size").gauge().value()).isEqualTo(1.0d);
    assertThat(registry.find("zeta.cache.evictions").functionCounter().count()).isZero();
    assertThat(registry.getMeters()).allSatisfy(meter -> {
      assertThat(meter.getId().getName()).doesNotEndWith(".total");
      assertThat(meter.getId().getDescription()).isNotBlank();
      assertThat(meter.getId().getBaseUnit()).isNotBlank();
    });
  }

  @Test
  void cacheMeterBinderPrefersHotKeyCacheRequestStatsOverRawCaffeineStats() {
    ZetaCacheProperties props = new ZetaCacheProperties();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    HeavyKeeper keeper = new HeavyKeeper(16, 64, 2, 0.92d, 1, 8, 2, true);
    HotKeyDetector detector = new HotKeyDetector(keeper);
    Cache<String, CacheEntry> cache = Caffeine.newBuilder().recordStats().build();
    EntryLifecycle lifecycle = new EntryLifecycle(cache, props);
    KeyPolicyStore policies = new KeyPolicyStore(props, new ZetaWarmProperties());
    CircuitBreakerRegistry breakers = new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 4, policies);
    SingleFlight singleFlight = new SingleFlight(16, 5000, 3000, Runnable::run, Runnable::run, breakers);
    BackgroundReloader reloader = new BackgroundReloader(Runnable::run, Runnable::run, 1_000L, breakers);
    BackgroundRefresher refresher = new DefaultBackgroundRefresher(cache, reloader, lifecycle, 4);
    AccessCounter counter = new AccessCounter(detector, null, scheduler, 50L, 500L);
    BroadcastBuffer buffer = new BroadcastBuffer(scheduler, null, 50L, Runnable::run);
    HotKeyCache hotKeyCache = new HotKeyCache(
      cache,
      singleFlight,
      lifecycle,
      refresher,
      counter,
      buffer,
      fixedClock(),
      policies::resolveTtl
    );
    try {
      // Quiet peek misses touch Caffeine without inflating request-level misses.
      assertThat(hotKeyCache.<String>peek("quiet-1")).isNull();
      assertThat(hotKeyCache.<String>peek("quiet-2")).isNull();
      assertThat(hotKeyCache.<String>getIfPresent("req-miss", false)).isNull();
      hotKeyCache.put("req-hit", "val", 60_000L, 0L, false, false);
      assertThat(hotKeyCache.<String>getIfPresent("req-hit", false)).isEqualTo("val");

      config.zetaCacheMetrics(cacheProvider(cache), providerOf(HotKeyCache.class, hotKeyCache)).bindTo(registry);

      assertCounter("zeta.cache.requests", "result", "hit", 1.0d);
      assertCounter("zeta.cache.requests", "result", "miss", 1.0d);
    } finally {
      buffer.destroy();
      counter.destroy();
      singleFlight.close();
      breakers.close();
      scheduler.shutdownNow();
    }
  }

  @Test
  void customMeterBinderRegistersAllNormalizedAppSideMeters() {
    ZetaCacheProperties props = new ZetaCacheProperties();
    ZetaCircuitBreakerProperties breakerProps = new ZetaCircuitBreakerProperties();
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    HeavyKeeper keeper = new HeavyKeeper(16, 64, 2, 0.92d, 1, 8, 2, true);
    HotKeyDetector detector = new HotKeyDetector(keeper);
    detector.addDirect("hot-1", 5);
    detector.addDirect("hot-2", 3);

    Cache<String, CacheEntry> cache = Caffeine.newBuilder().recordStats().build();
    EntryLifecycle lifecycle = new EntryLifecycle(cache, props);
    KeyPolicyStore policies = new KeyPolicyStore(props, new ZetaWarmProperties());
    CircuitBreakerRegistry breakers = new CircuitBreakerRegistry(breakerProps, 4, policies);
    SingleFlight singleFlight = new SingleFlight(16, 5000, 3000, Runnable::run, Runnable::run, breakers);
    BackgroundReloader reloader = new BackgroundReloader(Runnable::run, Runnable::run, 1_000L, breakers);
    BackgroundRefresher refresher = new DefaultBackgroundRefresher(cache, reloader, lifecycle, 4);
    assertThat(refresher.tryAcquirePermit()).isTrue();

    NodeIdentity identity = NodeIdentity.resolve("metrics-node", 7);
    CacheSyncProperties syncProps = new CacheSyncProperties();
    CacheSyncPublisher publisher = new CacheSyncPublisher(frame -> 0, syncProps, "orders", identity);
    BroadcastBuffer buffer = new BroadcastBuffer(scheduler, publisher, 50L, Runnable::run);
    buffer.record("k1", 10L, null);
    scheduler.advanceMillis(50L);

    ClusterHealth health = new ClusterHealth(10_000L);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "worker-1", 1L, "orders"));
    ConsistentHashRing ring = new ConsistentHashRing(16);
    ring.rebuild(Set.of("worker-1"));
    DefaultKeyReporter reporter = new DefaultKeyReporter((worker, message) -> true, "orders", 16, 50, 1, ring, health);
    AccessCounter counter = new AccessCounter(detector, reporter, scheduler, 50L, 500L);
    counter.record("pending-1", 1L, Zeta.TagMode.RECORD);
    counter.record("pending-2", 1L, Zeta.TagMode.RECORD);

    StampClock clock = fixedClock();
    HotKeyCache hotKeyCache = new HotKeyCache(
      cache,
      singleFlight,
      lifecycle,
      refresher,
      counter,
      buffer,
      clock,
      policies::resolveTtl
    );
    HeatDirectory heatDirectory = new HeatDirectory(64, 60_000L, Runnable::run, health, ring);
    HeatView heatView = new HeatView(heatDirectory, detector, health);
    KeepWarm keepWarm = new KeepWarm(
      cache,
      hotKeyCache,
      heatView,
      policies,
      refresher,
      scheduler,
      clock,
      lifecycle.ttlPolicy(),
      new ZetaWarmProperties()
    );
    SyncContext syncContext = new SyncContext(
      cache,
      lifecycle,
      List.of(),
      singleFlight,
      Runnable::run,
      Runnable::run,
      reloader,
      refresher,
      clock,
      heatView,
      null,
      policies
    );
    SyncReceiver syncListener = new SyncReceiver(
      syncProps,
      scheduler,
      new SyncPolicy() {},
      syncContext,
      "orders",
      clock,
      identity
    );
    WorkerListener workerListener = new WorkerListener(
      new DecisionProperties(),
      scheduler,
      heatDirectory,
      new HeatPolicy() {},
      List.of(),
      HeatContextFactory.of(hotKeyCache, heatView, policies, keepWarm, lifecycle.ttlPolicy()),
      null,
      "orders"
    );

    long skipsBefore = VersionGuard.epochRegressSkips();
    reporter.start();
    try {
      config
        .zetaCustomMetrics(
          providerOf(TopK.class, keeper),
          providerOf(HeatDirectory.class, heatDirectory),
          providerOf(KeepWarm.class, keepWarm),
          providerOf(CircuitBreakerRegistry.class, breakers),
          providerOf(SingleFlight.class, singleFlight),
          providerOf(BackgroundRefresher.class, refresher),
          providerOf(HealthView.class, health),
          providerOf(WorkerListener.class, workerListener),
          providerOf(BroadcastBuffer.class, buffer),
          providerOf(SyncReceiver.class, syncListener),
          providerOf(KeyReporter.class, reporter),
          providerOf(AccessCounter.class, counter)
        )
        .bindTo(registry);

      assertGauge("zeta.topk.size", 2.0d);
      assertGauge("zeta.topk.count", 8.0d);
      assertGauge("zeta.heat.leases", 0.0d);
      assertGauge("zeta.warm.keepwarm.armed", 0.0d);
      assertGauge("zeta.circuitbreaker.open.shards", 0.0d);
      assertCounter("zeta.load.timeouts", 0.0d);
      assertGauge("zeta.refresh.permits.available", 3.0d);
      assertGauge("zeta.cluster.healthy", 1.0d);
      assertGauge("zeta.cluster.workers.alive", 1.0d);
      assertGauge("zeta.cluster.workers.warming", 0.0d);
      assertGauge("zeta.cluster.workers.draining", 0.0d);
      assertThat(health.aliveWorkerCount()).isEqualTo(health.getAliveWorkerIds().size());
      assertCounter("zeta.decision.cool.rejected", 0.0d);
      assertCounter("zeta.decision.epoch.regress.skipped", (double) skipsBefore);
      assertCounter("zeta.sync.refresh.dropped", 1.0d);
      assertCounter("zeta.isolation.foreign.dropped", "plane", "decision", 0.0d);
      assertCounter("zeta.isolation.foreign.dropped", "plane", "sync", 0.0d);
      assertGauge("zeta.reporter.queue.depth", 0.0d);
      assertCounter("zeta.reporter.dropped", 0.0d);
      assertCounter("zeta.reporter.dual.keys", 0.0d);
      assertCounter("zeta.reporter.publish.failed", 0.0d);
      assertGauge("zeta.reporter.pending.keys", 2.0d);
      assertCounter("zeta.reporter.queue.expired", "reason", "dead_worker", 0.0d);
      assertCounter("zeta.reporter.queue.expired", "reason", "stale", 0.0d);
      assertThat(registry.getMeters()).hasSize(23);
      assertThat(registry.getMeters()).allSatisfy(meter -> {
        assertThat(meter.getId().getName()).doesNotEndWith(".total");
        assertThat(meter.getId().getDescription()).isNotBlank();
        assertThat(meter.getId().getBaseUnit()).isNotBlank();
      });
    } finally {
      reporter.stop();
      workerListener.destroy();
      syncListener.destroy();
      keepWarm.destroy();
      buffer.destroy();
      counter.destroy();
      singleFlight.close();
      breakers.close();
      scheduler.shutdownNow();
    }
  }

  @Test
  void unstartedReporterReportsNaNDepthAndNoDepsRegistersNothing() {
    config
      .zetaCustomMetrics(
        empty(TopK.class),
        empty(HeatDirectory.class),
        empty(KeepWarm.class),
        empty(CircuitBreakerRegistry.class),
        empty(SingleFlight.class),
        empty(BackgroundRefresher.class),
        empty(HealthView.class),
        empty(WorkerListener.class),
        empty(BroadcastBuffer.class),
        empty(SyncReceiver.class),
        empty(KeyReporter.class),
        empty(AccessCounter.class)
      )
      .bindTo(registry);
    assertThat(registry.getMeters()).isEmpty();

    DefaultKeyReporter unstarted = new DefaultKeyReporter(
      (worker, message) -> true,
      "orders",
      8,
      10,
      1,
      new ConsistentHashRing(8),
      new ClusterHealth(10_000L)
    );
    config
      .zetaCustomMetrics(
        empty(TopK.class),
        empty(HeatDirectory.class),
        empty(KeepWarm.class),
        empty(CircuitBreakerRegistry.class),
        empty(SingleFlight.class),
        empty(BackgroundRefresher.class),
        empty(HealthView.class),
        empty(WorkerListener.class),
        empty(BroadcastBuffer.class),
        empty(SyncReceiver.class),
        providerOf(KeyReporter.class, unstarted),
        empty(AccessCounter.class)
      )
      .bindTo(registry);

    assertThat(registry.find("zeta.reporter.queue.depth").gauge().value()).isNaN();
    assertCounter("zeta.reporter.dropped", 0.0d);
    assertCounter("zeta.reporter.publish.failed", 0.0d);
    assertCounter("zeta.reporter.queue.expired", "reason", "dead_worker", 0.0d);
    assertCounter("zeta.reporter.queue.expired", "reason", "stale", 0.0d);
  }

  @Test
  void meterCountStaysConstantUnderThousandDistinctHotKeys() {
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    HeavyKeeper keeper = new HeavyKeeper(128, 1024, 3, 0.92d, 1, 64, 2, true);
    HotKeyDetector detector = new HotKeyDetector(keeper);
    Cache<String, CacheEntry> cache = Caffeine.newBuilder().recordStats().build();
    AccessCounter counter = new AccessCounter(detector, null, scheduler, 50L, 500L);
    BroadcastBuffer buffer = new BroadcastBuffer(scheduler, null, 50L, Runnable::run);

    config.zetaCacheMetrics(cacheProvider(cache), empty(HotKeyCache.class)).bindTo(registry);
    config
      .zetaCustomMetrics(
        providerOf(TopK.class, keeper),
        empty(HeatDirectory.class),
        empty(KeepWarm.class),
        empty(CircuitBreakerRegistry.class),
        empty(SingleFlight.class),
        empty(BackgroundRefresher.class),
        empty(HealthView.class),
        empty(WorkerListener.class),
        providerOf(BroadcastBuffer.class, buffer),
        empty(SyncReceiver.class),
        empty(KeyReporter.class),
        providerOf(AccessCounter.class, counter)
      )
      .bindTo(registry);

    int initialMeters = registry.getMeters().size();
    for (int i = 0; i < 1_000; i++) {
      String key = "hot:item:" + i;
      cache.put(key, plainEntry(key));
      assertThat(cache.getIfPresent(key)).isNotNull();
      detector.addDirect(key, 10);
      counter.record(key, 1L, Zeta.TagMode.RECORD);
      buffer.record(key, i + 1L, null);
    }

    assertThat(registry.getMeters()).hasSize(initialMeters);
    assertThat(registry.getMeters())
      .extracting(Meter::getId)
      .noneMatch(id ->
        id
          .getTags()
          .stream()
          .anyMatch(tag -> tag.getValue().startsWith("hot:item:"))
      );
    assertGauge("zeta.reporter.pending.keys", 1_000.0d);

    buffer.destroy();
    counter.destroy();
    scheduler.shutdownNow();
  }

  private void assertGauge(String name, double expected) {
    assertThat(registry.find(name).gauge()).as("gauge %s", name).isNotNull();
    assertThat(registry.find(name).gauge().value()).as("gauge %s value", name).isEqualTo(expected);
  }

  private void assertCounter(String name, double expected) {
    assertThat(registry.find(name).functionCounter()).as("counter %s", name).isNotNull();
    assertThat(registry.find(name).functionCounter().count()).as("counter %s value", name).isEqualTo(expected);
  }

  private void assertCounter(String name, String tagKey, String tagValue, double expected) {
    assertThat(registry.find(name).tag(tagKey, tagValue).functionCounter())
      .as("counter %s{%s=%s}", name, tagKey, tagValue)
      .isNotNull();
    assertThat(registry.find(name).tag(tagKey, tagValue).functionCounter().count())
      .as("counter %s{%s=%s} value", name, tagKey, tagValue)
      .isEqualTo(expected);
  }

  private static CacheEntry plainEntry(String value) {
    return CacheEntry.create(value, 0L, Long.MAX_VALUE, Long.MAX_VALUE, 0L, Long.MAX_VALUE);
  }

  private static StampClock fixedClock() {
    return new StampClock() {
      @Override
      public long nextStamp() {
        return 1L;
      }

      @Override
      public long nextStamps(int count) {
        return 1L;
      }

      @Override
      public boolean observe(long stamp) {
        return true;
      }

      @Override
      public long skewMillis() {
        return 0L;
      }

      @Override
      public void reassignNodeId(long nodeId) {}
    };
  }

  private static <T> ObjectProvider<T> empty(Class<T> type) {
    return providerOf(type, null);
  }

  @SuppressWarnings({ "rawtypes", "unchecked" })
  private static ObjectProvider<Cache<String, CacheEntry>> cacheProvider(Cache<String, CacheEntry> cache) {
    return (ObjectProvider) providerOf(Cache.class, cache);
  }

  private static <T> ObjectProvider<T> providerOf(Class<T> type, @Nullable T instance) {
    DefaultListableBeanFactory factory = new DefaultListableBeanFactory();
    if (instance != null) {
      factory.registerSingleton("bean", instance);
    }
    return factory.getBeanProvider(type);
  }

  @Configuration(proxyBeanMethods = false)
  static class UserMeterBinderConfig {

    @Bean
    MeterBinder applicationMeterBinder() {
      return registry -> {};
    }
  }
}
