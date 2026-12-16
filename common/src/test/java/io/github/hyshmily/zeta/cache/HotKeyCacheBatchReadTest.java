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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.StalePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.policy.DefaultWarmRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * The engine seam behind {@code getAll}: one source call per shard, one pre-read stamp for that
 * call, partial-map handling, lazy TTL memoization, and stale degradation / supersession rules.
 */
class HotKeyCacheBatchReadTest {

  @Test
  void oneSourceCallAndOnePreReadStampForTheShard() {
    try (StampTestSupport support = new StampTestSupport()) {
      List<Set<String>> calls = new ArrayList<>();
      Map<String, String> loaded = Map.of("users:a", "va", "users:b", "vb");

      Map<String, String> result = support.cache.getAll(
        List.of("users:a", "users:b"),
        keys -> {
          calls.add(keys);
          return loaded;
        },
        GetPolicy.defaults()
      );

      assertThat(calls).hasSize(1);
      assertThat(result).containsExactlyInAnyOrderEntriesOf(loaded);
      long stamp = support.l1.getIfPresent("users:a").getDataVersion();
      assertThat(support.l1.getIfPresent("users:b").getDataVersion()).isEqualTo(stamp);
      // One allocation for the call, taken before the source ran: a per-key or commit-time stamp
      // would show two allocations here.
      assertThat(support.stamps).hasValue(1);
      assertThat(stamp).isEqualTo(1L);
    }
  }

  @Test
  void aSecondBatchIsAnsweredFromL1WithoutCallingTheSource() {
    try (StampTestSupport support = new StampTestSupport()) {
      List<String> keys = List.of("users:a", "users:b");
      support.cache.getAll(keys, ignored -> Map.of("users:a", "va", "users:b", "vb"), GetPolicy.defaults());

      Map<String, String> second = support.cache.getAll(
        keys,
        ignored -> {
          throw new AssertionError("a pure hit must not reach the source");
        },
        GetPolicy.defaults()
      );

      assertThat(second).containsExactlyInAnyOrderEntriesOf(Map.of("users:a", "va", "users:b", "vb"));
    }
  }

  @Test
  void theFacadeDropsInvalidKeysBeforeTheSourceSeesThem() {
    try (StampTestSupport support = new StampTestSupport()) {
      Zeta zeta = new DefaultZeta(support.cache, null, null, null, null);
      List<Set<String>> calls = new ArrayList<>();

      Map<String, String> result = zeta.getAll(List.of("users:a", "  ", "users:b"), keys -> {
        calls.add(keys);
        return Map.of("users:a", "va", "users:b", "vb");
      });

      assertThat(calls).hasSize(1);
      assertThat(calls.get(0)).containsExactlyInAnyOrder("users:a", "users:b");
      assertThat(result).hasSize(2);
    }
  }

  @Test
  void missingKeysNullValuesUnrequestedKeysAndNullMapAreNotCached() {
    try (StampTestSupport support = new StampTestSupport()) {
      Map<String, String> result = support.cache.getAll(
        List.of("users:a", "users:b", "users:c"),
        keys -> {
          Map<String, String> raw = new HashMap<>();
          raw.put("users:a", "va");
          raw.put("users:b", null);
          raw.put("users:extra", "ignored");
          return raw;
        },
        GetPolicy.defaults()
      );

      assertThat(result).containsExactlyEntriesOf(Map.of("users:a", "va"));
      assertThat(support.l1.getIfPresent("users:a")).isNotNull();
      assertThat(support.l1.getIfPresent("users:b")).isNull();
      assertThat(support.l1.getIfPresent("users:c")).isNull();
      assertThat(support.l1.getIfPresent("users:extra")).isNull();

      Map<String, String> empty = support.cache.getAll(
        List.of("users:b", "users:c"),
        keys -> null,
        GetPolicy.defaults()
      );
      assertThat(empty).isEmpty();
      assertThat(support.l1.getIfPresent("users:b")).isNull();
    }
  }

  @Test
  void aFailingLazyTtlSupplierIsEvaluatedOnceAcrossMultiShardBatch() {
    TimeSource.start();
    ZetaProperties props = new ZetaProperties();
    KeyPolicyRegistry policies = new KeyPolicyRegistry(props);
    DefaultWarmRegistry warm = DefaultWarmRegistry.create(policies);
    warm.pattern("users:*", rule -> rule.disableWarm());
    warm.pattern("orders:*", rule -> rule.disableWarm());
    policies.validateAndFreeze();

    ExecutorService loaderPool = Executors.newCachedThreadPool();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    CircuitBreakerRegistry breakers = new CircuitBreakerRegistry(props.getCircuitBreaker(), 100, policies);
    SingleFlight singleFlight = new SingleFlight(1000, 10, 5, loaderPool, Runnable::run, breakers);
    try {
      Cache<String, CacheEntry> l1 = Caffeine.newBuilder().maximumSize(100).build();
      EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
      HotKeyCache cache = realCache(
        l1,
        singleFlight,
        lifecycle,
        new DefaultBackgroundRefresher(
          l1,
          new BackgroundReloader(Runnable::run, Runnable::run, props.getRefreshTimeoutMs(), breakers),
          lifecycle,
          10
        ),
        scheduler
      );

      AtomicInteger evaluations = new AtomicInteger();
      GetPolicy invalidLazy = new GetPolicy(
        () -> {
          evaluations.incrementAndGet();
          return -1L;
        },
        () -> 0L,
        StalePolicy.SOFT_REFRESH,
        true,
        false
      );

      assertThatThrownBy(() ->
        cache.getAll(
          List.of("users:1", "orders:1"),
          keys -> {
            String key = keys.iterator().next();
            return Map.of(key, "v-" + key);
          },
          invalidLazy
        )
      )
        .isInstanceOf(IllegalArgumentException.class)
        .satisfies(failure -> assertThat(failure.getSuppressed()).isEmpty());

      assertThat(evaluations).as("failed lazy TTL validation is memoized across the whole batch").hasValue(1);
    } finally {
      singleFlight.close();
      loaderPool.shutdownNow();
      scheduler.shutdownNow();
    }
  }

  @Test
  void revalidateWithOpenBreakerDegradesPerKeyToHardValidStaleEntries() throws InterruptedException {
    TimeSource.start();
    ZetaProperties props = new ZetaProperties();
    CircuitBreaker open = mock(CircuitBreaker.class);
    when(open.tryAcquireStamp()).thenReturn(CircuitBreaker.STAMP_REJECTED);
    CircuitBreakerRegistry breakers = mock(CircuitBreakerRegistry.class);
    when(breakers.shardOf(anyString())).thenReturn(CircuitBreakerRegistry.DEFAULT_BUCKET);
    when(breakers.breakerForShard(anyString())).thenReturn(open);

    ExecutorService loaderPool = Executors.newCachedThreadPool();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    SingleFlight singleFlight = new SingleFlight(1000, 10, 5, loaderPool, Runnable::run, breakers);
    try {
      Cache<String, CacheEntry> l1 = Caffeine.newBuilder().maximumSize(100).build();
      EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
      HotKeyCache cache = realCache(
        l1,
        singleFlight,
        lifecycle,
        new DefaultBackgroundRefresher(
          l1,
          new BackgroundReloader(Runnable::run, Runnable::run, props.getRefreshTimeoutMs(), breakers),
          lifecycle,
          10
        ),
        scheduler
      );

      cache.putLocal("users:a", "stale-a", 60_000L, 1L);
      cache.putLocal("users:b", "stale-b", 60_000L, 1L);
      Thread.sleep(5L);

      Map<String, String> result = cache.getAll(
        List.of("users:a", "users:b"),
        keys -> {
          throw new AssertionError("open breaker must not call the source");
        },
        GetPolicy.defaults().revalidate()
      );

      assertThat(result).containsExactlyInAnyOrderEntriesOf(Map.of("users:a", "stale-a", "users:b", "stale-b"));
    } finally {
      singleFlight.close();
      loaderPool.shutdownNow();
      scheduler.shutdownNow();
    }
  }

  @Test
  void foregroundRevalidateMarksInFlightBackgroundRenewalSuperseded() throws Exception {
    TimeSource.start();
    ZetaProperties props = new ZetaProperties();
    ExecutorService loaderPool = Executors.newCachedThreadPool();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    SingleFlight singleFlight = new SingleFlight(
      1000,
      10,
      5,
      loaderPool,
      Runnable::run,
      new CircuitBreakerRegistry(props.getCircuitBreaker(), 100, null)
    );
    try {
      Cache<String, CacheEntry> l1 = Caffeine.newBuilder().maximumSize(100).build();
      EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
      TtlPolicy ttlPolicy = new TtlPolicy(props);
      Queue<Runnable> queued = new ConcurrentLinkedQueue<>();
      DefaultBackgroundRefresher refresher = new DefaultBackgroundRefresher(
        l1,
        new BackgroundReloader(queued::add, Runnable::run, props.getRefreshTimeoutMs(), null),
        lifecycle,
        4
      );
      HotKeyCache cache = realCache(l1, singleFlight, lifecycle, refresher, scheduler);

      String key = "users:42";
      long oldDeadline = TimeSource.monotonicMillis() + 30L;
      l1.put(
        key,
        EntryDraft.blank(ttlPolicy)
          .value("v1")
          .version(1L)
          .ttl(60_000L, 1L)
          .expiryAt(oldDeadline, TimeSource.monotonicMillis() - 1L)
          .build()
      );

      var renewal = refresher.renewHard(key, () -> new VersionedValue("from-old-bg", 50L), v -> true);
      Runnable bgTask = queued.poll();
      assertThat(bgTask).isNotNull();

      // Foreground REVALIDATE installs a newer entry and must mark the in-flight renewal superseded.
      String loaded = cache.get(key, () -> "v2", GetPolicy.defaults().withHardTtl(20L).disableSoftTtl().revalidate());
      assertThat(loaded).isEqualTo("v2");
      assertThat(l1.getIfPresent(key).getValue()).isEqualTo("v2");

      // Wait past the old snapshot's hard deadline and simulate physical eviction of v2.
      long waitMs = oldDeadline - TimeSource.monotonicMillis() + 10L;
      if (waitMs > 0L) {
        Thread.sleep(waitMs);
      }
      l1.invalidate(key);

      bgTask.run();

      assertThat(renewal.join()).isSameAs(BackgroundRefresher.RenewOutcome.Skipped.NEWER_VALUE);
      assertThat(l1.getIfPresent(key)).as("superseded background renewal must not resurrect pre-load TTL").isNull();
    } finally {
      singleFlight.close();
      loaderPool.shutdownNow();
      scheduler.shutdownNow();
    }
  }

  @Test
  void multiShardGetAllPromotesFatalErrorOverRuntimeException() {
    TimeSource.start();
    ZetaProperties props = new ZetaProperties();
    KeyPolicyRegistry policies = new KeyPolicyRegistry(props);
    DefaultWarmRegistry warm = DefaultWarmRegistry.create(policies);
    warm.pattern("users:*", rule -> rule.disableWarm());
    warm.pattern("orders:*", rule -> rule.disableWarm());
    policies.validateAndFreeze();

    ExecutorService loaderPool = Executors.newCachedThreadPool();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    CircuitBreakerRegistry breakers = new CircuitBreakerRegistry(props.getCircuitBreaker(), 100, policies);
    SingleFlight singleFlight = new SingleFlight(1000, 10, 5, loaderPool, Runnable::run, breakers);
    try {
      Cache<String, CacheEntry> l1 = Caffeine.newBuilder().maximumSize(100).build();
      EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
      HotKeyCache cache = realCache(
        l1,
        singleFlight,
        lifecycle,
        new DefaultBackgroundRefresher(
          l1,
          new BackgroundReloader(Runnable::run, Runnable::run, props.getRefreshTimeoutMs(), breakers),
          lifecycle,
          10
        ),
        scheduler
      );

      IllegalStateException runtime = new IllegalStateException("users failed");
      AssertionError fatal = new AssertionError("orders fatal");

      assertThatThrownBy(() ->
        cache.getAll(
          List.of("users:1", "orders:1"),
          keys -> {
            if (keys.iterator().next().startsWith("users:")) {
              throw runtime;
            }
            throw fatal;
          },
          GetPolicy.defaults()
        )
      )
        .isSameAs(fatal)
        .satisfies(error -> assertThat(error.getSuppressed()).containsExactly(runtime));
    } finally {
      singleFlight.close();
      loaderPool.shutdownNow();
      scheduler.shutdownNow();
    }
  }

  @Test
  void warmBatchAsyncBatchesOneCallAndOnePermitPerShardAndCoalescesWithForegroundReads() throws Exception {
    TimeSource.start();
    ZetaProperties props = new ZetaProperties();
    KeyPolicyRegistry policies = new KeyPolicyRegistry(props);
    DefaultWarmRegistry warm = DefaultWarmRegistry.create(policies);
    warm.pattern("users:*", rule -> rule.disableWarm());
    warm.pattern("orders:*", rule -> rule.disableWarm());
    policies.validateAndFreeze();

    ExecutorService loaderPool = Executors.newCachedThreadPool();
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    CircuitBreakerRegistry breakers = new CircuitBreakerRegistry(props.getCircuitBreaker(), 100, policies);
    SingleFlight singleFlight = new SingleFlight(1000, 10, 5, loaderPool, Runnable::run, breakers);
    try {
      Cache<String, CacheEntry> l1 = Caffeine.newBuilder().maximumSize(100).build();
      EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
      DefaultBackgroundRefresher refresher = new DefaultBackgroundRefresher(
        l1,
        new BackgroundReloader(Runnable::run, Runnable::run, props.getRefreshTimeoutMs(), breakers),
        lifecycle,
        1
      );
      HotKeyCache cache = realCache(l1, singleFlight, lifecycle, refresher, scheduler);
      cache.putLocal("users:live", "already", 60_000L, 0L);

      CountDownLatch started = new CountDownLatch(1);
      CountDownLatch release = new CountDownLatch(1);
      AtomicInteger reloadCalls = new AtomicInteger();
      BatchCacheLoader<String, String> loader = BatchCacheLoader.admitting(
        keys -> {
          reloadCalls.incrementAndGet();
          started.countDown();
          try {
            release.await(5, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          Map<String, String> out = new HashMap<>();
          for (String k : keys) {
            if ("users:1".equals(k)) {
              out.put(k, "warmed-1");
            } else if ("users:declined".equals(k)) {
              out.put(k, "skip");
            }
          }
          return out;
        },
        (key, value) -> !"skip".equals(value)
      );

      // Single permit: shard 1 ("users:*") takes the 1 permit; shard 2 ("orders:*") is SATURATED.
      var stage = cache
        .warmBatchAsync(List.of("users:live", "users:1", "users:declined", "users:empty", "orders:1"), loader, k ->
          new TtlContract(60_000L, 0L)
        )
        .toCompletableFuture();
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

      AtomicInteger foregroundReads = new AtomicInteger();
      CountDownLatch fgStarted = new CountDownLatch(1);
      Future<String> joined = loaderPool.submit(() -> {
        fgStarted.countDown();
        return cache.get(
          "users:1",
          () -> {
            foregroundReads.incrementAndGet();
            return "fg";
          },
          GetPolicy.defaults()
        );
      });
      assertThat(fgStarted.await(5, TimeUnit.SECONDS)).isTrue();
      assertThatThrownBy(() -> joined.get(150, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
      release.countDown();

      Map<String, WarmOutcome> outcomes = stage.get(5, TimeUnit.SECONDS);
      assertThat(refresher.availablePermits()).as("permit released strictly before stage completes").isEqualTo(1);
      assertThat(reloadCalls).as("only one batch reload call for the admitted shard").hasValue(1);
      assertThat(joined.get(5, TimeUnit.SECONDS)).isEqualTo("warmed-1");
      assertThat(foregroundReads).as("foreground read coalesced with batch prewarm").hasValue(0);
      assertThat(outcomes).containsExactly(
        Map.entry("users:live", WarmOutcome.ALREADY_RESIDENT),
        Map.entry("users:1", WarmOutcome.STORED),
        Map.entry("users:declined", WarmOutcome.DECLINED),
        Map.entry("users:empty", WarmOutcome.EMPTY),
        Map.entry("orders:1", WarmOutcome.SATURATED)
      );
      assertThat(cache.<String>peek("users:1")).isEqualTo("warmed-1");
      assertThat(cache.<String>peek("users:declined")).isNull();
    } finally {
      singleFlight.close();
      loaderPool.shutdownNow();
      scheduler.shutdownNow();
    }
  }

  private static HotKeyCache realCache(
    Cache<String, CacheEntry> l1,
    SingleFlight singleFlight,
    EntryLifecycle lifecycle,
    DefaultBackgroundRefresher refresher,
    ScheduledExecutorService scheduler
  ) {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    when(detector.contains(anyString())).thenReturn(false);
    AtomicLong stamps = new AtomicLong(10L);
    StampClock clock = mock(StampClock.class);
    when(clock.nextStamp()).thenAnswer(inv -> stamps.incrementAndGet());
    AccessCounter counter = new AccessCounter(
      detector,
      null,
      scheduler,
      50,
      AccessCounter.DEFAULT_DETECTOR_INTERVAL_MS
    );
    return new HotKeyCache(
      l1,
      singleFlight,
      lifecycle,
      refresher,
      counter,
      new BroadcastBuffer(scheduler, null, 500, null),
      clock
    );
  }
}
