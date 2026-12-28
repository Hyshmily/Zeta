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
import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaLoadProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.policy.DefaultKeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * The engine seam behind {@code getAll}: one source call per shard, one pre-read stamp for that
 * call, partial-map handling, stale degradation, and supersession rules.
 */
@ZetaContractTest
class HotKeyCacheBatchReadTest {

  private static StampClock sequentialClock(AtomicLong stamps) {
    return new StampClock() {
      @Override
      public long nextStamp() {
        return stamps.incrementAndGet();
      }

      @Override
      public long nextStamps(int count) {
        return stamps.addAndGet(count) - count + 1L;
      }

      @Override
      public boolean observe(long stamp) {
        if (stamp <= 0L || stamp == Long.MAX_VALUE) {
          return false;
        }
        stamps.accumulateAndGet(stamp, Math::max);
        return true;
      }

      @Override
      public long skewMillis() {
        return 0L;
      }
    };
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
      sequentialClock(new AtomicLong(10L)),
      null
    );
  }

  @Test
  void oneSourceCallAndOnePreReadStampForTheShard() {
    AtomicLong stamps = new AtomicLong();
    try (ZetaFixture fixture = ZetaFixture.builder().stampClock(sequentialClock(stamps)).build()) {
      List<Set<String>> calls = new ArrayList<>();
      Map<String, String> loaded = Map.of("users:a", "va", "users:b", "vb");

      Map<String, String> result = fixture
        .cache()
        .getAll(
          List.of("users:a", "users:b"),
          keys -> {
            calls.add(keys);
            return loaded;
          },
          GetPolicy.defaults()
        );

      assertThat(calls).hasSize(1);
      assertThat(result).containsExactlyInAnyOrderEntriesOf(loaded);
      long stamp = fixture.rawCache().getIfPresent("users:a").dataVersion();
      assertThat(fixture.rawCache().getIfPresent("users:b").dataVersion()).isEqualTo(stamp);
      assertThat(stamps).hasValue(1L);
      assertThat(stamp).isEqualTo(1L);
    }
  }

  @Test
  void aSecondBatchIsAnsweredFromL1WithoutCallingTheSource() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      List<String> keys = List.of("users:a", "users:b");
      fixture.cache().getAll(keys, ignored -> Map.of("users:a", "va", "users:b", "vb"), GetPolicy.defaults());

      Map<String, String> second = fixture
        .cache()
        .getAll(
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
  void theFacadeRejectsInvalidKeysBeforeTheSourceSeesThem() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      List<Set<String>> calls = new ArrayList<>();

      assertThatThrownBy(() ->
        fixture
          .zeta()
          .getAll(List.of("users:a", "  ", "users:b"), keys -> {
            calls.add(keys);
            return Map.of("users:a", "va", "users:b", "vb");
          })
      ).isInstanceOf(IllegalArgumentException.class);

      assertThat(calls).isEmpty();
    }
  }

  @Test
  void missingKeysNullValuesUnrequestedKeysAndNullMapAreNotCached() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      Map<String, String> result = fixture
        .cache()
        .getAll(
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
      assertThat(fixture.rawCache().getIfPresent("users:a")).isNotNull();
      assertThat(fixture.rawCache().getIfPresent("users:b")).isNull();
      assertThat(fixture.rawCache().getIfPresent("users:c")).isNull();
      assertThat(fixture.rawCache().getIfPresent("users:extra")).isNull();

      Map<String, String> empty = fixture
        .cache()
        .getAll(List.of("users:b", "users:c"), keys -> null, GetPolicy.defaults());
      assertThat(empty).isEmpty();
      assertThat(fixture.rawCache().getIfPresent("users:b")).isNull();
    }
  }

  @Test
  void revalidateWithOpenBreakerDegradesPerKeyToHardValidStaleEntries(VirtualClock clock) {
    ZetaCacheProperties props = new ZetaCacheProperties();
    props.setTtlJitter(0.0d);
    CircuitBreaker open = mock(CircuitBreaker.class);
    when(open.tryAcquireStamp()).thenReturn(CircuitBreaker.STAMP_REJECTED);
    CircuitBreakerRegistry breakers = mock(CircuitBreakerRegistry.class);
    when(breakers.shardOf(anyString())).thenReturn(CircuitBreakerRegistry.DEFAULT_BUCKET);
    when(breakers.breakerForShard(anyString())).thenReturn(open);

    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    SingleFlight singleFlight = new SingleFlight(1000, 10, 5000, Runnable::run, Runnable::run, breakers);
    try {
      Cache<String, CacheEntry> l1 = Caffeine.newBuilder()
        .maximumSize(100)
        .ticker(ZetaFixture.caffeineTicker(clock))
        .build();
      EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
      HotKeyCache cache = realCache(
        l1,
        singleFlight,
        lifecycle,
        new DefaultBackgroundRefresher(
          l1,
          new BackgroundReloader(
            Runnable::run,
            Runnable::run,
            new ZetaLoadProperties().refreshTimeoutMillis(),
            breakers
          ),
          lifecycle,
          10
        ),
        scheduler
      );

      cache.put("users:a", "stale-a", 60_000L, 1_000L, false, false);
      cache.put("users:b", "stale-b", 60_000L, 1_000L, false, false);
      clock.advance(Duration.ofSeconds(2));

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
    }
  }

  @Test
  void foregroundRevalidateMarksInFlightBackgroundRenewalSuperseded(VirtualClock clock) {
    ZetaCacheProperties props = new ZetaCacheProperties();
    props.setTtlJitter(0.0d);
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    SingleFlight singleFlight = new SingleFlight(
      1000,
      10,
      5000,
      Runnable::run,
      Runnable::run,
      new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 100, null)
    );
    try {
      Cache<String, CacheEntry> l1 = Caffeine.newBuilder()
        .maximumSize(100)
        .ticker(ZetaFixture.caffeineTicker(clock))
        .build();
      EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
      Queue<Runnable> queued = new ConcurrentLinkedQueue<>();
      DefaultBackgroundRefresher refresher = new DefaultBackgroundRefresher(
        l1,
        new BackgroundReloader(queued::add, Runnable::run, new ZetaLoadProperties().refreshTimeoutMillis(), null),
        lifecycle,
        4
      );
      HotKeyCache cache = realCache(l1, singleFlight, lifecycle, refresher, scheduler);

      String key = "users:42";
      long now = TimeSource.monotonicMillis();
      l1.put(key, CacheEntry.create("v1", 1L, 60_000L, now + 30L, 1L, now - 1L));

      var renewal = refresher.renewHard(key, () -> new VersionedValue("from-old-bg", 50L), v -> true);
      Runnable bgTask = queued.poll();
      assertThat(bgTask).isNotNull();

      String loaded = cache.get(key, () -> "v2", GetPolicy.defaults().revalidate());
      assertThat(loaded).isEqualTo("v2");
      assertThat(l1.getIfPresent(key).value()).isEqualTo("v2");

      clock.advance(Duration.ofMillis(60L));
      l1.invalidate(key);
      bgTask.run();

      assertThat(renewal.join()).isSameAs(BackgroundRefresher.RenewOutcome.Skipped.NEWER_VALUE);
      assertThat(l1.getIfPresent(key)).isNull();
    } finally {
      singleFlight.close();
    }
  }

  @Test
  void multiShardGetAllPromotesFatalErrorOverRuntimeException() {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .policies(policies -> {
          policies.pattern("users:*", rule -> rule.disableWarm());
          policies.pattern("orders:*", rule -> rule.disableWarm());
        })
        .build()
    ) {
      IllegalStateException runtime = new IllegalStateException("users failed");
      AssertionError fatal = new AssertionError("orders fatal");

      assertThatThrownBy(() ->
        fixture
          .cache()
          .getAll(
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
    }
  }

  @Test
  void warmBatchAsyncBatchesOneCallAndOnePermitPerShardAndCoalescesWithForegroundReads() throws Exception {
    ZetaCacheProperties props = new ZetaCacheProperties();
    KeyPolicyStore policies = new KeyPolicyStore(props, new ZetaWarmProperties());
    KeyPolicyRegistry registry = DefaultKeyPolicyRegistry.create(policies);
    registry.pattern("users:*", rule -> rule.disableWarm());
    registry.pattern("orders:*", rule -> rule.disableWarm());
    policies.validateAndFreeze();

    ExecutorService loaderPool = Executors.newCachedThreadPool();
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    CircuitBreakerRegistry breakers = new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 100, policies);
    SingleFlight singleFlight = new SingleFlight(1000, 10, 5000, loaderPool, Runnable::run, breakers);
    try (RaceGate gate = new RaceGate()) {
      Cache<String, CacheEntry> l1 = Caffeine.newBuilder().maximumSize(100).build();
      EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
      DefaultBackgroundRefresher refresher = new DefaultBackgroundRefresher(
        l1,
        new BackgroundReloader(Runnable::run, Runnable::run, new ZetaLoadProperties().refreshTimeoutMillis(), breakers),
        lifecycle,
        1
      );
      HotKeyCache cache = realCache(l1, singleFlight, lifecycle, refresher, scheduler);
      cache.put("users:live", "already", 60_000L, 0L, false, false);

      AtomicInteger reloadCalls = new AtomicInteger();
      BatchCacheLoader<String> loader = BatchCacheLoader.admitting(
        keys -> {
          reloadCalls.incrementAndGet();
          gate.arriveAndWait("batch-load");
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

      var stage = cache
        .warmBatchAsync(List.of("users:live", "users:1", "users:declined", "users:empty", "orders:1"), loader, k ->
          Ttl.fromMillis(60_000L, 0L)
        )
        .toCompletableFuture();
      gate.awaitArrivals("batch-load", 1);

      AtomicInteger foregroundReads = new AtomicInteger();
      Future<String> joined = loaderPool.submit(() ->
        cache.get(
          "users:1",
          () -> {
            foregroundReads.incrementAndGet();
            return "fg";
          },
          GetPolicy.defaults()
        )
      );
      gate.assertBlocked(joined, Duration.ofMillis(150));
      gate.release("batch-load");

      Map<String, WarmOutcome> outcomes = stage.get(5, TimeUnit.SECONDS);
      assertThat(refresher.availablePermits()).isEqualTo(1);
      assertThat(reloadCalls).hasValue(1);
      assertThat(joined.get(5, TimeUnit.SECONDS)).isEqualTo("warmed-1");
      assertThat(foregroundReads).hasValue(0);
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
      loaderPool.awaitTermination(5, TimeUnit.SECONDS);
    }
  }
}
