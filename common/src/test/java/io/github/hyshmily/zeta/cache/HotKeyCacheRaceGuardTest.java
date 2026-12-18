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
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.RefreshPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The hot path's race and classification guards: a removal outranks an in-flight renewal, a
 * diagnostic peek leaves the eviction policy alone, an interrupted load is a failure rather than an
 * empty answer, and a broken {@code isCacheable} declines one key instead of aborting a batch.
 */
class HotKeyCacheRaceGuardTest {

  private static final String KEY = "users:1";

  private Cache<String, CacheEntry> table;
  private EntryLifecycle lifecycle;
  private HotKeyCache cache;
  private ExecutorService flightExecutor;
  private ScheduledExecutorService scheduler;

  @BeforeEach
  void setUp() {
    setUpWith(Runnable::run);
  }

  @AfterEach
  void tearDown() {
    flightExecutor.shutdownNow();
    scheduler.shutdownNow();
  }

  /** Builds the engine over a stats-recording table, optionally gating the background load pool. */
  private void setUpWith(java.util.concurrent.Executor loadPool) {
    ZetaProperties properties = new ZetaProperties();
    HotKeyDetector detector = mock(HotKeyDetector.class);
    when(detector.contains(anyString())).thenReturn(false);
    table = Caffeine.newBuilder().maximumSize(100).recordStats().build();
    flightExecutor = Executors.newCachedThreadPool();
    scheduler = Executors.newSingleThreadScheduledExecutor();
    lifecycle = new EntryLifecycle(table, properties);
    cache = new HotKeyCache(
      table,
      new TestSingleFlight(
        1_000,
        5,
        5,
        flightExecutor,
        new CircuitBreakerRegistry(new ZetaProperties.CircuitBreaker(), 64, null)
      ),
      lifecycle,
      new DefaultBackgroundRefresher(
        table,
        new BackgroundReloader(loadPool, Runnable::run, properties.getRefreshTimeoutMs(), null),
        lifecycle,
        10
      ),
      new AccessCounter(detector, null, scheduler, 50L, AccessCounter.DEFAULT_DETECTOR_INTERVAL_MS),
      new BroadcastBuffer(scheduler, null, 500, null),
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      null
    );
  }

  @Test
  @DisplayName("peek, peekEntry, peekAll and peekEntries leave Caffeine's stats and recency alone")
  void peeksDoNotFeedTheEvictionPolicy() {
    cache.putLocal(KEY, "v", 60_000L, 0L);
    long hitsBefore = table.stats().hitCount();
    long missesBefore = table.stats().missCount();

    String peeked = cache.peek(KEY);
    assertThat(peeked).isEqualTo("v");
    assertThat(cache.peekEntry(KEY)).isNotNull();
    assertThat(cache.peekAll(List.of(KEY))).containsEntry(KEY, "v");
    assertThat(cache.peekEntries(List.of(KEY))).containsKey(KEY);

    assertThat(table.stats().hitCount())
      .as("a diagnostic probe must not count as a cache hit: a dashboard would keep cold keys alive")
      .isEqualTo(hitsBefore);
    assertThat(table.stats().missCount()).isEqualTo(missesBefore);
    assertThat(table.stats().requestCount()).isZero();
  }

  @Test
  @DisplayName("an interrupted load fails the read instead of answering \"no such key\"")
  void anInterruptedLoadIsAFailureNotAnEmptyAnswer() {
    CacheLoader<String, String> interrupted = key -> {
      throw new RuntimeException(new InterruptedException("load cancelled"));
    };

    assertThatThrownBy(() -> cache.get(KEY, interrupted, GetPolicy.defaults().returnStale()))
      .as("null would let a caller create a default row over data the source never answered for")
      .hasCauseInstanceOf(InterruptedException.class);
    assertThat(table.getIfPresent(KEY)).isNull();
  }

  @Test
  @DisplayName("a throwing isCacheable declines its key and still refreshes the rest of the batch")
  void aThrowingIsCacheableDeclinesOneKeyInsteadOfAbortingTheBatch() throws Exception {
    cache.putLocal("users:1", "old-1", 60_000L, 0L);
    cache.putLocal("users:2", "old-2", 60_000L, 0L);
    List<String> reloaded = new CopyOnWriteArrayList<>();

    BatchCacheLoader<String, String> loader = new BatchCacheLoader<>() {
      @Override
      public Map<String, String> loadBatch(Set<String> keys) {
        reloaded.addAll(keys);
        Map<String, String> loaded = new LinkedHashMap<>();
        for (String key : keys) {
          loaded.put(key, "new-" + key);
        }
        return loaded;
      }

      @Override
      public boolean isCacheable(String key, String value) {
        if (key.equals("users:1")) {
          throw new IllegalStateException("broken predicate");
        }
        return true;
      }
    };

    cache.refreshAll(List.of("users:1", "users:2"), loader, RefreshPolicy.defaults(), key ->
      new TtlContract(60_000L, 0L)
    );

    assertThat(reloaded).containsExactly("users:1", "users:2");
    assertThat(table.getIfPresent("users:1").getValue()).as("declined key keeps its resident").isEqualTo("old-1");
    assertThat(table.getIfPresent("users:2").getValue())
      .as("the rest of the batch is applied")
      .isEqualTo("new-users:2");
  }

  @Test
  @DisplayName("a throwing isCacheable declines the store and still serves the loaded value")
  void aThrowingIsCacheableDeclinesTheStoreWithoutFailingTheRead() {
    CacheLoader<String, String> loader = CacheLoader.admitting(
      key -> "v",
      (key, value) -> {
        throw new IllegalStateException("broken predicate");
      }
    );

    assertThat(cache.get(KEY, loader, GetPolicy.defaults())).isEqualTo("v");
    assertThat(table.getIfPresent(KEY)).as("a broken predicate must not store the value").isNull();
    assertThat(cache.get(KEY, loader, GetPolicy.defaults())).isEqualTo("v");
    assertThat(table.getIfPresent(KEY)).isNull();
  }

  @Test
  @DisplayName("an invalidation voids a renewal ticket that had already reserved the entry")
  void invalidationVoidsAnInFlightRenewal() throws Exception {
    AtomicReference<Runnable> queued = new AtomicReference<>();
    tearDown();
    setUpWith(queued::set);

    // A short hard lifetime so the reserved snapshot crosses its deadline while the load waits: that
    // crossing is the one condition under which a hard renewal rebuilds an entry from its snapshot,
    // and an invalidated key must never get that rebuild.
    cache.putLocal(KEY, "old", 30L, 0L);
    CompletableFuture<WarmOutcome> renewal = cache.renewAsync(KEY, key -> "renewed").toCompletableFuture();

    assertThat(queued.get()).as("the renewal reserved its ticket and queued the load").isNotNull();
    Thread.sleep(60L);
    cache.invalidate(KEY, InvalidatePolicy.localOnly());
    assertThat(table.getIfPresent(KEY)).isNull();

    // The load now runs with a stamp above the invalidation's: only the superseded mark stops the
    // settlement from rebuilding the entry from the snapshot it reserved.
    queued.get().run();

    assertThat(renewal.get(5, TimeUnit.SECONDS)).isEqualTo(WarmOutcome.SUPERSEDED);
    assertThat(table.getIfPresent(KEY)).as("an invalidated key is never resurrected").isNull();
  }
}
