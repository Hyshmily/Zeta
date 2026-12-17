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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BatchCacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Batch renewal: one source call per shard, both windows re-armed, absent keys never requested. */
class HotKeyCacheRenewBatchTest {

  private HotKeyCache cache;
  private Cache<String, CacheEntry> table;
  private ExecutorService flightExecutor;
  private ScheduledExecutorService scheduler;

  @BeforeEach
  void setUp() {
    ZetaProperties properties = new ZetaProperties();
    HotKeyDetector detector = mock(HotKeyDetector.class);
    when(detector.contains(anyString())).thenReturn(false);
    table = Caffeine.newBuilder().maximumSize(100).build();
    flightExecutor = Executors.newCachedThreadPool();
    scheduler = Executors.newSingleThreadScheduledExecutor();
    EntryLifecycle lifecycle = new EntryLifecycle(table, properties);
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
        new BackgroundReloader(Runnable::run, Runnable::run, properties.getRefreshTimeoutMs(), null),
        lifecycle,
        10
      ),
      new AccessCounter(detector, null, scheduler, 50L, AccessCounter.DEFAULT_DETECTOR_INTERVAL_MS),
      new BroadcastBuffer(scheduler, null, 500, null),
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      null
    );
  }

  @AfterEach
  void tearDown() {
    flightExecutor.shutdownNow();
    scheduler.shutdownNow();
  }

  @Test
  @DisplayName("a batch renewal reloads every resident key in one source call and re-arms both windows")
  void renewBatchReloadsResidentsInOneCall() throws Exception {
    cache.putLocal("users:1", "v1", 60_000L, 30L);
    cache.putLocal("users:2", "v2", 60_000L, 30L);
    Thread.sleep(60L);
    assertThat(table.getIfPresent("users:1").getSoftExpireAtMs())
      .as("the soft window is closed before the renewal")
      .isLessThanOrEqualTo(TimeSource.monotonicMillis());

    AtomicInteger calls = new AtomicInteger();
    List<Set<String>> requested = new CopyOnWriteArrayList<>();
    BatchCacheLoader<String, String> loader = keys -> {
      calls.incrementAndGet();
      requested.add(Set.copyOf(keys));
      Map<String, String> loaded = new HashMap<>();
      for (String key : keys) {
        loaded.put(key, "renewed-" + key);
      }
      return loaded;
    };

    Map<String, WarmOutcome> outcomes = cache
      .renewBatchAsync(List.of("users:1", "users:2"), loader)
      .toCompletableFuture()
      .get(5, TimeUnit.SECONDS);

    assertThat(outcomes).containsExactly(
      Map.entry("users:1", WarmOutcome.STORED),
      Map.entry("users:2", WarmOutcome.STORED)
    );
    assertThat(calls).as("one source call for the shard").hasValue(1);
    assertThat(requested.get(0)).containsExactlyInAnyOrder("users:1", "users:2");
    CacheEntry renewed = table.getIfPresent("users:1");
    assertThat(renewed.getValue()).isEqualTo("renewed-users:1");
    assertThat(renewed.getHardTtlMs()).as("the declared hard lifetime is preserved").isEqualTo(60_000L);
    assertThat(renewed.getSoftExpireAtMs())
      .as("the renewal re-mints the soft window from the entry's own declared duration")
      .isGreaterThan(TimeSource.monotonicMillis());
  }

  @Test
  @DisplayName("an absent key answers ABSENT_OR_EXPIRED and is never requested from the source")
  void renewBatchSkipsAbsentKeysWithoutAsking() throws Exception {
    cache.putLocal("users:1", "v1", 60_000L, 1_000L);

    Set<String> seen = new HashSet<>();
    BatchCacheLoader<String, String> loader = keys -> {
      seen.addAll(keys);
      Map<String, String> loaded = new HashMap<>();
      for (String key : keys) {
        loaded.put(key, "renewed-" + key);
      }
      return loaded;
    };

    Map<String, WarmOutcome> outcomes = cache
      .renewBatchAsync(List.of("users:1", "users:missing"), loader)
      .toCompletableFuture()
      .get(5, TimeUnit.SECONDS);

    assertThat(outcomes).containsEntry("users:1", WarmOutcome.STORED);
    assertThat(outcomes).containsEntry("users:missing", WarmOutcome.ABSENT_OR_EXPIRED);
    assertThat(seen).as("a renewal replaces residents, it never resurrects a key").containsExactly("users:1");
    assertThat(table.getIfPresent("users:missing")).isNull();
  }

  @Test
  @DisplayName("an empty batch spends no source call and answers an empty map")
  void renewBatchOfNothingIsANoOp() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    BatchCacheLoader<String, String> loader = keys -> {
      calls.incrementAndGet();
      return new LinkedHashMap<>();
    };

    Map<String, WarmOutcome> outcomes = cache
      .renewBatchAsync(List.of(), loader)
      .toCompletableFuture()
      .get(5, TimeUnit.SECONDS);

    assertThat(outcomes).isEmpty();
    assertThat(calls).hasValue(0);
  }

  @Test
  @DisplayName("a value the loader declines leaves the resident untouched")
  void renewBatchHonoursTheAdmissionRule() throws Exception {
    cache.putLocal("users:1", "v1", 60_000L, 1_000L);
    List<String> reloaded = new ArrayList<>();

    BatchCacheLoader<String, String> loader = new BatchCacheLoader<>() {
      @Override
      public Map<String, String> loadBatch(Set<String> keys) {
        reloaded.addAll(keys);
        Map<String, String> loaded = new HashMap<>();
        for (String key : keys) {
          loaded.put(key, "renewed-" + key);
        }
        return loaded;
      }

      @Override
      public boolean isCacheable(String key, String value) {
        return false;
      }
    };

    Map<String, WarmOutcome> outcomes = cache
      .renewBatchAsync(List.of("users:1"), loader)
      .toCompletableFuture()
      .get(5, TimeUnit.SECONDS);

    assertThat(reloaded).containsExactly("users:1");
    assertThat(outcomes).containsEntry("users:1", WarmOutcome.DECLINED);
    assertThat(table.getIfPresent("users:1").getValue()).isEqualTo("v1");
  }
}
