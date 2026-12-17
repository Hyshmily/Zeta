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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Pins that a prewarm store is not handed to the renewal scheduler. */
class HotKeyCacheWarmTest {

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
  void aSettledPrewarmIsNotOfferedToTheRenewalScheduler() throws Exception {
    WarmScheduler warmScheduler = mock(WarmScheduler.class);
    cache.setWarmScheduler(warmScheduler);
    CacheLoader<String, Object> loader = key -> "warm";

    WarmOutcome outcome = cache
      .warmAsync("warm-key", loader, 60_000L, 0L)
      .toCompletableFuture()
      .get(5, TimeUnit.SECONDS);

    assertThat(outcome).isEqualTo(WarmOutcome.STORED);
    assertThat(table.getIfPresent("warm-key")).isNotNull();
    verify(warmScheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any());
  }
}
