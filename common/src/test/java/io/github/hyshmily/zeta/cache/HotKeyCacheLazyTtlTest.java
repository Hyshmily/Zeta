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
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.StalePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The {@link GetPolicy} lazy-TTL contract at the engine: a declared TTL supplier is evaluated at
 * most once per call, and only when this call creates an entry. A load that returns nothing, is
 * vetoed, or is served to a follower that never runs the loader must not pay for it — and a failure
 * inside it must not pre-empt the degraded stale answer.
 */
class HotKeyCacheLazyTtlTest {

  private HotKeyCache cache;
  private Cache<String, CacheEntry> l1;
  private ExecutorService flightExecutor;
  private ScheduledExecutorService scheduler;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    when(detector.contains(anyString())).thenReturn(false);
    l1 = Caffeine.newBuilder().maximumSize(100).build();
    flightExecutor = Executors.newCachedThreadPool();
    scheduler = Executors.newSingleThreadScheduledExecutor();
    TestSingleFlight singleFlight = new TestSingleFlight(
      1000,
      5,
      5,
      flightExecutor,
      new CircuitBreakerRegistry(new ZetaProperties.CircuitBreaker(), 64, null)
    );
    ZetaProperties props = new ZetaProperties();
    EntryLifecycle lifecycle = new EntryLifecycle(l1, props);
    cache = new HotKeyCache(
      l1,
      singleFlight,
      lifecycle,
      new DefaultBackgroundRefresher(
        l1,
        new BackgroundReloader(Runnable::run, Runnable::run, props.getRefreshTimeoutMs(), null),
        lifecycle,
        10
      ),
      new AccessCounter(detector, null, scheduler, 50L, AccessCounter.DEFAULT_DETECTOR_INTERVAL_MS),
      new BroadcastBuffer(scheduler, null, 500, null),
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS)
    );
  }

  @AfterEach
  void tearDown() {
    flightExecutor.shutdownNow();
    scheduler.shutdownNow();
  }

  private static GetPolicy policy(AtomicInteger evaluations, boolean callerRunsLoader) {
    return new GetPolicy(
      () -> {
        evaluations.incrementAndGet();
        return 60_000L;
      },
      () -> 0L,
      StalePolicy.SOFT_REFRESH,
      true,
      callerRunsLoader
    );
  }

  @Test
  @DisplayName("a load that yields no value evaluates no TTL")
  void emptyLoadEvaluatesNoTtl() {
    AtomicInteger evaluations = new AtomicInteger();

    String value = cache.get("absent", (CacheLoader<String, String>) key -> null, policy(evaluations, true));

    assertThat(value).isNull();
    assertThat(l1.getIfPresent("absent")).isNull();
    assertThat(evaluations).as("no entry is created, so the TTL declaration is never read").hasValue(0);
  }

  @Test
  @DisplayName("a vetoed value evaluates no TTL")
  void vetoedLoadEvaluatesNoTtl() {
    AtomicInteger evaluations = new AtomicInteger();
    CacheLoader<String, String> vetoing = new CacheLoader<>() {
      @Override
      public @Nullable String load(String key) {
        return "v";
      }

      @Override
      public boolean isCacheable(String key, String value) {
        return false;
      }
    };

    assertThat(cache.get("vetoed", vetoing, policy(evaluations, true))).isEqualTo("v");

    assertThat(l1.getIfPresent("vetoed")).isNull();
    assertThat(evaluations).as("admission precedes the TTL resolution").hasValue(0);
  }

  @Test
  @DisplayName("a stored miss evaluates the TTL exactly once and carries it into the entry")
  void storedLoadEvaluatesTheTtlOnce() {
    AtomicInteger evaluations = new AtomicInteger();

    assertThat(cache.get("hit", (CacheLoader<String, String>) key -> "v", policy(evaluations, true))).isEqualTo("v");

    assertThat(evaluations).hasValue(1);
    CacheEntry stored = l1.getIfPresent("hit");
    assertThat(stored).isNotNull();
    assertThat(stored.getHardTtlMs()).isEqualTo(60_000L);
  }

  @Test
  @DisplayName("a follower that waits on another call's load evaluates no TTL")
  void followerEvaluatesNoTtl() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    CacheLoader<String, String> loader = new CacheLoader<>() {
      @Override
      public @Nullable String load(String key) {
        started.countDown();
        try {
          release.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return "v";
      }
    };
    AtomicInteger leaderEvaluations = new AtomicInteger();
    AtomicInteger followerEvaluations = new AtomicInteger();

    ExecutorService callers = Executors.newFixedThreadPool(2);
    try {
      Future<String> leader = callers.submit(() -> cache.get("shared", loader, policy(leaderEvaluations, false)));
      assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

      Future<String> follower = callers.submit(() -> cache.get("shared", loader, policy(followerEvaluations, false)));
      // The follower is inside get() and blocked on the in-flight load; its own declaration is not
      // consumed while it waits because it will never create the entry.
      Thread.sleep(50L);
      assertThat(followerEvaluations).as("a follower resolves no TTL before joining the flight").hasValue(0);

      release.countDown();
      assertThat(leader.get(5, TimeUnit.SECONDS)).isEqualTo("v");
      assertThat(follower.get(5, TimeUnit.SECONDS)).isEqualTo("v");
      assertThat(leaderEvaluations).hasValue(1);
      assertThat(followerEvaluations).hasValue(0);
    } finally {
      callers.shutdownNow();
    }
  }
}
