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
package io.github.hyshmily.zeta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.BroadcastBuffer;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.StalePolicy;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

/** Tests non-blocking {@link Zeta.Async} reads, coalescing, soft refresh, batching, refresh, and timeout offload. */
@ZetaUnitTest
@ResourceLock(ZetaLocks.TIME_SOURCE)
class ZetaAsyncFacadeTest {

  @Test
  void validatesBoundariesOnAsyncVerbs() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      Zeta.Async async = fixture.zeta().async();
      assertThatThrownBy(() -> async.get(" ", () -> CompletableFuture.completedFuture("v"))).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> async.get("k", null)).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() ->
        async.getAll(List.of("ok", ""), keys -> CompletableFuture.completedFuture(Map.of()))
      ).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> async.getAll(List.of("ok"), null)).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> async.refresh("", () -> CompletableFuture.completedFuture("v"))).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> async.refresh("k", null)).isInstanceOf(NullPointerException.class);
    }
  }

  @Test
  void freshHitCompletesImmediatelyAndNullIsNeverCached() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      Zeta zeta = fixture.zeta();
      AtomicInteger calls = new AtomicInteger();

      CompletionStage<String> empty = zeta
        .async()
        .get("empty:1", () -> {
          calls.incrementAndGet();
          return CompletableFuture.completedFuture(null);
        });
      assertThat(empty.toCompletableFuture().join()).isNull();
      assertThat(zeta.<String>peek("empty:1")).isNull();

      zeta.put("hit:1", "cached", PutPolicy.localOnly());
      CompletionStage<String> hit = zeta
        .async()
        .get("hit:1", () -> {
          calls.incrementAndGet();
          return CompletableFuture.completedFuture("other");
        });
      assertThat(hit.toCompletableFuture()).isDone();
      assertThat(hit.toCompletableFuture().join()).isEqualTo("cached");
      assertThat(calls).hasValue(1);
    }
  }

  @Test
  void asyncAndSyncReadsCoalesceThroughSharedSingleFlight() throws Exception {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      Zeta zeta = fixture.zeta();
      AtomicInteger loads = new AtomicInteger();
      CompletableFuture<String> deferred = new CompletableFuture<>();

      CompletionStage<String> asyncFirst = zeta
        .async()
        .get("shared:1", () -> {
          loads.incrementAndGet();
          return deferred;
        });
      CompletionStage<String> asyncSecond = zeta
        .async()
        .get("shared:1", () -> {
          loads.incrementAndGet();
          return CompletableFuture.completedFuture("second");
        });

      ExecutorService syncCaller = Executors.newSingleThreadExecutor(new ZetaThreadFactory("sync-join"));
      try {
        AtomicReference<Thread> syncThread = new AtomicReference<>();
        Future<String> syncResult = syncCaller.submit(() -> {
          syncThread.set(Thread.currentThread());
          return zeta.get("shared:1", () -> {
            loads.incrementAndGet();
            return "sync";
          });
        });
        // Complete only once the sync caller is parked on the in-flight flight. Completing earlier
        // lets the flight settle and leave SingleFlight before the sync read arrives, so a fresh
        // leader legitimately loads "sync".
        Await.until(() -> isParked(syncThread.get()));
        deferred.complete("shared-value");

        assertThat(asyncFirst.toCompletableFuture().get(5, TimeUnit.SECONDS)).isEqualTo("shared-value");
        assertThat(asyncSecond.toCompletableFuture().get(5, TimeUnit.SECONDS)).isEqualTo("shared-value");
        assertThat(syncResult.get(5, TimeUnit.SECONDS)).isEqualTo("shared-value");
        assertThat(loads).hasValue(1);
      } finally {
        syncCaller.shutdownNow();
      }
    }
  }

  private static boolean isParked(Thread thread) {
    if (thread == null) {
      return false;
    }
    Thread.State state = thread.getState();
    return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING;
  }

  @Test
  void softExpiredHitReturnsStaleImmediatelyAndRefreshesWithoutExtendingHardDeadline() {
    try (
      ZetaTestClock clock = ZetaTestClock.fixed();
      ZetaFixture fixture = ZetaFixture.builder()
        .cacheProperties(p -> p.setTtlJitter(0.0))
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      zeta.put(
        "soft:1",
        "stale",
        PutPolicy.localOnly().withHardTtl(Duration.ofSeconds(10)).withSoftTtl(Duration.ofSeconds(2))
      );
      EntryView before = zeta.peekEntry("soft:1");
      assertThat(before).isNotNull();

      clock.advance(Duration.ofSeconds(3));
      CompletableFuture<String> refresh = new CompletableFuture<>();
      CompletionStage<String> result = zeta.async().get("soft:1", () -> refresh, GetPolicy.defaults());
      assertThat(result.toCompletableFuture()).isDone();
      assertThat(result.toCompletableFuture().join()).isEqualTo("stale");

      refresh.complete("fresh");
      EntryView after = zeta.peekEntry("soft:1");
      assertThat(after).isNotNull();
      assertThat(after.value()).isEqualTo("fresh");
      assertThat(after.remainingHard()).isEqualTo(before.remainingHard());
    }
  }

  @Test
  void getAllBatchesMissesByShardAndMergesHits() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      Zeta zeta = fixture.zeta();
      zeta.put("a:1", "cached-1", PutPolicy.localOnly());
      AtomicInteger calls = new AtomicInteger();

      CompletionStage<Map<String, String>> stage = zeta
        .async()
        .getAll(
          List.of("a:1", "a:2", "a:3"),
          keys -> {
            calls.incrementAndGet();
            assertThat(keys).containsExactlyInAnyOrder("a:2", "a:3");
            return CompletableFuture.completedFuture(Map.of("a:2", "v2"));
          },
          GetPolicy.defaults().withStalePolicy(StalePolicy.RETURN)
        );

      assertThat(stage.toCompletableFuture().join()).containsEntry("a:1", "cached-1").containsEntry("a:2", "v2");
      assertThat(stage.toCompletableFuture().join()).doesNotContainKey("a:3");
      assertThat(calls).hasValue(1);
    }
  }

  @Test
  void refreshPreservesDeclaredTtlsAndSkipsNull() {
    try (
      ZetaTestClock clock = ZetaTestClock.fixed();
      ZetaFixture fixture = ZetaFixture.builder()
        .cacheProperties(p -> p.setTtlJitter(0.0))
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      zeta.put(
        "ref:1",
        "v1",
        PutPolicy.localOnly().withHardTtl(Duration.ofSeconds(30)).withSoftTtl(Duration.ofSeconds(5))
      );
      clock.advance(Duration.ofSeconds(2));

      assertThat(
        zeta
          .async()
          .refresh("ref:1", () -> CompletableFuture.completedFuture(null))
          .toCompletableFuture()
          .join()
      ).isNull();
      assertThat(zeta.<String>peek("ref:1")).isEqualTo("v1");

      String updated = zeta
        .async()
        .refresh("ref:1", () -> CompletableFuture.completedFuture("v2"), RefreshPolicy.synced())
        .toCompletableFuture()
        .join();
      fixture.drainTasks();
      assertThat(updated).isEqualTo("v2");
      assertThat(zeta.<String>peek("ref:1")).isEqualTo("v2");
      assertThat(zeta.peekEntry("ref:1").remainingHard()).isEqualTo(Duration.ofSeconds(30));
      assertThat(fixture.syncSink().frames()).isNotEmpty();
    }
  }

  @Test
  void timeoutSettlesOffJdkDelayerThread() throws Exception {
    ExecutorService settlement = Executors.newSingleThreadExecutor(new ZetaThreadFactory("zeta-test-settle"));
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
    ZetaCacheProperties cacheProps = new ZetaCacheProperties();
    Cache<String, CacheEntry> raw = Caffeine.newBuilder().recordStats().build();
    EntryLifecycle lifecycle = new EntryLifecycle(raw, cacheProps);
    KeyPolicyStore policies = new KeyPolicyStore(cacheProps, new ZetaWarmProperties());
    CircuitBreakerRegistry breakers = new CircuitBreakerRegistry(new ZetaCircuitBreakerProperties(), 4, policies);
    SingleFlight sf = new SingleFlight(16, 1_500L, 40L, settlement, settlement, breakers);
    BackgroundReloader reloader = new BackgroundReloader(settlement, settlement, 200L, breakers);
    DefaultBackgroundRefresher refresher = new DefaultBackgroundRefresher(raw, reloader, lifecycle, 4);
    AccessCounter counter = new AccessCounter(
      new HotKeyDetector(new HeavyKeeper(16, 64, 2, 0.92d, 1, 8, 2, true)),
      null,
      scheduler,
      50L,
      500L
    );
    BroadcastBuffer buffer = new BroadcastBuffer(scheduler, null, 50L, settlement);
    HotKeyCache engine = new HotKeyCache(
      raw,
      sf,
      lifecycle,
      refresher,
      counter,
      buffer,
      new MonotonicStampClock(1L, 5_000L),
      policies::resolveTtl
    );
    try {
      AtomicReference<String> callbackThread = new AtomicReference<>();
      CountDownLatch done = new CountDownLatch(1);
      CompletableFuture<String> never = new CompletableFuture<>();
      CompletionStage<String> stage = engine
        .getAsync("timeout:1", () -> never, GetPolicy.defaults())
        .whenComplete((v, err) -> {
          callbackThread.set(Thread.currentThread().getName());
          done.countDown();
        });

      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThatThrownBy(() -> stage.toCompletableFuture().get(1, TimeUnit.SECONDS))
        .hasCauseInstanceOf(ZetaSuppressedException.class)
        .satisfies(ex ->
          assertThat(((ZetaSuppressedException) ex.getCause()).reason()).isEqualTo(
            ZetaSuppressedException.Reason.TIMEOUT
          )
        );
      assertThat(callbackThread.get()).startsWith("zeta-test-settle-");
    } finally {
      sf.close();
      breakers.close();
      buffer.destroy();
      counter.destroy();
      scheduler.shutdownNow();
      settlement.shutdownNow();
    }
  }
}
