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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaLoadProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Auxiliary {@link HotKeyCache} contracts: {@link EntryView} derived predicates, cache-only
 * {@code lookup} / {@code lookupAll} reads, race/classification guards, and prewarm scheduler
 * isolation.
 */
@ZetaContractTest
class HotKeyCacheAuxiliarySpecTest {

  private static final String KEY = "users:1";

  @Test
  @DisplayName("EntryView predicates classify fresh, stale, hard-expired, permanent, and typed reads")
  void entryViewPredicates() {
    long now = TimeSource.monotonicMillis();

    EntryView fresh = new EntryView("v", 1L, now + 1_000L, now + 5_000L, false, false);
    assertThat(fresh.isFresh()).isTrue();
    assertThat(fresh.isStale()).isFalse();
    assertThat(fresh.isLive()).isTrue();
    assertThat(fresh.isSoftExpired()).isFalse();
    assertThat(fresh.isHardExpired()).isFalse();
    assertThat(fresh.hasSoftTtl()).isTrue();
    assertThat(fresh.isPermanent()).isFalse();
    assertThat(fresh.remainingSoft()).isPositive();
    assertThat(fresh.remainingHard()).isPositive();
    assertThat(fresh.valueAs(String.class)).isEqualTo("v");
    assertThat(fresh.valueAs(Integer.class)).isNull();
    assertThatThrownBy(() -> fresh.valueAs(null)).isInstanceOf(NullPointerException.class);

    EntryView stale = new EntryView("v", 1L, now - 1L, now + 5_000L, true, false);
    assertThat(stale.isFresh()).isFalse();
    assertThat(stale.isStale()).isTrue();
    assertThat(stale.isLive()).isTrue();
    assertThat(stale.remainingSoft()).isEqualTo(Duration.ZERO);
    assertThat(stale.remainingHard()).isPositive();

    EntryView expired = new EntryView("v", 1L, now - 1L, now - 1L, true, true);
    assertThat(expired.isFresh()).isFalse();
    assertThat(expired.isStale()).isFalse();
    assertThat(expired.isLive()).isFalse();
    assertThat(expired.remainingHard()).isEqualTo(Duration.ZERO);

    EntryView permanent = new EntryView("v", 1L, Long.MAX_VALUE, Long.MAX_VALUE, false, false);
    assertThat(permanent.isPermanent()).isTrue();
    assertThat(permanent.hasSoftTtl()).isFalse();
    assertThat(permanent.isFresh()).isTrue();
    assertThat(permanent.remainingSoft()).isNull();
    assertThat(permanent.remainingHard()).isNull();

    EntryView empty = new EntryView(null, 1L, now + 1_000L, now + 5_000L, false, false);
    assertThat(empty.valueAs(String.class)).isNull();
  }

  @Test
  @DisplayName("lookup and lookupAll count fresh hits and misses, keep stale residents, and evict hard-expired keys")
  void lookupCountsAndNeverLoadsOrRefreshes(VirtualClock clock) {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .build()
    ) {
      assertThat(fixture.cache().getAllPresent(List.of(), true)).isEmpty();
      assertThat(fixture.cache().stats().hitCount()).isZero();
      assertThat(fixture.cache().stats().missCount()).isZero();

      fixture.cache().put("fresh-b", "vb", 300_000L, 300_000L, false, false);
      fixture.cache().put("fresh-a", "va", 300_000L, 300_000L, false, false);
      fixture.cache().put("stale", "vs", 300_000L, 1_000L, false, false);
      fixture.cache().put("expired", "ve", 1_000L, -1L, false, false);
      clock.advance(Duration.ofSeconds(60));

      assertThat(fixture.cache().<String>getIfPresent("fresh-a", true)).isEqualTo("va");
      assertThat(fixture.cache().<Object>getIfPresent("stale", true)).isNull();
      assertThat(fixture.cache().<Object>getIfPresent("expired", true)).isNull();
      assertThat(fixture.cache().<Object>getIfPresent("absent", true)).isNull();
      assertThat(fixture.cache().<String>peek("stale")).isEqualTo("vs");
      assertThat(fixture.rawCache().getIfPresent("expired")).isNull();
      assertThat(fixture.cache().stats().hitCount()).isEqualTo(1L);
      assertThat(fixture.cache().stats().missCount()).isEqualTo(3L);

      fixture.cache().put("expired2", "ve2", 1_000L, -1L, false, false);
      clock.advance(Duration.ofSeconds(60));
      Map<String, String> batch = fixture
        .cache()
        .getAllPresent(List.of("fresh-b", "stale", "fresh-a", "expired2", "absent"), true);
      assertThat(batch).containsExactly(Map.entry("fresh-b", "vb"), Map.entry("fresh-a", "va"));
      assertThat(fixture.rawCache().getIfPresent("expired2")).isNull();
      assertThat(fixture.cache().stats().hitCount()).isEqualTo(3L);
      assertThat(fixture.cache().stats().missCount()).isEqualTo(6L);
      assertThat(fixture.syncSink().count()).isZero();
    }
  }

  @Test
  @DisplayName("lookup records the caller's report flag only on served hits and never touches SingleFlight")
  void lookupReportFlagAppliesOnlyToServedHits() {
    Cache<String, CacheEntry> table = Caffeine.newBuilder().maximumSize(16).build();
    ZetaCacheProperties props = new ZetaCacheProperties();
    EntryLifecycle lifecycle = new EntryLifecycle(table, props);
    SingleFlight singleFlight = mock(SingleFlight.class);
    AccessCounter counter = mock(AccessCounter.class);
    HotKeyCache cache = new HotKeyCache(
      table,
      singleFlight,
      lifecycle,
      new DefaultBackgroundRefresher(
        table,
        new BackgroundReloader(Runnable::run, Runnable::run, new ZetaLoadProperties().refreshTimeoutMillis(), null),
        lifecycle,
        4
      ),
      counter,
      new BroadcastBuffer(mock(ScheduledExecutorService.class), null, 500L, null),
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      null
    );
    cache.put("k", "v", 300_000L, 30_000L, false, false);
    clearInvocations(singleFlight);

    assertThat(cache.<String>getIfPresent("k", false)).isEqualTo("v");
    assertThat(cache.<String>getIfPresent("k", true)).isEqualTo("v");
    assertThat(cache.<Object>getIfPresent("absent", true)).isNull();

    verify(counter).record("k", false);
    verify(counter).record("k", true);
    verify(counter, never()).record(eq("absent"), anyBoolean());
    verifyNoInteractions(singleFlight);
  }

  @Test
  @DisplayName("peeks never feed Caffeine stats, interrupted loads fail, and broken isCacheable isolates keys")
  void raceAndClassificationGuards() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().put(KEY, "v", 60_000L, 0L, false, false);
      long hitsBefore = fixture.rawCache().stats().hitCount();
      long missesBefore = fixture.rawCache().stats().missCount();

      assertThat(fixture.cache().<String>peek(KEY)).isEqualTo("v");
      assertThat(fixture.cache().peekEntry(KEY)).isNotNull();
      assertThat(fixture.cache().peekAll(List.of(KEY))).containsEntry(KEY, "v");
      assertThat(fixture.cache().peekAllEntries(List.of(KEY))).containsKey(KEY);
      assertThat(fixture.rawCache().stats().hitCount()).isEqualTo(hitsBefore);
      assertThat(fixture.rawCache().stats().missCount()).isEqualTo(missesBefore);
      assertThat(fixture.rawCache().stats().requestCount()).isZero();

      CacheLoader<String> interrupted = key -> {
        throw new RuntimeException(new InterruptedException("load cancelled"));
      };
      assertThatThrownBy(() ->
        fixture.cache().get("int-key", interrupted, GetPolicy.defaults().returnStale())
      ).hasCauseInstanceOf(InterruptedException.class);
      assertThat(fixture.rawCache().getIfPresent("int-key")).isNull();

      CacheLoader<String> brokenSingle = CacheLoader.admitting(
        key -> "v",
        (key, value) -> {
          throw new IllegalStateException("broken predicate");
        }
      );
      assertThat(fixture.cache().get("broken-single", brokenSingle, GetPolicy.defaults())).isEqualTo("v");
      assertThat(fixture.rawCache().getIfPresent("broken-single")).isNull();

      fixture.cache().put("b1", "old-1", 60_000L, 0L, false, false);
      fixture.cache().put("b2", "old-2", 60_000L, 0L, false, false);
      List<String> reloaded = new CopyOnWriteArrayList<>();
      BatchCacheLoader<String> brokenBatch = new BatchCacheLoader<>() {
        @Override
        public Map<String, String> loadBatch(Set<String> keys) {
          reloaded.addAll(keys);
          Map<String, String> out = new LinkedHashMap<>();
          keys.forEach(key -> out.put(key, "new-" + key));
          return out;
        }

        @Override
        public boolean isCacheable(String key, String value) {
          if (key.equals("b1")) {
            throw new IllegalStateException("broken predicate");
          }
          return true;
        }
      };
      fixture
        .cache()
        .refreshAll(List.of("b1", "b2"), brokenBatch, RefreshPolicy.defaults(), key -> Ttl.fromMillis(60_000L, 0L));
      assertThat(reloaded).containsExactly("b1", "b2");
      assertThat(fixture.rawCache().getIfPresent("b1").value()).isEqualTo("old-1");
      assertThat(fixture.rawCache().getIfPresent("b2").value()).isEqualTo("new-b2");
    }
  }

  @Test
  @DisplayName("invalidation voids an in-flight renewal ticket even after its snapshot crosses the hard deadline")
  void invalidationVoidsAnInFlightRenewal(VirtualClock clock) throws Exception {
    try (
      RecordingExecutor manual = RecordingExecutor.manual();
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .executor(manual)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .build()
    ) {
      fixture.cache().put(KEY, "old", 30L, 0L, false, false);
      CompletableFuture<WarmOutcome> renewal = fixture
        .cache()
        .renewAsync(KEY, key -> "renewed")
        .toCompletableFuture();
      assertThat(manual.pendingCount()).isEqualTo(1);

      clock.advance(Duration.ofMillis(60));
      fixture.cache().invalidate(KEY, InvalidatePolicy.localOnly());
      assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();

      manual.runAll();

      assertThat(renewal.get(5, TimeUnit.SECONDS)).isEqualTo(WarmOutcome.SUPERSEDED);
      assertThat(fixture.rawCache().getIfPresent(KEY)).isNull();
    }
  }

  @Test
  @DisplayName("a settled prewarm is not offered to the renewal scheduler")
  void settledPrewarmIsNotOfferedToRenewalScheduler() throws Exception {
    WarmScheduler warmScheduler = mock(WarmScheduler.class);
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().setWarmScheduler(warmScheduler);

      WarmOutcome outcome = fixture
        .cache()
        .warmAsync("warm-key", key -> "warm", 60_000L, 0L)
        .toCompletableFuture()
        .get(5, TimeUnit.SECONDS);

      assertThat(outcome).isEqualTo(WarmOutcome.STORED);
      assertThat(fixture.rawCache().getIfPresent("warm-key")).isNotNull();
      verify(warmScheduler, never()).scheduleIfEligible(anyString(), any(CacheEntry.class), any());
    }
  }

  @Test
  @DisplayName("getAllAsync triggers async batch soft refresh for stale hits and closes retry window on failure")
  void getAllAsyncBatchSoftRefreshHitAndFailure(VirtualClock clock) throws Exception {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .build()
    ) {
      fixture.cache().put("ab:1", "old-1", 60_000L, 1_000L, false, false);
      fixture.cache().put("ab:2", "old-2", 60_000L, 1_000L, false, false);
      clock.advanceMono(Duration.ofSeconds(2));

      CompletableFuture<Map<String, String>> pending = new CompletableFuture<>();
      Map<String, String> served = fixture
        .cache()
        .getAllAsync(List.of("ab:1", "ab:2"), keys -> pending, GetPolicy.defaults())
        .toCompletableFuture()
        .get(5, TimeUnit.SECONDS);
      assertThat(served).containsEntry("ab:1", "old-1").containsEntry("ab:2", "old-2");

      pending.complete(Map.of("ab:1", "new-1"));
      assertThat(fixture.rawCache().getIfPresent("ab:1").value()).isEqualTo("new-1");
      assertThat(fixture.rawCache().getIfPresent("ab:2").getSoftExpireAtMs()).isEqualTo(
        fixture.rawCache().getIfPresent("ab:2").getHardExpireAtMs()
      );

      fixture.cache().put("ab:3", "old-3", 60_000L, 1_000L, false, false);
      clock.advanceMono(Duration.ofSeconds(2));
      Map<String, String> failedServed = fixture
        .cache()
        .<String>getAllAsync(
          List.of("ab:3"),
          keys -> CompletableFuture.<Map<String, String>>failedFuture(new IllegalStateException("async down")),
          GetPolicy.defaults()
        )
        .toCompletableFuture()
        .get(5, TimeUnit.SECONDS);
      assertThat(failedServed).containsEntry("ab:3", "old-3");
      assertThat(fixture.rawCache().getIfPresent("ab:3").getSoftExpireAtMs()).isEqualTo(
        fixture.rawCache().getIfPresent("ab:3").getHardExpireAtMs()
      );

      fixture.cache().put("ab:4", "old-4", 60_000L, 1_000L, false, false);
      clock.advanceMono(Duration.ofSeconds(2));
      Map<String, String> thrownServed = fixture
        .cache()
        .<String>getAllAsync(
          List.of("ab:4"),
          keys -> {
            throw new IllegalStateException("sync throw");
          },
          GetPolicy.defaults()
        )
        .toCompletableFuture()
        .get(5, TimeUnit.SECONDS);
      assertThat(thrownServed).containsEntry("ab:4", "old-4");
      assertThat(fixture.rawCache().getIfPresent("ab:4").getSoftExpireAtMs()).isEqualTo(
        fixture.rawCache().getIfPresent("ab:4").getHardExpireAtMs()
      );
    }
  }
}
