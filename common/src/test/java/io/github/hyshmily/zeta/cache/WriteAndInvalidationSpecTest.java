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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaLoadProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncListener;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.local.Batch;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.testkit.RecordingSyncSink;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Local invalidation, refused-mutation tail suppression, clear sweep accounting, and facade
 * read/write/refresh/prefix-clear verbs.
 */
@ZetaContractTest
class WriteAndInvalidationSpecTest {

  private static final String KEY = "users:u-1";

  private static CacheEntry entry(String value, long version) {
    return CacheEntry.create(value, version, 300_000L, Long.MAX_VALUE, 30_000L, Long.MAX_VALUE);
  }

  private static StampClock clockAt(long start) {
    AtomicLong seq = new AtomicLong(start - 1L);
    return new StampClock() {
      @Override
      public long nextStamp() {
        return seq.incrementAndGet();
      }

      @Override
      public long nextStamps(int count) {
        return seq.addAndGet(count) - count + 1L;
      }

      @Override
      public boolean observe(long stamp) {
        if (stamp <= 0L || stamp == Long.MAX_VALUE) {
          return false;
        }
        seq.accumulateAndGet(stamp, Math::max);
        return true;
      }

      @Override
      public long skewMillis() {
        return 0L;
      }
    };
  }

  @Test
  @DisplayName("get -> invalidate -> get reloads from the source")
  void invalidateThenReadReloads() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      GetPolicy options = GetPolicy.defaults();
      AtomicInteger reads = new AtomicInteger();

      assertThat(fixture.cache().get("k", () -> "v" + reads.incrementAndGet(), options)).isEqualTo("v1");
      fixture.cache().invalidate("k", InvalidatePolicy.localOnly());
      assertThat(fixture.cache().get("k", () -> "v" + reads.incrementAndGet(), options)).isEqualTo("v2");
      assertThat(reads).hasValue(2);
    }
  }

  @Test
  @DisplayName("putThrough refused by a same-stamp tombstone does not retire the dedup entry")
  void refusedPutThroughDoesNotTouchDedup() {
    Cache<String, CacheEntry> table = Caffeine.newBuilder().maximumSize(16).build();
    ZetaCacheProperties props = new ZetaCacheProperties();
    EntryLifecycle lifecycle = new EntryLifecycle(table, props);
    SingleFlight singleFlight = mock(SingleFlight.class);
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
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
      mock(AccessCounter.class),
      new BroadcastBuffer(scheduler, null, 500L, null),
      clockAt(7L),
      null
    );

    table.put("k", entry("resident", 7L));
    lifecycle.recordInvalidation("k", 7L);

    cache.put("k", "refused", 0L, 0L, false, false);

    assertThat(table.getIfPresent("k").value()).isEqualTo("resident");
    verify(singleFlight, never()).invalidate(anyString());
  }

  @Test
  @DisplayName("a load fill refused by a same-version resident does not re-arm renewal")
  void refusedLoadFillDoesNotRearmRenewal() {
    WarmScheduler warmScheduler = mock(WarmScheduler.class);
    try (ZetaFixture fixture = ZetaFixture.builder().stampClock(clockAt(7L)).build()) {
      fixture.cache().setWarmScheduler(warmScheduler);

      String served = fixture
        .cache()
        .get(
          "k",
          () -> {
            fixture.rawCache().put("k", entry("raced", 7L));
            return "loaded";
          },
          GetPolicy.defaults().noReport()
        );

      assertThat(served).isEqualTo("loaded");
      assertThat(fixture.rawCache().getIfPresent("k").value()).isEqualTo("raced");
      verify(warmScheduler, never()).scheduleIfEligible(anyString(), any(), any());
    }
  }

  @Test
  @DisplayName("afterClear counts live removals only, skipping hard-expired and newer residents")
  void clearAllCountsLiveRemovalsOnly() {
    Cache<String, CacheEntry> table = Caffeine.newBuilder().maximumSize(16).build();
    EntryLifecycle lifecycle = new EntryLifecycle(table, new ZetaCacheProperties());
    table.put("live", entry("v", 1L));
    table.put("expired", CacheEntry.create("v", 1L, 1_000L, TimeSource.monotonicMillis() - 1L, 0L, Long.MAX_VALUE));
    table.put("newer", entry("v", 90L));

    List<Integer> affected = new ArrayList<>();
    SyncListener hook = new SyncListener() {
      @Override
      public void afterClear(List<SyncEvent> clears, int affectedEntries) {
        affected.add(affectedEntries);
      }
    };
    SyncContext context = new SyncContext(
      table,
      lifecycle,
      List.of(hook),
      null,
      Runnable::run,
      Runnable::run,
      new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, null),
      null,
      null,
      null,
      null,
      new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties())
    );

    context.apply(new Batch.Clear(List.of(new SyncEvent(null, SyncType.INVALIDATE_ALL, 50L, 0L))), new SyncPolicy() {});

    assertThat(affected).containsExactly(1);
    assertThat(table.asMap()).containsOnlyKeys("newer");
  }

  @Test
  @DisplayName("facade refresh uses registered pattern loader and fails loudly when none is declared")
  void facadeRefreshPatternLoaderContract() {
    AtomicInteger reloads = new AtomicInteger();
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .policies(registry -> {
          registry.pattern("users:*", rule ->
            rule.loader(key -> {
              reloads.incrementAndGet();
              return "fresh";
            })
          );
          registry.pattern("plain:*", rule -> rule.hardTtl(Duration.ofMinutes(1)));
        })
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      fixture.cache().put(KEY, "old", 0L, 0L, false, false);

      zeta.refresh(KEY);
      assertThat(reloads).hasValue(1);
      assertThat(fixture.cache().<String>peek(KEY)).isEqualTo("fresh");

      assertThatThrownBy(() -> zeta.refresh("plain:1"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("no pattern declares a background loader for key 'plain:1'");
    }
  }

  @Test
  @DisplayName("facade refreshAll runs one batch call, honors admission, and broadcasts only admitted keys")
  void facadeRefreshAllBatchLoader() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      Zeta zeta = fixture.zeta();
      fixture.cache().put("a", "old-a", 0L, 0L, false, false);
      fixture.cache().put("b", "old-b", 0L, 0L, false, false);
      fixture.cache().put("c", "old-c", 0L, 0L, false, false);
      AtomicInteger calls = new AtomicInteger();
      BatchCacheLoader<String> loader = BatchCacheLoader.admitting(
        keys -> {
          calls.incrementAndGet();
          return Map.of("a", "new-a", "b", "skip-b");
        },
        (key, value) -> !"skip-b".equals(value)
      );

      zeta.refreshAll(List.of("a", "b", "c", "a"), loader, RefreshPolicy.synced());
      fixture.broadcastBuffer().flush();
      fixture.drainTasks();

      assertThat(calls).hasValue(1);
      assertThat(fixture.cache().<String>peek("a")).isEqualTo("new-a");
      assertThat(fixture.cache().<String>peek("b")).isEqualTo("old-b");
      assertThat(fixture.cache().<String>peek("c")).isEqualTo("old-c");
      WireCodec.SingleSync sent = (WireCodec.SingleSync) RecordingSyncSink.decode(fixture.syncSink().only());
      assertThat(sent.event().key()).isEqualTo("a");
    }
  }

  @Test
  @DisplayName("clearPrefix matches verbatim without segment boundaries and leaves unrelated families intact")
  void facadeClearPrefixMatchesVerbatim() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      Zeta zeta = fixture.zeta();
      fixture.cache().put("users:1", "u1", 0L, 0L, false, false);
      fixture.cache().put("users:2", "u2", 0L, 0L, false, false);
      fixture.cache().put("user_auth:1", "a1", 0L, 0L, false, false);
      fixture.cache().put("orders:1", "o1", 0L, 0L, false, false);

      zeta.invalidatePrefix("users:");
      assertThat(fixture.cache().<String>peek("users:1")).isNull();
      assertThat(fixture.cache().<String>peek("users:2")).isNull();
      assertThat(fixture.cache().<String>peek("user_auth:1")).isEqualTo("a1");

      zeta.invalidatePrefix("user");
      assertThat(fixture.cache().<String>peek("user_auth:1")).isNull();
      assertThat(fixture.cache().<String>peek("orders:1")).isEqualTo("o1");
    }
  }

  @Test
  @DisplayName("peekEntry, peekAll, peekEntries, and typed peeks stay stats-quiet and drop expired/mismatched entries")
  void facadePeekVerbs(VirtualClock clock) {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      fixture.cache().put("fresh", "v-fresh", 60_000L, 30_000L, false, false);
      fixture.cache().put("stale", "v-stale", 60_000L, 1_000L, false, false);
      fixture.cache().put("expired", "v-expired", 1_000L, -1L, false, false);
      fixture.cache().put("num", 42, 60_000L, 0L, false, false);

      EntryView view = Objects.requireNonNull(zeta.peekEntry("fresh"));
      assertThat(view.valueAs(String.class)).isEqualTo("v-fresh");
      assertThat(view.hasSoftTtl()).isTrue();
      assertThat(view.remainingHard()).isPositive();
      assertThat(zeta.peekEntry("absent")).isNull();

      clock.advance(Duration.ofSeconds(2));

      Map<String, String> values = zeta.peekAll(Arrays.asList("fresh", "stale", "expired", "absent", "fresh"));
      Map<String, EntryView> views = zeta.peekAllEntries(Arrays.asList("fresh", "stale", "expired", "absent"));
      assertThat(values).containsExactly(Map.entry("fresh", "v-fresh"), Map.entry("stale", "v-stale"));
      assertThat(views).containsOnlyKeys("fresh", "stale");
      assertThat(views.get("fresh").isFresh()).isTrue();
      assertThat(views.get("stale").isStale()).isTrue();
      assertThat(fixture.rawCache().getIfPresent("expired")).isNull();

      assertThat(zeta.peek("fresh", String.class)).isEqualTo("v-fresh");
      assertThatThrownBy(() -> zeta.peek("num", String.class)).isInstanceOf(ClassCastException.class);
      assertThatThrownBy(() -> zeta.peekAll(List.of("fresh", "num", "absent"), String.class)).isInstanceOf(
        ClassCastException.class
      );
      assertThatThrownBy(() -> zeta.peekAll(Arrays.asList("fresh", null))).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> zeta.peekAll(Arrays.asList("fresh", " "))).isInstanceOf(IllegalArgumentException.class);
      assertThat(zeta.stats().hitCount()).isZero();
      assertThat(zeta.stats().missCount()).isZero();
      assertThatThrownBy(() -> zeta.peek("fresh", null)).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> zeta.peekAll(List.of("fresh"), null)).isInstanceOf(NullPointerException.class);
    }
  }

  @Test
  @DisplayName("lookup and lookupAll serve fresh hits, collapse duplicates, evict expired, and keep stale residents")
  void facadeLookupVerbs(VirtualClock clock) {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      fixture.cache().put("fresh", "v-fresh", 60_000L, 30_000L, false, false);
      fixture.cache().put("alpha", "v-alpha", 60_000L, 30_000L, false, false);
      fixture.cache().put("stale", "v-stale", 60_000L, 1_000L, false, false);
      fixture.cache().put("expired", "v-expired", 1_000L, -1L, false, false);
      clock.advance(Duration.ofSeconds(2));

      assertThat(zeta.<String>getIfPresent("fresh")).isEqualTo("v-fresh");
      assertThat(zeta.<String>getIfPresent("stale")).isNull();
      assertThat(zeta.<String>getIfPresent("expired")).isNull();
      assertThat(zeta.<String>getIfPresent("absent")).isNull();
      assertThat(zeta.<String>getIfPresent("fresh")).isEqualTo("v-fresh");
      assertThat(zeta.stats().hitCount()).isEqualTo(2L);
      assertThat(zeta.stats().missCount()).isEqualTo(3L);
      assertThat(fixture.cache().<String>peek("stale")).isEqualTo("v-stale");
      assertThat(fixture.rawCache().getIfPresent("expired")).isNull();

      fixture.cache().put("expired2", "v-expired", 1_000L, -1L, false, false);
      clock.advance(Duration.ofSeconds(2));
      Map<String, String> values = zeta.getAllPresent(
        Arrays.asList("fresh", "stale", "alpha", "expired2", "absent", "fresh")
      );
      assertThat(values).containsExactly(Map.entry("fresh", "v-fresh"), Map.entry("alpha", "v-alpha"));
      assertThat(zeta.stats().hitCount()).isEqualTo(4L);
      assertThat(zeta.stats().missCount()).isEqualTo(6L);
      assertThatThrownBy(() -> zeta.getAllPresent(Arrays.asList("fresh", null))).isInstanceOf(
        IllegalArgumentException.class
      );
      assertThatThrownBy(() -> zeta.getAllPresent(null)).isInstanceOf(NullPointerException.class);
    }
  }
}
