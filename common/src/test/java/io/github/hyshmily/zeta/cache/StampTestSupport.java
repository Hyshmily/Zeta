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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Minimal {@link HotKeyCache} harness for the semantics tests (design decisions: version stamps).
 *
 * <p>The clock is a Mockito stub over a monotone counter, so every allocated
 * stamp is observable and strictly increasing. SingleFlight runs the supplier
 * inline; the refresher uses the direct executor. Everything is torn down by
 * {@link #close()}.
 */
final class StampTestSupport implements AutoCloseable {

  final AtomicLong stamps = new AtomicLong();
  final StampClock clock;
  final Cache<String, CacheEntry> l1;
  final SingleFlight singleFlight;
  final EntryLifecycle lifecycle;
  final ScheduledExecutorService scheduler;
  final HotKeyCache cache;
  /** Every INVALIDATE_BATCH wire entry the cache broadcast (with a null publisher the buffer drops them). */
  final List<SyncEntry> batchedInvalidations = new ArrayList<>();
  /** Every single-key INVALIDATE the cache broadcast. */
  final List<SyncEntry> invalidations = new ArrayList<>();
  /** Every REFRESH hint the cache recorded, as {@code [key, version]} pairs. */
  final List<SyncEntry> refreshRecords = new ArrayList<>();

  StampTestSupport() {
    this(null, null);
  }

  /**
   * @param providedClock the clock to use, or {@code null} for a Mockito stub
   *                      over an incrementing counter
   */
  StampTestSupport(@Nullable StampClock providedClock) {
    this(providedClock, null);
  }

  StampTestSupport(@Nullable StampClock providedClock, @Nullable Function<String, TtlContract> patternTtlResolver) {
    l1 = Caffeine.newBuilder().maximumSize(100).build();
    clock = providedClock != null ? providedClock : mock(StampClock.class);
    if (providedClock == null) {
      when(clock.nextStamp()).thenAnswer(inv -> stamps.incrementAndGet());
      // Range reservation shares the same counter: contiguous block, no overlap
      // with single allocations (mirrors the real clock's contract).
      when(clock.nextStamps(org.mockito.ArgumentMatchers.anyInt())).thenAnswer(inv -> {
        int n = inv.getArgument(0);
        return stamps.addAndGet(n) - n + 1;
      });
    }
    singleFlight = mock(SingleFlight.class);
    when(singleFlight.load(anyString(), any(), anyBoolean(), any())).thenAnswer(inv -> {
      @SuppressWarnings("unchecked")
      Supplier<Object> supplier = inv.getArgument(1);
      @SuppressWarnings("unchecked")
      Consumer<Object> commit = inv.getArgument(3);
      return answer(supplier.get(), commit);
    });
    when(singleFlight.loadIsolated(anyString(), any(), any())).thenAnswer(inv -> {
      @SuppressWarnings("unchecked")
      Supplier<Object> supplier = inv.getArgument(1);
      @SuppressWarnings("unchecked")
      Consumer<Object> commit = inv.getArgument(2);
      return answer(supplier.get(), commit);
    });
    when(singleFlight.loadBatch(any(), any(), anyBoolean(), any())).thenAnswer(inv -> {
      Iterable<String> keys = inv.getArgument(0);
      @SuppressWarnings("unchecked")
      Function<java.util.Set<String>, Map<String, Object>> source = inv.getArgument(1);
      @SuppressWarnings("unchecked")
      BiConsumer<String, Object> commit = inv.getArgument(3);
      return commitBatch(keys, source, commit);
    });
    when(singleFlight.loadBatchAsync(any(), any(), any())).thenAnswer(inv -> {
      Iterable<String> keys = inv.getArgument(0);
      @SuppressWarnings("unchecked")
      Function<java.util.Set<String>, Map<String, Object>> source = inv.getArgument(1);
      @SuppressWarnings("unchecked")
      BiConsumer<String, Object> commit = inv.getArgument(2);
      Map<String, LoaderOutcome<Object>> outcomes = commitBatch(keys, source, commit);
      Map<String, CompletableFuture<LoaderOutcome<Object>>> futures = new LinkedHashMap<>();
      outcomes.forEach((k, outcome) -> futures.put(k, CompletableFuture.completedFuture(outcome)));
      return futures;
    });
    when(singleFlight.loadBatchIsolated(any(), any())).thenAnswer(inv -> {
      Iterable<String> keys = inv.getArgument(0);
      @SuppressWarnings("unchecked")
      Function<java.util.Set<String>, Map<String, Object>> source = inv.getArgument(1);
      return commitBatch(keys, source, null);
    });
    scheduler = Executors.newSingleThreadScheduledExecutor();
    HotKeyDetector detector = mock(HotKeyDetector.class);
    when(detector.contains(anyString())).thenReturn(false);
    ZetaProperties props = new ZetaProperties();
    lifecycle = new EntryLifecycle(l1, props);
    // The shared access counter owns the read path's counting (design decisions: access counting);
    // a null reporter keeps the harness detection-only.
    AccessCounter accessCounter = new AccessCounter(
      detector,
      null,
      scheduler,
      50,
      AccessCounter.DEFAULT_DETECTOR_INTERVAL_MS
    );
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
      accessCounter,
      new RecordingBroadcastBuffer(),
      clock,
      patternTtlResolver
    );
  }

  /** Delegates everything to the null-publisher buffer, keeping only the batched-invalidation wire entries. */
  private final class RecordingBroadcastBuffer extends BroadcastBuffer {

    private RecordingBroadcastBuffer() {
      super(scheduler, null, 500, null);
    }

    @Override
    public void invalidateBatch(List<SyncEntry> entries) {
      batchedInvalidations.addAll(entries);
    }

    @Override
    public void invalidate(String key, long version) {
      invalidations.add(new SyncEntry(key, version));
    }

    @Override
    public void record(String key, long version, @Nullable LongPredicate stillCurrent) {
      refreshRecords.add(new SyncEntry(key, version));
    }
  }

  /**
   * Answers one elected load the way the real leader does: commit a non-null value, classify an
   * absent one as an empty source.
   *
   * @param value  the reader's answer, possibly {@code null}
   * @param commit the leader commit sink
   * @return the classified outcome
   */
  private static LoaderOutcome<Object> answer(@Nullable Object value, Consumer<Object> commit) {
    if (value == null) {
      return LoaderOutcome.sourceEmpty();
    }
    commit.accept(value);
    return LoaderOutcome.loaded(value);
  }

  /**
   * Answers a batch stub the way the real coordinator does: one source call for the whole key set,
   * one commit per loaded value, first-seen order preserved.
   *
   * @param keys   the keys the cache asked for
   * @param source the already-stamped batch source
   * @param commit the per-key commit sink, or {@code null} for an isolated read
   * @return one outcome per requested key
   */
  private static Map<String, LoaderOutcome<Object>> commitBatch(
    Iterable<String> keys,
    Function<Set<String>, Map<String, Object>> source,
    @Nullable BiConsumer<String, Object> commit
  ) {
    Set<String> requested = new LinkedHashSet<>();
    keys.forEach(requested::add);
    Map<String, Object> loaded = source.apply(requested);
    Map<String, LoaderOutcome<Object>> out = new LinkedHashMap<>();
    for (String key : requested) {
      Object value = loaded == null ? null : loaded.get(key);
      if (value != null && commit != null) {
        commit.accept(key, value);
      }
      out.put(key, value == null ? LoaderOutcome.sourceEmpty() : LoaderOutcome.loaded(value));
    }
    return out;
  }

  /**
   * A live cache entry with the given value and stamp.
   *
   * @param value       the stored value
   * @param dataVersion the stamp ({@code 0} = unknown)
   * @return the entry
   */
  static CacheEntry entry(String value, long dataVersion) {
    return EntryDraft.blank(null)
      .value(value)
      .version(dataVersion)
      .ttl(300_000, 30_000)
      .expiryAt(Long.MAX_VALUE, Long.MAX_VALUE)
      .build();
  }

  @Override
  public void close() {
    scheduler.shutdownNow();
  }
}
