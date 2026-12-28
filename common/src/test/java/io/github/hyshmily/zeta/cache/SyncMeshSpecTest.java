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
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncListener;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.local.Batch;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.testkit.InMemoryMesh;
import io.github.hyshmily.zeta.testkit.RecordingSyncSink;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Sync-plane contracts across {@link InMemoryMesh}, {@link WireCodec}, {@link EntryLifecycle}, and
 * transaction deferral: duplicate-clear deduplication, malformed frame rejection, anti-resurrection
 * tombstones, write sync semantics, and remote-only invalidation commit gating.
 */
@ZetaContractTest
class SyncMeshSpecTest {

  private static CacheEntry entry(String value, long version) {
    return CacheEntry.create(value, version, 300_000L, Long.MAX_VALUE, 30_000L, Long.MAX_VALUE);
  }

  private static SyncContext syncContext(
    Cache<String, CacheEntry> table,
    EntryLifecycle lifecycle,
    @Nullable CacheLoader<Object> loader,
    List<SyncListener> hooks,
    @Nullable StampClock stampClock
  ) {
    KeyPolicyStore policies = new KeyPolicyStore(new ZetaCacheProperties(), new ZetaWarmProperties());
    if (loader != null) {
      policies.setFallbackLoader(loader);
    }
    return new SyncContext(
      table,
      lifecycle,
      hooks,
      null,
      Runnable::run,
      Runnable::run,
      new BackgroundReloader(Runnable::run, Runnable::run, 30_000L, null),
      null,
      stampClock,
      null,
      null,
      policies
    );
  }

  private static SyncListener clearHook(List<Integer> affected) {
    return new SyncListener() {
      @Override
      public void afterClear(List<SyncEvent> clears, int affectedEntries) {
        affected.add(affectedEntries);
      }
    };
  }

  @Test
  @DisplayName("repeated full and prefix clears sweep once and preserve entries newer than the stamp")
  void repeatedClearsSweepOnce() {
    Cache<String, CacheEntry> table = Caffeine.newBuilder().maximumSize(16).build();
    EntryLifecycle lifecycle = new EntryLifecycle(table, new ZetaCacheProperties());
    List<Integer> fullAffected = new ArrayList<>();
    SyncPolicy policy = new SyncPolicy() {};
    SyncContext fullCtx = syncContext(table, lifecycle, null, List.of(clearHook(fullAffected)), null);

    table.put("live", entry("v", 1L));
    Batch.Clear clearAll = new Batch.Clear(List.of(new SyncEvent(null, SyncType.INVALIDATE_ALL, 50L, 0L)));
    fullCtx.apply(clearAll, policy);
    table.put("newer", entry("v", 60L));
    fullCtx.apply(clearAll, policy);

    assertThat(fullAffected).containsExactly(1);
    assertThat(table.asMap()).containsOnlyKeys("newer");

    Cache<String, CacheEntry> prefixTable = Caffeine.newBuilder().maximumSize(16).build();
    EntryLifecycle prefixLifecycle = new EntryLifecycle(prefixTable, new ZetaCacheProperties());
    List<Integer> prefixAffected = new ArrayList<>();
    SyncContext prefixCtx = syncContext(prefixTable, prefixLifecycle, null, List.of(clearHook(prefixAffected)), null);

    prefixTable.put("user:1", entry("v", 1L));
    Batch.Clear clearPrefix = new Batch.Clear(List.of(new SyncEvent("user:", SyncType.INVALIDATE_PREFIX, 50L, 0L)));
    prefixCtx.apply(clearPrefix, policy);
    prefixTable.put("user:2", entry("v", 60L));
    prefixCtx.apply(clearPrefix, policy);

    assertThat(prefixAffected).containsExactly(1);
    assertThat(prefixTable.asMap()).containsOnlyKeys("user:2");
  }

  @Test
  @DisplayName("a refused peer stamp is re-stamped once so a duplicate copy cannot overwrite a local write")
  void refusedPeerStampIsReusedAcrossCopies() {
    AtomicLong seq = new AtomicLong();
    StampClock clock = new StampClock() {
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
        return false;
      }

      @Override
      public long skewMillis() {
        return 0L;
      }
    };
    Cache<String, CacheEntry> table = Caffeine.newBuilder().maximumSize(16).build();
    EntryLifecycle lifecycle = new EntryLifecycle(table, new ZetaCacheProperties());
    AtomicInteger loads = new AtomicInteger();
    CacheLoader<Object> loader = CacheLoader.reloading(
      key -> "fresh",
      key -> {
        loads.incrementAndGet();
        return "fresh";
      }
    );
    SyncContext context = syncContext(table, lifecycle, loader, List.of(), clock);
    SyncPolicy policy = new SyncPolicy() {};
    table.put("k", entry("original", 0L));
    Batch.Value refresh = new Batch.Value(new SyncEvent("k", SyncType.REFRESH, 100L, 1L), List.of(), null);

    context.apply(refresh, policy);
    assertThat(loads).hasValue(1);
    assertThat(table.getIfPresent("k").value()).isEqualTo("fresh");

    long localVersion = seq.incrementAndGet();
    table.put("k", entry("local", localVersion));
    context.apply(refresh, policy);

    assertThat(loads).hasValue(1);
    assertThat(table.getIfPresent("k").value()).isEqualTo("local");
    assertThat(table.getIfPresent("k").dataVersion()).isEqualTo(localVersion);
  }

  @Test
  @DisplayName("malformed or non-positive-version wire frames are dropped or fail decoding cleanly")
  void malformedAndNonPositiveFramesAreRejected() {
    WireFrame syncZero = WireCodec.encodeSync("app", "inst-1", 1L, SyncType.INVALIDATE, 1L, 0L, "k");
    WireFrame syncNeg = WireCodec.encodeSync("app", "inst-1", 1L, SyncType.INVALIDATE, 1L, -5L, "k");
    assertThat(WireCodec.decodeSync(syncZero, app -> true, "inst-2")).isNull();
    assertThat(WireCodec.decodeSync(syncNeg, app -> true, "inst-2")).isNull();

    WireFrame decZero = WireCodec.encodeDecision("k", DecisionKind.HOT, 0L, 1L, 1L, "worker-1", "app");
    WireFrame decNeg = WireCodec.encodeDecision("k", DecisionKind.COOL, -1L, 1L, 1L, "worker-1", "app");
    assertThat(WireCodec.decodeDecision(decZero, app -> true)).isNull();
    assertThat(WireCodec.decodeDecision(decNeg, app -> true)).isNull();

    byte[] full = WireCodec.encodeSync("app", "inst-1", 1L, SyncType.INVALIDATE, 1L, 5L, "key").bytes();
    WireFrame truncated = new WireFrame(Arrays.copyOf(full, full.length - 1));
    assertThatThrownBy(() -> WireCodec.decodeSync(truncated, app -> true, "inst-2"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Malformed string length");
  }

  @Test
  @DisplayName("local and peer clears/invalidations block in-flight fills without blocking unrelated prefixes")
  void tombstonesBlockInFlightResurrection() {
    GetPolicy opts = GetPolicy.defaults().noReport();
    try (InMemoryMesh mesh = InMemoryMesh.builder().build()) {
      ZetaFixture local = mesh.node(0);
      ZetaFixture peer = mesh.node(1);

      String preClear = local
        .cache()
        .get(
          "k-clear",
          () -> {
            local.cache().clear(InvalidatePolicy.immediate());
            return "pre-clear";
          },
          opts
        );
      assertThat(preClear).isEqualTo("pre-clear");
      assertThat(local.rawCache().getIfPresent("k-clear")).isNull();

      assertThat(local.cache().get("k-clear", () -> "post-clear", opts)).isEqualTo("post-clear");
      assertThat(local.rawCache().getIfPresent("k-clear")).isNotNull();

      String preInv = local
        .cache()
        .get(
          "k-inv",
          () -> {
            local.cache().invalidate("k-inv", InvalidatePolicy.defaults());
            return "pre-inv";
          },
          opts
        );
      assertThat(preInv).isEqualTo("pre-inv");
      assertThat(local.rawCache().getIfPresent("k-inv")).isNull();

      String prePeerInv = local
        .cache()
        .get(
          "k-peer-inv",
          () -> {
            peer.cache().invalidate("k-peer-inv", InvalidatePolicy.immediate());
            mesh.deliverAll();
            return "pre-peer-inv";
          },
          opts
        );
      assertThat(prePeerInv).isEqualTo("pre-peer-inv");
      assertThat(local.rawCache().getIfPresent("k-peer-inv")).isNull();

      String prePeerClear = local
        .cache()
        .get(
          "k-peer-clear",
          () -> {
            peer.cache().clear(InvalidatePolicy.immediate());
            mesh.deliverAll();
            return "pre-peer-clear";
          },
          opts
        );
      assertThat(prePeerClear).isEqualTo("pre-peer-clear");
      assertThat(local.rawCache().getIfPresent("k-peer-clear")).isNull();
    }
  }

  @Test
  @DisplayName("prefix clears refuse fills and sweep only matching keys while preserving sibling prefixes")
  void prefixClearScopesSweepAndTombstone() {
    GetPolicy opts = GetPolicy.defaults().noReport();
    try (ZetaFixture fixture = ZetaFixture.create()) {
      String blocked = fixture
        .cache()
        .get(
          "users:k",
          () -> {
            fixture.cache().clearPrefix("users:", InvalidatePolicy.immediate());
            return "pre-clear";
          },
          opts
        );
      assertThat(blocked).isEqualTo("pre-clear");
      assertThat(fixture.rawCache().getIfPresent("users:k")).isNull();

      String sibling = fixture
        .cache()
        .get(
          "orders:k",
          () -> {
            fixture.cache().clearPrefix("users:", InvalidatePolicy.immediate());
            return "order-value";
          },
          opts
        );
      assertThat(sibling).isEqualTo("order-value");
      assertThat(fixture.rawCache().getIfPresent("orders:k")).isNotNull();

      fixture.rawCache().put("users:a", entry("a", 1L));
      fixture.rawCache().put("users:b", entry("b", 2L));
      fixture.rawCache().put("orders:a", entry("c", 3L));
      fixture.cache().clearPrefix("users:", InvalidatePolicy.immediate());
      assertThat(fixture.rawCache().getIfPresent("users:a")).isNull();
      assertThat(fixture.rawCache().getIfPresent("users:b")).isNull();
      assertThat(fixture.rawCache().getIfPresent("orders:a")).isNotNull();
    }

    Cache<String, CacheEntry> table = Caffeine.newBuilder().maximumSize(16).build();
    EntryLifecycle lifecycle = new EntryLifecycle(table, new ZetaCacheProperties());
    lifecycle.recordInvalidation("k", 7L);
    assertThat(lifecycle.staleAgainstInvalidation("k", 7L)).isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("k", 8L)).isFalse();
  }

  @Test
  @DisplayName("synced puts invalidate peers, local puts stay silent, and refused writes emit nothing")
  void writeSyncSemanticsAcrossMesh(io.github.hyshmily.zeta.testkit.time.VirtualClock clock) {
    try (InMemoryMesh mesh = InMemoryMesh.builder().clock(clock).build()) {
      ZetaFixture writer = mesh.node(0);
      ZetaFixture peer = mesh.node(1);

      peer.cache().put("k", "peer-old", 0L, 0L, false, false);
      clock.advance(java.time.Duration.ofMillis(1));
      writer.cache().put("k", "v", 0L, 0L, true, false);
      writer.drainTasks();

      WireCodec.SingleSync single = (WireCodec.SingleSync) RecordingSyncSink.decode(writer.syncSink().only());
      assertThat(single.event().type()).isEqualTo(SyncType.INVALIDATE);
      assertThat(single.event().key()).isEqualTo("k");
      assertThat(single.event().version()).isEqualTo(writer.rawCache().getIfPresent("k").dataVersion());
      mesh.deliverAll();
      assertThat(peer.cache().<String>peek("k")).isNull();

      writer.syncSink().clear();
      writer.cache().put("local-only", "v", 0L, 0L, false, false);
      writer.cache().putAll(Map.of("a", "1"), 0L, 0L, false, false);
      writer.drainTasks();
      assertThat(writer.syncSink().count()).isZero();

      Map<String, Object> entries = new LinkedHashMap<>();
      entries.put("a", "1");
      entries.put("b", "2");
      writer.cache().putAll(entries, 0L, 0L, true, false);
      writer.drainTasks();
      WireCodec.BatchSync batch = (WireCodec.BatchSync) RecordingSyncSink.decode(writer.syncSink().only());
      assertThat(batch.entries()).extracting(SyncEvent::key).containsExactly("a", "b");

      writer.syncSink().clear();
      long future = writer.stampClock().nextStamp() + 100_000L;
      writer.rawCache().put("guarded", entry("newer", future));
      writer.cache().put("guarded", "stale", 0L, 0L, true, false);
      writer.drainTasks();
      assertThat(writer.cache().<String>peek("guarded")).isEqualTo("newer");
      assertThat(writer.syncSink().count()).isZero();
    }
  }

  @Test
  @DisplayName("synced refresh broadcasts a REFRESH hint rather than invalidating peers")
  void syncedRefreshBroadcastsReloadHint() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().refresh("k", () -> "v", RefreshPolicy.synced(), null);
      fixture.broadcastBuffer().flush();
      fixture.drainTasks();

      WireCodec.SingleSync single = (WireCodec.SingleSync) RecordingSyncSink.decode(fixture.syncSink().only());
      assertThat(single.event().type()).isEqualTo(SyncType.REFRESH);
      assertThat(single.event().key()).isEqualTo("k");
    }
  }

  @Test
  @DisplayName("refresh keeps the TTL of a resident installed while its loader was in I/O")
  void refreshKeepsResidentsTtlAcrossBlockingIo() throws Exception {
    ExecutorService pool = Executors.newSingleThreadExecutor();
    try (ZetaFixture fixture = ZetaFixture.create(); RaceGate gate = new RaceGate()) {
      Future<?> refresh = pool.submit(() ->
        fixture
          .cache()
          .refresh(
            "k",
            () -> {
              gate.arriveAndWait("in-loader");
              return "fresh";
            },
            RefreshPolicy.defaults(),
            null
          )
      );
      gate.awaitArrivals("in-loader", 1);

      fixture.rawCache().put("k", CacheEntry.create("short", 0L, 1_000L, Long.MAX_VALUE, 500L, Long.MAX_VALUE));
      gate.release("in-loader");
      refresh.get(5, TimeUnit.SECONDS);

      CacheEntry stored = fixture.rawCache().getIfPresent("k");
      assertThat(stored).isNotNull();
      assertThat(stored.getHardTtlMs()).isEqualTo(1_000L);
      assertThat(stored.getSoftTtlMs()).isEqualTo(500L);
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  @DisplayName("remote-only invalidation and clears wait for afterCommit unless immediate is set")
  void remoteInvalidationFollowsTransactionContract() {
    Cache<String, CacheEntry> table = Caffeine.newBuilder().maximumSize(10).build();
    BroadcastBuffer buffer = mock(BroadcastBuffer.class);
    HotKeyCache cache = new HotKeyCache(
      table,
      mock(SingleFlight.class),
      new EntryLifecycle(table, new ZetaCacheProperties()),
      mock(BackgroundRefresher.class),
      mock(AccessCounter.class),
      buffer,
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      null
    );

    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      InvalidatePolicy deferred = InvalidatePolicy.remoteOnly();
      cache.invalidate("k", deferred);
      verifyNoInteractions(buffer);

      TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
      verify(buffer).invalidate(eq("k"), anyLong());
    } finally {
      TransactionSynchronizationManager.clear();
    }

    BroadcastBuffer immediateBuf = mock(BroadcastBuffer.class);
    HotKeyCache immediateCache = new HotKeyCache(
      table,
      mock(SingleFlight.class),
      new EntryLifecycle(table, new ZetaCacheProperties()),
      mock(BackgroundRefresher.class),
      mock(AccessCounter.class),
      immediateBuf,
      new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
      null
    );
    TransactionSynchronizationManager.initSynchronization();
    TransactionSynchronizationManager.setActualTransactionActive(true);
    try {
      immediateCache.invalidate("k", InvalidatePolicy.immediate(InvalidatePolicy.Scope.REMOTE));
      verify(immediateBuf).invalidate(eq("k"), anyLong());

      InvalidatePolicy remote = InvalidatePolicy.remoteOnly();
      immediateCache.invalidate(List.of("k1", "k2"), remote);
      immediateCache.clear(remote);
      immediateCache.clearPrefix("ns:", remote);
      TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
      verify(immediateBuf).invalidateBatch(anyList());
      verify(immediateBuf).invalidateAll(anyLong());
      verify(immediateBuf).invalidatePrefix(anyString(), anyLong());
    } finally {
      TransactionSynchronizationManager.clear();
    }
  }
}
