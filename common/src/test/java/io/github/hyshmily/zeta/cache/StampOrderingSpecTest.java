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

import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.InMemoryMesh;
import io.github.hyshmily.zeta.testkit.RecordingSyncSink;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.version.VersionGuard;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Version-stamp ordering invariants across local reads, writes, batch allocations, peer sync, and
 * lagging-clock convergence (design decisions: version stamps).
 */
@ZetaContractTest
class StampOrderingSpecTest {

  private static CacheEntry entry(String value, long version) {
    return CacheEntry.create(value, version, 300_000L, Long.MAX_VALUE, 30_000L, Long.MAX_VALUE);
  }

  @Test
  @DisplayName("get -> put -> get observes the written value without external coordination")
  void readThenWriteThenReadSeesTheWrite() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      GetPolicy options = GetPolicy.defaults();

      assertThat(fixture.cache().get("k", () -> "v1", options)).isEqualTo("v1");
      fixture.cache().put("k", "v2", 0L, 0L, true, false);

      assertThat(fixture.cache().get("k", () -> "ignored", options)).isEqualTo("v2");
      CacheEntry stored = fixture.rawCache().getIfPresent("k");
      assertThat(stored).isNotNull();
      assertThat(stored.value()).isEqualTo("v2");
      assertThat(stored.dataVersion()).isPositive();
    }
  }

  @Test
  @DisplayName("a write allocated during a read outranks the load's pre-read stamp")
  void writeDuringReadOutranksTheLoad() {
    SequenceStampClock clock = new SequenceStampClock(0L);
    try (ZetaFixture fixture = ZetaFixture.builder().stampClock(clock).build()) {
      List<String> order = new ArrayList<>();

      String served = fixture
        .cache()
        .get(
          "k",
          () -> {
            order.add("read");
            fixture.cache().put("k", "written", 0L, 0L, true, false);
            return "loaded";
          },
          GetPolicy.defaults()
        );

      assertThat(served).isEqualTo("loaded");
      assertThat(order).containsExactly("read");
      CacheEntry stored = fixture.rawCache().getIfPresent("k");
      assertThat(stored).isNotNull();
      assertThat(stored.value()).isEqualTo("written");
      assertThat(stored.dataVersion()).isEqualTo(2L);
      assertThat(clock.current()).isEqualTo(2L);
    }
  }

  @Test
  @DisplayName("an entry stamped 0 accepts the next real broadcast")
  void unknownEntryAcceptsAnyRealStamp() {
    try (
      InMemoryMesh mesh = InMemoryMesh.builder()
        .policies((id, registry) -> registry.fallbackLoader(key -> "fresh"))
        .build()
    ) {
      ZetaFixture target = mesh.node(0);
      target.rawCache().put("k", entry("old", 0L));

      target.syncListener().onFrame(WireCodec.encodeSync("test-app", "node-1", 1L, SyncType.REFRESH, 1L, 7L, "k"));
      target.drainTasks();

      CacheEntry updated = target.rawCache().getIfPresent("k");
      assertThat(updated).isNotNull();
      assertThat(updated.value()).isEqualTo("fresh");
      assertThat(updated.dataVersion()).isEqualTo(7L);
    }
  }

  @Test
  @DisplayName("a stale REFRESH does not overwrite a newer resident value; a newer one applies")
  void staleRefreshDoesNotOverwrite() {
    try (
      InMemoryMesh mesh = InMemoryMesh.builder()
        .policies((id, registry) -> registry.fallbackLoader(key -> "fresh"))
        .build()
    ) {
      ZetaFixture target = mesh.node(0);
      target.rawCache().put("k", entry("old", 10L));

      target.syncListener().onFrame(WireCodec.encodeSync("test-app", "node-1", 1L, SyncType.REFRESH, 1L, 5L, "k"));
      target.drainTasks();

      CacheEntry kept = target.rawCache().getIfPresent("k");
      assertThat(kept).isNotNull();
      assertThat(kept.value()).isEqualTo("old");
      assertThat(kept.dataVersion()).isEqualTo(10L);

      target.syncListener().onFrame(WireCodec.encodeSync("test-app", "node-1", 1L, SyncType.REFRESH, 2L, 15L, "k"));
      target.drainTasks();

      CacheEntry updated = target.rawCache().getIfPresent("k");
      assertThat(updated).isNotNull();
      assertThat(updated.value()).isEqualTo("fresh");
      assertThat(updated.dataVersion()).isEqualTo(15L);
    }
  }

  @Test
  @DisplayName("a lagging node's next write outranks a peer stamp inside the forward-drift bound")
  void observedFloorRaisesTheNextStamp() {
    MonotonicStampClock clock = new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS);
    long observedTs = io.github.hyshmily.zeta.util.TimeSource.currentTimeMillis() - StampClock.EPOCH + 30_000L;
    long observed = (observedTs << StampClock.TIMESTAMP_SHIFT) | (1L << StampClock.SEQUENCE_BITS_FOR_RANGE);
    assertThat(clock.observe(observed)).isTrue();

    long next = clock.nextStamp();

    assertThat(next).isGreaterThan(observed);
    assertThat(VersionGuard.shouldSkipRemoval(entry("peer", observed), next)).isFalse();
  }

  @Test
  @DisplayName("batch invalidate reserves one contiguous block strictly ordered between surrounding writes")
  void batchInvalidateAllocatesOneContiguousVersionBlock() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().get("seed", () -> "v", GetPolicy.defaults());
      long seedStamp = fixture.rawCache().getIfPresent("seed").dataVersion();

      List<String> keys = List.of("k1", "k2", "k3", "k4");
      fixture.cache().invalidate(keys, InvalidatePolicy.defaults());
      fixture.drainTasks();

      WireCodec.DecodedSync decoded = RecordingSyncSink.decode(fixture.syncSink().only());
      assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
      List<Long> sorted = ((WireCodec.BatchSync) decoded).entries().stream().map(SyncEvent::version).sorted().toList();
      assertThat(sorted).hasSize(keys.size());
      for (int i = 1; i < sorted.size(); i++) {
        assertThat(sorted.get(i)).as("block stamps are contiguous").isEqualTo(sorted.get(i - 1) + 1L);
      }
      assertThat(sorted.get(0)).isGreaterThan(seedStamp);

      fixture.cache().put("after", "v", 0L, 0L, true, false);
      assertThat(fixture.rawCache().getIfPresent("after").dataVersion()).isGreaterThan(sorted.get(sorted.size() - 1));
    }
  }

  @Test
  @DisplayName("single writes ordered after or before a batch invalidate survive or are superseded respectively")
  void writeOrderedAgainstBatchInvalidate() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().get("k", () -> "old", GetPolicy.defaults());
      fixture.cache().invalidate(List.of("k"), InvalidatePolicy.defaults());
      fixture.cache().put("k", "fresh", 0L, 0L, true, false);
      assertThat(fixture.cache().<String>peek("k")).isEqualTo("fresh");

      fixture.cache().invalidate(List.of("k"), InvalidatePolicy.defaults());
      assertThat(fixture.cache().<String>peek("k")).isNull();
    }
  }

  @Test
  @DisplayName("a pure-hit batch answers from L1 and a miss batch shares one pre-read stamp")
  void batchLoadStampsShardKeysWithOnePreReadStamp() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().get("seed", () -> "v", GetPolicy.defaults());
      long seedStamp = fixture.rawCache().getIfPresent("seed").dataVersion();

      Map<String, Object> hitOnly = fixture
        .cache()
        .getAll(
          List.of("seed"),
          keys -> {
            throw new AssertionError("hit-only batch must not invoke loader");
          },
          GetPolicy.defaults().noReport()
        );
      assertThat(hitOnly).containsEntry("seed", "v");

      Map<String, Object> loaded = fixture
        .cache()
        .getAll(List.of("a", "b", "c"), keys -> Map.of("a", "v-a", "b", "v-b", "c", "v-c"), GetPolicy.defaults());
      assertThat(loaded).containsEntry("a", "v-a").containsEntry("b", "v-b").containsEntry("c", "v-c");

      long a = fixture.rawCache().getIfPresent("a").dataVersion();
      long b = fixture.rawCache().getIfPresent("b").dataVersion();
      long c = fixture.rawCache().getIfPresent("c").dataVersion();
      assertThat(a).isGreaterThan(seedStamp);
      assertThat(b).isEqualTo(a);
      assertThat(c).isEqualTo(a);
    }
  }

  @Test
  @DisplayName("putLocal stamps created and updated entries and yields to higher residents or tombstones")
  void putLocalStampingAndGuards() {
    try (ZetaFixture fixture = ZetaFixture.create()) {
      fixture.cache().put("created", "local", 0L, 0L, false, false);
      CacheEntry created = fixture.rawCache().getIfPresent("created");
      assertThat(created).isNotNull();
      assertThat(created.dataVersion()).isPositive();

      fixture.rawCache().put("updated", entry("old", 5L));
      fixture.cache().put("updated", "new", 0L, 0L, false, false);
      CacheEntry updated = fixture.rawCache().getIfPresent("updated");
      assertThat(updated).isNotNull();
      assertThat(updated.value()).isEqualTo("new");
      assertThat(updated.dataVersion()).isGreaterThan(5L);
    }

    SequenceStampClock clock = new SequenceStampClock(10L);
    try (ZetaFixture fixture = ZetaFixture.builder().stampClock(clock).build()) {
      fixture.rawCache().put("k", entry("newer", 100L));
      fixture.cache().put("k", "stale", 0L, 0L, false, false);
      assertThat(fixture.rawCache().getIfPresent("k").value()).isEqualTo("newer");
      assertThat(fixture.rawCache().getIfPresent("k").dataVersion()).isEqualTo(100L);

      fixture
        .syncListener()
        .onFrame(WireCodec.encodeSync("test-app", "node-1", 1L, SyncType.INVALIDATE, 1L, 100L, "dead"));
      fixture.drainTasks();
      clock.sequence.set(10L);
      fixture.cache().put("dead", "resurrected", 0L, 0L, false, false);
      assertThat(fixture.rawCache().getIfPresent("dead")).isNull();
    }
  }

  /** Monotonic test {@link StampClock} issuing sequential positive stamps. */
  private static final class SequenceStampClock implements StampClock {

    private final AtomicLong sequence;

    private SequenceStampClock(long initial) {
      this.sequence = new AtomicLong(initial);
    }

    @Override
    public long nextStamp() {
      return sequence.incrementAndGet();
    }

    @Override
    public long nextStamps(int count) {
      return sequence.addAndGet(count) - count + 1L;
    }

    @Override
    public boolean observe(long stamp) {
      if (stamp <= 0L || stamp == Long.MAX_VALUE) {
        return false;
      }
      sequence.accumulateAndGet(stamp, Math::max);
      return true;
    }

    @Override
    public long skewMillis() {
      return 0L;
    }

    private long current() {
      return sequence.get();
    }
  }
}
