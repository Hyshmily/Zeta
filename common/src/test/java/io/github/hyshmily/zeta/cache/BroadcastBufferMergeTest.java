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
import static org.mockito.Mockito.*;

import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Deterministic tests for {@link BroadcastBuffer#record}'s version-ordered merge
 * (design decisions: version stamps, one stamp space): concurrent writers record out of allocation
 * order (the stamp allocation and the record are separated by the L1 apply),
 * so the buffer must keep the newest allocation instead of the last record.
 * An out-of-order {@code record(key, 5)} after {@code record(key, 6)} would
 * otherwise regress the pending version and the v6 REFRESH would never be
 * sent — peers pinned on stale data until the next write or TTL.
 *
 * <p>Kept separate from {@code BroadcastBufferTest} so this deterministic merge coverage
 * is not mixed with that class's timing tests.
 */
@ZetaUnitTest
class BroadcastBufferMergeTest {

  private ScheduledExecutorService scheduler;
  private CacheSyncPublisher publisher;

  private final List<SyncEntry> sentRefreshes = new ArrayList<>();

  @BeforeEach
  void setUp() {
    scheduler = mock(ScheduledExecutorService.class);
    publisher = mock(CacheSyncPublisher.class);
    sentRefreshes.clear();
    doAnswer(inv -> {
      sentRefreshes.addAll(inv.getArgument(0));
      return 0;
    })
      .when(publisher)
      .broadcastRefreshBatch(anyList());
  }

  private BroadcastBuffer buffer() {
    return new BroadcastBuffer(scheduler, publisher, 5000L, null);
  }

  private List<SyncEntry> captureRefreshes() {
    verify(publisher, times(1)).broadcastRefreshBatch(anyList());
    return sentRefreshes;
  }

  /**
   * record(v6) followed by an out-of-order record(v5) keeps v6 pending: the flush
   * sends the newest write's REFRESH, never the regressed one a peer would skip.
   */
  @Test
  void record_outOfOrderRecords_shouldKeepNewestVersion() {
    BroadcastBuffer buf = buffer();
    buf.record("key", 6L, null);
    buf.record("key", 5L, null);
    buf.flush();

    assertThat(captureRefreshes()).containsExactly(new SyncEntry("key", 6L));
    verifyNoMoreInteractions(publisher);
  }

  /** Ascending records keep collapsing onto the newest — the common sequential case. */
  @Test
  void record_ascendingRecords_shouldKeepNewestVersion() {
    BroadcastBuffer buf = buffer();
    buf.record("key", 5L, null);
    buf.record("key", 6L, null);
    buf.record("key", 7L, null);
    buf.flush();

    assertThat(captureRefreshes()).containsExactly(new SyncEntry("key", 7L));
    verifyNoMoreInteractions(publisher);
  }

  /** Identical records stay a single entry (the reuse fast path the merge preserves). */
  @Test
  void record_identicalRecords_shouldFlushOnce() {
    BroadcastBuffer buf = buffer();
    buf.record("key", 5L, null);
    buf.record("key", 5L, null);
    buf.flush();

    assertThat(captureRefreshes()).containsExactly(new SyncEntry("key", 5L));
  }

  // ------------------------------------------------------------------
  // Causal cancellation
  // ------------------------------------------------------------------

  /**
   * A same-key invalidation cancels only records at or below its stamp; an
   * absent key or an already-newer record is left untouched, and the
   * invalidation itself leaves.
   */
  @Test
  void invalidate_cancelsOldRecordsOnly() {
    BroadcastBuffer buf = buffer();
    buf.record("old", 5L, null);
    buf.record("new", 7L, null);

    buf.invalidate("old", 5L);
    buf.invalidate("absent", 10L);
    buf.invalidate("new", 6L);
    buf.flush();

    verify(publisher).broadcastInvalidate("old", 5L);
    verify(publisher).broadcastInvalidate("absent", 10L);
    verify(publisher).broadcastInvalidate("new", 6L);
    assertThat(captureRefreshes()).containsExactly(new SyncEntry("new", 7L));
    verifyNoMoreInteractions(publisher);
  }

  /** A batched invalidation cancels every old record it carries. */
  @Test
  void invalidateBatch_cancelsOldRecords() {
    BroadcastBuffer buf = buffer();
    buf.record("a", 1L, null);
    buf.record("b", 9L, null);
    List<SyncEntry> entries = List.of(new SyncEntry("a", 1L), new SyncEntry("b", 9L));

    buf.invalidateBatch(entries);
    buf.flush();

    verify(publisher).broadcastInvalidateBatch(entries);
    verify(publisher, never()).broadcastRefreshBatch(anyList());
    verifyNoMoreInteractions(publisher);
  }

  /** A prefix clear cancels matching old records and leaves other prefixes alone. */
  @Test
  void invalidatePrefix_removesOnlyMatchingOldRecords() {
    BroadcastBuffer buf = buffer();
    buf.record("ns:a", 3L, null);
    buf.record("ns:b", 9L, null);
    buf.record("other", 1L, null);

    buf.invalidatePrefix("ns:", 5L);
    buf.flush();

    verify(publisher).broadcastInvalidatePrefix("ns:", 5L);
    assertThat(captureRefreshes()).containsExactlyInAnyOrder(new SyncEntry("ns:b", 9L), new SyncEntry("other", 1L));
    verifyNoMoreInteractions(publisher);
  }

  /** A full clear cancels every old record, across all prefixes. */
  @Test
  void invalidateAll_cancelsEveryOldRecord() {
    BroadcastBuffer buf = buffer();
    buf.record("ns:a", 3L, null);
    buf.record("ns:b", 9L, null);

    buf.invalidateAll(5L);
    buf.flush();

    verify(publisher).broadcastInvalidateAll(5L);
    assertThat(captureRefreshes()).containsExactly(new SyncEntry("ns:b", 9L));
    verifyNoMoreInteractions(publisher);
  }

  // ------------------------------------------------------------------
  // Currentness predicate
  // ------------------------------------------------------------------

  /**
   * The record-time guard: a record its currentness predicate refuses never enters the buffer,
   * so an invalidation that landed while the record was being prepared cannot be re-warmed by
   * the flush.
   */
  @Test
  void record_stillCurrentRefuses_shouldNotFlush() {
    BroadcastBuffer buf = buffer();

    buf.record("key", 6L, version -> false);
    buf.flush();

    verifyNoInteractions(publisher);
  }

  /** An accepting predicate admits the record unchanged. */
  @Test
  void record_stillCurrentAccepts_shouldFlushTheRecord() {
    BroadcastBuffer buf = buffer();

    buf.record("key", 6L, version -> version == 6L);
    buf.flush();

    assertThat(captureRefreshes()).containsExactly(new SyncEntry("key", 6L));
    verifyNoMoreInteractions(publisher);
  }

  /**
   * A tombstone that lands after the pre-merge check is caught by the post-merge
   * check: the record removes itself before the flush can send it.
   */
  @Test
  void record_tombstoneAfterPreMergeCheck_shouldRemoveItself() {
    BroadcastBuffer buf = buffer();
    AtomicBoolean current = new AtomicBoolean(true);

    buf.record("key", 6L, version -> current.getAndSet(false));

    buf.flush();
    verifyNoInteractions(publisher);
  }
}
