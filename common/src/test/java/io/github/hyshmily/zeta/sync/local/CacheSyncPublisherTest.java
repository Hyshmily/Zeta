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
package io.github.hyshmily.zeta.sync.local;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.RecordingSyncSink;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link CacheSyncPublisher} covering outbound encoding, deduplication, prefix/delimiter
 * batch partitioning, byte budget enforcement, and transport refusal counting.
 */
@ZetaUnitTest
class CacheSyncPublisherTest {

  private RecordingSyncSink sink;
  private CacheSyncProperties properties;
  private CacheSyncPublisher publisher;
  private final NodeIdentity identity = NodeIdentity.resolve("test", 1);

  @BeforeEach
  void setUp() {
    sink = new RecordingSyncSink();
    properties = new CacheSyncProperties();
    publisher = new CacheSyncPublisher(sink, properties, identity);
  }

  @Test
  void broadcastRefresh_shouldSendMessage() {
    publisher.broadcastRefresh("key1", 1L);
    assertThat(sink.frames()).hasSize(1);
  }

  @Test
  void broadcastInvalidate_shouldSendMessage() {
    publisher.broadcastInvalidate("key1", 1L);
    assertThat(sink.frames()).hasSize(1);
  }

  @Test
  void broadcastRefresh_shouldStampTheOriginNodeAndInstance() {
    publisher.broadcastRefresh("key1", 1L);

    WireCodec.DecodedSync decoded = RecordingSyncSink.decode(sink.only());

    assertThat(decoded.originNodeId()).isEqualTo(identity.nodeId());
    assertThat(decoded.originInstance()).isEqualTo(identity.instanceId());
  }

  @Test
  void broadcastInvalidate_shouldDeduplicate() {
    publisher.broadcastInvalidate("key1", 5L);
    publisher.broadcastInvalidate("key1", 3L);
    publisher.broadcastInvalidate("key1", 5L);
    assertThat(sink.frames()).hasSize(1);
  }

  @Test
  void aDeduplicatedSendReturnsTrue() {
    assertThat(publisher.broadcastRefresh("key1", 1L)).isTrue();
    assertThat(publisher.broadcastRefresh("key1", 1L)).as("dedup-suppressed send").isTrue();
    assertThat(publisher.sendFailures()).isZero();
  }

  @Test
  void aRefusedSendReturnsFalseAndCounts() {
    CacheSyncPublisher refusing = new CacheSyncPublisher(frame -> 0, properties, identity);

    assertThat(refusing.broadcastRefresh("key1", 1L)).isFalse();
    assertThat(refusing.broadcastInvalidate("key2", 1L)).isFalse();
    assertThat(refusing.sendFailures()).isEqualTo(2);
  }

  @Test
  void broadcastInvalidate_newerVersion_shouldOverrideOld() {
    publisher.broadcastInvalidate("key1", 3L);
    publisher.broadcastInvalidate("key1", 5L);
    assertThat(sink.frames()).hasSize(2);
  }

  @Test
  void staleRefreshAfterInvalidate_shouldBeSuppressedByTheSameClaim() {
    publisher.broadcastInvalidate("key1", 10L);
    publisher.broadcastRefresh("key1", 9L);

    assertThat(sink.frames()).hasSize(1);
  }

  @Test
  void newerRefreshAfterInvalidate_shouldStillSend() {
    publisher.broadcastInvalidate("key1", 10L);
    publisher.broadcastRefresh("key1", 11L);

    assertThat(sink.frames()).hasSize(2);
  }

  @Test
  void equalVersionInvalidateOutranksRefreshInDedupWindow() {
    publisher.broadcastRefresh("key-1", 10L);
    publisher.broadcastInvalidate("key-1", 10L);
    publisher.broadcastRefresh("key-1", 10L);

    assertThat(sink.frames()).hasSize(2);
    WireCodec.SingleSync second = (WireCodec.SingleSync) RecordingSyncSink.decode(sink.frames().get(1));
    assertThat(second.event().type()).isEqualTo(SyncType.INVALIDATE);
  }

  @Test
  void anOversizedBatchIsChunkedInsteadOfDropped() {
    List<SyncEntry> entries = new ArrayList<>();
    for (int i = 0; i < SyncEntry.MAX_BATCH_ENTRIES * 2 + 1; i++) {
      entries.add(new SyncEntry("key-" + i, i + 1L));
    }

    publisher.broadcastInvalidateBatch(entries);

    List<WireFrame> sent = sink.frames();
    assertThat(sent).hasSize(3);
    int decoded = 0;
    for (WireFrame frame : sent) {
      WireCodec.DecodedSync decodedSync = RecordingSyncSink.decode(frame);
      if (decodedSync instanceof WireCodec.BatchSync batch) {
        assertThat(batch.entries()).hasSizeLessThanOrEqualTo(SyncEntry.MAX_BATCH_ENTRIES);
        decoded += batch.entries().size();
      } else if (decodedSync instanceof WireCodec.SingleSync single) {
        assertThat(single.event().type()).isEqualTo(SyncType.INVALIDATE);
        decoded++;
      } else {
        throw new AssertionError("Unexpected sync frame: " + decodedSync);
      }
    }
    assertThat(decoded).isEqualTo(entries.size());
  }

  @Test
  void broadcastInvalidateBatchPartitionsByDelimiterAndCapsGroupsAt16() {
    List<SyncEntry> mixed = List.of(
      new SyncEntry("orders:1", 1L),
      new SyncEntry("users:2", 2L),
      new SyncEntry("orders:3", 3L),
      new SyncEntry("inv/4", 4L),
      new SyncEntry("plain", 5L)
    );

    publisher.broadcastInvalidateBatch(mixed);

    List<WireCodec.SyncRoute> routes = sink
      .frames()
      .stream()
      .map(frame -> WireCodec.peekSyncRoute(frame, null))
      .toList();
    assertThat(routes).containsExactly(
      new WireCodec.SyncRoute(identity.instanceId(), WireCodec.RouteKind.PREFIX, "orders:"),
      new WireCodec.SyncRoute(identity.instanceId(), WireCodec.RouteKind.KEY, "users:2"),
      new WireCodec.SyncRoute(identity.instanceId(), WireCodec.RouteKind.KEY, "inv/4"),
      new WireCodec.SyncRoute(identity.instanceId(), WireCodec.RouteKind.KEY, "plain")
    );

    sink.clear();
    List<SyncEntry> manyGroups = new ArrayList<>();
    for (int i = 0; i < 20; i++) {
      manyGroups.add(new SyncEntry("p" + i + ":1", i + 1L));
    }
    publisher.broadcastInvalidateBatch(manyGroups);
    assertThat(sink.frames()).hasSize(CacheSyncPublisher.MAX_PARTITION_GROUPS + 1);
  }

  @Test
  void broadcastInvalidateBatchPartitionsBySubscriptionAndRespectsByteBudget() {
    PrefixSubscription sub = PrefixSubscription.of("orders:v1:", "users:");
    RecordingSyncSink subSink = new RecordingSyncSink();
    CacheSyncPublisher scoped = new CacheSyncPublisher(subSink, properties, identity, () -> sub);

    scoped.broadcastInvalidateBatch(
      List.of(
        new SyncEntry("orders:v1:1", 1L),
        new SyncEntry("orders:v1:2", 2L),
        new SyncEntry("users:1", 3L),
        new SyncEntry("orders:v2:1", 4L)
      )
    );

    List<WireCodec.SyncRoute> routes = subSink
      .frames()
      .stream()
      .map(frame -> WireCodec.peekSyncRoute(frame, null))
      .toList();
    assertThat(routes).containsExactly(
      new WireCodec.SyncRoute(identity.instanceId(), WireCodec.RouteKind.PREFIX, "orders:v1:"),
      new WireCodec.SyncRoute(identity.instanceId(), WireCodec.RouteKind.KEY, "users:1"),
      new WireCodec.SyncRoute(identity.instanceId(), WireCodec.RouteKind.KEY, "orders:v2:1")
    );

    subSink.clear();
    String sharedPrefix = "orders:" + "a".repeat(2_000) + ":";
    List<SyncEntry> heavy = new ArrayList<>();
    for (int i = 0; i < 80; i++) {
      heavy.add(new SyncEntry(sharedPrefix + i, i + 1L));
    }
    scoped.broadcastInvalidateBatch(heavy);
    assertThat(subSink.frames()).allSatisfy(frame ->
      assertThat(frame.size()).isLessThanOrEqualTo(SyncEntry.MAX_BATCH_BYTES)
    );
  }

  @Test
  void broadcastInvalidateAll_carriesTheClearStampWithoutAKey() {
    publisher.broadcastInvalidateAll(13L);

    SyncEvent message = ((WireCodec.SingleSync) RecordingSyncSink.decode(sink.only())).event();

    assertThat(message.type()).isEqualTo(SyncType.INVALIDATE_ALL);
    assertThat(message.version()).isEqualTo(13L);
    assertThat(message.key()).isNull();
  }

  @Test
  void broadcastRefreshBatch_chunksDeduplicatesUsesSingleFrameForOneAndReleasesClaimsOnFailure() {
    assertThat(publisher.broadcastRefreshBatch(List.of())).isZero();

    assertThat(publisher.broadcastRefreshBatch(List.of(new SyncEntry("only", 1L)))).isZero();
    assertThat(sink.frames()).hasSize(1);
    assertThat(RecordingSyncSink.decode(sink.only())).isInstanceOf(WireCodec.SingleSync.class);

    assertThat(
      publisher.broadcastRefreshBatch(
        List.of(new SyncEntry("only", 1L), new SyncEntry("k1", 2L), new SyncEntry("k2", 3L))
      )
    ).isZero();
    assertThat(sink.frames()).hasSize(2);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) RecordingSyncSink.decode(sink.frames().get(1));
    assertThat(batch.entries()).containsExactly(
      new SyncEvent("k1", SyncType.REFRESH, 2L, batch.entries().get(0).traceId()),
      new SyncEvent("k2", SyncType.REFRESH, 3L, batch.entries().get(0).traceId())
    );

    assertThat(publisher.broadcastRefreshBatch(List.of(new SyncEntry("k1", 2L), new SyncEntry("k2", 3L)))).isZero();
    assertThat(sink.frames()).hasSize(2);

    List<SyncEntry> large = new ArrayList<>();
    for (int i = 0; i < SyncEntry.MAX_BATCH_ENTRIES + 2; i++) {
      large.add(new SyncEntry("r-" + i, i + 1L));
    }
    assertThat(publisher.broadcastRefreshBatch(large)).isZero();
    assertThat(sink.frames()).hasSize(4);

    boolean[] refuse = { true };
    CacheSyncPublisher flaky = new CacheSyncPublisher(frame -> refuse[0] ? 0 : 1, properties, identity);
    List<SyncEntry> retryable = List.of(new SyncEntry("a", 5L), new SyncEntry("b", 6L));
    assertThat(flaky.broadcastRefreshBatch(retryable)).isEqualTo(2);
    assertThat(flaky.sendFailures()).isEqualTo(1L);
    refuse[0] = false;
    assertThat(flaky.broadcastRefreshBatch(retryable)).isZero();
  }
}
