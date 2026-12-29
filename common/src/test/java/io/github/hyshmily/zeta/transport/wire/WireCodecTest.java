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
package io.github.hyshmily.zeta.transport.wire;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.sync.worker.HotSnapshot;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;

/**
 * The wire contract of every frame kind: every message survives its frame unchanged, the tenant gate
 * sees the sender before a count can size an allocation, and a frame that contradicts its own
 * declared structure is rejected instead of partially imported.
 */
@ZetaUnitTest
class WireCodecTest {

  private static final Predicate<String> ACCEPT_ALL = app -> true;

  /** The report gate sees the whole header, so its accept-all form ignores every field. */
  private static final WireCodec.ReportGate ACCEPT_ALL_REPORT = (app, timestamp, epoch, size) -> true;

  @Test
  void aReportBatchRoundTripsWithItsCountsAndEpoch() {
    ReportMessage original = new ReportMessage(
      1L,
      "order",
      1_700_000_000_000L,
      17L,
      new String[] { "user:42", "user:43" },
      new long[] { 5L, Long.MAX_VALUE },
      2
    );

    ReportMessage decoded = WireCodec.decodeReport(WireCodec.encodeReport(original), ACCEPT_ALL_REPORT);

    assertThat(decoded).isNotNull();
    assertThat(decoded.appName()).isEqualTo("order");
    assertThat(decoded.id()).isEqualTo(1L);
    assertThat(decoded.timestamp()).isEqualTo(1_700_000_000_000L);
    assertThat(decoded.targetEpoch()).isEqualTo(17L);
    assertThat(decoded.keys()).containsExactly("user:42", "user:43");
    assertThat(decoded.counts()).containsExactly(5L, Long.MAX_VALUE);
    assertThat(decoded.size()).isEqualTo(2);
  }

  @Test
  void aForeignReportIsRejectedByTheGate() {
    ReportMessage original = new ReportMessage(1L, "other", 2L, 3L, new String[] { "k" }, new long[] { 1L }, 1);

    assertThat(WireCodec.decodeReport(WireCodec.encodeReport(original), (app, ts, epoch, size) -> false)).isNull();
  }

  @Test
  void aReportWithTrailingBytesIsRejected() {
    ReportMessage original = new ReportMessage(1L, "order", 2L, 3L, new String[] { "k" }, new long[] { 1L }, 1);
    byte[] frame = WireCodec.encodeReport(original).bytes();
    byte[] trailing = java.util.Arrays.copyOf(frame, frame.length + 1);

    assertThatThrownBy(() -> WireCodec.decodeReport(new WireFrame(trailing), ACCEPT_ALL_REPORT))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Trailing bytes");
  }

  @Test
  void aDecisionRoundTripsItsStampAndTraceId() {
    for (DecisionKind kind : DecisionKind.values()) {
      WorkerDecision original = new WorkerDecision("user:42", new DecisionStamp(9L, "worker-1", 17L, kind), 3L);

      WorkerDecision decoded = WireCodec.decodeDecision(decisionFrame(original, "order"), ACCEPT_ALL);

      assertThat(decoded).isEqualTo(original);
      assertThat(decoded.kind()).isEqualTo(kind);
    }
  }

  @Test
  void decodeDecisionKind_roundTripsWireCodesAndRejectsUnknownBytes() {
    byte hotWire = WireCodec.encodeDecision("k", DecisionKind.HOT, 1L, 1L, 1L, "w", "order").bytes()[
      1 + ByteWriter.encodedNullableStringSize("order")
    ];
    byte coolWire = WireCodec.encodeDecision("k", DecisionKind.COOL, 1L, 1L, 1L, "w", "order").bytes()[
      1 + ByteWriter.encodedNullableStringSize("order")
    ];

    assertThat(WireCodec.decodeDecisionKind(hotWire)).isEqualTo(DecisionKind.HOT);
    assertThat(WireCodec.decodeDecisionKind(coolWire)).isEqualTo(DecisionKind.COOL);
    assertThat(WireCodec.decodeDecisionKind((byte) 0)).isNull();
    assertThat(WireCodec.decodeDecisionKind((byte) 7)).isNull();
    assertThat(WireCodec.decodeDecisionKind((byte) -1)).isNull();
  }

  @Test
  void aDecisionFromAnotherTenantIsRejected() {
    WorkerDecision decision = new WorkerDecision("k", new DecisionStamp(1L, "w", 1L, DecisionKind.HOT), 1L);

    assertThat(WireCodec.decodeDecision(decisionFrame(decision, "order"), "other"::equals)).isNull();
  }

  @Test
  void aNonPositiveDecisionVersionIsDroppedAtTheBoundary() {
    WorkerDecision unorderable = new WorkerDecision("k", new DecisionStamp(0L, "w", 1L, DecisionKind.HOT), 1L);

    assertThat(WireCodec.decodeDecision(decisionFrame(unorderable, "order"), ACCEPT_ALL)).isNull();
  }

  @Test
  void anUnknownDecisionKindIsDropped() {
    for (byte badCode : new byte[] { 0, 9, -1 }) {
      ByteWriter writer = new ByteWriter(32);
      writer.writeByte(WireFrame.TAG_DECISION);
      writer.writeNullableString("order");
      writer.writeByte(badCode);
      writer.writeLong(1L);
      writer.writeLong(1L);
      writer.writeLong(1L);
      writer.writeNullableString("worker-1");
      writer.writeString("k");

      assertThat(WireCodec.decodeDecision(new WireFrame(writer.toByteArray()), ACCEPT_ALL))
        .as("unknown decision wire code %d", badCode)
        .isNull();
    }
  }

  @Test
  void aNullableSenderNameStaysDistinctFromAnEmptyOne() {
    AtomicReference<String> seen = new AtomicReference<>("-");
    WorkerDecision decision = new WorkerDecision("k", new DecisionStamp(1L, null, 0L, DecisionKind.HOT), 1L);
    Predicate<String> observe = app -> {
      seen.set(app);
      return true;
    };

    WireCodec.decodeDecision(decisionFrame(decision, null), observe);
    assertThat(seen.get()).isNull();

    WireCodec.decodeDecision(decisionFrame(decision, ""), observe);
    assertThat(seen.get()).isEmpty();
  }

  @Test
  void aHeartbeatRoundTripsAndDropsAMissingWorkerIdentityOrUnknownFlags() {
    WorkerHeartbeatMessage original = new WorkerHeartbeatMessage(3L, "worker-1", 17L, "order");
    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(original))).isEqualTo(original);

    WorkerHeartbeatMessage draining = new WorkerHeartbeatMessage(3L, "worker-1", 17L, "order", WorkerState.DRAINING);
    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(draining))).isEqualTo(draining);

    WorkerHeartbeatMessage warming = new WorkerHeartbeatMessage(3L, "worker-1", 17L, "order", WorkerState.WARMING);
    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(warming))).isEqualTo(warming);

    ByteWriter writer = new ByteWriter(32);
    writer.writeByte(WireFrame.TAG_HEARTBEAT);
    writer.writeNullableString("order");
    writer.writeLong(1L);
    writer.writeLong(1L);
    writer.writeString("   ");
    writer.writeByte(0);
    assertThat(WireCodec.decodeHeartbeat(new WireFrame(writer.toByteArray()))).isNull();

    ByteWriter badFlags = new ByteWriter(32);
    badFlags.writeByte(WireFrame.TAG_HEARTBEAT);
    badFlags.writeNullableString("order");
    badFlags.writeLong(1L);
    badFlags.writeLong(1L);
    badFlags.writeString("worker-1");
    badFlags.writeByte(0x03);
    assertThat(WireCodec.decodeHeartbeat(new WireFrame(badFlags.toByteArray()))).isNull();
  }

  @Test
  void aHotSnapshotChunkRoundTripsAndKeepsItsHeader() {
    HotSnapshot original = new HotSnapshot(
      7L,
      "worker-1",
      3L,
      42L,
      2,
      true,
      List.of(new HotSnapshot.Entry("user:42", 41L), new HotSnapshot.Entry("user:43", 42L)),
      "order"
    );

    HotSnapshot decoded = WireCodec.decodeHotSnapshot(WireCodec.encodeHotSnapshot(original), ACCEPT_ALL);

    assertThat(decoded).isEqualTo(original);
    assertThat(decoded.lastChunk()).isTrue();
    assertThat(decoded.entries()).extracting(HotSnapshot.Entry::key).containsExactly("user:42", "user:43");
  }

  @Test
  void aForeignHotSnapshotIsRejectedByTheGate() {
    HotSnapshot original = new HotSnapshot(7L, "worker-1", 3L, 42L, 0, true, List.of(), "other");

    assertThat(WireCodec.decodeHotSnapshot(WireCodec.encodeHotSnapshot(original), "order"::equals)).isNull();
  }

  @Test
  void everySingleSyncOperationRoundTrips() {
    for (SyncType type : List.of(
      SyncType.INVALIDATE,
      SyncType.REFRESH,
      SyncType.INVALIDATE_ALL,
      SyncType.INVALIDATE_PREFIX
    )) {
      String key = type == SyncType.INVALIDATE_ALL ? null : "users:u-1";
      WireFrame frame = WireCodec.encodeSync("order", "inst-1", 7L, type, 11L, 5L, key);

      WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, ACCEPT_ALL, "inst-2");

      assertThat(decoded).as("%s", type).isInstanceOf(WireCodec.SingleSync.class);
      assertThat(decoded.originInstance()).isEqualTo("inst-1");
      assertThat(decoded.originNodeId()).isEqualTo(7L);
      SyncEvent message = ((WireCodec.SingleSync) decoded).event();
      assertThat(message.type()).isEqualTo(type);
      assertThat(message.version()).isEqualTo(5L);
      assertThat(message.traceId()).isEqualTo(11L);
      assertThat(message.key()).isEqualTo(type == SyncType.INVALIDATE_ALL ? null : key);
    }
  }

  @Test
  void aBatchDecodesIntoPerKeyInvalidationsAndItsHighestStamp() {
    WireFrame frame = WireCodec.encodeSyncBatch(
      "order",
      "inst-1",
      7L,
      11L,
      List.of(new SyncEntry("a", 7L), new SyncEntry("b", 9L))
    );

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, ACCEPT_ALL, "inst-2");

    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) decoded;
    assertThat(batch.maxVersion()).isEqualTo(9L);
    assertThat(batch.entries()).extracting(SyncEvent::key).containsExactly("a", "b");
    assertThat(batch.entries()).allMatch(entry -> entry.type() == SyncType.INVALIDATE);
  }

  @Test
  void aBatchWithTrailingBytesIsRejectedWholesale() {
    byte[] frame = WireCodec.encodeSyncBatch("order", "inst-1", 7L, 11L, List.of(new SyncEntry("a", 7L))).bytes();
    byte[] trailing = java.util.Arrays.copyOf(frame, frame.length + 1);

    assertThat(WireCodec.decodeSync(new WireFrame(trailing), ACCEPT_ALL, "inst-2")).isNull();
  }

  @Test
  void aSelfOriginSyncIsDroppedBeforeTheOperationIsRead() {
    WireFrame frame = WireCodec.encodeSync("order", "inst-1", 7L, SyncType.INVALIDATE, 11L, 5L, "k");

    assertThat(WireCodec.decodeSync(frame, ACCEPT_ALL, "inst-1")).isNull();
  }

  @Test
  void aForeignSyncIsRejectedByTheGate() {
    WireFrame frame = WireCodec.encodeSync("other", "inst-1", 7L, SyncType.INVALIDATE, 11L, 5L, "k");

    assertThat(WireCodec.decodeSync(frame, "order"::equals, "inst-2")).isNull();
  }

  @Test
  void aNonPositiveSyncVersionIsDropped() {
    WireFrame frame = WireCodec.encodeSync("order", "inst-1", 7L, SyncType.INVALIDATE, 11L, 0L, "k");

    assertThat(WireCodec.decodeSync(frame, ACCEPT_ALL, "inst-2")).isNull();
  }

  @Test
  void anUnknownSyncTypeIsDropped() {
    for (byte badCode : new byte[] { 0, 9, -1 }) {
      ByteWriter writer = new ByteWriter(24);
      writer.writeByte(WireFrame.TAG_SYNC);
      writer.writeNullableString("order");
      writer.writeNullableString("inst-1");
      writer.writeVarLong(7L);
      writer.writeByte(badCode);
      writer.writeLong(1L);

      assertThat(WireCodec.decodeSync(new WireFrame(writer.toByteArray()), ACCEPT_ALL, "inst-2"))
        .as("unknown wire code %d", badCode)
        .isNull();
    }
  }

  @Test
  void aRefreshBatchDecodesIntoPerKeyRefreshesAndRejectsOtherBatchTypes() {
    WireFrame frame = WireCodec.encodeSyncBatch(
      "order",
      "inst-1",
      7L,
      SyncType.REFRESH,
      12L,
      List.of(new SyncEntry("a", 7L), new SyncEntry("b", 9L))
    );

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, ACCEPT_ALL, "inst-2");

    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) decoded;
    assertThat(batch.maxVersion()).isEqualTo(9L);
    assertThat(batch.entries()).containsExactly(
      new SyncEvent("a", SyncType.REFRESH, 7L, 12L),
      new SyncEvent("b", SyncType.REFRESH, 9L, 12L)
    );
    assertThatThrownBy(() ->
      WireCodec.encodeSyncBatch("order", "inst-1", 7L, SyncType.INVALIDATE_ALL, 12L, List.of(new SyncEntry("a", 1L)))
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      WireCodec.encodeSyncBatch("order", "inst-1", 7L, SyncType.INVALIDATE_PREFIX, 12L, List.of(new SyncEntry("a", 1L)))
    ).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void frameBatchRoundTripsAndZeroAllocSyncRoutingMatchesExpectedBytes() {
    WireFrame f1 = WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, "w-1", 2L, "order"));
    WireFrame f2 = WireCodec.encodeDecision("k", DecisionKind.HOT, 5L, 2L, 3L, "w-1", "order");
    WireFrame batch = WireCodec.encodeFrameBatch(new WireFrame[] { f1, f2 }, 2);

    List<WireFrame> unpacked = new java.util.ArrayList<>();
    WireCodec.decodeFrameBatch(batch, unpacked::add);
    assertThat(unpacked).containsExactly(f1, f2);

    byte[] tenantBytes = WireCodec.encodedNullableString("order");
    WireFrame sync = WireCodec.encodeSync("order", "inst-1", 7L, SyncType.INVALIDATE, 1L, 5L, "k");
    WireFrame foreign = WireCodec.encodeSync("other", "inst-1", 7L, SyncType.INVALIDATE, 1L, 5L, "k");
    WireFrame otherOrigin = WireCodec.encodeSync("order", "inst-9", 7L, SyncType.INVALIDATE, 1L, 5L, "k");
    ByteWriter nullOriginWriter = new ByteWriter(32);
    nullOriginWriter.writeByte(WireFrame.TAG_SYNC);
    nullOriginWriter.writeNullableString("order");
    nullOriginWriter.writeNullableString(null);
    WireFrame nullOrigin = new WireFrame(nullOriginWriter.takeBytes());

    assertThat(WireCodec.matchesSyncTenant(sync, tenantBytes)).isTrue();
    assertThat(WireCodec.matchesSyncTenant(foreign, tenantBytes)).isFalse();
    assertThat(WireCodec.syncOriginInstance(sync, tenantBytes.length, "inst-1")).isSameAs("inst-1");
    assertThat(WireCodec.syncOriginInstance(otherOrigin, tenantBytes.length, "inst-1")).isEqualTo("inst-9");
    assertThat(WireCodec.syncOriginInstance(nullOrigin, tenantBytes.length, "inst-1")).isNull();
  }

  /** Wire operation bytes are explicit and independent of enum declaration order. */
  @Test
  void syncWireCodesAreExplicitAndStable() {
    assertThat(syncWireCode(WireCodec.encodeSync("order", "inst-1", 7L, SyncType.INVALIDATE, 1L, 5L, "k"))).isEqualTo(
      (byte) 1
    );
    assertThat(syncWireCode(WireCodec.encodeSync("order", "inst-1", 7L, SyncType.REFRESH, 1L, 5L, "k"))).isEqualTo(
      (byte) 2
    );
    assertThat(
      syncWireCode(WireCodec.encodeSync("order", "inst-1", 7L, SyncType.INVALIDATE_ALL, 1L, 5L, null))
    ).isEqualTo((byte) 3);
    assertThat(
      syncWireCode(WireCodec.encodeSync("order", "inst-1", 7L, SyncType.INVALIDATE_PREFIX, 1L, 5L, "u:"))
    ).isEqualTo((byte) 4);
    assertThat(
      syncWireCode(WireCodec.encodeSyncBatch("order", "inst-1", 7L, 1L, List.of(new SyncEntry("k", 5L))))
    ).isEqualTo((byte) 5);
    assertThat(
      syncWireCode(
        WireCodec.encodeSyncBatch("order", "inst-1", 7L, SyncType.REFRESH, 1L, List.of(new SyncEntry("k", 5L)))
      )
    ).isEqualTo((byte) 6);
  }

  private static byte syncWireCode(WireFrame frame) {
    ByteReader reader = new ByteReader(frame.bytes(), 1);
    reader.readNullableString();
    reader.readNullableString();
    reader.readVarLong();
    return reader.readByte();
  }

  @Test
  void aTruncatedFrameIsRejectedByTheArrayBound() {
    WireFrame truncated = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 0, 1 });

    assertThatThrownBy(() -> WireCodec.decodeDecision(truncated, ACCEPT_ALL)).isInstanceOf(
      IndexOutOfBoundsException.class
    );
  }

  @Test
  void thePeekReadsOnlyTheRoutingFields() {
    WireFrame frame = WireCodec.encodeSync("order", "inst-1", 7L, SyncType.REFRESH, 11L, 5L, "k");

    WireCodec.SyncRoute route = WireCodec.peekSyncRoute(frame);

    assertThat(route.appName()).isEqualTo("order");
    assertThat(route.originInstance()).isEqualTo("inst-1");
  }

  @Test
  void aFrameNeedsItsTagByte() {
    assertThatThrownBy(() -> new WireFrame(new byte[0])).isInstanceOf(IllegalArgumentException.class);
  }

  /** Encodes a decision frame from the decoded shape the tests build. */
  private static WireFrame decisionFrame(WorkerDecision decision, String appName) {
    DecisionStamp stamp = decision.stamp();
    return WireCodec.encodeDecision(
      decision.key(),
      stamp.kind(),
      stamp.version(),
      stamp.epoch(),
      decision.traceId(),
      stamp.nodeId(),
      appName
    );
  }
}
