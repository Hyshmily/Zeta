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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Pins round-trip contracts, route peeking, subscribe frames, and unified error handling for {@link WireCodec}. */
@ZetaUnitTest
class WireCodecTest {

  private static final WireCodec.ReportGate ACCEPT_ALL_REPORT = (timestamp, epoch, size) -> true;

  @Test
  void aReportBatchRoundTripsWithItsCountsAndEpoch() {
    ReportMessage original = new ReportMessage(
      1L,
      1_700_000_000_000L,
      17L,
      new String[] { "user:42", "user:43" },
      new long[] { 5L, Long.MAX_VALUE },
      2
    );

    ReportMessage decoded = WireCodec.decodeReport(WireCodec.encodeReport(original), ACCEPT_ALL_REPORT);

    assertThat(decoded).isNotNull();
    assertThat(decoded.id()).isEqualTo(1L);
    assertThat(decoded.timestamp()).isEqualTo(1_700_000_000_000L);
    assertThat(decoded.targetEpoch()).isEqualTo(17L);
    assertThat(decoded.keys()).containsExactly("user:42", "user:43");
    assertThat(decoded.counts()).containsExactly(5L, Long.MAX_VALUE);
    assertThat(decoded.size()).isEqualTo(2);
  }

  @Test
  void aRejectedReportReturnsNull() {
    ReportMessage original = new ReportMessage(1L, 2L, 3L, new String[] { "k" }, new long[] { 1L }, 1);

    assertThat(WireCodec.decodeReport(WireCodec.encodeReport(original), (ts, epoch, size) -> false)).isNull();
  }

  @Test
  void aReportWithTrailingBytesIsRejected() {
    ReportMessage original = new ReportMessage(1L, 2L, 3L, new String[] { "k" }, new long[] { 1L }, 1);
    byte[] frame = WireCodec.encodeReport(original).bytes();
    byte[] trailing = Arrays.copyOf(frame, frame.length + 1);

    assertThatThrownBy(() -> WireCodec.decodeReport(new WireFrame(trailing), ACCEPT_ALL_REPORT))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Trailing bytes");
  }

  @Test
  void aDecisionRoundTripsItsStampAndTraceId() {
    for (DecisionKind kind : DecisionKind.values()) {
      WorkerDecision original = new WorkerDecision("user:42", new DecisionStamp(9L, "worker-1", 17L, kind), 3L);

      WorkerDecision decoded = WireCodec.decodeDecision(decisionFrame(original));

      assertThat(decoded).isEqualTo(original);
      assertThat(decoded.kind()).isEqualTo(kind);
    }
  }

  @Test
  void decodeDecisionKind_roundTripsWireCodesAndRejectsUnknownBytes() {
    byte hotWire = WireCodec.encodeDecision("k", DecisionKind.HOT, 1L, 1L, 1L, "w").bytes()[1];
    byte coolWire = WireCodec.encodeDecision("k", DecisionKind.COOL, 1L, 1L, 1L, "w").bytes()[1];

    assertThat(WireCodec.decodeDecisionKind(hotWire)).isEqualTo(DecisionKind.HOT);
    assertThat(WireCodec.decodeDecisionKind(coolWire)).isEqualTo(DecisionKind.COOL);
    assertThat(WireCodec.decodeDecisionKind((byte) 0)).isNull();
    assertThat(WireCodec.decodeDecisionKind((byte) 7)).isNull();
    assertThat(WireCodec.decodeDecisionKind((byte) -1)).isNull();
  }

  @Test
  void invalidDecisionVersionAndKindThrowIllegalArgumentException() {
    WorkerDecision unorderable = new WorkerDecision("k", new DecisionStamp(0L, "w", 1L, DecisionKind.HOT), 1L);
    assertThatThrownBy(() -> WireCodec.decodeDecision(decisionFrame(unorderable))).isInstanceOf(
      IllegalArgumentException.class
    );

    for (byte badCode : new byte[] { 0, 9, -1 }) {
      ByteWriter writer = new ByteWriter(32);
      writer.writeByte(WireFrame.TAG_DECISION);
      writer.writeByte(badCode);
      writer.writeLong(1L);
      writer.writeLong(1L);
      writer.writeLong(1L);
      writer.writeNullableString("worker-1");
      writer.writeString("k");

      assertThatThrownBy(() -> WireCodec.decodeDecision(new WireFrame(writer.toByteArray())))
        .as("unknown decision wire code %d", badCode)
        .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void aHeartbeatRoundTripsAndRejectsMissingIdentityOrUnknownState() {
    WorkerHeartbeatMessage original = new WorkerHeartbeatMessage(3L, "worker-1", 17L);
    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(original))).isEqualTo(original);

    WorkerHeartbeatMessage draining = new WorkerHeartbeatMessage(3L, "worker-1", 17L, WorkerState.DRAINING);
    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(draining))).isEqualTo(draining);

    WorkerHeartbeatMessage warming = new WorkerHeartbeatMessage(3L, "worker-1", 17L, WorkerState.WARMING);
    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(warming))).isEqualTo(warming);

    ByteWriter writer = new ByteWriter(32);
    writer.writeByte(WireFrame.TAG_HEARTBEAT);
    writer.writeLong(1L);
    writer.writeLong(1L);
    writer.writeString("   ");
    writer.writeByte(0);
    assertThatThrownBy(() -> WireCodec.decodeHeartbeat(new WireFrame(writer.toByteArray()))).isInstanceOf(
      IllegalArgumentException.class
    );

    ByteWriter badFlags = new ByteWriter(32);
    badFlags.writeByte(WireFrame.TAG_HEARTBEAT);
    badFlags.writeLong(1L);
    badFlags.writeLong(1L);
    badFlags.writeString("worker-1");
    badFlags.writeByte(0x03);
    assertThatThrownBy(() -> WireCodec.decodeHeartbeat(new WireFrame(badFlags.toByteArray()))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void aHotSnapshotChunkRoundTripsAndRejectsInvalidLastFlag() {
    HotSnapshot original = new HotSnapshot(
      7L,
      "worker-1",
      3L,
      42L,
      2,
      true,
      List.of(new HotSnapshot.Entry("user:42", 41L), new HotSnapshot.Entry("user:43", 42L))
    );

    HotSnapshot decoded = WireCodec.decodeHotSnapshot(WireCodec.encodeHotSnapshot(original));

    assertThat(decoded).isEqualTo(original);
    assertThat(decoded.lastChunk()).isTrue();
    assertThat(decoded.entries()).extracting(HotSnapshot.Entry::key).containsExactly("user:42", "user:43");

    ByteWriter badFlag = new ByteWriter(48);
    badFlag.writeByte(WireFrame.TAG_HOT_SNAPSHOT);
    badFlag.writeLong(1L);
    badFlag.writeString("worker-1");
    badFlag.writeLong(1L);
    badFlag.writeLong(1L);
    badFlag.writeVarInt(0);
    badFlag.writeByte(2);
    badFlag.writeVarInt(0);
    assertThatThrownBy(() -> WireCodec.decodeHotSnapshot(new WireFrame(badFlag.takeBytes()))).isInstanceOf(
      IllegalArgumentException.class
    );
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
      WireFrame frame = WireCodec.encodeSync("inst-1", 7L, type, 11L, 5L, key);

      WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, "inst-2");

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
      "inst-1",
      7L,
      SyncType.INVALIDATE,
      11L,
      List.of(new SyncEntry("orders:1", 7L), new SyncEntry("orders:2", 9L))
    );

    assertThat(WireCodec.peekSyncRoute(frame, "inst-1").originInstance()).isSameAs("inst-1");
    assertThat(WireCodec.peekSyncRoute(frame, "inst-2")).isEqualTo(
      new WireCodec.SyncRoute("inst-1", WireCodec.RouteKind.PREFIX, "orders:")
    );

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, "inst-2");

    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) decoded;
    assertThat(batch.maxVersion()).isEqualTo(9L);
    assertThat(batch.entries()).extracting(SyncEvent::key).containsExactly("orders:1", "orders:2");
    assertThat(batch.entries()).allMatch(entry -> entry.type() == SyncType.INVALIDATE);
  }

  @Test
  void computeLcpAndCommonPrefixAreSurrogateAndBlankSafe() {
    assertThat(WireCodec.computeLcp(List.of())).isNull();
    assertThat(WireCodec.computeLcp(List.of(new SyncEntry("orders:1", 1L), new SyncEntry("users:1", 2L)))).isNull();
    assertThat(WireCodec.computeLcp(List.of(new SyncEntry("orders:1", 1L), new SyncEntry("orders:2", 2L)))).isEqualTo(
      "orders:"
    );
    assertThat(WireCodec.computeLcp(List.of(new SyncEntry("😀a", 1L), new SyncEntry("😁b", 2L)))).isNull();
    assertThat(
      WireCodec.computeLcp(List.of(new SyncEntry("orders:😀a", 1L), new SyncEntry("orders:😁b", 2L)))
    ).isEqualTo("orders:");
    assertThat(WireCodec.computeLcp(List.of(new SyncEntry("   a", 1L), new SyncEntry("   b", 2L)))).isNull();
    assertThat(WireCodec.commonPrefix("😀a", "😁b")).isNull();
    assertThat(WireCodec.commonPrefix("  a", "  b")).isNull();
    assertThat(WireCodec.commonPrefix("orders:😀a", "orders:😁b")).isEqualTo("orders:");
  }

  @Test
  void syncBatchWithTrailingBytesOrBlankRoutePrefixThrows() {
    byte[] frame = WireCodec.encodeSyncBatch(
      "inst-1",
      7L,
      SyncType.INVALIDATE,
      11L,
      List.of(new SyncEntry("a", 7L))
    ).bytes();
    byte[] trailing = Arrays.copyOf(frame, frame.length + 1);

    assertThatThrownBy(() -> WireCodec.decodeSync(new WireFrame(trailing), "inst-2"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Trailing bytes");

    ByteWriter blankRoute = new ByteWriter(48);
    blankRoute.writeByte(WireFrame.TAG_SYNC);
    blankRoute.writeNullableString("inst-1");
    blankRoute.writeVarLong(7L);
    blankRoute.writeByte(5);
    blankRoute.writeLong(11L);
    blankRoute.writeNullableString("   ");
    blankRoute.writeVarInt(1);
    blankRoute.writeString("a");
    blankRoute.writeLong(7L);
    WireFrame blankFrame = new WireFrame(blankRoute.takeBytes());

    assertThatThrownBy(() -> WireCodec.decodeSync(blankFrame, "inst-2")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> WireCodec.peekSyncRoute(blankFrame, "inst-2")).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void aSelfOriginSyncIsDroppedBeforeTheOperationIsRead() {
    WireFrame frame = WireCodec.encodeSync("inst-1", 7L, SyncType.INVALIDATE, 11L, 5L, "k");

    assertThat(WireCodec.decodeSync(frame, "inst-1")).isNull();
  }

  @Test
  void invalidSyncVersionAndUnknownSyncTypeThrow() {
    WireFrame zeroVersion = WireCodec.encodeSync("inst-1", 7L, SyncType.INVALIDATE, 11L, 0L, "k");
    assertThatThrownBy(() -> WireCodec.decodeSync(zeroVersion, "inst-2")).isInstanceOf(IllegalArgumentException.class);

    for (byte badCode : new byte[] { 0, 9, -1 }) {
      ByteWriter writer = new ByteWriter(24);
      writer.writeByte(WireFrame.TAG_SYNC);
      writer.writeNullableString("inst-1");
      writer.writeVarLong(7L);
      writer.writeByte(badCode);
      writer.writeLong(1L);

      assertThatThrownBy(() -> WireCodec.decodeSync(new WireFrame(writer.toByteArray()), "inst-2"))
        .as("unknown wire code %d", badCode)
        .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  void aRefreshBatchDecodesIntoPerKeyRefreshesAndRejectsOtherBatchTypes() {
    WireFrame frame = WireCodec.encodeSyncBatch(
      "inst-1",
      7L,
      SyncType.REFRESH,
      12L,
      List.of(new SyncEntry("a", 7L), new SyncEntry("b", 9L))
    );

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, "inst-2");

    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) decoded;
    assertThat(batch.maxVersion()).isEqualTo(9L);
    assertThat(batch.entries()).containsExactly(
      new SyncEvent("a", SyncType.REFRESH, 7L, 12L),
      new SyncEvent("b", SyncType.REFRESH, 9L, 12L)
    );
    assertThatThrownBy(() ->
      WireCodec.encodeSyncBatch("inst-1", 7L, SyncType.INVALIDATE_ALL, 12L, List.of(new SyncEntry("a", 1L)))
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      WireCodec.encodeSyncBatch("inst-1", 7L, SyncType.INVALIDATE_PREFIX, 12L, List.of(new SyncEntry("a", 1L)))
    ).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void subscribeFramesRoundTripAndValidateFlagsAndCount() {
    WireFrame wildcard = WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false);
    assertThat(WireCodec.decodeSubscribe(wildcard)).isEqualTo(
      new WireCodec.SubscribeMessage(PrefixSubscription.WILDCARD, false)
    );

    PrefixSubscription sub = PrefixSubscription.of("users:", "orders:");
    WireFrame scoped = WireCodec.encodeSubscribe(sub, false);
    assertThat(WireCodec.decodeSubscribe(scoped)).isEqualTo(new WireCodec.SubscribeMessage(sub, false));

    WireFrame additive = WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, true);
    assertThat(WireCodec.decodeSubscribe(additive)).isEqualTo(
      new WireCodec.SubscribeMessage(PrefixSubscription.WILDCARD, true)
    );

    WireFrame empty = WireCodec.encodeSubscribe(PrefixSubscription.NONE, false);
    assertThat(WireCodec.decodeSubscribe(empty)).isEqualTo(
      new WireCodec.SubscribeMessage(PrefixSubscription.NONE, false)
    );

    // Wildcard bit combined with literal prefix must fail.
    ByteWriter wildcardWithPrefix = new ByteWriter(16);
    wildcardWithPrefix.writeByte(WireFrame.TAG_SUBSCRIBE);
    wildcardWithPrefix.writeByte(0x01);
    wildcardWithPrefix.writeVarInt(1);
    wildcardWithPrefix.writeString("orders:");
    assertThatThrownBy(() -> WireCodec.decodeSubscribe(new WireFrame(wildcardWithPrefix.takeBytes()))).isInstanceOf(
      IllegalArgumentException.class
    );

    // Unknown flag bits must fail.
    ByteWriter badFlags = new ByteWriter(4);
    badFlags.writeByte(WireFrame.TAG_SUBSCRIBE);
    badFlags.writeByte(0x04);
    badFlags.writeVarInt(0);
    assertThatThrownBy(() -> WireCodec.decodeSubscribe(new WireFrame(badFlags.takeBytes()))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void frameBatchRoundTripsAndRejectsSubscribeFrames() {
    WireFrame f1 = WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, "w-1", 2L));
    WireFrame f2 = WireCodec.encodeDecision("k", DecisionKind.HOT, 5L, 2L, 3L, "w-1");
    WireFrame batch = WireCodec.encodeFrameBatch(new WireFrame[] { f1, f2 }, 2);

    List<WireFrame> unpacked = new ArrayList<>();
    WireCodec.decodeFrameBatch(batch, unpacked::add);
    assertThat(unpacked).containsExactly(f1, f2);

    WireFrame subscribe = WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false);
    assertThatThrownBy(() -> WireCodec.encodeFrameBatch(new WireFrame[] { subscribe }, 1)).isInstanceOf(
      IllegalArgumentException.class
    );

    ByteWriter rawWithSub = new ByteWriter(16);
    rawWithSub.writeByte(WireFrame.TAG_BATCH);
    rawWithSub.writeVarInt(1);
    rawWithSub.writeVarInt(subscribe.size());
    rawWithSub.writeBytes(subscribe.bytes());
    assertThatThrownBy(() -> WireCodec.decodeFrameBatch(new WireFrame(rawWithSub.takeBytes()), unpacked::add))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("TAG_SUBSCRIBE");
  }

  @Test
  void syncWireCodesAreExplicitAndStable() {
    assertThat(syncWireCode(WireCodec.encodeSync("inst-1", 7L, SyncType.INVALIDATE, 1L, 5L, "k"))).isEqualTo((byte) 1);
    assertThat(syncWireCode(WireCodec.encodeSync("inst-1", 7L, SyncType.REFRESH, 1L, 5L, "k"))).isEqualTo((byte) 2);
    assertThat(syncWireCode(WireCodec.encodeSync("inst-1", 7L, SyncType.INVALIDATE_ALL, 1L, 5L, null))).isEqualTo(
      (byte) 3
    );
    assertThat(syncWireCode(WireCodec.encodeSync("inst-1", 7L, SyncType.INVALIDATE_PREFIX, 1L, 5L, "u:"))).isEqualTo(
      (byte) 4
    );
    assertThat(
      syncWireCode(WireCodec.encodeSyncBatch("inst-1", 7L, SyncType.INVALIDATE, 1L, List.of(new SyncEntry("k", 5L))))
    ).isEqualTo((byte) 5);
    assertThat(
      syncWireCode(WireCodec.encodeSyncBatch("inst-1", 7L, SyncType.REFRESH, 1L, List.of(new SyncEntry("k", 5L))))
    ).isEqualTo((byte) 6);
  }

  private static byte syncWireCode(WireFrame frame) {
    ByteReader reader = new ByteReader(frame.bytes(), 1);
    reader.readNullableString();
    reader.readVarLong();
    return reader.readByte();
  }

  @Test
  void wrongTagAndTruncationThrowIllegalArgumentException() {
    WireFrame truncated = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1, 1 });
    assertThatThrownBy(() -> WireCodec.decodeDecision(truncated)).isInstanceOf(IllegalArgumentException.class);

    WireFrame wrongTag = WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, "w-1", 1L));
    assertThatThrownBy(() -> WireCodec.decodeDecision(wrongTag)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> WireCodec.decodeSubscribe(wrongTag)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void peekSyncRouteReturnsExactKindAndTargetWithoutDecodingBatchEntries() {
    WireFrame keyFrame = WireCodec.encodeSync("inst-1", 7L, SyncType.REFRESH, 11L, 5L, "orders:42");
    assertThat(WireCodec.peekSyncRoute(keyFrame, "inst-1")).isEqualTo(
      new WireCodec.SyncRoute("inst-1", WireCodec.RouteKind.KEY, "orders:42")
    );

    WireFrame prefixFrame = WireCodec.encodeSync("inst-1", 7L, SyncType.INVALIDATE_PREFIX, 11L, 5L, "orders:");
    assertThat(WireCodec.peekSyncRoute(prefixFrame, "inst-2")).isEqualTo(
      new WireCodec.SyncRoute("inst-1", WireCodec.RouteKind.PREFIX, "orders:")
    );

    WireFrame allFrame = WireCodec.encodeSync("inst-1", 7L, SyncType.INVALIDATE_ALL, 11L, 5L, null);
    assertThat(WireCodec.peekSyncRoute(allFrame, "inst-2")).isEqualTo(
      new WireCodec.SyncRoute("inst-1", WireCodec.RouteKind.ALL, null)
    );

    WireFrame mixedBatch = WireCodec.encodeSyncBatch(
      "inst-1",
      7L,
      SyncType.INVALIDATE,
      11L,
      List.of(new SyncEntry("orders:1", 5L), new SyncEntry("users:2", 6L))
    );
    assertThat(WireCodec.peekSyncRoute(mixedBatch, "inst-2")).isEqualTo(
      new WireCodec.SyncRoute("inst-1", WireCodec.RouteKind.ALL, null)
    );
  }

  @Test
  void aFrameNeedsItsTagByte() {
    assertThatThrownBy(() -> new WireFrame(new byte[0])).isInstanceOf(IllegalArgumentException.class);
  }

  private static WireFrame decisionFrame(WorkerDecision decision) {
    DecisionStamp stamp = decision.stamp();
    return WireCodec.encodeDecision(
      decision.key(),
      stamp.kind(),
      stamp.version(),
      stamp.epoch(),
      decision.traceId(),
      stamp.nodeId()
    );
  }
}
