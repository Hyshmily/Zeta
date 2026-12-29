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
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.sync.worker.HotSnapshot;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

/** Pins preallocation DoS bounds, header validation, and trailing-byte rejections across {@link WireCodec}. */
@ZetaUnitTest
class WireCodecLimitTest {

  private static final WireCodec.ReportGate ACCEPT_ALL_REPORT = (ts, epoch, size) -> true;

  @Test
  void reportRejectsInvalidEntryCountsBeforeInvokingGate() {
    for (int badCount : new int[] { -1, ReportMessage.MAX_ENTRIES + 1, 5 }) {
      WireFrame frame = rawReport(badCount, new byte[] { 1, 'k', 1, 0, 0, 0 });
      AtomicBoolean gateInvoked = new AtomicBoolean();

      assertThatThrownBy(() ->
        WireCodec.decodeReport(frame, (ts, epoch, size) -> {
          gateInvoked.set(true);
          return true;
        })
      )
        .as("count=%d", badCount)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Malformed report entry count");
      assertThat(gateInvoked).isFalse();
    }
  }

  @Test
  void reportAcceptsExactRemainingDivTwoBoundary() {
    byte[] minimalEntries = { 0, 1, 0, 2, 0, 3 };
    WireFrame frame = rawReport(3, minimalEntries);

    ReportMessage decoded = WireCodec.decodeReport(frame, ACCEPT_ALL_REPORT);

    assertThat(decoded).isNotNull();
    assertThat(decoded.size()).isEqualTo(3);
    assertThat(decoded.keys()).containsExactly("", "", "");
    assertThat(decoded.counts()).containsExactly(1L, 2L, 3L);
  }

  @Test
  void reportRejectsNegativeVarIntStringLength() {
    ByteWriter writer = new ByteWriter(48);
    writer.writeByte(WireFrame.TAG_REPORT);
    writer.writeLong(1L);
    writer.writeLong(2L);
    writer.writeLong(3L);
    writer.writeVarInt(1);
    writer.writeVarInt(-1);
    writer.writeVarLong(1L);
    writer.writeLong(0L);

    assertThatThrownBy(() -> WireCodec.decodeReport(new WireFrame(writer.takeBytes()), ACCEPT_ALL_REPORT))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Malformed string length");
  }

  @Test
  void hotSnapshotRejectsInvalidEntryCountsAndRespectsRemainingDivNineBound() {
    for (int badCount : new int[] { -1, ReportMessage.MAX_ENTRIES + 1, 2 }) {
      WireFrame frame = rawHotSnapshot("worker-1", 1L, 1L, 0, badCount, new byte[9]);

      assertThatThrownBy(() -> WireCodec.decodeHotSnapshot(frame))
        .as("count=%d", badCount)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Malformed hot snapshot entry count");
    }

    WireFrame exact = rawHotSnapshot("worker-1", 1L, 1L, 0, 2, new byte[18]);
    HotSnapshot decoded = WireCodec.decodeHotSnapshot(exact);
    assertThat(decoded.entries()).isEmpty();
  }

  @Test
  void hotSnapshotRejectsInvalidHeaderBeforeAllocatingEntries() {
    byte[] payload = new byte[4];
    assertThatThrownBy(() ->
      WireCodec.decodeHotSnapshot(rawHotSnapshot("   ", 1L, 1L, 0, 999_999, payload))
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      WireCodec.decodeHotSnapshot(rawHotSnapshot("w1", -1L, 1L, 0, 999_999, payload))
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      WireCodec.decodeHotSnapshot(rawHotSnapshot("w1", 1L, -1L, 0, 999_999, payload))
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      WireCodec.decodeHotSnapshot(rawHotSnapshot("w1", 1L, 1L, -1, 999_999, payload))
    ).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void hotSnapshotRejectsTrailingBytes() {
    HotSnapshot snapshot = new HotSnapshot(1L, "w1", 0L, 0L, 0, true, List.of());
    byte[] bytes = WireCodec.encodeHotSnapshot(snapshot).bytes();
    byte[] trailing = Arrays.copyOf(bytes, bytes.length + 1);

    assertThatThrownBy(() -> WireCodec.decodeHotSnapshot(new WireFrame(trailing)))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Trailing bytes");
  }

  @Test
  void syncBatchRejectsInvalidCountsAndReturnsNullWhenAllEntriesInvalid() {
    for (int badCount : new int[] { -1, 0, SyncEntry.MAX_BATCH_ENTRIES + 1, 2 }) {
      WireFrame frame = rawSyncBatch(badCount, new byte[9]);

      assertThatThrownBy(() -> WireCodec.decodeSync(frame, "inst-2"))
        .as("count=%d", badCount)
        .isInstanceOf(IllegalArgumentException.class);
    }

    assertThat(WireCodec.decodeSync(rawSyncBatch(2, new byte[18]), "inst-2")).isNull();
  }

  @Test
  void syncBatchFiltersInvalidEntriesAndTracksValidMaxVersion() {
    ByteWriter writer = new ByteWriter(64);
    writer.writeByte(WireFrame.TAG_SYNC);
    writer.writeNullableString("inst-1");
    writer.writeVarLong(7L);
    writer.writeByte(5);
    writer.writeLong(11L);
    writer.writeNullableString(null);
    writer.writeVarInt(3);
    writer.writeString("   ");
    writer.writeLong(999L);
    writer.writeString("valid-a");
    writer.writeLong(5L);
    writer.writeString("valid-b");
    writer.writeLong(0L);

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(new WireFrame(writer.takeBytes()), "inst-2");

    assertThat(decoded).isEqualTo(
      new WireCodec.BatchSync("inst-1", 7L, List.of(new SyncEvent("valid-a", SyncType.INVALIDATE, 5L, 11L)), 5L)
    );
  }

  @Test
  void decisionRejectsNegativeEpochBlankKeyAndTrailingBytesAndAcceptsZeroEpoch() {
    assertThatThrownBy(() ->
      WireCodec.decodeDecision(WireCodec.encodeDecision("k", DecisionKind.HOT, 1L, -1L, 1L, "w1"))
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      WireCodec.decodeDecision(WireCodec.encodeDecision("   ", DecisionKind.HOT, 1L, 0L, 1L, "w1"))
    ).isInstanceOf(IllegalArgumentException.class);

    byte[] validBytes = WireCodec.encodeDecision(
      "k",
      DecisionKind.HOT,
      Long.MAX_VALUE,
      0L,
      Long.MAX_VALUE,
      "w1"
    ).bytes();
    WorkerDecision decoded = WireCodec.decodeDecision(new WireFrame(validBytes));
    assertThat(decoded.stamp().epoch()).isZero();
    assertThat(decoded.stamp().version()).isEqualTo(Long.MAX_VALUE);

    byte[] trailing = Arrays.copyOf(validBytes, validBytes.length + 1);
    assertThatThrownBy(() -> WireCodec.decodeDecision(new WireFrame(trailing))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void heartbeatRejectsNegativeEpochAndTrailingBytesAndAcceptsZeroEpoch() {
    assertThatThrownBy(() -> new WorkerHeartbeatMessage(1L, "worker-1", -1L))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("epoch");

    ByteWriter negative = new ByteWriter(32);
    negative.writeByte(WireFrame.TAG_HEARTBEAT);
    negative.writeLong(1L);
    negative.writeLong(-1L);
    negative.writeString("worker-1");
    negative.writeByte(0);
    assertThatThrownBy(() -> WireCodec.decodeHeartbeat(new WireFrame(negative.takeBytes()))).isInstanceOf(
      IllegalArgumentException.class
    );

    WorkerHeartbeatMessage zeroEpoch = new WorkerHeartbeatMessage(1L, "worker-1", 0L);
    byte[] validBytes = WireCodec.encodeHeartbeat(zeroEpoch).bytes();
    assertThat(WireCodec.decodeHeartbeat(new WireFrame(validBytes))).isEqualTo(zeroEpoch);

    byte[] trailing = Arrays.copyOf(validBytes, validBytes.length + 1);
    assertThatThrownBy(() -> WireCodec.decodeHeartbeat(new WireFrame(trailing))).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  @Test
  void reportAcceptsExactMaxEntriesBoundaryBeforeGateDecision() {
    AtomicBoolean gateInvoked = new AtomicBoolean();
    WireFrame frame = rawReport(ReportMessage.MAX_ENTRIES, new byte[ReportMessage.MAX_ENTRIES * 2]);

    ReportMessage decoded = WireCodec.decodeReport(frame, (ts, epoch, size) -> {
      gateInvoked.set(size == ReportMessage.MAX_ENTRIES);
      return false;
    });

    assertThat(decoded).isNull();
    assertThat(gateInvoked).isTrue();
  }

  @Test
  void hotSnapshotAcceptsExactMaxEntriesBoundaryAndDropsValidKeyWithZeroVersion() {
    WireFrame maxEntries = rawHotSnapshot(
      "worker-1",
      1L,
      1L,
      0,
      ReportMessage.MAX_ENTRIES,
      new byte[ReportMessage.MAX_ENTRIES * 9]
    );
    HotSnapshot decoded = WireCodec.decodeHotSnapshot(maxEntries);
    assertThat(decoded.entries()).isEmpty();

    ByteWriter writer = new ByteWriter(48);
    writer.writeByte(WireFrame.TAG_HOT_SNAPSHOT);
    writer.writeLong(1L);
    writer.writeString("worker-1");
    writer.writeLong(1L);
    writer.writeLong(1L);
    writer.writeVarInt(0);
    writer.writeByte(1);
    writer.writeVarInt(2);
    writer.writeString("valid-zero");
    writer.writeLong(0L);
    writer.writeString("valid-one");
    writer.writeLong(1L);

    HotSnapshot filtered = WireCodec.decodeHotSnapshot(new WireFrame(writer.takeBytes()));
    assertThat(filtered.entries()).containsExactly(new HotSnapshot.Entry("valid-one", 1L));
  }

  @Test
  void syncBatchAcceptsExactMaxBatchEntriesBoundary() {
    List<SyncEntry> entries = new ArrayList<>(SyncEntry.MAX_BATCH_ENTRIES);
    for (int i = 0; i < SyncEntry.MAX_BATCH_ENTRIES; i++) {
      entries.add(new SyncEntry("k" + i, i + 1L));
    }
    WireFrame frame = WireCodec.encodeSyncBatch("inst-1", 7L, SyncType.INVALIDATE, 11L, entries);

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, "inst-2");

    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) decoded;
    assertThat(batch.entries()).hasSize(SyncEntry.MAX_BATCH_ENTRIES);
    assertThat(batch.maxVersion()).isEqualTo(SyncEntry.MAX_BATCH_ENTRIES);
  }

  @Test
  void subscribeRejectsOverMaxPrefixCountBlankPrefixAndTrailingBytes() {
    ByteWriter overMax = new ByteWriter(16 + (WireCodec.MAX_SUBSCRIBE_PREFIXES + 1) * 2);
    overMax.writeByte(WireFrame.TAG_SUBSCRIBE);
    overMax.writeByte(0);
    overMax.writeVarInt(WireCodec.MAX_SUBSCRIBE_PREFIXES + 1);
    for (int i = 0; i < WireCodec.MAX_SUBSCRIBE_PREFIXES + 1; i++) {
      overMax.writeString("p");
    }
    assertThatThrownBy(() -> WireCodec.decodeSubscribe(new WireFrame(overMax.takeBytes()))).isInstanceOf(
      IllegalArgumentException.class
    );

    ByteWriter blankPrefix = new ByteWriter(16);
    blankPrefix.writeByte(WireFrame.TAG_SUBSCRIBE);
    blankPrefix.writeByte(0);
    blankPrefix.writeVarInt(1);
    blankPrefix.writeString("   ");
    assertThatThrownBy(() -> WireCodec.decodeSubscribe(new WireFrame(blankPrefix.takeBytes()))).isInstanceOf(
      IllegalArgumentException.class
    );

    byte[] valid = WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false).bytes();
    byte[] trailing = Arrays.copyOf(valid, valid.length + 1);
    assertThatThrownBy(() -> WireCodec.decodeSubscribe(new WireFrame(trailing)))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("Trailing bytes");
  }

  @Test
  void frameBatchRejectsMalformedCountsNestingTruncationAndTrailingBytesWithoutEmitting() {
    WireFrame inner = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1 });
    assertThatThrownBy(() -> WireCodec.encodeFrameBatch(new WireFrame[] { inner }, 0)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() ->
      WireCodec.encodeFrameBatch(new WireFrame[WireCodec.MAX_BATCH_FRAMES + 1], WireCodec.MAX_BATCH_FRAMES + 1)
    ).isInstanceOf(IllegalArgumentException.class);
    WireFrame validBatch = WireCodec.encodeFrameBatch(new WireFrame[] { inner }, 1);
    assertThatThrownBy(() -> WireCodec.encodeFrameBatch(new WireFrame[] { validBatch }, 1)).isInstanceOf(
      IllegalArgumentException.class
    );

    List<WireFrame> emitted = new ArrayList<>();
    assertThatThrownBy(() -> WireCodec.decodeFrameBatch(inner, emitted::add)).isInstanceOf(
      IllegalArgumentException.class
    );

    ByteWriter zeroCount = new ByteWriter(4);
    zeroCount.writeByte(WireFrame.TAG_BATCH);
    zeroCount.writeVarInt(0);
    assertThatThrownBy(() ->
      WireCodec.decodeFrameBatch(new WireFrame(zeroCount.takeBytes()), emitted::add)
    ).isInstanceOf(IllegalArgumentException.class);

    ByteWriter overMax = new ByteWriter(260);
    overMax.writeByte(WireFrame.TAG_BATCH);
    overMax.writeVarInt(WireCodec.MAX_BATCH_FRAMES + 1);
    for (int i = 0; i < (WireCodec.MAX_BATCH_FRAMES + 1) * 2; i++) {
      overMax.writeByte(1);
    }
    assertThatThrownBy(() -> WireCodec.decodeFrameBatch(new WireFrame(overMax.takeBytes()), emitted::add)).isInstanceOf(
      IllegalArgumentException.class
    );

    ByteWriter nested = new ByteWriter(16);
    nested.writeByte(WireFrame.TAG_BATCH);
    nested.writeVarInt(2);
    nested.writeVarInt(inner.size());
    nested.writeBytes(inner.bytes());
    nested.writeVarInt(validBatch.size());
    nested.writeBytes(validBatch.bytes());
    assertThatThrownBy(() -> WireCodec.decodeFrameBatch(new WireFrame(nested.takeBytes()), emitted::add)).isInstanceOf(
      IllegalArgumentException.class
    );

    ByteWriter truncatedSecond = new ByteWriter(16);
    truncatedSecond.writeByte(WireFrame.TAG_BATCH);
    truncatedSecond.writeVarInt(2);
    truncatedSecond.writeVarInt(inner.size());
    truncatedSecond.writeBytes(inner.bytes());
    truncatedSecond.writeVarInt(4);
    truncatedSecond.writeByte(WireFrame.TAG_DECISION);
    assertThatThrownBy(() ->
      WireCodec.decodeFrameBatch(new WireFrame(truncatedSecond.takeBytes()), emitted::add)
    ).isInstanceOf(IllegalArgumentException.class);

    byte[] trailing = Arrays.copyOf(validBatch.bytes(), validBatch.bytes().length + 1);
    assertThatThrownBy(() -> WireCodec.decodeFrameBatch(new WireFrame(trailing), emitted::add)).isInstanceOf(
      IllegalArgumentException.class
    );

    assertThat(emitted).isEmpty();
  }

  @Test
  void syncAndDecisionRejectNegativeVersion() {
    WireFrame decision = WireCodec.encodeDecision("k", DecisionKind.HOT, -1L, 1L, 1L, "w1");
    WireFrame sync = WireCodec.encodeSync("inst-1", 7L, SyncType.INVALIDATE, 1L, -1L, "k");

    assertThatThrownBy(() -> WireCodec.decodeDecision(decision)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> WireCodec.decodeSync(sync, "inst-2")).isInstanceOf(IllegalArgumentException.class);
  }

  private static WireFrame rawReport(int count, byte[] entries) {
    ByteWriter writer = new ByteWriter(64 + entries.length);
    writer.writeByte(WireFrame.TAG_REPORT);
    writer.writeLong(1L);
    writer.writeLong(2L);
    writer.writeLong(3L);
    writer.writeVarInt(count);
    for (byte b : entries) {
      writer.writeByte(b);
    }
    return new WireFrame(writer.takeBytes());
  }

  private static WireFrame rawHotSnapshot(
    String workerId,
    long epoch,
    long fenceVersion,
    int chunkIndex,
    int count,
    byte[] entries
  ) {
    ByteWriter writer = new ByteWriter(64 + entries.length);
    writer.writeByte(WireFrame.TAG_HOT_SNAPSHOT);
    writer.writeLong(1L);
    writer.writeString(workerId);
    writer.writeLong(epoch);
    writer.writeLong(fenceVersion);
    writer.writeVarInt(chunkIndex);
    writer.writeByte(1);
    writer.writeVarInt(count);
    for (byte b : entries) {
      writer.writeByte(b);
    }
    return new WireFrame(writer.takeBytes());
  }

  private static WireFrame rawSyncBatch(int count, byte[] entries) {
    ByteWriter writer = new ByteWriter(64 + entries.length);
    writer.writeByte(WireFrame.TAG_SYNC);
    writer.writeNullableString("inst-1");
    writer.writeVarLong(7L);
    writer.writeByte(5);
    writer.writeLong(11L);
    writer.writeNullableString(null);
    writer.writeVarInt(count);
    for (byte b : entries) {
      writer.writeByte(b);
    }
    return new WireFrame(writer.takeBytes());
  }
}
