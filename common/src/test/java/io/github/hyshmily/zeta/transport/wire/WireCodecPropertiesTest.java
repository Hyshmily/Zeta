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
import java.util.List;
import java.util.function.Predicate;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tag;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.LongRange;
import net.jqwik.api.constraints.Size;
import org.jspecify.annotations.Nullable;

/** Property-based round-trip invariants for {@link WireCodec}, {@link ByteWriter}, and {@link ByteReader}. */
@Tag("unit")
class WireCodecPropertiesTest {

  private static final Predicate<String> ACCEPT_ALL = app -> true;
  private static final WireCodec.ReportGate ACCEPT_ALL_REPORT = (app, ts, epoch, size) -> true;

  @Property(tries = 200)
  void reportRoundTrips(
    @ForAll long id,
    @ForAll long timestamp,
    @ForAll long targetEpoch,
    @ForAll("plainText") String appName,
    @ForAll("validKeyList") List<String> keys,
    @ForAll @Size(max = 32) List<@LongRange(min = 0L) Long> counts
  ) {
    int size = Math.min(keys.size(), counts.size());
    String[] keyArray = keys.subList(0, size).toArray(String[]::new);
    long[] countArray = new long[size];
    for (int i = 0; i < size; i++) {
      countArray[i] = counts.get(i);
    }
    ReportMessage original = new ReportMessage(id, appName, timestamp, targetEpoch, keyArray, countArray, size);

    ReportMessage decoded = WireCodec.decodeReport(WireCodec.encodeReport(original), ACCEPT_ALL_REPORT);

    assertThat(decoded).isNotNull();
    assertThat(decoded.id()).isEqualTo(id);
    assertThat(decoded.appName()).isEqualTo(appName);
    assertThat(decoded.timestamp()).isEqualTo(timestamp);
    assertThat(decoded.targetEpoch()).isEqualTo(targetEpoch);
    assertThat(decoded.size()).isEqualTo(size);
    assertThat(decoded.keys()).containsExactly(keyArray);
    assertThat(decoded.counts()).containsExactly(countArray);
  }

  @Property(tries = 250)
  void decisionRoundTrips(
    @ForAll long id,
    @ForAll DecisionKind kind,
    @ForAll @LongRange(min = 1L) long version,
    @ForAll @LongRange(min = 0L) long epoch,
    @ForAll("validKey") String cacheKey,
    @ForAll("nullableText") @Nullable String nodeId,
    @ForAll("nullableText") @Nullable String appName
  ) {
    WireFrame frame = WireCodec.encodeDecision(cacheKey, kind, version, epoch, id, nodeId, appName);

    WorkerDecision decoded = WireCodec.decodeDecision(frame, ACCEPT_ALL);

    assertThat(decoded).isEqualTo(new WorkerDecision(cacheKey, new DecisionStamp(version, nodeId, epoch, kind), id));
  }

  @Property(tries = 250)
  void heartbeatRoundTrips(
    @ForAll long id,
    @ForAll @LongRange(min = 0L) long epoch,
    @ForAll("validKey") String workerId,
    @ForAll("nullableText") @Nullable String appName,
    @ForAll WorkerState state
  ) {
    WorkerHeartbeatMessage original = new WorkerHeartbeatMessage(id, workerId, epoch, appName, state);

    assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(original))).isEqualTo(original);
  }

  @Property(tries = 200)
  void hotSnapshotRoundTrips(
    @ForAll long snapshotId,
    @ForAll long epoch,
    @ForAll long fenceVersion,
    @ForAll @IntRange(min = 0, max = 10_000) int chunkIndex,
    @ForAll boolean lastChunk,
    @ForAll("validKey") String workerId,
    @ForAll("nullableText") @Nullable String appName,
    @ForAll("snapshotEntryList") List<HotSnapshot.Entry> entries
  ) {
    long safeEpoch = Math.abs(epoch == Long.MIN_VALUE ? 0L : epoch);
    long safeFence = Math.abs(fenceVersion == Long.MIN_VALUE ? 0L : fenceVersion);
    HotSnapshot original = new HotSnapshot(
      snapshotId,
      workerId,
      safeEpoch,
      safeFence,
      chunkIndex,
      lastChunk,
      entries,
      appName
    );

    assertThat(WireCodec.decodeHotSnapshot(WireCodec.encodeHotSnapshot(original), ACCEPT_ALL)).isEqualTo(original);
  }

  @Property(tries = 250)
  void singleSyncRoundTrips(
    @ForAll SyncType type,
    @ForAll long id,
    @ForAll @LongRange(min = 1L) long version,
    @ForAll @LongRange(min = 0L) long originNodeId,
    @ForAll("nullableText") @Nullable String appName,
    @ForAll("plainText") String originInstance,
    @ForAll("validKey") String key
  ) {
    String effectiveKey = type == SyncType.INVALIDATE_ALL ? null : key;
    String selfId = originInstance + "-other";
    WireFrame frame = WireCodec.encodeSync(appName, originInstance, originNodeId, type, id, version, effectiveKey);

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, ACCEPT_ALL, selfId);

    assertThat(decoded).isEqualTo(
      new WireCodec.SingleSync(originInstance, originNodeId, new SyncEvent(effectiveKey, type, version, id))
    );
  }

  @Property(tries = 200)
  void syncBatchRoundTripsWithMaxVersion(
    @ForAll long id,
    @ForAll @LongRange(min = 0L) long originNodeId,
    @ForAll("nullableText") @Nullable String appName,
    @ForAll("plainText") String originInstance,
    @ForAll("syncEntryList") List<SyncEntry> entries
  ) {
    String selfId = originInstance + "-other";
    long expectedMax = entries.stream().mapToLong(SyncEntry::version).max().orElseThrow();
    WireFrame frame = WireCodec.encodeSyncBatch(appName, originInstance, originNodeId, id, entries);

    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, ACCEPT_ALL, selfId);

    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) decoded;
    assertThat(batch.originInstance()).isEqualTo(originInstance);
    assertThat(batch.originNodeId()).isEqualTo(originNodeId);
    assertThat(batch.maxVersion()).isEqualTo(expectedMax);
    assertThat(batch.entries()).containsExactlyElementsOf(
      entries
        .stream()
        .map(e -> new SyncEvent(e.key(), SyncType.INVALIDATE, e.version(), id))
        .toList()
    );
  }

  @Property(tries = 300)
  void byteWriterAndReaderPrimitivesRoundTrip(
    @ForAll int varInt,
    @ForAll long varLong,
    @ForAll long fixedLong,
    @ForAll("plainText") String text,
    @ForAll("nullableText") @Nullable String nullableText
  ) {
    ByteWriter writer = new ByteWriter(1);
    writer.writeVarInt(varInt);
    writer.writeVarLong(varLong);
    writer.writeLong(fixedLong);
    writer.writeString(text);
    writer.writeNullableString(nullableText);
    ByteReader reader = new ByteReader(writer.takeBytes(), 0);

    assertThat(reader.readVarInt()).isEqualTo(varInt);
    assertThat(reader.readVarLong()).isEqualTo(varLong);
    assertThat(reader.readLong()).isEqualTo(fixedLong);
    assertThat(reader.readString()).isEqualTo(text);
    assertThat(reader.readNullableString()).isEqualTo(nullableText);
    assertThat(reader.remaining()).isZero();
  }

  @Provide
  Arbitrary<String> plainText() {
    Arbitrary<Integer> codePoints = Arbitraries.oneOf(
      Arbitraries.integers().between(0x20, 0x7E),
      Arbitraries.integers().between(0x00A1, 0x024F),
      Arbitraries.integers().between(0x4E00, 0x4EFF),
      Arbitraries.integers().between(0x1F600, 0x1F64F)
    );
    return codePoints
      .list()
      .ofMinSize(0)
      .ofMaxSize(48)
      .map(list -> {
        StringBuilder sb = new StringBuilder(list.size());
        list.forEach(sb::appendCodePoint);
        return sb.toString();
      });
  }

  @Provide
  Arbitrary<@Nullable String> nullableText() {
    return plainText().injectNull(0.2d);
  }

  @Provide
  Arbitrary<String> validKey() {
    return plainText().filter(s -> !s.isBlank());
  }

  @Provide
  Arbitrary<List<String>> validKeyList() {
    return validKey().list().ofMaxSize(32);
  }

  @Provide
  Arbitrary<HotSnapshot.Entry> snapshotEntry() {
    return Combinators.combine(validKey(), Arbitraries.longs().between(1L, Long.MAX_VALUE)).as(HotSnapshot.Entry::new);
  }

  @Provide
  Arbitrary<List<HotSnapshot.Entry>> snapshotEntryList() {
    return snapshotEntry().list().ofMaxSize(24);
  }

  @Provide
  Arbitrary<SyncEntry> syncEntry() {
    return Combinators.combine(validKey(), Arbitraries.longs().between(1L, Long.MAX_VALUE)).as(SyncEntry::new);
  }

  @Provide
  Arbitrary<List<SyncEntry>> syncEntryList() {
    return syncEntry().list().ofMinSize(1).ofMaxSize(32);
  }
}
