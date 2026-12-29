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

import com.code_intelligence.jazzer.api.FuzzedDataProvider;
import com.code_intelligence.jazzer.junit.FuzzTest;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Tag;

/**
 * Fuzz harness for {@link WireCodec} raw decoding and structured round-trip invariants.
 *
 * <p>Raw and structured targets are separate {@link FuzzTest} methods so LibFuzzer guided coverage
 * is not diluted by synthetic generator branches. Malformed frames may throw only the documented
 * boundary exceptions: {@link IllegalArgumentException} for structural/length/trailing-byte
 * violations and {@link IndexOutOfBoundsException} for truncated payloads. Any other failure or
 * invariant mismatch aborts the run.
 */
@Tag("fuzz")
class WireCodecFuzzTest {

  private static final int MAX_TEXT_CHARS = 48;
  private static final int MAX_BATCH_ENTRIES = 16;
  private static final int MAX_REPORT_ENTRIES = 16;
  private static final int MAX_SNAPSHOT_ENTRIES = 16;
  private static final SyncType[] SYNC_TYPES = SyncType.values();
  private static final DecisionKind[] DECISION_KINDS = DecisionKind.values();
  private static final WorkerState[] WORKER_STATES = WorkerState.values();
  private static final Predicate<@Nullable String> ACCEPT_ALL = app -> true;
  private static final Predicate<@Nullable String> REJECT_ALL = app -> false;
  private static final WireCodec.ReportGate ACCEPT_REPORT = (app, ts, epoch, size) -> true;
  private static final WireCodec.ReportGate REJECT_REPORT = (app, ts, epoch, size) -> false;

  @FuzzTest(maxDuration = "15s")
  void fuzzRawWireCodec(FuzzedDataProvider data) {
    byte[] raw = data.consumeRemainingAsBytes();
    if (raw.length == 0) {
      assertThatThrownBy(() -> new WireFrame(raw)).isInstanceOf(IllegalArgumentException.class);
      return;
    }
    fuzzRawFrame(raw);
  }

  @FuzzTest(maxDuration = "15s")
  void fuzzStructuredCodecRoundTrips(FuzzedDataProvider data) {
    fuzzRoundTrips(new Cursor(data.consumeRemainingAsBytes()));
  }

  private static void fuzzRawFrame(byte[] raw) {
    WireFrame frame = new WireFrame(raw);
    assertDecisionKind(WireCodec.decodeDecisionKind(raw[0]), raw[0]);
    tryDecodeReport(frame);
    tryDecodeDecision(frame);
    tryDecodeHeartbeat(frame);
    tryDecodeHotSnapshot(frame);
    tryDecodeSync(frame);
    tryDecodeFrameBatch(frame);
    tryPeekSyncRoute(frame);
    tryPredicateShortCircuits(frame);
  }

  private static void assertDecisionKind(@Nullable DecisionKind kind, byte code) {
    if (code == 1) {
      assertThat(kind).isEqualTo(DecisionKind.HOT);
    } else if (code == 2) {
      assertThat(kind).isEqualTo(DecisionKind.COOL);
    } else {
      assertThat(kind).isNull();
    }
  }

  private static void tryDecodeReport(WireFrame frame) {
    try {
      ReportMessage report = WireCodec.decodeReport(frame, ACCEPT_REPORT);
      if (report != null) {
        assertThat(report.appName()).isNotNull();
        assertThat(report.size()).isBetween(0, ReportMessage.MAX_ENTRIES);
        assertThat(report.keys()).hasSize(report.size());
        assertThat(report.counts()).hasSize(report.size());
        ReportMessage decodedAgain = WireCodec.decodeReport(WireCodec.encodeReport(report), ACCEPT_REPORT);
        assertReportEquals(decodedAgain, report);
      }
      assertThat(WireCodec.decodeReport(frame, REJECT_REPORT)).isNull();
    } catch (IllegalArgumentException | IndexOutOfBoundsException ignored) {}
  }

  private static void tryDecodeDecision(WireFrame frame) {
    try {
      WorkerDecision decision = WireCodec.decodeDecision(frame, ACCEPT_ALL);
      if (decision != null) {
        assertThat(decision.key()).isNotBlank();
        assertThat(decision.stamp().epoch()).isNotNegative();
        assertThat(decision.stamp().version()).isPositive();
        WireFrame encoded = WireCodec.encodeDecision(
          decision.key(),
          decision.stamp().kind(),
          decision.stamp().version(),
          decision.stamp().epoch(),
          decision.traceId(),
          decision.stamp().nodeId(),
          null
        );
        assertThat(WireCodec.decodeDecision(encoded, ACCEPT_ALL)).isEqualTo(decision);
      }
      assertThat(WireCodec.decodeDecision(frame, REJECT_ALL)).isNull();
    } catch (IllegalArgumentException | IndexOutOfBoundsException ignored) {}
  }

  private static void tryDecodeHeartbeat(WireFrame frame) {
    try {
      WorkerHeartbeatMessage message = WireCodec.decodeHeartbeat(frame);
      if (message != null) {
        assertThat(message.epoch()).isNotNegative();
        assertThat(message.workerId()).isNotBlank();
        assertThat(WireCodec.decodeHeartbeat(WireCodec.encodeHeartbeat(message))).isEqualTo(message);
      }
    } catch (IllegalArgumentException | IndexOutOfBoundsException ignored) {}
  }

  private static void tryDecodeHotSnapshot(WireFrame frame) {
    try {
      HotSnapshot snapshot = WireCodec.decodeHotSnapshot(frame, ACCEPT_ALL);
      if (snapshot != null) {
        assertThat(snapshot.epoch()).isNotNegative();
        assertThat(snapshot.workerId()).isNotBlank();
        assertThat(snapshot.chunkIndex()).isNotNegative();
        assertThat(snapshot.fenceVersion()).isNotNegative();
        assertThat(snapshot.entries()).hasSizeLessThanOrEqualTo(ReportMessage.MAX_ENTRIES);
        assertThat(snapshot.entries()).allSatisfy(entry -> {
          assertThat(entry.key()).isNotBlank();
          assertThat(entry.version()).isPositive();
        });
        assertThat(WireCodec.decodeHotSnapshot(WireCodec.encodeHotSnapshot(snapshot), ACCEPT_ALL)).isEqualTo(snapshot);
      }
      assertThat(WireCodec.decodeHotSnapshot(frame, REJECT_ALL)).isNull();
    } catch (IllegalArgumentException | IndexOutOfBoundsException ignored) {}
  }

  private static void tryDecodeSync(WireFrame frame) {
    try {
      WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, ACCEPT_ALL, "fuzz-self");
      if (decoded instanceof WireCodec.SingleSync single) {
        assertSyncEvent(single.event());
        WireCodec.SyncRoute route = WireCodec.peekSyncRoute(frame);
        if (single.originInstance() != null) {
          WireFrame reencoded = WireCodec.encodeSync(
            route.appName(),
            single.originInstance(),
            single.originNodeId(),
            single.event().type(),
            single.event().traceId(),
            single.event().version(),
            single.event().key()
          );
          assertThat(WireCodec.decodeSync(reencoded, ACCEPT_ALL, "fuzz-self")).isEqualTo(single);
          assertThat(WireCodec.decodeSync(frame, ACCEPT_ALL, single.originInstance())).isNull();
        }
      } else if (decoded instanceof WireCodec.BatchSync batch) {
        assertThat(batch.entries()).isNotEmpty().hasSizeLessThanOrEqualTo(SyncEntry.MAX_BATCH_ENTRIES);
        SyncType batchType = batch.entries().get(0).type();
        assertThat(batchType).isIn(SyncType.INVALIDATE, SyncType.REFRESH);
        long max = 0L;
        for (SyncEvent event : batch.entries()) {
          assertThat(event.type()).isEqualTo(batchType);
          assertSyncEvent(event);
          max = Math.max(max, event.version());
        }
        assertThat(batch.maxVersion()).isEqualTo(max);
        WireCodec.SyncRoute route = WireCodec.peekSyncRoute(frame);
        if (batch.originInstance() != null) {
          List<SyncEntry> entries = batch
            .entries()
            .stream()
            .map(event -> new SyncEntry(Objects.requireNonNull(event.key()), event.version()))
            .toList();
          WireFrame reencoded = WireCodec.encodeSyncBatch(
            route.appName(),
            batch.originInstance(),
            batch.originNodeId(),
            batchType,
            batch.entries().get(0).traceId(),
            entries
          );
          assertThat(WireCodec.decodeSync(reencoded, ACCEPT_ALL, "fuzz-self")).isEqualTo(batch);
          assertThat(WireCodec.decodeSync(frame, ACCEPT_ALL, batch.originInstance())).isNull();
        }
      }
      assertThat(WireCodec.decodeSync(frame, REJECT_ALL, "fuzz-self")).isNull();
    } catch (IllegalArgumentException | IndexOutOfBoundsException ignored) {}
  }

  private static void assertSyncEvent(SyncEvent event) {
    assertThat(event.version()).isPositive();
    if (event.type() == SyncType.INVALIDATE_ALL) {
      assertThat(event.key()).isNull();
    } else {
      assertThat(event.key()).isNotBlank();
    }
  }

  private static void tryDecodeFrameBatch(WireFrame frame) {
    try {
      List<WireFrame> inner = new ArrayList<>();
      WireCodec.decodeFrameBatch(frame, inner::add);
      assertThat(inner).isNotEmpty().hasSizeLessThanOrEqualTo(WireCodec.MAX_BATCH_FRAMES);
      assertThat(inner).allSatisfy(item -> assertThat(item.tag()).isNotEqualTo(WireFrame.TAG_BATCH));
      WireFrame reencoded = WireCodec.encodeFrameBatch(inner.toArray(WireFrame[]::new), inner.size());
      List<WireFrame> decodedAgain = new ArrayList<>();
      WireCodec.decodeFrameBatch(reencoded, decodedAgain::add);
      assertThat(decodedAgain).hasSize(inner.size());
      for (int i = 0; i < inner.size(); i++) {
        assertThat(decodedAgain.get(i).bytes()).isEqualTo(inner.get(i).bytes());
      }
    } catch (IllegalArgumentException | IndexOutOfBoundsException ignored) {}
  }

  private static void tryPeekSyncRoute(WireFrame frame) {
    try {
      WireCodec.SyncRoute route = WireCodec.peekSyncRoute(frame);
      assertThat(route).isNotNull();
    } catch (IllegalArgumentException | IndexOutOfBoundsException ignored) {}
  }

  /**
   * Predicates short-circuit before entry decoding: a frame whose header parsed must answer
   * {@code null} without touching malformed trailing entries, and trailing bytes must not be
   * reported as entry-decode failures once the tenant rejects the frame.
   */
  private static void tryPredicateShortCircuits(WireFrame frame) {
    assertRejectsCleanly(() -> WireCodec.decodeReport(frame, REJECT_REPORT));
    assertRejectsCleanly(() -> WireCodec.decodeDecision(frame, REJECT_ALL));
    assertRejectsCleanly(() -> WireCodec.decodeHotSnapshot(frame, REJECT_ALL));
  }

  private static void assertRejectsCleanly(Supplier<@Nullable Object> decode) {
    try {
      assertThat(decode.get()).isNull();
    } catch (IllegalArgumentException | IndexOutOfBoundsException ignored) {
      // Header validation or truncation rejected the frame before the predicate ran.
    }
  }

  private static void assertReportEquals(@Nullable ReportMessage actual, ReportMessage expected) {
    assertThat(actual).isNotNull();
    ReportMessage nonNull = Objects.requireNonNull(actual);
    assertThat(nonNull.id()).isEqualTo(expected.id());
    assertThat(nonNull.size()).isEqualTo(expected.size());
    assertThat(nonNull.appName()).isEqualTo(expected.appName());
    assertThat(nonNull.timestamp()).isEqualTo(expected.timestamp());
    assertThat(nonNull.targetEpoch()).isEqualTo(expected.targetEpoch());
    assertThat(nonNull.keys()).containsExactly(expected.keys());
    assertThat(nonNull.counts()).containsExactly(expected.counts());
  }

  private static void fuzzRoundTrips(Cursor cursor) {
    roundTripReport(cursor);
    roundTripDecision(cursor);
    roundTripHeartbeat(cursor);
    roundTripHotSnapshot(cursor);
    roundTripSingleSync(cursor);
    roundTripSyncBatch(cursor);
    roundTripFrameBatch(cursor);
  }

  private static void roundTripReport(Cursor cursor) {
    long id = cursor.nextLong();
    long timestamp = cursor.nextLong();
    long targetEpoch = cursor.nextLong();
    String appName = normalize(cursor.nextText(MAX_TEXT_CHARS));
    int size = cursor.nextInt(MAX_REPORT_ENTRIES + 1);
    String[] keys = new String[size];
    long[] counts = new long[size];
    for (int i = 0; i < size; i++) {
      keys[i] = normalize(cursor.nextKey(MAX_TEXT_CHARS));
      counts[i] = cursor.nextLong();
    }
    ReportMessage original = new ReportMessage(id, appName, timestamp, targetEpoch, keys, counts, size);

    WireFrame encoded = WireCodec.encodeReport(original);
    ReportMessage decoded = WireCodec.decodeReport(encoded, ACCEPT_REPORT);
    assertReportEquals(decoded, original);

    // The tenant gate short-circuits before entry decoding even when trailing bytes are malformed.
    byte[] trailing = new byte[encoded.bytes().length + 1];
    System.arraycopy(encoded.bytes(), 0, trailing, 0, encoded.bytes().length);
    trailing[trailing.length - 1] = 1;
    WireFrame trailingFrame = new WireFrame(trailing);
    assertThat(WireCodec.decodeReport(trailingFrame, REJECT_REPORT)).isNull();
    assertThatThrownBy(() -> WireCodec.decodeReport(trailingFrame, ACCEPT_REPORT)).isInstanceOf(
      IllegalArgumentException.class
    );
  }

  private static void roundTripDecision(Cursor cursor) {
    long id = cursor.nextLong();
    long version = cursor.nextPositiveLong();
    long epoch = cursor.nextNonNegativeLong();
    String key = normalize(cursor.nextKey(MAX_TEXT_CHARS));
    String nodeId = normalizeNullable(cursor.nextNullableText(MAX_TEXT_CHARS));
    String appName = normalizeNullable(cursor.nextNullableText(MAX_TEXT_CHARS));
    DecisionKind kind = DECISION_KINDS[cursor.nextInt(DECISION_KINDS.length)];
    WireFrame frame = WireCodec.encodeDecision(key, kind, version, epoch, id, nodeId, appName);

    WorkerDecision decoded = WireCodec.decodeDecision(frame, ACCEPT_ALL);

    assertThat(decoded).isEqualTo(new WorkerDecision(key, new DecisionStamp(version, nodeId, epoch, kind), id));
  }

  private static void roundTripHeartbeat(Cursor cursor) {
    long id = cursor.nextLong();
    long epoch = cursor.nextNonNegativeLong();
    String workerId = normalize(cursor.nextKey(MAX_TEXT_CHARS));
    String appName = normalizeNullable(cursor.nextNullableText(MAX_TEXT_CHARS));
    WorkerState state = WORKER_STATES[cursor.nextInt(WORKER_STATES.length)];
    WorkerHeartbeatMessage original = new WorkerHeartbeatMessage(id, workerId, epoch, appName, state);

    WireFrame encoded = WireCodec.encodeHeartbeat(original);
    assertThat(WireCodec.decodeHeartbeat(encoded)).isEqualTo(original);

    // Unknown trailing state codes must always be rejected.
    byte[] badState = encoded.bytes().clone();
    badState[badState.length - 1] = (byte) (3 + cursor.nextInt(253));
    assertThat(WireCodec.decodeHeartbeat(new WireFrame(badState))).isNull();
  }

  private static void roundTripHotSnapshot(Cursor cursor) {
    long snapshotId = cursor.nextLong();
    long epoch = cursor.nextNonNegativeLong();
    long fenceVersion = cursor.nextNonNegativeLong();
    int chunkIndex = cursor.nextInt(10_000);
    boolean lastChunk = cursor.nextBoolean();
    String workerId = normalize(cursor.nextKey(MAX_TEXT_CHARS));
    String appName = normalizeNullable(cursor.nextNullableText(MAX_TEXT_CHARS));
    int size = cursor.nextInt(MAX_SNAPSHOT_ENTRIES + 1);
    List<HotSnapshot.Entry> entries = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      entries.add(new HotSnapshot.Entry(normalize(cursor.nextKey(MAX_TEXT_CHARS)), cursor.nextPositiveLong()));
    }
    HotSnapshot original = new HotSnapshot(
      snapshotId,
      workerId,
      epoch,
      fenceVersion,
      chunkIndex,
      lastChunk,
      entries,
      appName
    );

    assertThat(WireCodec.decodeHotSnapshot(WireCodec.encodeHotSnapshot(original), ACCEPT_ALL)).isEqualTo(original);
  }

  private static void roundTripSingleSync(Cursor cursor) {
    long id = cursor.nextLong();
    long version = cursor.nextPositiveLong();
    long originNodeId = cursor.nextLong();
    String origin = normalize(cursor.nextText(MAX_TEXT_CHARS));
    String appName = normalizeNullable(cursor.nextNullableText(MAX_TEXT_CHARS));
    SyncType type = SYNC_TYPES[cursor.nextInt(SYNC_TYPES.length)];
    String key = type == SyncType.INVALIDATE_ALL ? null : normalize(cursor.nextKey(MAX_TEXT_CHARS));
    WireFrame frame = WireCodec.encodeSync(appName, origin, originNodeId, type, id, version, key);

    assertThat(WireCodec.peekSyncRoute(frame)).isEqualTo(new WireCodec.SyncRoute(appName, origin));
    assertThat(WireCodec.decodeSync(frame, ACCEPT_ALL, origin + "-self")).isEqualTo(
      new WireCodec.SingleSync(origin, originNodeId, new SyncEvent(key, type, version, id))
    );
    assertThat(WireCodec.decodeSync(frame, ACCEPT_ALL, origin)).isNull();
  }

  private static void roundTripSyncBatch(Cursor cursor) {
    long id = cursor.nextLong();
    long originNodeId = cursor.nextLong();
    String origin = normalize(cursor.nextText(MAX_TEXT_CHARS));
    String appName = normalizeNullable(cursor.nextNullableText(MAX_TEXT_CHARS));
    int size = 1 + cursor.nextInt(MAX_BATCH_ENTRIES);
    List<SyncEntry> entries = new ArrayList<>(size);
    long maxVersion = 0L;
    for (int i = 0; i < size; i++) {
      long version = cursor.nextPositiveLong();
      entries.add(new SyncEntry(normalize(cursor.nextKey(MAX_TEXT_CHARS)), version));
      maxVersion = Math.max(maxVersion, version);
    }
    SyncType batchType = cursor.nextBoolean() ? SyncType.REFRESH : SyncType.INVALIDATE;
    WireFrame frame = WireCodec.encodeSyncBatch(appName, origin, originNodeId, batchType, id, entries);

    assertThat(WireCodec.peekSyncRoute(frame)).isEqualTo(new WireCodec.SyncRoute(appName, origin));
    WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, ACCEPT_ALL, origin + "-self");
    assertThat(decoded).isInstanceOf(WireCodec.BatchSync.class);
    WireCodec.BatchSync batch = (WireCodec.BatchSync) Objects.requireNonNull(decoded);
    assertThat(batch.originInstance()).isEqualTo(origin);
    assertThat(batch.originNodeId()).isEqualTo(originNodeId);
    assertThat(batch.maxVersion()).isEqualTo(maxVersion);
    assertThat(batch.entries()).containsExactlyElementsOf(
      entries
        .stream()
        .map(e -> new SyncEvent(e.key(), batchType, e.version(), id))
        .toList()
    );
  }

  private static void roundTripFrameBatch(Cursor cursor) {
    int count = 1 + cursor.nextInt(4);
    WireFrame[] frames = new WireFrame[count];
    for (int i = 0; i < count; i++) {
      String workerId = normalize(cursor.nextKey(MAX_TEXT_CHARS));
      frames[i] = WireCodec.encodeHeartbeat(
        new WorkerHeartbeatMessage(cursor.nextLong(), workerId, cursor.nextNonNegativeLong(), null)
      );
    }
    WireFrame bundle = WireCodec.encodeFrameBatch(frames, count);
    List<WireFrame> unpacked = new ArrayList<>(count);
    WireCodec.decodeFrameBatch(bundle, unpacked::add);
    assertThat(unpacked).hasSize(count);
    for (int i = 0; i < count; i++) {
      assertThat(unpacked.get(i).bytes()).isEqualTo(frames[i].bytes());
    }
  }

  /** Matches {@link ByteWriter}'s lossy replacement of unpaired surrogates with {@code '?'}. */
  private static String normalize(String value) {
    StringBuilder out = null;
    int length = value.length();
    for (int i = 0; i < length; i++) {
      char c = value.charAt(i);
      boolean highWithLow =
        Character.isHighSurrogate(c) && i + 1 < length && Character.isLowSurrogate(value.charAt(i + 1));
      boolean loneSurrogate =
        Character.isSurrogate(c) &&
        !highWithLow &&
        !(Character.isLowSurrogate(c) && i > 0 && Character.isHighSurrogate(value.charAt(i - 1)));
      if (loneSurrogate) {
        if (out == null) {
          out = new StringBuilder(value.length());
          out.append(value, 0, i);
        }
        out.append('?');
      } else if (out != null) {
        out.append(c);
        if (highWithLow) {
          out.append(value.charAt(++i));
        }
      }
    }
    return out == null ? value : out.toString();
  }

  private static @Nullable String normalizeNullable(@Nullable String value) {
    return value == null ? null : normalize(value);
  }

  /**
   * Deterministic reader over raw fuzz bytes so structured round-trips reuse the exact bytes
   * without consuming bytes from the front or end of raw binary seeds.
   */
  private static final class Cursor {

    private int pos;
    private final byte[] bytes;

    private Cursor(byte[] bytes) {
      this.bytes = bytes;
    }

    private byte nextByte() {
      return pos < bytes.length ? bytes[pos++] : 0;
    }

    private boolean nextBoolean() {
      return (nextByte() & 1) != 0;
    }

    private int nextInt(int bound) {
      int value =
        bound <= 256
          ? Byte.toUnsignedInt(nextByte())
          : (Byte.toUnsignedInt(nextByte()) << 8) | Byte.toUnsignedInt(nextByte());
      return value % bound;
    }

    private long nextLong() {
      long value = 0L;
      for (int i = 0; i < Long.BYTES; i++) {
        value = (value << 8) | Byte.toUnsignedLong(nextByte());
      }
      return value;
    }

    private long nextNonNegativeLong() {
      return nextLong() & Long.MAX_VALUE;
    }

    private long nextPositiveLong() {
      long value = nextNonNegativeLong();
      return value == 0L ? 1L : value;
    }

    private @Nullable String nextNullableText(int maxChars) {
      return nextInt(5) == 0 ? null : nextText(maxChars);
    }

    private String nextKey(int maxChars) {
      String text = nextText(maxChars);
      return text.isBlank() ? "k" + nextInt(10) : text;
    }

    private String nextText(int maxChars) {
      int length = nextInt(maxChars + 1);
      StringBuilder out = new StringBuilder(length * 2);
      for (int i = 0; i < length; i++) {
        int pick = Byte.toUnsignedInt(nextByte());
        if (pick < 0x20) {
          // NUL and the other C0 control characters.
          out.append((char) pick);
        } else if (pick < 0x50) {
          out.append((char) (0x20 + (pick - 0x20)));
        } else if (pick < 0x80) {
          out.append((char) (0x00A1 + (pick - 0x50)));
        } else if (pick < 0xB0) {
          out.append((char) (0x4E00 + (pick - 0x80)));
        } else if (pick < 0xE0) {
          out.appendCodePoint(0x1F600 + (pick - 0xB0));
        } else if (pick < 0xF0) {
          // Deliberately emit an unpaired high surrogate.
          out.append((char) (0xD800 + (pick - 0xE0)));
        } else if (pick < 0xF8) {
          // Deliberately emit an unpaired low surrogate.
          out.append((char) (0xDC00 + (pick - 0xF0)));
        } else {
          out.append('\n');
        }
      }
      return out.toString();
    }
  }
}
