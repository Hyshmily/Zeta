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

import static io.github.hyshmily.zeta.cache.CacheKeysPolicy.invalidCacheKey;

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
import io.github.hyshmily.zeta.util.Internal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;

/**
 * The one encoder and decoder of every frame kind on the wire: report, sync, decision, heartbeat
 * and hot snapshot.
 *
 * <p>Every frame starts with its {@link WireFrame#tag()} and the sender's application name, which is
 * non-nullable on report frames and nullable on other frames so unlabelled peers stay decodable. A report's tenant, incarnation and
 * staleness gates run inside the decoder from the frame's fixed header, before the entry count is
 * trusted and long before the keys and counts are allocated: a Worker that is disabled, restarted or
 * serving another application drops the batch without decoding a single key.
 *
 * <p>Fields are ordered so a frame that must be rejected is rejected before the work: a decision
 * carries its version ahead of the key, a report carries its entry count ahead of the entries, and a
 * sync batch carries its count ahead of them. Decoding is unchecked past the declared fields — a
 * truncated frame throws and is dropped by the transport's single guard.
 */
@Internal
public final class WireCodec {

  /** Maximum number of inner frames permitted in one {@link WireFrame#TAG_BATCH} bundle. */
  public static final int MAX_BATCH_FRAMES = 128;

  /** Wire operation codes carried in decision frames; explicit values are independent of enum order. */
  private static final byte DECISION_WIRE_HOT = 1;
  private static final byte DECISION_WIRE_COOL = 2;

  /** Mutually exclusive state codes carried in the trailing byte of heartbeat frames; independent of enum order. */
  private static final byte WORKER_STATE_ACTIVE = 0;
  private static final byte WORKER_STATE_DRAINING = 1;
  private static final byte WORKER_STATE_WARMING = 2;

  /** Wire operation codes carried in sync frames; explicit values are independent of enum order. */
  private static final byte SYNC_WIRE_INVALIDATE = 1;
  private static final byte SYNC_WIRE_REFRESH = 2;
  private static final byte SYNC_WIRE_INVALIDATE_ALL = 3;
  private static final byte SYNC_WIRE_INVALIDATE_PREFIX = 4;
  private static final byte SYNC_WIRE_INVALIDATE_BATCH = 5;
  private static final byte SYNC_WIRE_REFRESH_BATCH = 6;

  private WireCodec() {}

  /**
   * Encodes one report batch.
   *
   * <p>Layout: {@code [tag][appName][id][timestamp][targetEpoch][size]([key][count])*size}.
   *
   * @param message the batch
   * @return the frame
   */
  public static WireFrame encodeReport(ReportMessage message) {
    int size = message.size();
    String[] keys = message.keys();
    long[] counts = message.counts();
    int capacity = 1 + ByteWriter.encodedStringSize(message.appName()) + Long.BYTES * 3 + ByteWriter.varIntSize(size);
    for (int i = 0; i < size; i++) {
      capacity += ByteWriter.encodedStringSize(keys[i]) + ByteWriter.varLongSize(counts[i]);
    }
    ByteWriter writer = new ByteWriter(capacity);
    writer.writeByte(WireFrame.TAG_REPORT);
    writer.writeString(message.appName());
    writer.writeLong(message.id());
    writer.writeLong(message.timestamp());
    writer.writeLong(message.targetEpoch());
    writer.writeVarInt(size);
    for (int i = 0; i < size; i++) {
      writer.writeString(keys[i]);
      writer.writeVarLong(counts[i]);
    }
    return new WireFrame(writer.takeBytes());
  }

  /**
   * The header of a report batch, judged before its entries are decoded.
   *
   * <p>The Worker's ingest gates — tenant, detection switch, incarnation fence, staleness — read
   * only fixed-width fields, so they must run before the decoder sizes two arrays from a count and
   * UTF-8 decodes up to {@link ReportMessage#MAX_ENTRIES} keys. A batch addressed to a previous
   * incarnation arrives in bulk right after a restart; decoding it first burned the whole batch's
   * allocation to learn a fact the frame header already carried.
   */
  @FunctionalInterface
  public interface ReportGate {
    /**
     * @param appName     the sender's tenant, or {@code null} when the frame declares none
     * @param timestamp   the batch's wall-clock send time
     * @param targetEpoch the Worker incarnation the batch was addressed to
     * @param size        the declared entry count, not yet validated
     * @return {@code true} to decode the batch, {@code false} to drop it undecoded
     */
    boolean accept(@Nullable String appName, long timestamp, long targetEpoch, int size);
  }

  /**
   * Decodes one report batch, applying the caller's header gate before the batch's arrays are
   * allocated.
   *
   * @param frame the report frame
   * @param gate  the ingest gate, applied to the frame's tenant and header fields
   * @return the batch, or {@code null} when the gate refuses it
   * @throws IllegalArgumentException when the declared entry count cannot fit the frame or the frame
   *                                  carries bytes past its entries
   */
  public static @Nullable ReportMessage decodeReport(WireFrame frame, ReportGate gate) {
    ByteReader reader = body(frame);
    String appName = reader.readString();
    long id = reader.readLong();
    long timestamp = reader.readLong();
    long targetEpoch = reader.readLong();
    int size = reader.readVarInt();
    // Validated before the gate: every entry needs at least a one-byte key length and a one-byte
    // count varint, so two bytes is the wire format's true minimum. A malformed 30-byte frame that
    // declares a huge count must not reach a gate that counts what it drops — the count would be
    // reported as a workload instead of a decode failure, and the metric could saturate.
    if (size < 0 || size > ReportMessage.MAX_ENTRIES || size > reader.remaining() / 2) {
      throw new IllegalArgumentException("Malformed report entry count: " + size);
    }
    if (!gate.accept(appName, timestamp, targetEpoch, size)) {
      return null;
    }
    String[] keys = new String[size];
    long[] counts = new long[size];
    for (int i = 0; i < size; i++) {
      keys[i] = reader.readString();
      counts[i] = reader.readVarLong();
    }
    requireFullyConsumed(reader, "report");
    return new ReportMessage(id, appName, timestamp, targetEpoch, keys, counts, size);
  }

  /**
   * Encodes one heat decision.
   *
   * <p>Layout: {@code [tag][appName][kind][version][epoch][messageId][nodeId][cacheKey]}. The flat
   * parameters mirror that layout, so the Worker's broadcaster encodes a decision without building
   * a decision/stamp pair first.
   *
   * @param cacheKey the decided key
   * @param kind     the decision operation
   * @param version  the causal decision version
   * @param epoch    the deciding Worker's epoch
   * @param id       the message trace id
   * @param nodeId   the deciding Worker's node id, or {@code null}
   * @param appName  the sending Worker's tenant, or {@code null} when it declares none
   * @return the frame
   */
  public static WireFrame encodeDecision(
    String cacheKey,
    DecisionKind kind,
    long version,
    long epoch,
    long id,
    @Nullable String nodeId,
    @Nullable String appName
  ) {
    ByteWriter writer = new ByteWriter(
      1 +
        ByteWriter.encodedNullableStringSize(appName) +
        1 +
        Long.BYTES * 3 +
        ByteWriter.encodedNullableStringSize(nodeId) +
        ByteWriter.encodedStringSize(cacheKey)
    );
    writer.writeByte(WireFrame.TAG_DECISION);
    writer.writeNullableString(appName);
    writer.writeByte(decisionWireCode(kind));
    writer.writeLong(version);
    writer.writeLong(epoch);
    writer.writeLong(id);
    writer.writeNullableString(nodeId);
    writer.writeString(cacheKey);
    return new WireFrame(writer.takeBytes());
  }

  /**
   * Decodes one heat decision.
   *
   * <p>Serves as the decision plane's validation boundary: an unknown kind and a non-positive
   * version are dropped here, ahead of the key, so downstream handlers only observe positive,
   * orderable stamps.
   *
   * @param frame     the decision frame
   * @param acceptApp the tenant gate, applied to the sender's application name
   * @return the decision, or {@code null} when the gate refuses the sender or the frame is unusable
   */
  public static @Nullable WorkerDecision decodeDecision(WireFrame frame, Predicate<@Nullable String> acceptApp) {
    ByteReader reader = body(frame);
    if (!acceptApp.test(reader.readNullableString())) {
      return null;
    }
    DecisionKind kind = decodeDecisionKind(reader.readByte());
    if (kind == null) {
      return null;
    }
    long version = reader.readLong();
    if (version <= 0L) {
      return null;
    }
    long epoch = reader.readLong();
    if (epoch < 0L) {
      // No Worker mints a negative incarnation; admitting one would write a lease whose stamp can
      // never be outranked by a real decision, or trip the epoch-regression alarm for a healthy node.
      return null;
    }
    long id = reader.readLong();
    String nodeId = reader.readNullableString();
    String cacheKey = reader.readString();
    if (invalidCacheKey(cacheKey) || reader.remaining() != 0) {
      return null;
    }
    return new WorkerDecision(cacheKey, new DecisionStamp(version, nodeId, epoch, kind), id);
  }

  /**
   * Encodes one heartbeat.
   *
   * <p>Layout: {@code [tag][appName][messageId][epoch][workerId][state]}.
   *
   * @param message the heartbeat
   * @return the frame
   */
  public static WireFrame encodeHeartbeat(WorkerHeartbeatMessage message) {
    ByteWriter writer = new ByteWriter(
      1 +
        ByteWriter.encodedNullableStringSize(message.appName()) +
        Long.BYTES * 2 +
        ByteWriter.encodedStringSize(message.workerId()) +
        1
    );
    writer.writeByte(WireFrame.TAG_HEARTBEAT);
    writer.writeNullableString(message.appName());
    writer.writeLong(message.id());
    writer.writeLong(message.epoch());
    writer.writeString(message.workerId());
    writer.writeByte(workerStateWireCode(message.state()));
    return new WireFrame(writer.takeBytes());
  }

  /**
   * Decodes one heartbeat. A heartbeat without a Worker identity, with a negative epoch, with an
   * unknown state code, or with trailing bytes is dropped.
   *
   * @param frame the heartbeat frame
   * @return the heartbeat, or {@code null} when the frame is invalid
   */
  public static @Nullable WorkerHeartbeatMessage decodeHeartbeat(WireFrame frame) {
    ByteReader reader = body(frame);
    String appName = reader.readNullableString();
    long id = reader.readLong();
    long epoch = reader.readLong();
    String workerId = reader.readString();
    WorkerState state = decodeWorkerState(reader.readByte());
    // A negative epoch is not an incarnation this or any Worker could have minted; letting it into
    // the health table would make every same-node comparison treat the record as the newest.
    return workerId.isBlank() || epoch < 0L || state == null || reader.remaining() != 0
      ? null
      : new WorkerHeartbeatMessage(id, workerId, epoch, appName, state);
  }

  /**
   * Encodes one chunk of a HOT snapshot.
   *
   * <p>Layout: {@code [tag][appName][snapshotId][workerId][epoch][fenceVersion][chunkIndex][last]
   * [size]([key][version])*size}.
   *
   * @param snapshot the chunk
   * @return the frame
   */
  public static WireFrame encodeHotSnapshot(HotSnapshot snapshot) {
    int size = snapshot.entries().size();
    ByteWriter writer = newHotSnapshotWriter(snapshot, size);
    writer.writeByte(WireFrame.TAG_HOT_SNAPSHOT);
    writer.writeNullableString(snapshot.appName());
    writer.writeLong(snapshot.snapshotId());
    writer.writeString(snapshot.workerId());
    writer.writeLong(snapshot.epoch());
    writer.writeLong(snapshot.fenceVersion());
    writer.writeVarInt(snapshot.chunkIndex());
    writer.writeByte(snapshot.lastChunk() ? 1 : 0);
    writer.writeVarInt(size);
    for (HotSnapshot.Entry entry : snapshot.entries()) {
      writer.writeString(entry.key());
      writer.writeLong(entry.version());
    }
    return new WireFrame(writer.takeBytes());
  }

  private static ByteWriter newHotSnapshotWriter(HotSnapshot snapshot, int size) {
    int capacity =
      1 +
      ByteWriter.encodedNullableStringSize(snapshot.appName()) +
      Long.BYTES * 3 +
      ByteWriter.encodedStringSize(snapshot.workerId()) +
      ByteWriter.varIntSize(snapshot.chunkIndex()) +
      1 +
      ByteWriter.varIntSize(size);
    for (HotSnapshot.Entry entry : snapshot.entries()) {
      capacity += ByteWriter.encodedStringSize(entry.key()) + Long.BYTES;
    }
    return new ByteWriter(capacity);
  }

  /**
   * Decodes one HOT snapshot chunk. Unusable entries are dropped rather than voiding the chunk: a
   * blank key or a non-positive version names no lease, and the rest of the chunk still describes
   * real heat. The header is validated after the tenant gate and before the entries, so a foreign
   * sender's chunk is dropped without an array allocation.
   *
   * @param frame     the snapshot frame
   * @param acceptApp the tenant gate, applied to the sender's application name
   * @return the chunk, or {@code null} when the gate refuses the sender or the header is impossible
   * @throws IllegalArgumentException when the declared entry count cannot fit the frame or the frame
   *                                  carries bytes past its entries
   */
  public static @Nullable HotSnapshot decodeHotSnapshot(WireFrame frame, Predicate<@Nullable String> acceptApp) {
    ByteReader reader = body(frame);
    String appName = reader.readNullableString();
    if (!acceptApp.test(appName)) {
      return null;
    }
    long snapshotId = reader.readLong();
    String workerId = reader.readString();
    long epoch = reader.readLong();
    long fenceVersion = reader.readLong();
    int chunkIndex = reader.readVarInt();
    boolean lastChunk = reader.readByte() != 0;
    // The identity and position fields are judged before the entry count sizes an ArrayList: a
    // negative epoch or index is decidable from eight bytes per field, and reading up to 100 000
    // entries first spends the whole chunk's allocation to learn a fact the header already carried.
    if (workerId.isBlank() || epoch < 0L || fenceVersion < 0L || chunkIndex < 0) {
      return null;
    }
    int size = reader.readVarInt();
    // Each entry costs a one-byte key length, an eight-byte version and at least a zero-byte key.
    if (size < 0 || size > ReportMessage.MAX_ENTRIES || size > reader.remaining() / 9) {
      throw new IllegalArgumentException("Malformed hot snapshot entry count: " + size);
    }
    List<HotSnapshot.Entry> entries = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      String key = reader.readString();
      long version = reader.readLong();
      if (!invalidCacheKey(key) && version > 0L) {
        entries.add(new HotSnapshot.Entry(key, version));
      }
    }
    requireFullyConsumed(reader, "hot snapshot");
    return new HotSnapshot(snapshotId, workerId, epoch, fenceVersion, chunkIndex, lastChunk, entries, appName);
  }

  /**
   * The two routing fields of a sync frame, read without decoding the operation behind them.
   *
   * @param appName        the sender's tenant, or {@code null}
   * @param originInstance the publishing instance, or {@code null}
   */
  public record SyncRoute(@Nullable String appName, @Nullable String originInstance) {}

  /**
   * One decoded sync frame: either a single operation or a decomposed multi-key invalidation batch.
   */
  public sealed interface DecodedSync permits SingleSync, BatchSync {
    @Nullable
    String originInstance();

    long originNodeId();
  }

  /**
   * One decoded single-key or clear sync operation.
   *
   * @param originInstance the publishing instance, or {@code null}
   * @param originNodeId   the publishing instance's data-version node id
   * @param event          the decoded sync operation
   */
  public record SingleSync(
    @Nullable String originInstance,
    long originNodeId,
    SyncEvent event
  ) implements DecodedSync {}

  /**
   * Bundles {@code count} non-batch frames into one {@link WireFrame#TAG_BATCH} frame.
   *
   * <p>Layout: {@code [TAG_BATCH][count:varint]([len:varint][frameBytes])*count}.
   *
   * @param frames source array containing at least {@code count} non-null, non-batch frames
   * @param count  number of frames to bundle, in {@code [1, MAX_BATCH_FRAMES]}
   * @return the encoded bundle frame
   * @throws IllegalArgumentException when {@code count} is out of range, an entry is a nested
   *                                  {@link WireFrame#TAG_BATCH}, or the bundle exceeds
   *                                  {@link WireFrame#MAX_FRAME_BYTES}
   */
  public static WireFrame encodeFrameBatch(WireFrame[] frames, int count) {
    if (count <= 0 || count > MAX_BATCH_FRAMES || count > frames.length) {
      throw new IllegalArgumentException("Invalid batch frame count: " + count);
    }
    ByteWriter writer = newBatchFrameWriter(frames, count);
    writer.writeByte(WireFrame.TAG_BATCH);
    writer.writeVarInt(count);
    for (int i = 0; i < count; i++) {
      byte[] raw = frames[i].bytes();
      writer.writeVarInt(raw.length);
      writer.writeBytes(raw);
    }
    return new WireFrame(writer.takeBytes());
  }

  private static ByteWriter newBatchFrameWriter(WireFrame[] frames, int count) {
    long capacity = 1L + ByteWriter.varIntSize(count);
    for (int i = 0; i < count; i++) {
      WireFrame frame = Objects.requireNonNull(frames[i], "batch frame must not be null");
      if (frame.tag() == WireFrame.TAG_BATCH) {
        throw new IllegalArgumentException("Nested TAG_BATCH frame is forbidden");
      }
      int size = frame.size();
      capacity += ByteWriter.varIntSize(size) + (long) size;
      if (capacity > WireFrame.MAX_FRAME_BYTES) {
        throw new IllegalArgumentException("Batch frame exceeds " + WireFrame.MAX_FRAME_BYTES + " bytes");
      }
    }
    return new ByteWriter((int) capacity);
  }

  /**
   * Validates and unpacks a {@link WireFrame#TAG_BATCH} frame, emitting inner frames to
   * {@code consumer} only after every entry length, non-nesting rule, and exact payload consumption
   * pass validation.
   *
   * @param batch    the bundle frame
   * @param consumer receiver invoked in wire order for each validated inner frame
   * @throws IllegalArgumentException when the tag, count, varint, entry length, nesting rule, or
   *                                  trailing bytes are invalid
   */
  public static void decodeFrameBatch(WireFrame batch, Consumer<WireFrame> consumer) {
    if (batch.tag() != WireFrame.TAG_BATCH) {
      throw new IllegalArgumentException("Expected TAG_BATCH frame, got tag " + batch.tag());
    }
    byte[] bytes = batch.bytes();
    long countState = readBatchVarInt(bytes, 1);
    int pos = (int) (countState >>> 32);
    int count = (int) countState;
    int remaining = bytes.length - pos;
    // Each entry occupies at least a one-byte length varint and a one-byte frame tag.
    if (count <= 0 || count > MAX_BATCH_FRAMES || count > remaining / 2) {
      throw new IllegalArgumentException("Malformed batch frame count: " + count);
    }
    long[] spans = new long[count];
    for (int i = 0; i < count; i++) {
      long lenState = readBatchVarInt(bytes, pos);
      pos = (int) (lenState >>> 32);
      int len = (int) lenState;
      if (len <= 0 || len > bytes.length - pos) {
        throw new IllegalArgumentException("Malformed batch entry length: " + len);
      }
      if (bytes[pos] == WireFrame.TAG_BATCH) {
        throw new IllegalArgumentException("Nested TAG_BATCH frame is forbidden");
      }
      spans[i] = ((long) pos << 32) | (len & 0xFFFFFFFFL);
      pos += len;
    }
    if (pos != bytes.length) {
      throw new IllegalArgumentException("Trailing bytes in batch frame");
    }
    for (int i = 0; i < count; i++) {
      long span = spans[i];
      int start = (int) (span >>> 32);
      int len = (int) span;
      consumer.accept(new WireFrame(Arrays.copyOfRange(bytes, start, start + len)));
    }
  }

  /**
   * Reads an unsigned varint at {@code pos}, packing {@code (nextPos << 32) | (value & 0xFFFFFFFFL)}
   * to avoid cursor allocation.
   */
  private static long readBatchVarInt(byte[] bytes, int pos) {
    int result = 0;
    for (int shift = 0; shift < Integer.SIZE; shift += 7) {
      if (pos >= bytes.length) {
        throw new IllegalArgumentException("Truncated varint in batch frame");
      }
      byte next = bytes[pos++];
      if (shift == 28 && (next & 0xF0) != 0) {
        throw new IllegalArgumentException("Malformed varint in batch frame");
      }
      result |= (next & 0x7F) << shift;
      if ((next & 0x80) == 0) {
        return ((long) pos << 32) | (result & 0xFFFFFFFFL);
      }
    }
    throw new IllegalArgumentException("Malformed varint in batch frame");
  }

  /**
   * Per-key operations decomposed from one batch frame and the frame's highest stamp.
   *
   * @param originInstance the publishing instance, or {@code null}
   * @param originNodeId   the publishing instance's data-version node id
   * @param entries        non-empty list of per-key {@link SyncType#INVALIDATE} or
   *                       {@link SyncType#REFRESH} events
   * @param maxVersion     the highest entry version
   */
  public record BatchSync(
    @Nullable String originInstance,
    long originNodeId,
    List<SyncEvent> entries,
    long maxVersion
  ) implements DecodedSync {}

  /**
   * Encodes one single-key or clear operation.
   *
   * <p>Layout: {@code [tag][appName][originInstance][originNodeId][type][messageId][version]} plus
   * the key for every type except {@link SyncType#INVALIDATE_ALL}, whose target is the whole table.
   *
   * @param appName        the sender's tenant, or {@code null}
   * @param originInstance the publishing instance
   * @param originNodeId   the publisher's data-version node id
   * @param type           the operation
   * @param id             the message trace id
   * @param version        the positive data version
   * @param key            the business key or prefix; ignored for {@code INVALIDATE_ALL}
   * @return the frame
   */
  public static WireFrame encodeSync(
    @Nullable String appName,
    String originInstance,
    long originNodeId,
    SyncType type,
    long id,
    long version,
    @Nullable String key
  ) {
    String resolvedKey =
      type == SyncType.INVALIDATE_ALL ? null : Objects.requireNonNull(key, "key must not be null for " + type);
    ByteWriter writer = new ByteWriter(
      syncHeadSize(appName, originInstance, originNodeId) +
        Long.BYTES +
        (resolvedKey == null ? 0 : ByteWriter.encodedStringSize(resolvedKey))
    );
    writeSyncHead(writer, appName, originInstance, originNodeId, syncWireCode(type), id);
    writer.writeLong(version);
    if (resolvedKey != null) {
      writer.writeString(resolvedKey);
    }
    return new WireFrame(writer.takeBytes());
  }

  /**
   * Encodes one multi-key invalidation batch.
   *
   * <p>Layout: the sync head with the invalidate-batch wire code ({@code 5}), then an entry count
   * and per entry the key and its version.
   *
   * @param appName        the sender's tenant, or {@code null}
   * @param originInstance the publishing instance
   * @param originNodeId   the publisher's data-version node id
   * @param id             the message trace id
   * @param entries        the non-empty chunk, at most {@link SyncEntry#MAX_BATCH_ENTRIES} long
   * @return the frame
   */
  public static WireFrame encodeSyncBatch(
    @Nullable String appName,
    String originInstance,
    long originNodeId,
    long id,
    List<SyncEntry> entries
  ) {
    return encodeSyncBatch(appName, originInstance, originNodeId, SyncType.INVALIDATE, id, entries);
  }

  /**
   * Encodes one multi-key {@link SyncType#INVALIDATE} or {@link SyncType#REFRESH} batch.
   *
   * <p>Layout: the sync head with the batch wire code ({@code 5} for invalidation, {@code 6} for
   * refresh), then an entry count and per entry the key and its version.
   *
   * @param appName        the sender's tenant, or {@code null}
   * @param originInstance the publishing instance
   * @param originNodeId   the publisher's data-version node id
   * @param batchType      either {@link SyncType#INVALIDATE} or {@link SyncType#REFRESH}
   * @param id             the message trace id
   * @param entries        the non-empty chunk, at most {@link SyncEntry#MAX_BATCH_ENTRIES} long
   * @return the frame
   */
  public static WireFrame encodeSyncBatch(
    @Nullable String appName,
    String originInstance,
    long originNodeId,
    SyncType batchType,
    long id,
    List<SyncEntry> entries
  ) {
    byte wireCode = switch (batchType) {
      case INVALIDATE -> SYNC_WIRE_INVALIDATE_BATCH;
      case REFRESH -> SYNC_WIRE_REFRESH_BATCH;
      default -> throw new IllegalArgumentException("Unsupported sync batch type: " + batchType);
    };
    int capacity = syncHeadSize(appName, originInstance, originNodeId) + ByteWriter.varIntSize(entries.size());
    for (SyncEntry entry : entries) {
      capacity += ByteWriter.encodedStringSize(entry.key()) + Long.BYTES;
    }
    ByteWriter writer = new ByteWriter(capacity);
    writeSyncHead(writer, appName, originInstance, originNodeId, wireCode, id);
    writer.writeVarInt(entries.size());
    for (SyncEntry entry : entries) {
      writer.writeString(entry.key());
      writer.writeLong(entry.version());
    }
    return new WireFrame(writer.takeBytes());
  }

  /** Exact byte count of {@link #writeSyncHead}. */
  private static int syncHeadSize(@Nullable String appName, String originInstance, long originNodeId) {
    return (
      1 +
      ByteWriter.encodedNullableStringSize(appName) +
      ByteWriter.encodedNullableStringSize(originInstance) +
      ByteWriter.varLongSize(originNodeId) +
      1 +
      Long.BYTES
    );
  }

  /**
   * Encodes a nullable string field once for repeated byte-level comparisons against wire headers.
   *
   * @param value the text, or {@code null}
   * @return the exact wire representation written by {@link ByteWriter#writeNullableString(String)}
   */
  public static byte[] encodedNullableString(@Nullable String value) {
    ByteWriter writer = new ByteWriter(ByteWriter.encodedNullableStringSize(value));
    writer.writeNullableString(value);
    return writer.takeBytes();
  }

  /**
   * Compares the tenant field of a sync frame directly against pre-encoded bytes without allocating.
   *
   * @param frame               the sync frame
   * @param expectedTenantField bytes produced by {@link #encodedNullableString(String)}
   * @return {@code true} when the encoded tenant prefix matches exactly
   */
  public static boolean matchesSyncTenant(WireFrame frame, byte[] expectedTenantField) {
    byte[] bytes = frame.bytes();
    int end = 1 + expectedTenantField.length;
    return end <= bytes.length && Arrays.equals(bytes, 1, end, expectedTenantField, 0, expectedTenantField.length);
  }

  /**
   * Reads a sync frame's origin instance after a matched tenant field, returning
   * {@code peerInstanceId} without allocation when the wire bytes match its ASCII encoding.
   *
   * @param frame             the sync frame whose tenant field already matched
   * @param tenantFieldLength byte length of the pre-encoded tenant field
   * @param peerInstanceId    expected peer instance id from call metadata, or {@code null}
   * @return the origin instance id, or {@code null} when the frame carries none
   */
  public static @Nullable String syncOriginInstance(
    WireFrame frame,
    int tenantFieldLength,
    @Nullable String peerInstanceId
  ) {
    byte[] bytes = frame.bytes();
    int originStart = 1 + tenantFieldLength;
    if (originStart >= bytes.length) {
      throw new IndexOutOfBoundsException("Truncated sync frame origin");
    }
    if (bytes[originStart] == 0) {
      return null;
    }
    if (peerInstanceId != null && matchesAsciiNullableString(bytes, originStart, peerInstanceId)) {
      return peerInstanceId;
    }
    return new ByteReader(bytes, originStart).readNullableString();
  }

  /** Zero-allocation match of a nullable ASCII wire string against an expected {@link String}. */
  private static boolean matchesAsciiNullableString(byte[] bytes, int offset, String expected) {
    int len = expected.length();
    if (len >= 0x7F || offset + 1 + len > bytes.length || (bytes[offset] & 0xFF) != len + 1) {
      return false;
    }
    for (int i = 0; i < len; i++) {
      char c = expected.charAt(i);
      if (c >= 0x80 || bytes[offset + 1 + i] != (byte) c) {
        return false;
      }
    }
    return true;
  }

  /**
   * Reads only the two routing fields, for a relay that forwards the frame unchanged.
   *
   * @param frame the sync frame
   * @return the tenant and the publishing instance
   */
  public static SyncRoute peekSyncRoute(WireFrame frame) {
    ByteReader reader = body(frame);
    return new SyncRoute(reader.readNullableString(), reader.readNullableString());
  }

  /**
   * Decodes one sync frame.
   *
   * <p>Applies the tenant gate and the self-origin drop before the operation is read, then decodes
   * either the batch into per-key operations or the single operation, straight into the
   * {@link SyncEvent} the policy plane consumes. A batch whose declared count is out of range, whose
   * entries are all unusable, or which leaves bytes behind is rejected whole: a receiver that
   * disagrees with the sender about the entry count must not import part of a batch.
   *
   * @param frame          the sync frame
   * @param acceptApp      the tenant gate, applied to the sender's application name
   * @param selfInstanceId this instance's id, whose own fan-out echo is dropped
   * @return the decoded frame, or {@code null} when it is filtered out or unusable
   */
  public static @Nullable DecodedSync decodeSync(
    WireFrame frame,
    Predicate<@Nullable String> acceptApp,
    String selfInstanceId
  ) {
    ByteReader reader = body(frame);
    if (!acceptApp.test(reader.readNullableString())) {
      return null;
    }
    String origin = reader.readNullableString();
    if (selfInstanceId.equals(origin)) {
      return null;
    }
    long originNodeId = reader.readVarLong();
    byte wireCode = reader.readByte();
    if (wireCode == SYNC_WIRE_INVALIDATE_BATCH) {
      return decodeBatch(reader, origin, originNodeId, reader.readLong(), SyncType.INVALIDATE);
    }
    if (wireCode == SYNC_WIRE_REFRESH_BATCH) {
      return decodeBatch(reader, origin, originNodeId, reader.readLong(), SyncType.REFRESH);
    }
    SyncType type = syncTypeFromWire(wireCode);
    if (type == null) {
      return null;
    }
    long id = reader.readLong();

    long version = reader.readLong();
    if (version <= 0L) {
      return null;
    }
    String key = type == SyncType.INVALIDATE_ALL ? null : reader.readString();
    if ((key != null && invalidCacheKey(key)) || reader.remaining() != 0) {
      return null;
    }
    return new SingleSync(origin, originNodeId, new SyncEvent(key, type, version, id));
  }

  private static @Nullable DecodedSync decodeBatch(
    ByteReader reader,
    @Nullable String origin,
    long originNodeId,
    long id,
    SyncType entryType
  ) {
    int count = reader.readVarInt();
    // Each entry costs a one-byte key length, an eight-byte version and at least a zero-byte key,
    // so nine bytes is the format's true minimum per entry.
    if (count <= 0 || count > SyncEntry.MAX_BATCH_ENTRIES || count > reader.remaining() / 9) {
      return null;
    }
    List<SyncEvent> entries = new ArrayList<>(count);
    long maxVersion = 0L;
    for (int i = 0; i < count; i++) {
      String key = reader.readString();
      long version = reader.readLong();
      if (!invalidCacheKey(key) && version > 0L) {
        entries.add(new SyncEvent(key, entryType, version, id));
        maxVersion = Math.max(maxVersion, version);
      }
    }
    if (entries.isEmpty() || reader.remaining() != 0) {
      return null;
    }
    return new BatchSync(origin, originNodeId, entries, maxVersion);
  }

  private static byte workerStateWireCode(WorkerState state) {
    return switch (state) {
      case ACTIVE -> WORKER_STATE_ACTIVE;
      case DRAINING -> WORKER_STATE_DRAINING;
      case WARMING -> WORKER_STATE_WARMING;
    };
  }

  private static @Nullable WorkerState decodeWorkerState(byte code) {
    return switch (code) {
      case WORKER_STATE_ACTIVE -> WorkerState.ACTIVE;
      case WORKER_STATE_DRAINING -> WorkerState.DRAINING;
      case WORKER_STATE_WARMING -> WorkerState.WARMING;
      default -> null;
    };
  }

  private static byte decisionWireCode(DecisionKind kind) {
    return switch (kind) {
      case HOT -> DECISION_WIRE_HOT;
      case COOL -> DECISION_WIRE_COOL;
    };
  }

  /**
   * Decodes one decision kind byte from the wire.
   *
   * @param code the received wire byte
   * @return the decision kind, or {@code null} when {@code code} is undefined
   */
  @Internal
  public static @Nullable DecisionKind decodeDecisionKind(byte code) {
    return switch (code) {
      case DECISION_WIRE_HOT -> DecisionKind.HOT;
      case DECISION_WIRE_COOL -> DecisionKind.COOL;
      default -> null;
    };
  }

  private static byte syncWireCode(SyncType type) {
    return switch (type) {
      case INVALIDATE -> SYNC_WIRE_INVALIDATE;
      case REFRESH -> SYNC_WIRE_REFRESH;
      case INVALIDATE_ALL -> SYNC_WIRE_INVALIDATE_ALL;
      case INVALIDATE_PREFIX -> SYNC_WIRE_INVALIDATE_PREFIX;
    };
  }

  private static @Nullable SyncType syncTypeFromWire(byte code) {
    return switch (code) {
      case SYNC_WIRE_INVALIDATE -> SyncType.INVALIDATE;
      case SYNC_WIRE_REFRESH -> SyncType.REFRESH;
      case SYNC_WIRE_INVALIDATE_ALL -> SyncType.INVALIDATE_ALL;
      case SYNC_WIRE_INVALIDATE_PREFIX -> SyncType.INVALIDATE_PREFIX;
      default -> null;
    };
  }

  private static void writeSyncHead(
    ByteWriter writer,
    @Nullable String appName,
    String originInstance,
    long originNodeId,
    byte wireCode,
    long id
  ) {
    writer.writeByte(WireFrame.TAG_SYNC);
    writer.writeNullableString(appName);
    writer.writeNullableString(originInstance);
    writer.writeVarLong(originNodeId);
    writer.writeByte(wireCode);
    writer.writeLong(id);
  }

  private static ByteReader body(WireFrame frame) {
    return new ByteReader(frame.bytes(), 1);
  }

  /**
   * Rejects a count-driven frame that leaves bytes behind: the count and the payload disagree, so
   * importing the declared prefix would silently discard traffic.
   */
  private static void requireFullyConsumed(ByteReader reader, String plane) {
    if (reader.remaining() != 0) {
      throw new IllegalArgumentException("Trailing bytes in " + plane + " frame");
    }
  }
}
