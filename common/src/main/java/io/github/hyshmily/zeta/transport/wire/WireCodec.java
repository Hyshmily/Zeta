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
import org.jspecify.annotations.Nullable;

/**
 * Encoder and decoder for every transport frame tag.
 *
 * <p>Decoders throw {@link IllegalArgumentException} on tag, flag, count, structural, truncation,
 * or trailing-byte violations. Semantic filters ({@link ReportGate} returning {@code false},
 * self-origin sync echoes, and sync batches whose individual entries are all invalid) return
 * {@code null}.
 */
@Internal
public final class WireCodec {

  /** Maximum number of inner frames permitted in one {@link WireFrame#TAG_BATCH} bundle. */
  public static final int MAX_BATCH_FRAMES = 128;

  /** Maximum number of literal prefixes permitted in one {@link WireFrame#TAG_SUBSCRIBE} frame. */
  public static final int MAX_SUBSCRIBE_PREFIXES = 4_096;

  private static final byte DECISION_WIRE_HOT = 1;
  private static final byte DECISION_WIRE_COOL = 2;

  private static final byte WORKER_STATE_ACTIVE = 0;
  private static final byte WORKER_STATE_DRAINING = 1;
  private static final byte WORKER_STATE_WARMING = 2;

  private static final byte SYNC_WIRE_INVALIDATE = 1;
  private static final byte SYNC_WIRE_REFRESH = 2;
  private static final byte SYNC_WIRE_INVALIDATE_ALL = 3;
  private static final byte SYNC_WIRE_INVALIDATE_PREFIX = 4;
  private static final byte SYNC_WIRE_INVALIDATE_BATCH = 5;
  private static final byte SYNC_WIRE_REFRESH_BATCH = 6;

  private static final byte SUBSCRIBE_FLAG_WILDCARD = 0x01;
  private static final byte SUBSCRIBE_FLAG_ADDITIVE = 0x02;
  private static final byte SUBSCRIBE_FLAG_KNOWN = SUBSCRIBE_FLAG_WILDCARD | SUBSCRIBE_FLAG_ADDITIVE;

  private WireCodec() {}

  /**
   * Encodes one report batch.
   *
   * <p>Layout: {@code [1][id:8][timestamp:8][targetEpoch:8][size:varint]([key:str][count:varlong])*size}.
   */
  public static WireFrame encodeReport(ReportMessage message) {
    int size = message.size();
    String[] keys = message.keys();
    long[] counts = message.counts();
    int capacity = 1 + Long.BYTES * 3 + ByteWriter.varIntSize(size);
    for (int i = 0; i < size; i++) {
      capacity += ByteWriter.encodedStringSize(keys[i]) + ByteWriter.varLongSize(counts[i]);
    }
    ByteWriter writer = new ByteWriter(capacity);
    writer.writeByte(WireFrame.TAG_REPORT);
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

  /** Header predicate evaluated before decoding report entries. */
  @FunctionalInterface
  public interface ReportGate {
    /**
     * @param timestamp   batch send timestamp in wall-clock milliseconds
     * @param targetEpoch Worker incarnation the batch targets
     * @param size        validated entry count
     * @return {@code true} to decode the entries, {@code false} to drop undecoded
     */
    boolean accept(long timestamp, long targetEpoch, int size);
  }

  /**
   * Decodes one report batch, applying {@code gate} before allocating entry arrays.
   *
   * @return the decoded report, or {@code null} when {@code gate} rejects it
   * @throws IllegalArgumentException on tag, count, truncation, or trailing-byte violations
   */
  public static @Nullable ReportMessage decodeReport(WireFrame frame, ReportGate gate) {
    ByteReader reader = body(frame, WireFrame.TAG_REPORT, "report");
    long id = reader.readLong();
    long timestamp = reader.readLong();
    long targetEpoch = reader.readLong();
    int size = reader.readVarInt();
    // Each entry costs at least a 1-byte key length and a 1-byte count varint.
    if (size < 0 || size > ReportMessage.MAX_ENTRIES || size > reader.remaining() / 2) {
      throw new IllegalArgumentException("Malformed report entry count: " + size);
    }
    if (!gate.accept(timestamp, targetEpoch, size)) {
      return null;
    }
    String[] keys = new String[size];
    long[] counts = new long[size];
    for (int i = 0; i < size; i++) {
      keys[i] = reader.readString();
      counts[i] = reader.readVarLong();
    }
    requireFullyConsumed(reader, "report");
    return new ReportMessage(id, timestamp, targetEpoch, keys, counts, size);
  }

  /**
   * Encodes one heat decision.
   *
   * <p>Layout: {@code [3][kind:1][version:8][epoch:8][messageId:8][nodeId:nullableStr][cacheKey:str]}.
   */
  public static WireFrame encodeDecision(
    String cacheKey,
    DecisionKind kind,
    long version,
    long epoch,
    long id,
    @Nullable String nodeId
  ) {
    ByteWriter writer = new ByteWriter(
      1 + 1 + Long.BYTES * 3 + ByteWriter.encodedNullableStringSize(nodeId) + ByteWriter.encodedStringSize(cacheKey)
    );
    writer.writeByte(WireFrame.TAG_DECISION);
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
   * @throws IllegalArgumentException on tag, kind, version, epoch, key, truncation, or trailing-byte violations
   */
  public static WorkerDecision decodeDecision(WireFrame frame) {
    ByteReader reader = body(frame, WireFrame.TAG_DECISION, "decision");
    DecisionKind kind = decodeDecisionKind(reader.readByte());
    if (kind == null) {
      throw new IllegalArgumentException("Unknown decision kind");
    }
    long version = reader.readLong();
    if (version <= 0L) {
      throw new IllegalArgumentException("Decision version must be positive: " + version);
    }
    long epoch = reader.readLong();
    if (epoch < 0L) {
      throw new IllegalArgumentException("Decision epoch must not be negative: " + epoch);
    }
    long id = reader.readLong();
    String nodeId = reader.readNullableString();
    String cacheKey = reader.readString();
    if (invalidCacheKey(cacheKey)) {
      throw new IllegalArgumentException("Decision cacheKey must not be blank");
    }
    requireFullyConsumed(reader, "decision");
    return new WorkerDecision(cacheKey, new DecisionStamp(version, nodeId, epoch, kind), id);
  }

  /**
   * Encodes one heartbeat.
   *
   * <p>Layout: {@code [4][messageId:8][epoch:8][workerId:str][state:1]}.
   */
  public static WireFrame encodeHeartbeat(WorkerHeartbeatMessage message) {
    ByteWriter writer = new ByteWriter(1 + Long.BYTES * 2 + ByteWriter.encodedStringSize(message.workerId()) + 1);
    writer.writeByte(WireFrame.TAG_HEARTBEAT);
    writer.writeLong(message.id());
    writer.writeLong(message.epoch());
    writer.writeString(message.workerId());
    writer.writeByte(workerStateWireCode(message.state()));
    return new WireFrame(writer.takeBytes());
  }

  /**
   * Decodes one heartbeat.
   *
   * @throws IllegalArgumentException on tag, identity, epoch, state, truncation, or trailing-byte violations
   */
  public static WorkerHeartbeatMessage decodeHeartbeat(WireFrame frame) {
    ByteReader reader = body(frame, WireFrame.TAG_HEARTBEAT, "heartbeat");
    long id = reader.readLong();
    long epoch = reader.readLong();
    String workerId = reader.readString();
    WorkerState state = decodeWorkerState(reader.readByte());
    if (workerId.isBlank()) {
      throw new IllegalArgumentException("Heartbeat workerId must not be blank");
    }
    if (epoch < 0L) {
      throw new IllegalArgumentException("Heartbeat epoch must not be negative: " + epoch);
    }
    if (state == null) {
      throw new IllegalArgumentException("Unknown heartbeat state code");
    }
    requireFullyConsumed(reader, "heartbeat");
    return new WorkerHeartbeatMessage(id, workerId, epoch, state);
  }

  /**
   * Encodes one HOT snapshot chunk.
   *
   * <p>Layout: {@code [5][snapshotId:8][workerId:str][epoch:8][fenceVersion:8][chunkIndex:varint][last:1][size:varint]([key:str][version:8])*size}.
   */
  public static WireFrame encodeHotSnapshot(HotSnapshot snapshot) {
    int size = snapshot.entries().size();
    ByteWriter writer = newHotSnapshotWriter(snapshot, size);
    writer.writeByte(WireFrame.TAG_HOT_SNAPSHOT);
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
   * Decodes one HOT snapshot chunk. Individual blank keys or non-positive versions are skipped.
   *
   * @throws IllegalArgumentException on tag, header, flag, count, truncation, or trailing-byte violations
   */
  public static HotSnapshot decodeHotSnapshot(WireFrame frame) {
    ByteReader reader = body(frame, WireFrame.TAG_HOT_SNAPSHOT, "hot snapshot");
    long snapshotId = reader.readLong();
    String workerId = reader.readString();
    long epoch = reader.readLong();
    long fenceVersion = reader.readLong();
    int chunkIndex = reader.readVarInt();
    byte lastFlag = reader.readByte();
    if (lastFlag != 0 && lastFlag != 1) {
      throw new IllegalArgumentException("Invalid hot snapshot last flag: " + lastFlag);
    }
    if (workerId.isBlank() || epoch < 0L || fenceVersion < 0L || chunkIndex < 0) {
      throw new IllegalArgumentException(
        "Invalid hot snapshot header: epoch=" + epoch + ", fenceVersion=" + fenceVersion + ", chunkIndex=" + chunkIndex
      );
    }
    int size = reader.readVarInt();
    // Each entry costs at least a 1-byte key length and an 8-byte version.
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
    return new HotSnapshot(snapshotId, workerId, epoch, fenceVersion, chunkIndex, lastFlag == 1, entries);
  }

  /** Routing target shape decoded from a sync frame header without reading batch entries. */
  public enum RouteKind {
    /** Delivers to all connected sessions of the tenant. */
    ALL,
    /** Delivers to sessions matching one exact key. */
    KEY,
    /** Delivers to sessions overlapping a prefix (two-way ancestor/descendant test). */
    PREFIX,
  }

  /**
   * Routing fields extracted from a sync frame without decoding batch entries.
   *
   * @param originInstance publishing instance id, or {@code null}
   * @param kind           target routing scope
   * @param target         exact key for {@link RouteKind#KEY}, prefix for {@link RouteKind#PREFIX},
   *                       or {@code null} for {@link RouteKind#ALL}
   */
  public record SyncRoute(@Nullable String originInstance, RouteKind kind, @Nullable String target) {}

  /** Decoded sync frame: either a single operation or a decomposed batch. */
  public sealed interface DecodedSync permits SingleSync, BatchSync {
    @Nullable
    String originInstance();

    long originNodeId();
  }

  /** Decoded single-key or clear sync operation. */
  public record SingleSync(
    @Nullable String originInstance,
    long originNodeId,
    SyncEvent event
  ) implements DecodedSync {}

  /** Decoded multi-key sync batch and its highest entry version. */
  public record BatchSync(
    @Nullable String originInstance,
    long originNodeId,
    List<SyncEvent> entries,
    long maxVersion
  ) implements DecodedSync {}

  /** Decoded prefix subscription frame. */
  public record SubscribeMessage(PrefixSubscription subscription, boolean additive) {}

  /**
   * Encodes one prefix subscription frame.
   *
   * <p>Layout: {@code [7][flags:1][count:varint]([prefix:str])*count}. Bit 0 marks wildcard
   * (requires {@code count == 0}); bit 1 marks additive union; bits 2..7 must be {@code 0}.
   *
   * @throws IllegalArgumentException when a non-wildcard subscription exceeds
   *                                  {@link #MAX_SUBSCRIBE_PREFIXES}
   */
  public static WireFrame encodeSubscribe(PrefixSubscription subscription, boolean additive) {
    Objects.requireNonNull(subscription, "subscription must not be null");
    int flags = additive ? SUBSCRIBE_FLAG_ADDITIVE : 0;
    if (subscription.isWildcard()) {
      ByteWriter writer = new ByteWriter(3);
      writer.writeByte(WireFrame.TAG_SUBSCRIBE);
      writer.writeByte(flags | SUBSCRIBE_FLAG_WILDCARD);
      writer.writeVarInt(0);
      return new WireFrame(writer.takeBytes());
    }
    String[] prefixes = subscription.rawPrefixes();
    if (prefixes.length > MAX_SUBSCRIBE_PREFIXES) {
      throw new IllegalArgumentException(
        "Subscription exceeds " + MAX_SUBSCRIBE_PREFIXES + " prefixes: " + prefixes.length
      );
    }
    int capacity = 2 + ByteWriter.varIntSize(prefixes.length);
    for (String prefix : prefixes) {
      capacity += ByteWriter.encodedStringSize(prefix);
    }
    ByteWriter writer = new ByteWriter(capacity);
    writer.writeByte(WireFrame.TAG_SUBSCRIBE);
    writer.writeByte(flags);
    writer.writeVarInt(prefixes.length);
    for (String prefix : prefixes) {
      writer.writeString(prefix);
    }
    return new WireFrame(writer.takeBytes());
  }

  /**
   * Decodes one prefix subscription frame.
   *
   * @throws IllegalArgumentException on tag, flag, count, blank prefix, truncation, or trailing-byte violations
   */
  public static SubscribeMessage decodeSubscribe(WireFrame frame) {
    ByteReader reader = body(frame, WireFrame.TAG_SUBSCRIBE, "subscribe");
    byte flags = reader.readByte();
    if ((flags & ~SUBSCRIBE_FLAG_KNOWN) != 0) {
      throw new IllegalArgumentException("Unknown subscribe flags: 0x" + Integer.toHexString(flags & 0xFF));
    }
    boolean wildcard = (flags & SUBSCRIBE_FLAG_WILDCARD) != 0;
    boolean additive = (flags & SUBSCRIBE_FLAG_ADDITIVE) != 0;
    int count = reader.readVarInt();
    if (wildcard) {
      if (count != 0) {
        throw new IllegalArgumentException("Wildcard subscribe frame must carry 0 prefixes, got " + count);
      }
      requireFullyConsumed(reader, "subscribe");
      return new SubscribeMessage(PrefixSubscription.WILDCARD, additive);
    }
    // Each non-blank prefix costs at least a 1-byte length varint and 1 payload byte.
    if (count < 0 || count > MAX_SUBSCRIBE_PREFIXES || count > reader.remaining() / 2) {
      throw new IllegalArgumentException("Malformed subscribe prefix count: " + count);
    }
    String[] prefixes = new String[count];
    for (int i = 0; i < count; i++) {
      String prefix = reader.readString();
      if (invalidCacheKey(prefix)) {
        throw new IllegalArgumentException("Subscribe prefix must not be blank");
      }
      prefixes[i] = prefix;
    }
    requireFullyConsumed(reader, "subscribe");
    return new SubscribeMessage(
      count == 0 ? PrefixSubscription.NONE : PrefixSubscription.ofLiterals(prefixes),
      additive
    );
  }

  /**
   * Bundles {@code count} frames into one {@link WireFrame#TAG_BATCH} frame, forbidding nested
   * {@link WireFrame#TAG_BATCH} and {@link WireFrame#TAG_SUBSCRIBE} entries.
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
      rejectForbiddenBatchTag(frame.tag());
      int size = frame.size();
      capacity += ByteWriter.varIntSize(size) + (long) size;
      if (capacity > WireFrame.MAX_FRAME_BYTES) {
        throw new IllegalArgumentException("Batch frame exceeds " + WireFrame.MAX_FRAME_BYTES + " bytes");
      }
    }
    return new ByteWriter((int) capacity);
  }

  /**
   * Validates and unpacks a {@link WireFrame#TAG_BATCH} frame, invoking {@code consumer} in wire
   * order only after every entry passes length, tag, and exact consumption checks.
   */
  public static void decodeFrameBatch(WireFrame batch, Consumer<WireFrame> consumer) {
    ByteReader reader = body(batch, WireFrame.TAG_BATCH, "batch");
    int count = reader.readVarInt();
    // Each entry occupies at least a 1-byte length varint and a 1-byte frame tag.
    if (count <= 0 || count > MAX_BATCH_FRAMES || count > reader.remaining() / 2) {
      throw new IllegalArgumentException("Malformed batch frame count: " + count);
    }
    byte[] bytes = batch.bytes();
    long[] spans = new long[count];
    for (int i = 0; i < count; i++) {
      int len = reader.readVarInt();
      if (len <= 0 || len > reader.remaining()) {
        throw new IllegalArgumentException("Malformed batch entry length: " + len);
      }
      int start = reader.position();
      rejectForbiddenBatchTag(bytes[start]);
      spans[i] = ((long) start << 32) | (len & 0xFFFFFFFFL);
      reader.skip(len);
    }
    requireFullyConsumed(reader, "batch");
    for (int i = 0; i < count; i++) {
      long span = spans[i];
      int start = (int) (span >>> 32);
      int len = (int) span;
      consumer.accept(new WireFrame(Arrays.copyOfRange(bytes, start, start + len)));
    }
  }

  private static void rejectForbiddenBatchTag(byte tag) {
    if (tag == WireFrame.TAG_BATCH) {
      throw new IllegalArgumentException("Nested TAG_BATCH frame is forbidden");
    }
    if (tag == WireFrame.TAG_SUBSCRIBE) {
      throw new IllegalArgumentException("TAG_SUBSCRIBE frame is forbidden inside TAG_BATCH");
    }
  }

  /**
   * Encodes one single-key or clear sync operation.
   *
   * <p>Layout: {@code [2][originInstance:nullableStr][originNodeId:varlong][type:1][id:8][version:8]([key:str])}.
   */
  public static WireFrame encodeSync(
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
      syncHeadSize(originInstance, originNodeId) +
        Long.BYTES +
        (resolvedKey == null ? 0 : ByteWriter.encodedStringSize(resolvedKey))
    );
    writeSyncHead(writer, originInstance, originNodeId, syncWireCode(type), id);
    writer.writeLong(version);
    if (resolvedKey != null) {
      writer.writeString(resolvedKey);
    }
    return new WireFrame(writer.takeBytes());
  }

  /**
   * Encodes one multi-key {@link SyncType#INVALIDATE} or {@link SyncType#REFRESH} batch, stamping
   * the surrogate- and blank-safe longest common prefix as {@code routePrefix}.
   *
   * <p>Layout: {@code [2][originInstance:nullableStr][originNodeId:varlong][type:1][id:8][routePrefix:nullableStr][count:varint]([key:str][version:8])*count}.
   */
  public static WireFrame encodeSyncBatch(
    String originInstance,
    long originNodeId,
    SyncType batchType,
    long id,
    List<SyncEntry> entries
  ) {
    if (entries.isEmpty()) {
      throw new IllegalArgumentException("Sync batch entries must not be empty");
    }
    byte wireCode = switch (batchType) {
      case INVALIDATE -> SYNC_WIRE_INVALIDATE_BATCH;
      case REFRESH -> SYNC_WIRE_REFRESH_BATCH;
      default -> throw new IllegalArgumentException("Unsupported sync batch type: " + batchType);
    };
    String routePrefix = computeLcp(entries);
    int capacity =
      syncHeadSize(originInstance, originNodeId) +
      ByteWriter.encodedNullableStringSize(routePrefix) +
      ByteWriter.varIntSize(entries.size());
    for (SyncEntry entry : entries) {
      capacity += ByteWriter.encodedStringSize(entry.key()) + Long.BYTES;
    }
    ByteWriter writer = new ByteWriter(capacity);
    writeSyncHead(writer, originInstance, originNodeId, wireCode, id);
    writer.writeNullableString(routePrefix);
    writer.writeVarInt(entries.size());
    for (SyncEntry entry : entries) {
      writer.writeString(entry.key());
      writer.writeLong(entry.version());
    }
    return new WireFrame(writer.takeBytes());
  }

  /**
   * Computes the longest common prefix of {@code entries}, stripping any trailing high surrogate
   * and returning {@code null} when empty or blank.
   */
  public static @Nullable String computeLcp(List<SyncEntry> entries) {
    if (entries.isEmpty()) {
      return null;
    }
    String first = entries.get(0).key();
    int len = first.length();
    for (int e = 1, n = entries.size(); e < n && len > 0; e++) {
      String key = entries.get(e).key();
      int limit = Math.min(len, key.length());
      int i = 0;
      while (i < limit && first.charAt(i) == key.charAt(i)) {
        i++;
      }
      len = i;
    }
    if (len > 0 && Character.isHighSurrogate(first.charAt(len - 1))) {
      len--;
    }
    if (len == 0) {
      return null;
    }
    String lcp = len == first.length() ? first : first.substring(0, len);
    return lcp.isBlank() ? null : lcp;
  }

  /**
   * Computes the surrogate- and blank-safe longest common prefix of two strings, returning
   * {@code null} when empty or blank.
   */
  public static @Nullable String commonPrefix(@Nullable String a, String b) {
    if (a == null || a.isEmpty()) {
      return null;
    }
    int limit = Math.min(a.length(), b.length());
    int len = 0;
    while (len < limit && a.charAt(len) == b.charAt(len)) {
      len++;
    }
    if (len > 0 && Character.isHighSurrogate(a.charAt(len - 1))) {
      len--;
    }
    if (len == 0) {
      return null;
    }
    String lcp = len == a.length() ? a : a.substring(0, len);
    return lcp.isBlank() ? null : lcp;
  }

  private static int syncHeadSize(String originInstance, long originNodeId) {
    return (
      1 + ByteWriter.encodedNullableStringSize(originInstance) + ByteWriter.varLongSize(originNodeId) + 1 + Long.BYTES
    );
  }

  /**
   * Reads the origin instance and routing target of a sync frame without decoding batch entries.
   * Reuses {@code peerInstanceId} without allocation when the origin matches its ASCII encoding.
   *
   * @throws IllegalArgumentException on tag, wire code, blank target/routePrefix, or truncation violations
   */
  public static SyncRoute peekSyncRoute(WireFrame frame, @Nullable String peerInstanceId) {
    ByteReader reader = body(frame, WireFrame.TAG_SYNC, "sync");
    String origin = readOriginInstance(frame.bytes(), reader, peerInstanceId);
    reader.readVarLong();
    byte wireCode = reader.readByte();
    if (wireCode == SYNC_WIRE_INVALIDATE_BATCH || wireCode == SYNC_WIRE_REFRESH_BATCH) {
      reader.readLong();
      String routePrefix = reader.readNullableString();
      if (routePrefix != null && routePrefix.isBlank()) {
        throw new IllegalArgumentException("Blank routePrefix in sync batch frame");
      }
      int count = reader.readVarInt();
      // Each batch entry costs at least a 1-byte key length and an 8-byte version.
      if (count <= 0 || count > SyncEntry.MAX_BATCH_ENTRIES || count > reader.remaining() / 9) {
        throw new IllegalArgumentException("Malformed sync batch entry count: " + count);
      }
      return routePrefix == null
        ? new SyncRoute(origin, RouteKind.ALL, null)
        : new SyncRoute(origin, RouteKind.PREFIX, routePrefix);
    }
    SyncType type = syncTypeFromWire(wireCode);
    if (type == null) {
      throw new IllegalArgumentException("Unknown sync wire code: " + wireCode);
    }
    reader.readLong();
    reader.readLong();
    if (type == SyncType.INVALIDATE_ALL) {
      return new SyncRoute(origin, RouteKind.ALL, null);
    }
    String target = reader.readString();
    if (invalidCacheKey(target)) {
      throw new IllegalArgumentException("Sync target must not be blank");
    }
    RouteKind kind = type == SyncType.INVALIDATE_PREFIX ? RouteKind.PREFIX : RouteKind.KEY;
    return new SyncRoute(origin, kind, target);
  }

  private static @Nullable String readOriginInstance(byte[] bytes, ByteReader reader, @Nullable String peerInstanceId) {
    int start = reader.position();
    if (start >= bytes.length) {
      throw new IllegalArgumentException("Truncated sync frame origin");
    }
    if (bytes[start] == 0) {
      reader.skip(1);
      return null;
    }
    if (peerInstanceId != null && matchesAsciiNullableString(bytes, start, peerInstanceId)) {
      reader.skip(1 + peerInstanceId.length());
      return peerInstanceId;
    }
    return reader.readNullableString();
  }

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
   * Decodes one sync frame, dropping self-origin echoes by returning {@code null}. Individual
   * invalid batch entries are skipped; a batch whose entries are all invalid returns {@code null}.
   *
   * @throws IllegalArgumentException on tag, code, version, blank key/routePrefix, count,
   *                                  truncation, or trailing-byte violations
   */
  public static @Nullable DecodedSync decodeSync(WireFrame frame, String selfInstanceId) {
    ByteReader reader = body(frame, WireFrame.TAG_SYNC, "sync");
    String origin = reader.readNullableString();
    if (selfInstanceId.equals(origin)) {
      return null;
    }
    long originNodeId = reader.readVarLong();
    byte wireCode = reader.readByte();
    if (wireCode == SYNC_WIRE_INVALIDATE_BATCH || wireCode == SYNC_WIRE_REFRESH_BATCH) {
      long id = reader.readLong();
      String routePrefix = reader.readNullableString();
      if (routePrefix != null && routePrefix.isBlank()) {
        throw new IllegalArgumentException("Blank routePrefix in sync batch frame");
      }
      SyncType entryType = wireCode == SYNC_WIRE_INVALIDATE_BATCH ? SyncType.INVALIDATE : SyncType.REFRESH;
      return decodeBatch(reader, origin, originNodeId, id, entryType);
    }
    SyncType type = syncTypeFromWire(wireCode);
    if (type == null) {
      throw new IllegalArgumentException("Unknown sync wire code: " + wireCode);
    }
    long id = reader.readLong();
    long version = reader.readLong();
    if (version <= 0L) {
      throw new IllegalArgumentException("Sync version must be positive: " + version);
    }
    String key = type == SyncType.INVALIDATE_ALL ? null : reader.readString();
    if (key != null && invalidCacheKey(key)) {
      throw new IllegalArgumentException("Sync key must not be blank");
    }
    requireFullyConsumed(reader, "sync");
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
    // Each entry costs at least a 1-byte key length and an 8-byte version.
    if (count <= 0 || count > SyncEntry.MAX_BATCH_ENTRIES || count > reader.remaining() / 9) {
      throw new IllegalArgumentException("Malformed sync batch entry count: " + count);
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
    requireFullyConsumed(reader, "sync batch");
    return entries.isEmpty() ? null : new BatchSync(origin, originNodeId, entries, maxVersion);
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

  /** Decodes one decision kind byte, or returns {@code null} when undefined. */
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
    String originInstance,
    long originNodeId,
    byte wireCode,
    long id
  ) {
    writer.writeByte(WireFrame.TAG_SYNC);
    writer.writeNullableString(originInstance);
    writer.writeVarLong(originNodeId);
    writer.writeByte(wireCode);
    writer.writeLong(id);
  }

  private static ByteReader body(WireFrame frame, byte expectedTag, String plane) {
    byte actual = frame.tag();
    if (actual != expectedTag) {
      throw new IllegalArgumentException("Expected " + plane + " tag " + expectedTag + ", got " + actual);
    }
    return new ByteReader(frame.bytes(), 1);
  }

  private static void requireFullyConsumed(ByteReader reader, String plane) {
    if (reader.remaining() != 0) {
      throw new IllegalArgumentException("Trailing bytes in " + plane + " frame");
    }
  }
}
