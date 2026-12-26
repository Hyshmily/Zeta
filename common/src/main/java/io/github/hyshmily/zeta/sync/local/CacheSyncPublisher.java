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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.wire.ByteWriter;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import org.jspecify.annotations.Nullable;

/**
 * Outbound publisher of peer cache synchronization messages (INVALIDATE, REFRESH, and clear
 * operations), broadcast to every instance of the same application through a {@link SyncSink}.
 *
 * <p>Handles application-level data mutations only; Worker-driven HOT/COOL lifecycle broadcasts
 * are delivered separately to {@link WorkerListener}. Single-key INVALIDATE and REFRESH sends share
 * one per-key deduplication cache over the monotonic {@code dataVersion} space, where strictly
 * newer versions win and an equal-version INVALIDATE outranks a REFRESH.
 *
 * @see SyncReceiver
 * @see SyncEvent
 */
@Internal
public class CacheSyncPublisher {

  private final SyncSink syncSink;
  private final NodeIdentity identity;

  /** Normalized application name stamped for tenant isolation, or {@code null} if omitted. */
  private final @Nullable String appName;
  private final long batchPayloadBudget;

  /** Per-key deduplication window tracking the highest claimed {@link BroadcastClaim}. */
  private final Cache<String, BroadcastClaim> recentBroadcasts;

  private final LongAdder sendFailureCounter = new LongAdder();

  /**
   * Creates a fully initialized {@link CacheSyncPublisher}.
   *
   * @param syncSink        the channel broadcasting to every peer instance
   * @param properties      sync configuration supplying dedup bounds
   * @param appName         this application's name for tenant isolation, or {@code null}/blank
   * @param identity        this instance's identity for origin instance and node-id headers
   */
  public CacheSyncPublisher(
    SyncSink syncSink,
    CacheSyncProperties properties,
    @Nullable String appName,
    NodeIdentity identity
  ) {
    this.syncSink = syncSink;
    this.identity = identity;
    // A blank name declares no tenant, which disables this side's stamping (and makes a receiver
    // that does declare one treat these frames as foreign).
    this.appName = (appName != null && !appName.isBlank()) ? appName : null;
    // Upper bound on writeSyncHead + varint count: tag(1) + app(5+bytes) + instance(5+bytes) + node(10) + type(1) + id(8) + count(5).
    long headerBytes =
      35L +
      (this.appName == null ? 0L : ByteWriter.utf8Length(this.appName)) +
      ByteWriter.utf8Length(identity.instanceId());
    this.batchPayloadBudget = Math.max(0L, SyncEntry.MAX_BATCH_BYTES - headerBytes);
    this.recentBroadcasts = Caffeine.newBuilder()
      .expireAfterWrite(CacheSyncProperties.DEDUP_WINDOW_MS, java.util.concurrent.TimeUnit.MILLISECONDS)
      .maximumSize(CacheSyncProperties.DEDUP_MAX_SIZE)
      .build();
  }

  /**
   * Broadcasts a versioned REFRESH sync message triggering peers to reload {@code cacheKey},
   * skipping sends outranked within the deduplication window.
   *
   * @param cacheKey the affected business key
   * @param version  the positive {@code dataVersion} from {@link StampClock#nextStamp()}
   * @return {@code true} if published or intentionally skipped, {@code false} on transport failure
   */
  public boolean broadcastRefresh(String cacheKey, long version) {
    return publishDeduped(cacheKey, SyncType.REFRESH, version);
  }

  /**
   * Broadcasts a versioned INVALIDATE sync message requesting peers to remove {@code cacheKey}.
   * An equal-version INVALIDATE replaces any prior REFRESH deduplication claim.
   *
   * @param cacheKey the affected business key
   * @param version  the positive {@code dataVersion} of the invalidation
   * @return {@code true} if published or intentionally skipped, {@code false} on transport failure
   */
  public boolean broadcastInvalidate(String cacheKey, long version) {
    return publishDeduped(cacheKey, SyncType.INVALIDATE, version);
  }

  /**
   * Broadcasts multi-key invalidations without deduplication, splitting chunks at both
   * {@link SyncEntry#MAX_BATCH_ENTRIES} and {@link SyncEntry#MAX_BATCH_BYTES}. Callers validate
   * entries at the public boundary.
   *
   * @param entries validated key/version pairs to invalidate; empty is a no-op
   * @return {@code true} if every chunk published, {@code false} if any send failed
   */
  public boolean broadcastInvalidateBatch(List<SyncEntry> entries) {
    if (entries.isEmpty()) {
      return true;
    }
    long chunkBytes = 0L;
    boolean published = true;
    List<SyncEntry> chunk = new ArrayList<>(Math.min(entries.size(), SyncEntry.MAX_BATCH_ENTRIES));
    for (SyncEntry entry : entries) {
      long cost = entryCost(entry);
      if (chunkFull(chunk, chunkBytes, cost)) {
        published &= publishBatchChunk(SyncType.INVALIDATE, chunk);
        // Safe to reuse: publishBatchChunk encodes and sends synchronously without retaining chunk.
        chunk.clear();
        chunkBytes = 0L;
      }
      chunk.add(entry);
      chunkBytes += cost;
    }
    published &= publishBatchChunk(SyncType.INVALIDATE, chunk);
    return published;
  }

  /**
   * Broadcasts multi-key REFRESH hints, deduplicating each entry through the shared per-key claim
   * window and splitting chunks at both {@link SyncEntry#MAX_BATCH_ENTRIES} and
   * {@link SyncEntry#MAX_BATCH_BYTES}.
   *
   * <p>A chunk of one entry uses the single-key REFRESH encoding; larger chunks use the batched
   * REFRESH encoding. When a chunk fails to publish or throws, only claims installed by this call
   * for that chunk are released.
   *
   * @param entries validated key/version pairs to refresh; empty is a no-op
   * @return number of undelivered entries ({@code 0} when every entry published or was suppressed)
   */
  public int broadcastRefreshBatch(List<SyncEntry> entries) {
    if (entries.isEmpty()) {
      return 0;
    }
    int failed = 0;
    long chunkBytes = 0L;
    List<SyncEntry> chunk = null;
    List<BroadcastClaim> claims = null;
    for (SyncEntry entry : entries) {
      BroadcastClaim claim = claim(entry.key(), entry.version(), SyncType.REFRESH);
      if (claim == null) {
        continue;
      }
      long cost = entryCost(entry);
      if (chunk == null || claims == null) {
        int initial = Math.min(entries.size(), SyncEntry.MAX_BATCH_ENTRIES);
        chunk = new ArrayList<>(initial);
        claims = new ArrayList<>(initial);
      } else if (chunkFull(chunk, chunkBytes, cost)) {
        failed += publishRefreshChunk(chunk, claims);
        chunk.clear();
        claims.clear();
        chunkBytes = 0L;
      }
      chunk.add(entry);
      claims.add(claim);
      chunkBytes += cost;
    }
    if (chunk != null && claims != null && !chunk.isEmpty()) {
      failed += publishRefreshChunk(chunk, claims);
    }
    return failed;
  }

  /**
   * Broadcasts a prefix-scoped clear removing peer entries under {@code prefix} at or below
   * {@code clearStamp} and recording a scoped watermark. Not deduplicated. Callers validate
   * {@code prefix} and {@code clearStamp} at the public boundary.
   *
   * @param prefix     the validated business key prefix
   * @param clearStamp the positive data stamp allocated for the clear
   * @return {@code true} if published, {@code false} on transport failure
   */
  public boolean broadcastInvalidatePrefix(String prefix, long clearStamp) {
    return publishSync(SyncType.INVALIDATE_PREFIX, prefix, clearStamp);
  }

  /**
   * Broadcasts a table-wide clear removing peer entries at or below {@code clearStamp}. Not
   * deduplicated.
   *
   * @param clearStamp the positive data stamp allocated for the clear
   * @return {@code true} if published, {@code false} on transport failure
   */
  public boolean broadcastInvalidateAll(long clearStamp) {
    return publishSync(SyncType.INVALIDATE_ALL, null, clearStamp);
  }

  /** Returns the cumulative count of sync messages that failed to publish since startup. */
  public long sendFailures() {
    return sendFailureCounter.sum();
  }

  private static long entryCost(SyncEntry entry) {
    return ByteWriter.utf8Length(entry.key()) + 13L;
  }

  private boolean chunkFull(List<SyncEntry> chunk, long chunkBytes, long cost) {
    return !chunk.isEmpty() && (chunk.size() == SyncEntry.MAX_BATCH_ENTRIES || chunkBytes + cost > batchPayloadBudget);
  }

  private int publishRefreshChunk(List<SyncEntry> chunk, List<BroadcastClaim> claims) {
    int count = chunk.size();
    boolean sent = false;
    try {
      sent =
        count == 1
          ? publishSync(SyncType.REFRESH, chunk.get(0).key(), chunk.get(0).version())
          : publishBatchChunk(SyncType.REFRESH, chunk);
      return sent ? 0 : count;
    } finally {
      if (!sent) {
        ConcurrentMap<String, BroadcastClaim> map = recentBroadcasts.asMap();
        for (int i = 0; i < count; i++) {
          map.remove(chunk.get(i).key(), claims.get(i));
        }
      }
    }
  }

  /**
   * Encodes and publishes one bounded batch chunk.
   *
   * <p>The binary encoder always produces a well-formed frame for a non-null chunk; an allocation
   * failure here is an OOM, never a frame that should be silently re-sent as individual messages.
   *
   * @param batchType either {@link SyncType#INVALIDATE} or {@link SyncType#REFRESH}
   * @param chunk     non-empty chunk of at most {@link SyncEntry#MAX_BATCH_ENTRIES} valid entries
   * @return {@code true} when the frame reached a Worker
   */
  private boolean publishBatchChunk(SyncType batchType, List<SyncEntry> chunk) {
    return publishFrame(
      WireCodec.encodeSyncBatch(
        appName,
        identity.instanceId(),
        identity.nodeId(),
        batchType,
        TimeSource.currentTimeMillis(),
        chunk
      )
    );
  }

  /**
   * Claims the per-key deduplication slot before publishing and releases the claim whenever the send
   * did not succeed — a refusal <em>or</em> a throwing sink — so a retry inside the window is not
   * suppressed. Callers validate {@code cacheKey} and {@code version} at the public boundary. The
   * claim is taken before the key is encoded, so a suppressed send allocates nothing.
   *
   * @param cacheKey the validated business key
   * @param type     the sync operation type
   * @param version  the positive data stamp
   * @return {@code true} if published or suppressed by an equal/newer claim, {@code false} on failure
   */
  private boolean publishDeduped(String cacheKey, SyncType type, long version) {
    BroadcastClaim claim = claim(cacheKey, version, type);
    if (claim == null) {
      return true;
    }
    boolean sent = false;
    try {
      sent = publishSync(type, cacheKey, version);
      return sent;
    } finally {
      if (!sent) {
        // Release only our exact claim so a newer concurrent broadcast's claim stays intact.
        recentBroadcasts.asMap().remove(cacheKey, claim);
      }
    }
  }

  /**
   * Installs a new {@link BroadcastClaim} unless an existing claim outranks it. The fast read
   * rejects a duplicate without touching the map; the CAS loop installs the winner without the
   * expire-after-write re-arm that {@code Map.compute} performs even when it returns the resident
   * instance. Only the winning caller may publish, and only it may release the claim on a transport
   * failure. A losing candidate leaves the stronger claim in place.
   *
   * @return the newly installed claim, or {@code null} when an equal-or-newer claim suppressed it
   */
  private @Nullable BroadcastClaim claim(String cacheKey, long version, SyncType type) {
    BroadcastClaim current = recentBroadcasts.getIfPresent(cacheKey);
    if (current != null && current.outranks(version, type)) {
      return null;
    }
    BroadcastClaim candidate = new BroadcastClaim(version, type);
    ConcurrentMap<String, BroadcastClaim> claims = recentBroadcasts.asMap();
    for (;;) {
      BroadcastClaim existing = claims.putIfAbsent(cacheKey, candidate);
      if (existing == null) {
        return candidate;
      }
      if (existing.outranks(version, type)) {
        return null;
      }
      // An older or lower-priority claim loses to this send; replace it without re-arming the
      // entry's expire-after-write window on a losing probe.
      if (claims.replace(cacheKey, existing, candidate)) {
        return candidate;
      }
    }
  }

  /**
   * Encodes one single-key or clear operation and publishes it.
   *
   * @param type    the sync operation
   * @param key     the business key or prefix, or {@code null} for a table-wide clear
   * @param version the positive data version
   * @return {@code true} on success, {@code false} on failure
   */
  private boolean publishSync(SyncType type, @Nullable String key, long version) {
    return publishFrame(
      WireCodec.encodeSync(
        appName,
        identity.instanceId(),
        identity.nodeId(),
        type,
        TimeSource.currentTimeMillis(),
        version,
        key
      )
    );
  }

  /**
   * Hands one finished frame to the sink, counting refused sends without logging (callers aggregate
   * batch-level behavior). A sink that throws is a failed send too: the counter must not depend on
   * the transport choosing to report a refusal instead of raising one.
   *
   * @param frame the encoded frame
   * @return {@code true} when at least one Worker accepted the frame, {@code false} otherwise
   */
  private boolean publishFrame(WireFrame frame) {
    boolean sent = false;
    try {
      sent = syncSink.send(frame) > 0;
      return sent;
    } finally {
      if (!sent) {
        sendFailureCounter.increment();
      }
    }
  }

  /**
   * One key's deduplication claim.
   *
   * <p>A plain class, not a record: {@code publishDeduped} releases its own claim with
   * {@code Map.remove(key, claim)}, which compares by {@code equals}. A value-equal record would let
   * a failing publisher remove a claim another thread installed for the same {@code (version, type)}
   * and reopen the duplicate window. Identity is the claim's identity.
   */
  private static final class BroadcastClaim {

    private final long version;
    private final SyncType type;

    private BroadcastClaim(long version, SyncType type) {
      this.version = version;
      this.type = type;
    }

    /**
     * Whether this claim suppresses an incoming {@code (version, type)} send. A strictly newer
     * version wins outright; on an equal version the higher-priority type wins, so a control
     * message is not dropped by a value carrying the same stamp.
     */
    private boolean outranks(long incomingVersion, SyncType incomingType) {
      return version != incomingVersion ? version > incomingVersion : type.priority() >= incomingType.priority();
    }
  }
}
