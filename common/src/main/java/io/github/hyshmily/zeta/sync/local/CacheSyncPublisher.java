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
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Outbound publisher of peer cache synchronization messages (INVALIDATE, REFRESH, and clear
 * operations), broadcast to every instance of the same application through a {@link SyncSink}.
 *
 * <p>Handles application-level data mutations only; Worker-driven HOT/COOL lifecycle broadcasts
 * are delivered separately to {@link WorkerListener}. Multi-key batches are partitioned by active
 * subscription prefix (or first delimiter segment when wildcard/empty), capped at
 * {@link #MAX_PARTITION_GROUPS}, so each wire chunk carries a tight {@code routePrefix} LCP.
 *
 * @see SyncReceiver
 * @see SyncEvent
 */
@Internal
public class CacheSyncPublisher {

  /** Maximum distinct non-null partition groups per batch; overflow spills into the remainder. */
  static final int MAX_PARTITION_GROUPS = 16;

  private final SyncSink syncSink;
  private final NodeIdentity identity;
  private final long batchPayloadBudget;
  private final Cache<String, BroadcastClaim> recentBroadcasts;
  private final LongAdder sendFailureCounter = new LongAdder();
  private final @Nullable Supplier<PrefixSubscription> subscriptionSupplier;

  /** Creates a publisher using delimiter-based batch partitioning. */
  public CacheSyncPublisher(SyncSink syncSink, CacheSyncProperties properties, NodeIdentity identity) {
    this(syncSink, properties, identity, null);
  }

  /** Creates a publisher with optional live subscription lookup for batch prefix partitioning. */
  public CacheSyncPublisher(
    SyncSink syncSink,
    CacheSyncProperties properties,
    NodeIdentity identity,
    @Nullable Supplier<PrefixSubscription> subscriptionSupplier
  ) {
    this.syncSink = syncSink;
    this.identity = identity;
    this.subscriptionSupplier = subscriptionSupplier;
    // Upper bound excluding routePrefix: tag(1) + origin(5+bytes) + node(10) + type(1) + id(8) + count(5).
    long headerBytes = 30L + ByteWriter.utf8Length(identity.instanceId());
    this.batchPayloadBudget = Math.max(0L, SyncEntry.MAX_BATCH_BYTES - headerBytes);
    this.recentBroadcasts = Caffeine.newBuilder()
      .expireAfterWrite(CacheSyncProperties.DEDUP_WINDOW_MS, TimeUnit.MILLISECONDS)
      .maximumSize(CacheSyncProperties.DEDUP_MAX_SIZE)
      .build();
  }

  /** Broadcasts a versioned REFRESH hint, skipping sends outranked inside the dedup window. */
  public boolean broadcastRefresh(String cacheKey, long version) {
    return publishDeduped(cacheKey, SyncType.REFRESH, version);
  }

  /** Broadcasts a versioned INVALIDATE; equal versions outrank REFRESH in the dedup window. */
  public boolean broadcastInvalidate(String cacheKey, long version) {
    return publishDeduped(cacheKey, SyncType.INVALIDATE, version);
  }

  /** Broadcasts multi-key invalidations partitioned by prefix/delimiter and split to wire bounds. */
  public boolean broadcastInvalidateBatch(List<SyncEntry> entries) {
    if (entries.isEmpty()) {
      return true;
    }
    if (entries.size() == 1) {
      return publishInvalidateChunk(entries);
    }
    PrefixSubscription sub = subscriptionSupplier == null ? null : subscriptionSupplier.get();
    boolean useSub = sub != null && !sub.isWildcard() && !sub.isEmpty();
    if (allShareGroup(entries, sub, useSub)) {
      return publishInvalidateGroup(entries);
    }

    boolean published = true;
    List<SyncEntry> remainder = new ArrayList<>();
    Map<String, List<SyncEntry>> groups = new LinkedHashMap<>();
    for (SyncEntry entry : entries) {
      groupBucket(groups, remainder, partitionKey(entry.key(), sub, useSub)).add(entry);
    }
    for (List<SyncEntry> groupEntries : groups.values()) {
      published &= publishInvalidateGroup(groupEntries);
    }
    if (!remainder.isEmpty()) {
      published &= publishInvalidateGroup(remainder);
    }
    return published;
  }

  /** Broadcasts deduplicated multi-key REFRESH hints partitioned by prefix/delimiter. */
  public int broadcastRefreshBatch(List<SyncEntry> entries) {
    if (entries.isEmpty()) {
      return 0;
    }
    PrefixSubscription sub = subscriptionSupplier == null ? null : subscriptionSupplier.get();
    boolean useSub = sub != null && !sub.isWildcard() && !sub.isEmpty();
    if (entries.size() == 1 || allShareGroup(entries, sub, useSub)) {
      return publishUnpartitionedRefresh(entries);
    }

    int failed = 0;
    RefreshGroup remainder = new RefreshGroup();
    Map<String, RefreshGroup> groups = new LinkedHashMap<>();
    for (SyncEntry entry : entries) {
      BroadcastClaim claim = claim(entry.key(), entry.version(), SyncType.REFRESH);
      if (claim == null) {
        continue;
      }
      refreshBucket(groups, remainder, partitionKey(entry.key(), sub, useSub)).add(entry, claim);
    }
    for (RefreshGroup group : groups.values()) {
      failed += publishClaimedRefreshGroup(group.entries, group.claims);
    }
    if (!remainder.entries.isEmpty()) {
      failed += publishClaimedRefreshGroup(remainder.entries, remainder.claims);
    }
    return failed;
  }

  /** Broadcasts a prefix-scoped clear removing peer entries under {@code prefix} at or below {@code clearStamp}. */
  public boolean broadcastInvalidatePrefix(String prefix, long clearStamp) {
    return publishSync(SyncType.INVALIDATE_PREFIX, prefix, clearStamp);
  }

  /** Broadcasts a table-wide clear removing peer entries at or below {@code clearStamp}. */
  public boolean broadcastInvalidateAll(long clearStamp) {
    return publishSync(SyncType.INVALIDATE_ALL, null, clearStamp);
  }

  /** Returns the cumulative count of sync messages that failed to publish since startup. */
  public long sendFailures() {
    return sendFailureCounter.sum();
  }

  private boolean publishInvalidateGroup(List<SyncEntry> entries) {
    boolean published = true;
    String chunkLcp = null;
    long chunkBytes = 0L;
    List<SyncEntry> chunk = new ArrayList<>(Math.min(entries.size(), SyncEntry.MAX_BATCH_ENTRIES));
    for (SyncEntry entry : entries) {
      long cost = entryCost(entry);
      String nextLcp = chunk.isEmpty() ? entry.key() : WireCodec.commonPrefix(chunkLcp, entry.key());
      if (chunkFull(chunk, chunkBytes, cost, nextLcp)) {
        published &= publishInvalidateChunk(chunk);
        chunk.clear();
        chunkBytes = 0L;
        chunkLcp = entry.key();
      } else {
        chunkLcp = nextLcp;
      }
      chunk.add(entry);
      chunkBytes += cost;
    }
    published &= publishInvalidateChunk(chunk);
    return published;
  }

  private boolean publishInvalidateChunk(List<SyncEntry> chunk) {
    if (chunk.size() == 1) {
      SyncEntry only = chunk.get(0);
      return publishSync(SyncType.INVALIDATE, only.key(), only.version());
    }
    return publishBatchChunk(SyncType.INVALIDATE, chunk);
  }

  private int publishUnpartitionedRefresh(List<SyncEntry> entries) {
    int initial = Math.min(entries.size(), SyncEntry.MAX_BATCH_ENTRIES);
    List<SyncEntry> claimed = new ArrayList<>(initial);
    List<BroadcastClaim> claims = new ArrayList<>(initial);
    for (SyncEntry entry : entries) {
      BroadcastClaim claim = claim(entry.key(), entry.version(), SyncType.REFRESH);
      if (claim != null) {
        claimed.add(entry);
        claims.add(claim);
      }
    }
    return claimed.isEmpty() ? 0 : publishClaimedRefreshGroup(claimed, claims);
  }

  private int publishClaimedRefreshGroup(List<SyncEntry> entries, List<BroadcastClaim> allClaims) {
    int failed = 0;
    String chunkLcp = null;
    long chunkBytes = 0L;
    int initial = Math.min(entries.size(), SyncEntry.MAX_BATCH_ENTRIES);
    List<SyncEntry> chunk = new ArrayList<>(initial);
    List<BroadcastClaim> claims = new ArrayList<>(initial);
    for (int i = 0, n = entries.size(); i < n; i++) {
      SyncEntry entry = entries.get(i);
      long cost = entryCost(entry);
      String nextLcp = chunk.isEmpty() ? entry.key() : WireCodec.commonPrefix(chunkLcp, entry.key());
      if (chunkFull(chunk, chunkBytes, cost, nextLcp)) {
        failed += publishRefreshChunk(chunk, claims);
        chunk.clear();
        claims.clear();
        chunkBytes = 0L;
        chunkLcp = entry.key();
      } else {
        chunkLcp = nextLcp;
      }
      chunk.add(entry);
      claims.add(allClaims.get(i));
      chunkBytes += cost;
    }
    if (!chunk.isEmpty()) {
      failed += publishRefreshChunk(chunk, claims);
    }
    return failed;
  }

  private static List<SyncEntry> groupBucket(
    Map<String, List<SyncEntry>> groups,
    List<SyncEntry> remainder,
    @Nullable String key
  ) {
    if (key == null) {
      return remainder;
    }
    List<SyncEntry> existing = groups.get(key);
    if (existing != null) {
      return existing;
    }
    if (groups.size() >= MAX_PARTITION_GROUPS) {
      return remainder;
    }
    List<SyncEntry> created = new ArrayList<>();
    groups.put(key, created);
    return created;
  }

  private static RefreshGroup refreshBucket(
    Map<String, RefreshGroup> groups,
    RefreshGroup remainder,
    @Nullable String key
  ) {
    if (key == null) {
      return remainder;
    }
    RefreshGroup existing = groups.get(key);
    if (existing != null) {
      return existing;
    }
    if (groups.size() >= MAX_PARTITION_GROUPS) {
      return remainder;
    }
    RefreshGroup created = new RefreshGroup();
    groups.put(key, created);
    return created;
  }

  private static boolean allShareGroup(List<SyncEntry> entries, @Nullable PrefixSubscription sub, boolean useSub) {
    if (useSub) {
      PrefixSubscription nonNull = Objects.requireNonNull(sub);
      String first = nonNull.matchedPrefix(entries.get(0).key());
      for (int i = 1, n = entries.size(); i < n; i++) {
        if (!Objects.equals(first, nonNull.matchedPrefix(entries.get(i).key()))) {
          return false;
        }
      }
      return true;
    }
    String firstKey = entries.get(0).key();
    int firstSep = delimiterIndex(firstKey);
    for (int i = 1, n = entries.size(); i < n; i++) {
      String key = entries.get(i).key();
      int sep = delimiterIndex(key);
      if (sep != firstSep || (sep > 0 && !firstKey.regionMatches(0, key, 0, sep + 1))) {
        return false;
      }
    }
    return true;
  }

  private static @Nullable String partitionKey(String key, @Nullable PrefixSubscription sub, boolean useSub) {
    return useSub ? Objects.requireNonNull(sub).matchedPrefix(key) : delimiterPrefix(key);
  }

  private static int delimiterIndex(String key) {
    int colon = key.indexOf(':');
    int slash = key.indexOf('/');
    int sep = colon < 0 ? slash : slash < 0 ? colon : Math.min(colon, slash);
    return sep <= 0 ? -1 : sep;
  }

  private static @Nullable String delimiterPrefix(String key) {
    int sep = delimiterIndex(key);
    return sep < 0 ? null : key.substring(0, sep + 1);
  }

  private static long entryCost(SyncEntry entry) {
    return ByteWriter.utf8Length(entry.key()) + 13L;
  }

  private boolean chunkFull(List<SyncEntry> chunk, long chunkBytes, long cost, @Nullable String nextLcp) {
    return (
      !chunk.isEmpty() &&
      (chunk.size() == SyncEntry.MAX_BATCH_ENTRIES ||
        chunkBytes + cost + ByteWriter.encodedNullableStringSize(nextLcp) > batchPayloadBudget)
    );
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

  private boolean publishBatchChunk(SyncType batchType, List<SyncEntry> chunk) {
    return publishFrame(
      WireCodec.encodeSyncBatch(
        identity.instanceId(),
        identity.nodeId(),
        batchType,
        TimeSource.currentTimeMillis(),
        chunk
      )
    );
  }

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
        recentBroadcasts.asMap().remove(cacheKey, claim);
      }
    }
  }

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
      if (claims.replace(cacheKey, existing, candidate)) {
        return candidate;
      }
    }
  }

  private boolean publishSync(SyncType type, @Nullable String key, long version) {
    return publishFrame(
      WireCodec.encodeSync(identity.instanceId(), identity.nodeId(), type, TimeSource.currentTimeMillis(), version, key)
    );
  }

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

  private static final class RefreshGroup {

    private final List<SyncEntry> entries = new ArrayList<>();
    private final List<BroadcastClaim> claims = new ArrayList<>();

    private void add(SyncEntry entry, BroadcastClaim claim) {
      entries.add(entry);
      claims.add(claim);
    }
  }

  /** Identity-compared deduplication claim so failures only release their own slot. */
  private static final class BroadcastClaim {

    private final long version;
    private final SyncType type;

    private BroadcastClaim(long version, SyncType type) {
      this.version = version;
      this.type = type;
    }

    private boolean outranks(long incomingVersion, SyncType incomingType) {
      return version != incomingVersion ? version > incomingVersion : type.priority() >= incomingType.priority();
    }
  }
}
