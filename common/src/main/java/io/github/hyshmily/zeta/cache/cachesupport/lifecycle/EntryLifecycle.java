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
package io.github.hyshmily.zeta.cache.cachesupport.lifecycle;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * The stateful side of the {@link CacheEntry} lifecycle: logical-expiry eviction, TOCTOU
 * invalidation guards (per-key tombstones, bounded prefix clear watermarks, and table-wide clear
 * watermarks), and the entry factory.
 *
 * <p>Every creation and modification flows through the single {@link EntryDraft} API obtained here.
 * All stateless TTL arithmetic lives in {@link TtlPolicy}, exposed via {@link #ttlPolicy()}.
 *
 * <p>A subclass may replace this bean ({@code @ConditionalOnMissingBean}); the class is not final
 * and the public methods are overridable for that reason.
 */
@Slf4j
@Internal
public class EntryLifecycle {

  /** Upper bound on live prefix watermarks before expired pruning or table-wide folding. */
  private static final int MAX_PREFIX_WATERMARKS = 64;

  private final Cache<String, CacheEntry> caffeineCache;
  private final ZetaProperties.CacheConfig cacheConfig;
  private final Object watermarkLock = new Object();
  private final Cache<String, Long> invalidatedAt;
  private final TtlPolicy ttlPolicy;
  private volatile ClearWatermarks watermarks = ClearWatermarks.EMPTY;

  /**
   * Creates an entry lifecycle manager bound to the given L1 cache and configuration properties.
   *
   * @param caffeineCache the L1 Caffeine cache
   * @param ttlConfig     root Zeta properties supplying TTL and tombstone configuration
   */
  public EntryLifecycle(Cache<String, CacheEntry> caffeineCache, ZetaProperties ttlConfig) {
    this.caffeineCache = caffeineCache;
    this.cacheConfig = ttlConfig.getCache();
    this.ttlPolicy = new TtlPolicy(ttlConfig);
    this.invalidatedAt = Caffeine.newBuilder()
      .maximumSize(cacheConfig.getTombstoneMaximumSize())
      .expireAfterWrite(cacheConfig.getTombstoneTtlSeconds(), TimeUnit.SECONDS)
      .ticker(() -> TimeUnit.MILLISECONDS.toNanos(TimeSource.monotonicMillis()))
      .build();
  }

  /**
   * The pure TTL and expiry policy backing this lifecycle: every stateless computation
   * (override-vs-default resolution, expire timestamps, jitter, expiry predicates) is performed
   * through this module.
   *
   * @return the TTL policy
   */
  public TtlPolicy ttlPolicy() {
    return ttlPolicy;
  }

  /**
   * Judges hard expiry and removes the supplied snapshot only when it is still the resident.
   *
   * <p>A concurrent replacement is returned live: its expiry is not this caller's judgment, so the
   * read path must classify the replacement rather than treating the key as a miss. The removal and
   * the re-judgment happen in one bin-lock compute, so a caller never has to re-check the
   * replacement.
   *
   * @param cacheKey the cache key
   * @param raw      the entry the caller read, or {@code null}
   * @param now      the per-call monotonic-millis sample
   * @return the surviving resident, or {@code null} when the key is absent
   */
  @SuppressWarnings("all")
  public @Nullable CacheEntry evictIfExpired(String cacheKey, @Nullable CacheEntry raw, long now) {
    if (raw == null || !ttlPolicy.isLogicallyExpired(raw, now)) {
      return raw;
    }
    CacheEntry live = caffeineCache
      .asMap()
      .computeIfPresent(cacheKey, (key, existing) ->
        existing == raw || ttlPolicy.isLogicallyExpired(existing, now) ? null : existing
      );
    if (live == null) {
      log.debug("Cache entry logically expired during processing, reloading: {}", cacheKey);
    }
    return live;
  }

  /**
   * Whether a write at {@code version} loses to an invalidation this node already applied — the
   * single anti-resurrection guard shared by every L1 write path and by the sync receiver.
   *
   * <p>The tombstones are core L1 state, not a sync-plane detail: an in-flight read that started
   * before an {@code INVALIDATE}/{@code clearAll} holds an older stamp, and on an absent entry the
   * resident guard accepts any stamp — this predicate is what refuses it. Every removal path must
   * record here, or a slow read pins the pre-invalidation value back into L1 for its whole TTL.
   *
   * <p>Checks the table-wide clear watermark first, then the bounded prefix snapshot, and finally
   * the per-key tombstone. A version-less write ({@code <= 0}) is outside the stamp order and
   * consults only the per-key tombstone: the clear and prefix watermarks never expire, and ordering
   * an unstamped write against them would refuse every such fill for the rest of the process.
   *
   * @param key     the key being written
   * @param version the stamp the write would store
   * @return {@code true} when the write predates an applied invalidation
   */
  public boolean staleAgainstInvalidation(String key, long version) {
    if (version <= 0L) {
      return invalidatedAt.getIfPresent(key) != null;
    }
    if (watermarks.coversPrefix(key, version)) {
      return true;
    }
    Long tombstone = invalidatedAt.getIfPresent(key);
    return tombstone != null && version <= tombstone;
  }

  /**
   * Records a per-key invalidation at {@code version}: writes at or below it are refused from now
   * on.
   *
   * <p>The tombstone is bounded in time and size — it only has to outlive in-flight reads, not the
   * entry's hard TTL. A non-positive stamp records nothing: treating it as "invalidated forever"
   * would block every later fill for the tombstone's whole lifetime.
   *
   * @param key     the invalidated key
   * @param version the invalidation stamp ({@code <= 0} records nothing)
   */
  public void recordInvalidation(String key, long version) {
    if (version <= 0L) {
      return;
    }
    Long prev = invalidatedAt.getIfPresent(key);
    if (prev != null && prev >= version) {
      return;
    }
    invalidatedAt.asMap().merge(key, version, Math::max);
  }

  /**
   * Returns the table-wide clear watermark this node has applied, whichever path recorded it — a
   * local {@code clear()} or a peer {@code INVALIDATE_ALL}.
   *
   * <p>Readers that need to decide whether an incoming clear is already covered must ask here
   * rather than keep a second copy of the stamp: a locally applied clear that never reached the
   * sync receiver would leave a private counter behind, and a delayed peer clear at or below the
   * local watermark would then sweep and kill flights a second time.
   *
   * @return the applied full-clear stamp, or {@code 0} when no full clear has been applied
   */
  public long clearStamp() {
    return watermarks.clearStamp();
  }

  /**
   * Whether a prefix clear at {@code version} is already covered by a recorded watermark — the same
   * namespace, or a wider prefix that contains it.
   *
   * <p>A covering prefix is not an edge case: {@code app:} cleared at v10 already refused every
   * write a delayed {@code app:users:} clear at v9 would refuse. Answering from the exact prefix
   * alone admitted the late event, which then swept the table and killed SingleFlight loads that
   * started after the covering clear — a duplicate removal paid for with a full scan.
   *
   * @param prefix  the non-null namespace-complete prefix of the incoming clear
   * @param version its effective local stamp
   * @return {@code true} when a recorded watermark already covers the clear
   */
  public boolean isPrefixClearCovered(String prefix, long version) {
    if (prefix.isEmpty() || version <= 0L) {
      return false;
    }
    return watermarks.coversPrefix(prefix, version);
  }

  /**
   * Records a table-wide clear: every write stamped at or below {@code clearStamp} is refused from
   * now on, whichever key it targets.
   *
   * <p>A version-less write is outside that order and can only be refused by a per-key tombstone.
   * The table stamp and the bounded prefix snapshot must publish together, or a reader could observe
   * a new table stamp with an old prefix map — hence the single volatile snapshot swapped under
   * {@link #watermarkLock}.
   *
   * <p>The answer is the same judgment the recording made under the lock: a clear that adds
   * nothing (already covered, non-positive, or below the current table stamp) returns
   * {@code false}, which lets a caller deduplicate a sweep against the watermark instead of
   * repeating a check-then-act.
   *
   * @param clearStamp the clear stamp ({@code <= 0} records nothing)
   * @return {@code true} when this call advanced the table-wide watermark
   */
  public boolean recordClear(long clearStamp) {
    if (clearStamp <= 0L || clearStamp <= watermarks.clearStamp()) {
      return false;
    }
    synchronized (watermarkLock) {
      ClearWatermarks snapshot = watermarks;
      if (clearStamp <= snapshot.clearStamp()) {
        return false;
      }
      Map<String, PrefixMark> current = snapshot.prefixes();
      if (current.isEmpty() || clearStamp >= snapshot.maxPrefixStamp()) {
        watermarks = ClearWatermarks.tableOnly(clearStamp);
        return true;
      }
      Map<String, PrefixMark> pruned = new HashMap<>(current);
      if (!pruned.values().removeIf(mark -> mark.stamp() <= clearStamp)) {
        watermarks = new ClearWatermarks(clearStamp, current, snapshot.maxPrefixStamp());
        return true;
      }
      watermarks = ClearWatermarks.of(clearStamp, pruned);
      return true;
    }
  }

  /**
   * Records a namespace clear: every write at or below {@code clearStamp} whose key starts with
   * {@code prefix} is refused from now on.
   *
   * <p>The prefix must be namespace-complete (it ends with the delimiter): a bare name would also
   * refuse writes to sibling namespaces. Prefix watermarks are bounded and self-pruning; past the
   * cap the live set folds into the table-wide watermark at the highest stamp involved, a safe
   * over-approximation.
   *
   * <p>A clear a recorded watermark already covers — the same prefix at or above the stamp, a wider
   * prefix, or the table-wide stamp — records nothing and answers {@code false}, so a caller can
   * deduplicate its sweep against this one predicate.
   *
   * @param prefix     the non-null namespace-complete prefix
   * @param clearStamp the clear stamp ({@code <= 0} records nothing)
   * @return {@code true} when this call recorded an advancing watermark
   */
  public boolean recordPrefixClear(String prefix, long clearStamp) {
    ClearWatermarks snapshot = watermarks;
    if (prefix.isEmpty() || clearStamp <= snapshot.clearStamp() || snapshot.coversPrefix(prefix, clearStamp)) {
      return false;
    }
    return recordPrefixClears(Map.of(prefix, clearStamp));
  }

  /**
   * Batch form of {@link #recordPrefixClear(String, long)}: applies every prefix as one immutable
   * snapshot swap, so a reader never observes a half-applied clear and {@link #MAX_PREFIX_WATERMARKS}
   * is enforced at most once per batch.
   *
   * <p>Merging filters in both directions: an incoming prefix a wider recorded prefix (or the
   * table-wide stamp) already covers is dropped, and a recorded narrower prefix the incoming wider
   * one covers is removed. A batch that advances nothing changes no snapshot and answers
   * {@code false}.
   *
   * @param clears map from physical prefix to clear stamp
   * @return {@code true} when at least one watermark was recorded or advanced
   */
  public boolean recordPrefixClears(Map<String, Long> clears) {
    if (clears.isEmpty()) {
      return false;
    }
    synchronized (watermarkLock) {
      ClearWatermarks snapshot = watermarks;
      long tableWatermark = snapshot.clearStamp();
      Map<String, PrefixMark> previous = snapshot.prefixes();
      Map<String, PrefixMark> updated = new HashMap<>(previous);
      boolean changed = updated.values().removeIf(mark -> mark.stamp() <= tableWatermark);
      changed |= mergePrefixClears(updated, clears, tableWatermark);
      if (!changed) {
        return false;
      }

      if (updated.size() > MAX_PREFIX_WATERMARKS) {
        pruneExpiredPrefixes(updated);
        if (updated.size() > MAX_PREFIX_WATERMARKS) {
          long foldStamp = highestStamp(updated.values(), tableWatermark);
          watermarks = ClearWatermarks.tableOnly(foldStamp);
          log.debug(
            "Prefix clear watermarks saturated at {} with {} still live; folding into the table-wide watermark at stamp {}",
            MAX_PREFIX_WATERMARKS,
            updated.size(),
            foldStamp
          );
          return true;
        }
      }

      watermarks = ClearWatermarks.of(tableWatermark, updated);
      return true;
    }
  }

  /**
   * Creates a blank {@link EntryDraft} wired to this lifecycle's jitter-aware arithmetic — the
   * single creation path.
   *
   * @return a blank draft with TTL arithmetic attached
   */
  public EntryDraft newEntry() {
    return EntryDraft.blank(ttlPolicy);
  }

  /**
   * Creates an {@link EntryDraft} seeded from an existing entry — the single copy-on-write
   * modification path. Untouched fields carry over.
   *
   * @param source the entry to modify (not changed itself)
   * @return a seeded draft with TTL arithmetic attached
   */
  public EntryDraft editEntry(CacheEntry source) {
    return EntryDraft.of(source, ttlPolicy);
  }

  /**
   * Builds a value entry under the caller's resolved TTLs.
   *
   * <p>A new value starts its own lifetime, re-arming both windows from this call; no heat decision
   * participates. An expired resident is treated as absent and never hands its dead deadline to the
   * new value.
   *
   * @param value     the value to store
   * @param version   the data stamp
   * @param hardTtlMs the resolved hard TTL
   * @param softTtlMs the resolved soft TTL
   * @return the entry to store
   */
  public CacheEntry writeValue(Object value, long version, long hardTtlMs, long softTtlMs) {
    return newEntry().value(value).version(version).ttl(hardTtlMs, softTtlMs).build();
  }

  /**
   * Merges incoming prefix clear stamps into {@code target}, ignoring blank prefixes, stamps
   * already covered by {@code tableWatermark} or by a wider prefix, and non-advancing stamps.
   *
   * <p>Subsumption is applied in both directions, because a watermark table that keeps a narrow
   * entry the same clear already covered spends one of {@link #MAX_PREFIX_WATERMARKS} slots for
   * nothing and makes every later write walk a prefix that can never match first: an incoming wider
   * prefix removes the narrower recorded entries it covers, and an incoming prefix a wider recorded
   * or incoming prefix already covers is dropped instead of recorded.
   *
   * @param target         the mutable prefix map being updated
   * @param clears         the incoming batch of prefix clears (non-null keys and values)
   * @param tableWatermark the current table-wide clear watermark
   * @return {@code true} if at least one entry in {@code target} was inserted, advanced or removed
   */
  private static boolean mergePrefixClears(
    Map<String, PrefixMark> target,
    Map<String, Long> clears,
    long tableWatermark
  ) {
    boolean changed = false;
    long recordedAtMonoMs = TimeSource.monotonicMillis();
    for (Map.Entry<String, Long> clear : clears.entrySet()) {
      String prefix = clear.getKey();
      long clearStamp = clear.getValue();
      if (prefix.isEmpty() || clearStamp <= tableWatermark) {
        continue;
      }
      PrefixMark existing = target.get(prefix);
      if (existing != null && existing.stamp() >= clearStamp) {
        continue;
      }
      if (isCoveredByWiderPrefix(target, prefix, clearStamp) || isCoveredByWiderIncoming(clears, prefix, clearStamp)) {
        continue;
      }
      changed |= target.entrySet().removeIf(
        recorded -> !recorded.getKey().equals(prefix) && recorded.getValue().stamp() <= clearStamp &&
        recorded.getKey().startsWith(prefix)
      );
      // The arrival time, not the stamp's own wall-clock timestamp, is what ages a watermark out: a
      // peer whose clock lags by more than the tombstone window would otherwise arrive already
      // "expired" and lose a clear that in-flight reads still have to honour.
      target.put(prefix, new PrefixMark(clearStamp, recordedAtMonoMs));
      changed = true;
    }
    return changed;
  }

  /**
   * Whether a wider recorded prefix already covers {@code prefix} at {@code stamp}. The exact
   * prefix is the caller's own concern: an advancing stamp for the same prefix is not covered.
   */
  private static boolean isCoveredByWiderPrefix(Map<String, PrefixMark> recorded, String prefix, long stamp) {
    for (Map.Entry<String, PrefixMark> mark : recorded.entrySet()) {
      String wider = mark.getKey();
      if (wider.length() < prefix.length() && mark.getValue().stamp() >= stamp && prefix.startsWith(wider)) {
        return true;
      }
    }
    return false;
  }

  /** Whether a wider prefix of the same incoming batch covers {@code prefix} at {@code stamp}. */
  private static boolean isCoveredByWiderIncoming(Map<String, Long> clears, String prefix, long stamp) {
    for (Map.Entry<String, Long> clear : clears.entrySet()) {
      String wider = clear.getKey();
      if (wider.length() < prefix.length() && clear.getValue() >= stamp && prefix.startsWith(wider)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Removes prefix watermarks whose tombstone window has passed, measured from the moment this node
   * recorded them.
   *
   * <p>The age is the local monotonic time since arrival, never a comparison between the local wall
   * clock and the stamp's own timestamp: stamps come from whichever node issued the clear, so a peer
   * running behind by the tombstone window looked permanently expired, and a local NTP step forward
   * expired every live watermark at once. Either way an in-flight read from before the clear would
   * land afterwards with nothing left to refuse it, and the deleted key came back for a full TTL.
   *
   * @param updated the candidate prefix map exceeding {@link #MAX_PREFIX_WATERMARKS}
   */
  private void pruneExpiredPrefixes(Map<String, PrefixMark> updated) {
    long nowMonoMs = TimeSource.monotonicMillis();
    long ttlMs = TimeUnit.SECONDS.toMillis(cacheConfig.getTombstoneTtlSeconds());
    updated.entrySet().removeIf(entry -> nowMonoMs - entry.getValue().recordedAtMonoMs() >= ttlMs);
  }

  /**
   * Returns the maximum watermark stamp in {@code marks}, or {@code defaultValue} if none exist.
   *
   * @param marks        the watermarks to inspect
   * @param defaultValue the fallback value when {@code marks} is empty
   * @return the maximum stamp value
   */
  private static long highestStamp(Collection<PrefixMark> marks, long defaultValue) {
    long max = defaultValue;
    for (PrefixMark mark : marks) {
      if (mark.stamp() > max) {
        max = mark.stamp();
      }
    }
    return max;
  }

  /**
   * Immutable snapshot of table-wide and prefix-scoped clear watermarks.
   *
   * @param clearStamp     table-wide clear stamp ({@code 0} when none recorded)
   * @param prefixes       immutable map of live prefix watermarks strictly greater than {@code clearStamp}
   * @param maxPrefixStamp highest stamp present in {@code prefixes}, or {@code 0} when empty
   */
  private record ClearWatermarks(long clearStamp, Map<String, PrefixMark> prefixes, long maxPrefixStamp) {
    static final ClearWatermarks EMPTY = new ClearWatermarks(0L, Map.of(), 0L);

    /**
     * Creates a watermark snapshot carrying only a table-wide clear stamp and no prefix entries.
     *
     * @param clearStamp the table-wide clear stamp
     * @return {@link #EMPTY} when {@code clearStamp == 0L}, otherwise a table-only snapshot
     */
    private static ClearWatermarks tableOnly(long clearStamp) {
      return clearStamp == 0L ? EMPTY : new ClearWatermarks(clearStamp, Map.of(), 0L);
    }

    /**
     * Creates an immutable watermark snapshot from a table-wide stamp and a map of live prefixes.
     *
     * @param clearStamp the table-wide clear stamp
     * @param prefixes   the live prefix watermarks
     * @return the immutable {@link ClearWatermarks} snapshot
     */
    private static ClearWatermarks of(long clearStamp, Map<String, PrefixMark> prefixes) {
      if (prefixes.isEmpty()) {
        return tableOnly(clearStamp);
      }
      return new ClearWatermarks(clearStamp, Map.copyOf(prefixes), highestStamp(prefixes.values(), 0L));
    }

    /**
     * Returns whether {@code version} is covered by the table-wide clear stamp or any matching
     * prefix watermark in this snapshot.
     *
     * @param keyOrPrefix the key or prefix to match against stored prefix watermarks
     * @param version     the positive stamp to test
     * @return {@code true} when this snapshot covers {@code version} for {@code keyOrPrefix}
     */
    private boolean coversPrefix(String keyOrPrefix, long version) {
      if (version <= clearStamp) {
        return true;
      }
      if (version > maxPrefixStamp) {
        return false;
      }
      for (Map.Entry<String, PrefixMark> mark : prefixes.entrySet()) {
        if (version <= mark.getValue().stamp() && keyOrPrefix.startsWith(mark.getKey())) {
          return true;
        }
      }
      return false;
    }
  }

  /**
   * One live prefix watermark: the stamp that refuses older writes, and the local monotonic instant
   * this node recorded it (which is what its tombstone window is aged against).
   *
   * @param stamp            the clear stamp writes must outrank
   * @param recordedAtMonoMs local monotonic arrival time
   */
  private record PrefixMark(long stamp, long recordedAtMonoMs) {}
}
