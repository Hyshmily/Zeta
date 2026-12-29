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
package io.github.hyshmily.zeta.cache;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.stats.CacheStats;
import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaCacheStats;
import io.github.hyshmily.zeta.ZetaSuppressedException;
import io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryMutations;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.StalePolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.version.VersionGuard;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Core orchestrator for the L1 cache.
 *
 * <p>Coordinates Caffeine storage, node-local {@code dataVersion} stamp allocation, SingleFlight
 * load deduplication, soft-expiry (stale-while-revalidate), background warming, and peer
 * synchronization via {@link BroadcastBuffer}. All write and invalidation paths are transaction-
 * aware through {@link TransactionSupport}.
 *
 * <p><b>Heat isolation.</b> Hot/cool classification never alters data-plane TTLs or adds bin-lock
 * work to cache hits; the only bridge is offering newly stored read and write entries to
 * {@link WarmScheduler}, which reloads values strictly under the caller's declared lifetimes. A
 * prewarm store is deliberately not offered: it arms no renewal.
 *
 * <p><b>Boundary validation.</b> Callers ({@link Zeta} facade and annotation interceptor) validate
 * keys before entering this class, so all methods assume non-null, non-blank keys; write callers
 * also reject a null value or null map entry before this class sees it. Read fills resolve their
 * lifetime here (plan declaration, then pattern contract, then global default).
 */
@Slf4j
@Internal
public class HotKeyCache {

  /** Maximum entries per wire-bound batch sharing one contiguous stamp block. */
  private static final int STAMP_BLOCK_SIZE = Math.min(SyncEntry.MAX_BATCH_ENTRIES, StampClock.MAX_ATOMIC_RANGE);

  /** Executor managing soft-refresh and hard-renewal background tasks. */
  private final BackgroundRefresher backgroundRefresher;

  /** Underlying L1 Caffeine table storing {@link CacheEntry} values. */
  private final Cache<String, CacheEntry> caffeineCache;

  /** Sync-plane send outlet for deferred REFRESH and immediate INVALIDATE messages. */
  private final BroadcastBuffer broadcastBuffer;

  /** Entry draft factory and TOCTOU invalidation guards. */
  private final EntryLifecycle entryLifecycle;

  /** Shared read-path access counter feeding local detection and worker reporting. */
  private final AccessCounter accessCounter;

  /** Deduplicator preventing concurrent redundant loads for the same key. */
  private final SingleFlight singleFlight;

  /** Node-local stamp allocator producing monotonic {@code dataVersion} values. */
  private final StampClock stampClock;

  /** Stateless TTL resolution and expiry arithmetic owned by {@link #entryLifecycle}. */
  private final TtlPolicy ttlPolicy;

  /** Request-level miss counter for load-capable read paths (excludes {@code peek()}). */
  private final LongAdder requestMisses = new LongAdder();

  /** Request-level hit counter for load-capable read paths (excludes {@code peek()}). */
  private final LongAdder requestHits = new LongAdder();

  /** Keys currently executing an asynchronous soft refresh (prevents overlapping reloads). */
  private final Set<String> asyncSoftRefreshes = ConcurrentHashMap.newKeySet();

  /** Optional local renewal scheduler installed after construction; {@code null} disables warming. */
  private volatile @Nullable WarmScheduler warmScheduler;

  /** Optional observer notified of keys mutated/loaded outside L1 read hits. */
  private volatile @Nullable Consumer<String> keyObserver;

  /** Optional observer notified of prefix clears. */
  private volatile @Nullable Consumer<String> prefixObserver;

  /**
   * Resolves a key's pattern TTL contract for an implicit fill (read-through miss) or an inheriting
   * {@code put}/{@code putAll}; {@code null} when no policy registry is wired, leaving the global
   * defaults as the only lifetime.
   */
  private final @Nullable Function<String, Ttl> patternTtlResolver;

  /**
   * Creates the L1 cache orchestrator.
   *
   * @param caffeineCache       underlying L1 Caffeine table
   * @param singleFlight        load deduplication coordinator
   * @param entryLifecycle      entry factory and invalidation watermark manager
   * @param backgroundRefresher soft-refresh and hard-renewal executor
   * @param accessCounter       shared read-path counter for detection and reporting
   * @param broadcastBuffer     sync-plane send outlet for REFRESH and INVALIDATE
   * @param stampClock          node-local {@code dataVersion} stamp allocator
   * @param patternTtlResolver  optional resolver for pattern TTL contracts, or {@code null} to use
   *                            global defaults
   */
  public HotKeyCache(
    Cache<String, CacheEntry> caffeineCache,
    SingleFlight singleFlight,
    EntryLifecycle entryLifecycle,
    BackgroundRefresher backgroundRefresher,
    AccessCounter accessCounter,
    BroadcastBuffer broadcastBuffer,
    StampClock stampClock,
    @Nullable Function<String, Ttl> patternTtlResolver
  ) {
    this.caffeineCache = caffeineCache;
    this.singleFlight = singleFlight;
    this.entryLifecycle = entryLifecycle;
    this.backgroundRefresher = backgroundRefresher;
    this.accessCounter = accessCounter;
    this.broadcastBuffer = broadcastBuffer;
    this.stampClock = stampClock;
    this.ttlPolicy = entryLifecycle.ttlPolicy();
    this.patternTtlResolver = patternTtlResolver;
  }

  /**
   * Installs or clears the local background renewal scheduler after construction.
   *
   * @param warmScheduler the scheduler receiving newly stored entries, or {@code null} to disable
   */
  public void setWarmScheduler(@Nullable WarmScheduler warmScheduler) {
    this.warmScheduler = warmScheduler;
  }

  /** Installs or clears the observer notified on L1 fills, writes, refreshes, and key invalidations. */
  public void setKeyObserver(@Nullable Consumer<String> keyObserver) {
    this.keyObserver = keyObserver;
  }

  /** Installs or clears the observer notified on prefix sweeps. */
  public void setPrefixObserver(@Nullable Consumer<String> prefixObserver) {
    this.prefixObserver = prefixObserver;
  }

  /** Returns cumulative request-level cache hits. */
  public long hitCount() {
    return requestHits.sum();
  }

  /** Returns cumulative request-level cache misses. */
  public long missCount() {
    return requestMisses.sum();
  }

  /**
   * Returns request-level hit/miss statistics together with Caffeine eviction count and estimated
   * entry count.
   *
   * @return snapshot of {@link ZetaCacheStats}
   */
  public ZetaCacheStats stats() {
    long hits = requestHits.sum();
    long misses = requestMisses.sum();
    CacheStats counters = caffeineCache.stats();
    return new ZetaCacheStats(hits, misses, counters.evictionCount(), caffeineCache.estimatedSize());
  }

  /**
   * Returns a read-only {@link EntryView} snapshot of all currently resident L1 entries.
   */
  public Map<String, EntryView> entrySnapshot() {
    long now = TimeSource.monotonicMillis();
    Map<String, CacheEntry> raw = caffeineCache.asMap();
    Map<String, EntryView> snapshot = new LinkedHashMap<>(CollectionSizing.capacity(raw.size()));
    raw.forEach((key, entry) -> {
      EntryView view = ttlPolicy.view(entry, now);
      if (view != null) {
        snapshot.put(key, view);
      }
    });
    return Collections.unmodifiableMap(snapshot);
  }

  /** Runs pending Caffeine maintenance (expiry, eviction, removal notifications). */
  public void cleanUp() {
    caffeineCache.cleanUp();
  }

  /**
   * Exposes the underlying raw L1 Caffeine table for internal infrastructure components.
   *
   * @return the raw L1 {@link Cache}
   */
  public Cache<String, CacheEntry> table() {
    return caffeineCache;
  }

  /**
   * Records weighted accesses for a single key under an explicit {@link Zeta.TagMode} without
   * performing a cache lookup.
   *
   * @param cacheKey the validated business key
   * @param count    the positive access count
   * @param mode     the detection/reporting pipeline selection
   */
  public void recordAccess(String cacheKey, long count, Zeta.TagMode mode) {
    accessCounter.record(cacheKey, count, mode);
  }

  /**
   * Records weighted accesses for a batch of keys under one shared {@link Zeta.TagMode} without
   * performing cache lookups.
   *
   * @param keyCounts validated map from business key to positive access count
   * @param mode      the detection/reporting pipeline selection
   */
  public void recordAccess(Map<String, Long> keyCounts, Zeta.TagMode mode) {
    accessCounter.recordAll(keyCounts, mode);
  }

  /**
   * Looks up a cached value without invoking loaders, SingleFlight, request stats, or access
   * counting. Logically expired entries are evicted as a side effect.
   *
   * @param cacheKey the business key to inspect
   * @param <V>      the expected value type
   * @return the resident value, or {@code null} on a miss or logical expiry
   */
  public <V> @Nullable V peek(String cacheKey) {
    return unwrap(residentEntry(cacheKey));
  }

  /**
   * Type-safe form of {@link #peek(String)}: returns the resident value cast to {@code type}, or
   * {@code null} when absent or hard-expired.
   *
   * @param cacheKey the business key to inspect
   * @param type     the expected value class
   * @param <V>      the expected value type
   * @return the resident value cast to {@code type}, or {@code null}
   * @throws ClassCastException when the resident value is not assignable to {@code type}
   */
  public <V> @Nullable V peek(String cacheKey, Class<V> type) {
    return unwrapAs(residentEntry(cacheKey), type);
  }

  /**
   * The diagnostic counterpart of {@link #peek(String)}: the resident entry as a snapshot carrying
   * its value, data version and remaining lifetimes, or {@code null} when none is servable.
   *
   * <p>The probe is quiet — no request count, no access record, no load — and a hard-expired entry is
   * evicted on the way out exactly as {@link #peek(String)} would do. A caller that only wants the
   * value keeps using {@code peek}; this form exists so a dashboard does not have to reach into
   * {@link #table()} and re-derive the expiry arithmetic against the monotonic clock.
   *
   * @param cacheKey the business key to inspect
   * @return the entry snapshot, or {@code null} when none is servable
   */
  public @Nullable EntryView peekEntry(String cacheKey) {
    long now = TimeSource.monotonicMillis();
    return ttlPolicy.view(residentEntry(cacheKey, now), now);
  }

  /**
   * Batch form of {@link #peek(String)}: quietly inspects each validated, distinct key against one
   * monotonic clock sample, evicting hard-expired entries and omitting keys with no servable value.
   *
   * @param cacheKeys the validated, distinct business keys to inspect
   * @param <V>       the expected value type
   * @return insertion-ordered map of servable key → value; absent or hard-expired keys are omitted
   */
  public <V> Map<String, V> peekAll(List<String> cacheKeys) {
    return peekBatch(cacheKeys, (entry, ignored) -> unwrap(entry));
  }

  /**
   * Type-safe form of {@link #peekAll(List)}: quietly inspects each validated, distinct key against
   * one monotonic clock sample, omitting absent and hard-expired entries.
   *
   * @param cacheKeys the validated, distinct business keys to inspect
   * @param type      the expected value class
   * @param <V>       the expected value type
   * @return insertion-ordered map of servable key → value matching {@code type}
   * @throws ClassCastException when a resident value is not assignable to {@code type}
   */
  public <V> Map<String, V> peekAll(List<String> cacheKeys, Class<V> type) {
    return peekBatch(cacheKeys, (entry, ignored) -> unwrapAs(entry, type));
  }

  /**
   * Batch form of {@link #peekEntry(String)}: quietly snapshots each validated, distinct key
   * against one monotonic clock sample, evicting hard-expired entries and omitting absent keys.
   *
   * @param cacheKeys the validated, distinct business keys to inspect
   * @return insertion-ordered map of servable key → {@link EntryView}; absent or hard-expired keys
   *         are omitted
   */
  public Map<String, EntryView> peekAllEntries(List<String> cacheKeys) {
    return peekBatch(cacheKeys, ttlPolicy::view);
  }

  @FunctionalInterface
  private interface EntryMapper<V> {
    @Nullable
    V map(CacheEntry entry, long now);
  }

  private <V> Map<String, V> peekBatch(List<String> cacheKeys, EntryMapper<V> mapper) {
    if (cacheKeys.isEmpty()) {
      return Map.of();
    }
    long now = TimeSource.monotonicMillis();
    Map<String, V> results = new LinkedHashMap<>(CollectionSizing.capacity(cacheKeys.size()));
    for (String key : cacheKeys) {
      CacheEntry live = residentEntry(key, now);
      if (live != null) {
        V mapped = mapper.map(live, now);
        if (mapped != null) {
          results.put(key, mapped);
        }
      }
    }
    return results.isEmpty() ? Map.of() : results;
  }

  /**
   * Whether a servable entry is resident: present and not past its hard deadline.
   *
   * <p>The quiet form of {@code peekEntry(key) != null}, for the warming gates: it makes the same
   * judgment against the same policy without allocating a snapshot, and without the eviction
   * side-effect a peek performs. A caller deciding "is there anything to renew / to skip" asks this.
   *
   * @param cacheKey the business key to inspect
   * @return whether the key has a live resident
   */
  public boolean hasLiveEntry(String cacheKey) {
    return ttlPolicy.isLive(quietEntry(cacheKey));
  }

  /**
   * Whether a local renewal task is currently armed for the key. A state query, not a policy
   * judgment: it never arms, re-arms or probes anything.
   *
   * @param cacheKey the business key to inspect
   * @return whether a renewal cycle is waiting for the key
   */
  public boolean isKeepWarmArmed(String cacheKey) {
    WarmScheduler scheduler = warmScheduler;
    return scheduler != null && scheduler.isArmed(cacheKey);
  }

  /**
   * Request-path cache-only read: serves a fresh resident L1 value and counts it exactly as a
   * {@code get} hit would, or counts one request miss and answers {@code null} — without a loader.
   *
   * <p><b>Fresh-only, and no load.</b> A resident serves only when it is neither hard- nor
   * soft-expired. This is the cache-aside request read: the caller owns the source and the write.
   * It never invokes a loader, enters SingleFlight, consults a circuit breaker, arms a refresh or
   * offers warming. A soft-expired entry is a miss here and stays resident (another read may still
   * serve it as stale); a hard-expired entry is evicted on the way out, as on every read.
   *
   * <p><b>The miss is counted, and only this call does.</b> Every absent, hard-expired,
   * soft-expired or empty entry increments {@code requestMisses} once. This call is the request
   * read, not a pre-check to follow with {@link #get(String, CacheLoader, GetPolicy)} — that would
   * count the same miss twice.
   *
   * <p>A served hit is recorded exactly as {@code get} records one: {@code requestHits} plus one
   * access record under {@code report}. A miss records no access, so a key seen only through
   * misses is not fed to hot-key detection until a value is served. Unlike {@link #peek(String)},
   * this read uses the table's normal read path, so real request traffic contributes to L1 recency
   * and eviction policy as a {@code get} does.
   *
   * @param cacheKey the validated business key to read
   * @param report   whether a served hit enters the Worker reporting plane
   * @param <T>      the expected value type
   * @return the fresh resident value, or {@code null} on a miss
   */
  public <T> @Nullable T getIfPresent(String cacheKey, boolean report) {
    T value = getIfFresh(cacheKey, report);
    if (value == null) {
      requestMisses.increment();
    }
    return value;
  }

  /**
   * Batch form of {@link #getIfPresent(String, boolean)}: one monotonic clock sample for the whole
   * batch, one request hit (and access record under {@code report}) per fresh served value, one
   * request miss per key that cannot serve, and an insertion-ordered result map omitting misses.
   *
   * <p>The same fresh-only, no-load contract as {@code getIfPresent}: no loader, SingleFlight,
   * breaker, refresh or warming. Each key is counted once; keys are assumed validated and distinct
   * by the caller's boundary contract (the facade collapses duplicates and skips null/blank
   * elements).
   *
   * @param cacheKeys the validated, distinct business keys to read
   * @param report    whether served hits enter the Worker reporting plane
   * @param <T>       the expected value type
   * @return insertion-ordered map of key → fresh resident value; missing keys are omitted
   */
  public <T> Map<String, T> getAllPresent(List<String> cacheKeys, boolean report) {
    if (cacheKeys.isEmpty()) {
      return Map.of();
    }
    long now = TimeSource.monotonicMillis();
    Map<String, T> results = new LinkedHashMap<>(CollectionSizing.capacity(cacheKeys.size()));
    for (String key : cacheKeys) {
      CacheEntry hit = serveFreshHit(key, now, report);
      if (hit != null) {
        results.put(key, requireValue(hit));
      } else {
        requestMisses.increment();
      }
    }
    return results.isEmpty() ? Map.of() : results;
  }

  /**
   * Serves a fresh L1 hit: the loader-free hit branch of
   * {@link #get(String, CacheLoader, GetPolicy)}, with no loader allocation, no load and no
   * refresh.
   *
   * <p>The value is returned only when the entry is resident and neither hard- nor soft-expired, so
   * a caller that would have to build per-invocation state for the loader can skip it entirely. The
   * access is counted as a request hit and recorded for detection exactly as {@code get} records a
   * hit: a probe that stayed silent would make every hit of a genuinely hot key invisible to
   * detection. {@link #peek(String)} is the stats-quiet counterpart.
   *
   * <p><b>{@code report} is the caller's, not the probe's.</b> The flag travels in because callers
   * reach this path before building a {@link GetPolicy}, keeping {@code report = false} honored on
   * fresh L1 hits. A caller with no policy passes {@code true}, the engine default.
   *
   * <p>A {@code null} answer means the caller must take the full read path: the miss count and the
   * stale-while-revalidate arming belong to that follow-up, not to the probe.
   *
   * @param cacheKey the business key to retrieve
   * @param report   whether this hit feeds the Worker detection plane
   * @param <T>      the expected value type
   * @return the fresh value, or {@code null} when the caller must take the full read path
   */
  public <T> @Nullable T getIfFresh(String cacheKey, boolean report) {
    CacheEntry entry = caffeineCache.getIfPresent(cacheKey);
    if (entry == null) {
      return null;
    }
    long now = TimeSource.monotonicMillis();
    CacheEntry live = servableEntry(cacheKey, entry, now);
    return live != null && serveHit(cacheKey, live, now, StalePolicy.REVALIDATE, report) != HitDecision.MISS
      ? requireValue(live)
      : null;
  }

  /**
   * Retrieves a value using a plain {@link Supplier} on misses, admitting every non-null result.
   *
   * <p>It is the single-loader path with {@link CacheLoader#supplying}: a miss stores under the
   * key's pattern TTL contract (or the global default), and {@code null} results are never cached.
   *
   * @param cacheKey the business key to retrieve
   * @param reader   the non-null miss supplier
   * @param options  per-invocation read policy
   * @param <T>      the expected value type
   * @return the cached or loaded value, or {@code null} on a miss
   */
  public <T> @Nullable T get(String cacheKey, Supplier<T> reader, GetPolicy options) {
    return readThrough(cacheKey, reader, null, options, null);
  }

  /**
   * Retrieves a value using a typed {@link CacheLoader}, honoring {@link CacheLoader#isCacheable}
   * on foreground misses and invoking {@link CacheLoader#reload} on background soft refreshes.
   *
   * @param cacheKey the business key to retrieve
   * @param loader   the typed loader for misses and refreshes
   * @param options  per-invocation read policy
   * @param <T>      the expected value type
   * @return the cached or loaded value, or {@code null} on a miss
   */
  public <T> @Nullable T get(String cacheKey, CacheLoader<T> loader, GetPolicy options) {
    return readThrough(cacheKey, null, loader, options, null);
  }

  /**
   * Declarative read overload: as {@link #get(String, CacheLoader, GetPolicy)}, storing a miss
   * under {@code declaredTtl} when the plan declares a static lifetime (inheriting any {@code 0}
   * side from the key's pattern contract or global default).
   *
   * @param cacheKey    the business key to retrieve
   * @param loader      the typed loader for misses and refreshes
   * @param options     per-invocation read policy
   * @param declaredTtl the plan's static lifetime declaration, or {@code null} when it declares none
   * @param <T>         the expected value type
   * @return the cached or loaded value, or {@code null} on a miss
   */
  public <T> @Nullable T get(
    String cacheKey,
    CacheLoader<T> loader,
    GetPolicy options,
    @Nullable TtlDeclaration declaredTtl
  ) {
    return readThrough(cacheKey, null, loader, options, declaredTtl);
  }

  /**
   * Non-blocking single-key read-through: fresh hits complete immediately with zero thread switch,
   * soft-expired hits under {@link StalePolicy#SOFT_REFRESH} complete immediately with the stale
   * value while triggering an asynchronous soft refresh, and misses coalesce with sync and async
   * callers through {@link SingleFlight#loadStageAsync}.
   *
   * @param cacheKey    the validated business key
   * @param asyncLoader supplier producing the miss/refresh stage
   * @param options     per-invocation read policy
   * @param <T>         the expected value type
   * @return a stage completing with the cached/loaded value, or {@code null} on a miss
   */
  public <T> CompletionStage<@Nullable T> getAsync(
    String cacheKey,
    Supplier<? extends CompletionStage<@Nullable T>> asyncLoader,
    GetPolicy options
  ) {
    return getAsync(cacheKey, asyncLoader, asyncLoader, options, null, null);
  }

  /**
   * Declarative non-blocking read overload carrying an optional static TTL declaration.
   *
   * @param cacheKey    the validated business key
   * @param asyncLoader supplier producing the miss/refresh stage
   * @param options     per-invocation read policy
   * @param declaredTtl static lifetime declaration, or {@code null} to inherit pattern/global TTL
   * @param <T>         the expected value type
   * @return a stage completing with the cached/loaded value, or {@code null} on a miss
   */
  public <T> CompletionStage<@Nullable T> getAsync(
    String cacheKey,
    Supplier<? extends CompletionStage<@Nullable T>> asyncLoader,
    GetPolicy options,
    @Nullable TtlDeclaration declaredTtl
  ) {
    return getAsync(cacheKey, asyncLoader, asyncLoader, options, declaredTtl, null);
  }

  /**
   * Full non-blocking read overload separating the foreground miss supplier from the background
   * soft-refresh supplier and accepting an optional post-load admission predicate.
   */
  @SuppressWarnings("unchecked")
  public <T> CompletionStage<@Nullable T> getAsync(
    String cacheKey,
    Supplier<? extends CompletionStage<@Nullable T>> asyncLoader,
    Supplier<? extends CompletionStage<@Nullable T>> asyncReloader,
    GetPolicy options,
    @Nullable TtlDeclaration declaredTtl,
    @Nullable BiPredicate<String, @Nullable T> admission
  ) {
    CacheEntry entry = caffeineCache.getIfPresent(cacheKey);
    if (entry != null) {
      long now = TimeSource.monotonicMillis();
      CacheEntry live = servableEntry(cacheKey, entry, now);
      if (live != null) {
        HitDecision decision = serveHit(cacheKey, live, now, options.stalePolicy(), options.report());
        if (decision != HitDecision.MISS) {
          if (decision == HitDecision.SERVE_AND_ARM && !asyncSoftRefreshes.contains(cacheKey)) {
            triggerAsyncSoftRefresh(cacheKey, live, asyncReloader, admission, now);
          }
          return CompletableFuture.completedFuture(requireValue(live));
        }
      }
    }
    requestMisses.increment();
    Supplier<CompletionStage<@Nullable VersionedValue>> stampedReader = () -> {
      long stamp = nextStamp();
      CompletionStage<@Nullable T> stage = asyncLoader.get();
      if (stage == null) {
        return CompletableFuture.completedFuture(null);
      }
      return stage.thenApply(value -> value == null ? null : new VersionedValue(value, stamp));
    };
    CompletableFuture<@Nullable T> result = new CompletableFuture<>();
    var unused = singleFlight
      .loadStageAsync(cacheKey, stampedReader, loaded -> {
        boolean cacheable = admission == null || admission.test(cacheKey, (T) loaded.value());
        commitRead(cacheKey, cacheable, declaredTtl, loaded);
      })
      .whenComplete((outcome, error) -> {
        if (error != null) {
          result.completeExceptionally(error);
          return;
        }
        try {
          result.complete(resolveLoaded(cacheKey, outcome, options.report()));
        } catch (Throwable failure) {
          result.completeExceptionally(failure);
        }
      });
    return result;
  }

  /**
   * Non-blocking batch read-through issuing one {@code batchLoader} call per circuit-breaker shard
   * for foreground misses and preserving hit/stale/miss semantics identical to {@link #getAll}.
   *
   * @param cacheKeys   the validated, distinct business keys
   * @param batchLoader function returning a stage of values for requested shard keys
   * @param options     shared per-invocation read options
   * @param <T>         the expected value type
   * @return a stage completing with found or loaded entries; absent keys are omitted
   */
  public <T> CompletionStage<Map<String, T>> getAllAsync(
    List<String> cacheKeys,
    Function<Set<String>, ? extends CompletionStage<? extends @Nullable Map<String, T>>> batchLoader,
    GetPolicy options
  ) {
    if (cacheKeys.isEmpty()) {
      return CompletableFuture.completedFuture(Map.of());
    }
    List<String> misses = null;
    int size = cacheKeys.size();
    boolean report = options.report();
    long now = TimeSource.monotonicMillis();
    Map<String, CacheEntry> staleHits = null;
    StalePolicy stalePolicy = options.stalePolicy();
    Map<String, T> results = new LinkedHashMap<>(CollectionSizing.capacity(size));

    for (int i = 0; i < size; i++) {
      String key = cacheKeys.get(i);
      CacheEntry live = lookupServableEntry(key, now);
      if (live != null) {
        HitDecision decision = serveHit(key, live, now, stalePolicy, report);
        if (decision != HitDecision.MISS) {
          if (decision == HitDecision.SERVE_AND_ARM && !asyncSoftRefreshes.contains(key)) {
            if (staleHits == null) {
              staleHits = new LinkedHashMap<>();
            }
            staleHits.put(key, live);
          }
          results.put(key, requireValue(live));
          continue;
        }
      }
      requestMisses.increment();
      if (misses == null) {
        misses = new ArrayList<>(size - i);
      }
      misses.add(key);
    }

    if (staleHits != null) {
      triggerAsyncBatchSoftRefresh(staleHits, batchLoader, now);
    }
    if (misses == null) {
      return CompletableFuture.completedFuture(results);
    }

    Function<Set<String>, CompletionStage<Map<String, VersionedValue>>> stamped = keys -> {
      long readStamp = nextStamp();
      CompletionStage<? extends @Nullable Map<String, T>> stage = batchLoader.apply(keys);
      if (stage == null) {
        return CompletableFuture.completedFuture(Map.of());
      }
      return stage.thenApply(raw -> stampBatchMap(keys, raw, readStamp));
    };

    List<String> missedKeys = misses;
    Map<String, CompletableFuture<LoaderOutcome<VersionedValue>>> futures = singleFlight.loadBatchStageAsync(
      missedKeys,
      stamped,
      (key, value) -> commitRead(key, true, null, value)
    );
    CompletableFuture<Map<String, T>> result = new CompletableFuture<>();
    CompletableFuture<?>[] all = futures.values().toArray(CompletableFuture[]::new);
    var unused = CompletableFuture.allOf(all).whenComplete((ignored, error) -> {
      try {
        Map<String, LoaderOutcome<VersionedValue>> outcomes = new HashMap<>(
          CollectionSizing.capacity(missedKeys.size())
        );
        for (String key : missedKeys) {
          outcomes.put(key, Objects.requireNonNull(futures.get(key), key).join());
        }
        mergeOutcomes(missedKeys, outcomes, report, results);
        result.complete(results);
      } catch (Throwable failure) {
        result.completeExceptionally(failure);
      }
    });
    return result;
  }

  /**
   * Non-blocking value-only refresh preserving each resident entry's declared lifetimes and
   * optionally broadcasting a peer REFRESH hint.
   *
   * <p>Inside an active transaction with {@code immediate = false}, execution waits for
   * {@code afterCommit} (and the returned stage stays pending if the transaction rolls back).
   *
   * @param cacheKey    the validated business key
   * @param asyncLoader supplier producing the refreshed value stage
   * @param policy      peer sync and transaction timing policy
   * @param contract    the pattern's declared lifetime for an absent key, or {@code null}
   * @param <T>         the value type
   * @return a stage completing with the loaded value, or {@code null} when empty
   */
  public <T> CompletionStage<@Nullable T> refreshAsync(
    String cacheKey,
    Supplier<? extends CompletionStage<@Nullable T>> asyncLoader,
    RefreshPolicy policy,
    @Nullable Ttl contract
  ) {
    CompletableFuture<@Nullable T> result = new CompletableFuture<>();
    if (TransactionSupport.isDeferred(policy.isImmediate())) {
      TransactionSupport.run(false, () ->
        executeRefreshAsyncNow(cacheKey, asyncLoader, policy.isSync(), contract, result)
      );
    } else {
      executeRefreshAsyncNow(cacheKey, asyncLoader, policy.isSync(), contract, result);
    }
    return result;
  }

  /**
   * Batch read-through via a {@link BatchCacheLoader}: one source call per circuit-breaker shard
   * for foreground misses ({@link BatchCacheLoader#loadBatch}), one background call per shard for
   * soft-expired hits ({@link BatchCacheLoader#reloadBatch}), and per-key admission via
   * {@link BatchCacheLoader#isCacheable}.
   *
   * <p>Every miss elects its own SingleFlight entry so concurrent single-key {@link #get} calls and
   * concurrent {@code getAll} calls coalesce in both directions. Values land in L1 per key through
   * the version and invalidation guards. Pure fresh hits allocate no loader or refresh state.
   *
   * @param cacheKeys the validated, distinct business keys
   * @param loader    the batch loader for misses, admission and background refreshes
   * @param options   shared per-invocation options
   * @param <T>       the expected value type
   * @return map of found or loaded keys to values; missing keys are omitted
   */
  public <T> Map<String, T> getAll(List<String> cacheKeys, BatchCacheLoader<T> loader, GetPolicy options) {
    if (cacheKeys.isEmpty()) {
      return Map.of();
    }
    List<String> misses = null;
    int size = cacheKeys.size();
    boolean report = options.report();
    long now = TimeSource.monotonicMillis();
    Map<String, CacheEntry> staleHits = null;
    StalePolicy stalePolicy = options.stalePolicy();
    Map<String, T> results = new LinkedHashMap<>(CollectionSizing.capacity(size));

    for (int i = 0; i < size; i++) {
      String key = cacheKeys.get(i);
      CacheEntry live = lookupServableEntry(key, now);
      if (live != null) {
        HitDecision decision = serveHit(key, live, now, stalePolicy, report);
        if (decision != HitDecision.MISS) {
          if (shouldArmSoftRefresh(key, decision)) {
            if (staleHits == null) {
              staleHits = new LinkedHashMap<>();
            }
            staleHits.put(key, live);
          }
          results.put(key, requireValue(live));
          continue;
        }
      }
      requestMisses.increment();
      if (misses == null) {
        misses = new ArrayList<>(size - i);
      }
      misses.add(key);
    }

    if (staleHits != null) {
      triggerBatchSoftRefresh(staleHits, loader, now);
    }
    if (misses != null) {
      fillBatch(misses, loader, options, results);
    }
    return results;
  }

  /**
   * Asynchronously warms a missing or expired entry through a policy loader without blocking the
   * calling worker and without recording synthetic read heat.
   *
   * <p>A foreground read that joins this flight as a follower receives the loaded value even when
   * {@link CacheLoader#isCacheable} declines to store it; the refusal only skips the L1 write.
   *
   * <p><b>A prewarm is a background load and pays the background budget.</b> It shares
   * {@link BackgroundRefresher#tryAcquirePermit()} with soft refreshes and renewals so a burst of
   * reconnect prewarms cannot fill the shared interruptible load pool and starve foreground reads.
   * A refused permit answers {@link WarmOutcome#SATURATED} without allocating a flight.
   *
   * <p><b>The leader's verdict is its own.</b> The commit writes the three-way outcome it observed
   * — declined, stored, or superseded by a newer write — and only the leader runs it, so a follower
   * reports from the resident it can see and never claims a store it did not make.
   *
   * <p><b>A prewarm never arms keep-warm.</b> The landing store is not offered to the renewal
   * scheduler: a caller that wants a resident renewed calls {@code HotContext.armKeepWarm()}.
   * The durations are resolved by the caller; this method assumes a positive hard TTL and a soft TTL
   * of {@code 0} (disabled) or positive.
   *
   * @param key     the business key to warm
   * @param loader  the background cache loader
   * @param hardTtl the pattern's resolved hard TTL in milliseconds
   * @param softTtl the pattern's resolved soft TTL in milliseconds
   * @return a future completing with the terminal outcome; refusals complete immediately
   */
  public CompletionStage<WarmOutcome> warmAsync(String key, CacheLoader<Object> loader, long hardTtl, long softTtl) {
    if (hasLiveEntry(key)) {
      return WarmOutcome.ALREADY_RESIDENT.stage();
    }
    if (!backgroundRefresher.tryAcquirePermit()) {
      return WarmOutcome.SATURATED.stage();
    }
    // The reader only loads and stamps; admission belongs to the leader commit. A foreground read
    // may join this flight as a follower, and a value the loader declines to cache must still be
    // served to it — folding that refusal into a null reader result would hand every waiter null
    // and charge an isCacheable failure to the data source on the breaker.
    Supplier<VersionedValue> reader = VersionedValue.stampedReload(key, loader, stampClock);
    // Written by the leader commit before the flight completes and read by thenApply after
    // completion; the CompletionStage completion order supplies the happens-before edge.
    WarmOutcome[] leaderOutcome = new WarmOutcome[1];
    CompletableFuture<LoaderOutcome<VersionedValue>> flight;
    try {
      flight = singleFlight.loadAsync(
        key,
        reader,
        value ->
          leaderOutcome[0] = admitsValue(loader, key, value.value())
            ? storeWarm(key, value, hardTtl, softTtl)
            : WarmOutcome.DECLINED
      );
    } catch (RuntimeException | Error failure) {
      // Nothing was submitted, so the permit must not stay checked out: the limiter is shared.
      backgroundRefresher.releasePermit();
      throw failure;
    }
    return flight
      .whenComplete((outcome, error) -> backgroundRefresher.releasePermit())
      .thenApply(outcome -> warmOutcome(key, outcome, leaderOutcome[0]));
  }

  /**
   * Asynchronously warms a batch of validated distinct keys through one
   * {@link BatchCacheLoader#reloadBatch} call and one background permit per circuit-breaker shard,
   * without blocking the caller, recording synthetic read heat, or arming keep-warm.
   *
   * <p>Keys that already hold a live L1 entry immediately answer {@link WarmOutcome#ALREADY_RESIDENT}
   * without spending a permit or calling the loader. Cold keys are grouped by circuit-breaker shard
   * once — the same grouping the flight layer needs — and dispatched through
   * {@link SingleFlight#loadShardAsync}, so concurrent foreground reads coalesce with the prewarm,
   * no key is hashed twice and every shard's permit is released strictly before the returned stage
   * completes.
   *
   * @param keys        the validated, distinct business keys to warm
   * @param loader      the batch background loader
   * @param ttlResolver resolves each cold key's {@link Ttl}
   * @param <T>         the loader's value type
   * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
   */
  public <T> CompletionStage<Map<String, WarmOutcome>> warmBatchAsync(
    List<String> keys,
    BatchCacheLoader<T> loader,
    Function<String, Ttl> ttlResolver
  ) {
    if (keys.isEmpty()) {
      return CompletableFuture.completedStage(Map.of());
    }
    List<String> cold = null;
    long now = TimeSource.monotonicMillis();
    Map<String, WarmOutcome> immediate = null;
    for (int i = 0, size = keys.size(); i < size; i++) {
      String key = keys.get(i);
      if (liveQuietEntry(key, now) != null) {
        if (immediate == null) {
          immediate = new LinkedHashMap<>(CollectionSizing.capacity(size));
        }
        immediate.put(key, WarmOutcome.ALREADY_RESIDENT);
      } else {
        if (cold == null) {
          cold = new ArrayList<>(size - i);
        }
        cold.add(key);
      }
    }
    if (cold == null) {
      return CompletableFuture.completedStage(Collections.unmodifiableMap(Objects.requireNonNull(immediate)));
    }
    return new BatchWarm<>(keys, cold, loader, ttlResolver, immediate != null ? immediate : Map.of()).run();
  }

  /**
   * Reloads the resident entry through {@code loader} and re-arms both declared windows, mapping
   * the internal {@link BackgroundRefresher.RenewOutcome} onto the public {@link WarmOutcome} so a
   * caller never sees a background-plane type.
   *
   * @param key    the business key to renew
   * @param loader the pattern's loader
   * @return a future completing with the terminal outcome
   */
  public CompletionStage<WarmOutcome> renewAsync(String key, CacheLoader<Object> loader) {
    return backgroundRefresher
      .renewHard(key, VersionedValue.stampedReload(key, loader, stampClock), value -> admitsValue(loader, key, value))
      .thenApply(HotKeyCache::renewOutcome);
  }

  /**
   * Asynchronously renews a batch of validated distinct resident keys through one
   * {@link BatchCacheLoader#reloadBatch} call per circuit-breaker shard, re-arming each resident's
   * own declared hard and soft lifetimes.
   *
   * <p>Keys with no live resident answer {@link WarmOutcome#ABSENT_OR_EXPIRED} without being
   * requested from the source, so a renewal batch never resurrects an absent or invalidated key.
   * A key already being refreshed coalesces with that in-flight load instead of paying a second
   * source call, and every shard's permit is released before the returned stage completes.
   *
   * @param keys   the validated, distinct business keys to renew
   * @param loader the batch background loader
   * @param <T>    the loader's value type
   * @return a stage completing with an unmodifiable insertion-ordered map of key → outcome
   */
  public <T> CompletionStage<Map<String, WarmOutcome>> renewBatchAsync(List<String> keys, BatchCacheLoader<T> loader) {
    if (keys.isEmpty()) {
      return CompletableFuture.completedStage(Map.of());
    }
    Map<String, CompletableFuture<BackgroundRefresher.RenewOutcome>> renewals = backgroundRefresher.renewHardBatch(
      new LinkedHashSet<>(keys),
      stampedBatch(loader::reloadBatch),
      batchAdmission(loader)
    );
    CompletableFuture<?>[] pending = renewals.values().toArray(CompletableFuture[]::new);
    return CompletableFuture.allOf(pending).thenApply(ignored -> {
      Map<String, WarmOutcome> outcomes = new LinkedHashMap<>(CollectionSizing.capacity(keys.size()));
      for (String key : keys) {
        outcomes.put(key, renewOutcome(Objects.requireNonNull(renewals.get(key), key).join()));
      }
      return Collections.unmodifiableMap(outcomes);
    });
  }

  /**
   * Classifies one prewarm flight.
   *
   * <p>A refusal is reported before residency: the leader may have declined the value while a
   * concurrent {@code put} left a live resident behind, and calling that {@code STORED} would tell
   * the caller its loader's verdict had been applied when it had not. A leader that admitted and
   * wrote reports on its own post-image, so a write the version guard refused is {@code SUPERSEDED}
   * rather than the {@code STORED} a resident comparison would infer. Only a follower — which never
   * runs the commit callback, so it leaves {@code leaderOutcome} {@code null} — infers from the
   * resident, because the leader's write is all it can observe.
   *
   * @param key            the warmed business key
   * @param outcome        the flight's classified outcome
   * @param leaderOutcome  what this call's leader commit observed, or {@code null} for a follower
   * @return the caller-facing outcome
   */
  private WarmOutcome warmOutcome(
    String key,
    LoaderOutcome<VersionedValue> outcome,
    @Nullable WarmOutcome leaderOutcome
  ) {
    return switch (outcome.status()) {
      case LOADED -> {
        if (leaderOutcome != null) {
          yield leaderOutcome;
        }
        yield hasLiveEntry(key) ? WarmOutcome.STORED : WarmOutcome.SUPERSEDED;
      }
      case SOURCE_EMPTY -> WarmOutcome.EMPTY;
      case SUPPRESSED_BREAKER -> WarmOutcome.BREAKER_OPEN;
      case SUPPRESSED_TIMEOUT -> WarmOutcome.TIMEOUT;
      case SUPPRESSED_EXECUTOR -> WarmOutcome.SATURATED;
      case FAILED -> WarmOutcome.FAILED;
    };
  }

  /**
   * Stores one admitted prewarm value under the resolved TTLs and returns the leader's original
   * verdict: {@link WarmOutcome#STORED} when the write landed, {@link WarmOutcome#SUPERSEDED} when
   * the version guard refused it. Shared by the single-key and batch prewarm leaders so the two
   * paths cannot report different outcomes for the same landing store.
   */
  private WarmOutcome storeWarm(String key, VersionedValue value, long hardTtl, long softTtl) {
    return loadCacheEntry(key, hardTtl, softTtl, value, null) ? WarmOutcome.STORED : WarmOutcome.SUPERSEDED;
  }

  /** Translates one renewal result into the public outcome vocabulary. */
  private static WarmOutcome renewOutcome(BackgroundRefresher.RenewOutcome outcome) {
    if (outcome instanceof BackgroundRefresher.RenewOutcome.Applied) {
      return WarmOutcome.STORED;
    }
    if (outcome instanceof BackgroundRefresher.RenewOutcome.Failed failed) {
      if (failed.cause() == null) {
        return WarmOutcome.EMPTY;
      }
      return failed.cause() instanceof TimeoutException ? WarmOutcome.TIMEOUT : WarmOutcome.FAILED;
    }
    return switch ((BackgroundRefresher.RenewOutcome.Skipped) outcome) {
      case LIMITER, EXECUTOR_REJECTED -> WarmOutcome.SATURATED;
      case BREAKER_OPEN -> WarmOutcome.BREAKER_OPEN;
      case ABSENT_OR_EXPIRED -> WarmOutcome.ABSENT_OR_EXPIRED;
      case DECLINED -> WarmOutcome.DECLINED;
      case SOFT_REFRESH, INVALIDATED, NEWER_VALUE -> WarmOutcome.SUPERSEDED;
    };
  }

  /**
   * Writes a value into L1, resolving any inheriting ({@code 0}) TTL side against the key's pattern
   * {@link Ttl} contract and then the global default, and optionally announces the key to peers.
   *
   * @param cacheKey  the business key to write
   * @param value     the non-null value to store
   * @param hardTtlMs the hard TTL override ({@code 0} inherits pattern/default)
   * @param softTtlMs the soft TTL override ({@code 0} inherits pattern/default, {@code -1} disables)
   * @param sync      {@code true} to invalidate peers after applying locally
   * @param immediate {@code true} to bypass active-transaction {@code afterCommit} deferral
   */
  public void put(String cacheKey, Object value, long hardTtlMs, long softTtlMs, boolean sync, boolean immediate) {
    if (TransactionSupport.isDeferred(immediate)) {
      TransactionSupport.run(false, () -> executePut(cacheKey, value, hardTtlMs, softTtlMs, sync));
    } else {
      executePut(cacheKey, value, hardTtlMs, softTtlMs, sync);
    }
  }

  private void executePut(String cacheKey, Object value, long hardTtlMs, long softTtlMs, boolean sync) {
    Ttl base = needsPatternTtl(hardTtlMs, softTtlMs) ? resolvePatternTtl(cacheKey) : null;
    long effectiveHardTtl = hardTtlMs > 0L ? hardTtlMs : defaultHardTtlMs(base);
    long effectiveSoftTtl = TtlPolicy.resolveSoftTtl(softTtlMs, defaultSoftTtlMs(base));
    long stamp = nextStamp();
    if (applyWrite(cacheKey, value, stamp, effectiveHardTtl, effectiveSoftTtl) != null && sync) {
      broadcastBuffer.invalidate(cacheKey, stamp);
    }
  }

  /**
   * Writes a batch of key-value pairs under one transaction boundary using contiguous stamp blocks,
   * resolving any inheriting ({@code 0}) TTL side against each key's pattern {@link Ttl} contract
   * and then the global default.
   *
   * <p>The caller (the facade) supplies a validated, insertion-ordered snapshot that will not be
   * mutated concurrently, so deferred transaction commits read it directly without a second copy.
   * With {@code sync}, each stamp block whose writes landed is announced to peers as one value-less
   * {@code INVALIDATE_BATCH} frame; peers drop those keys and reload them on demand.
   *
   * @param entries   the validated, caller-snapshotted key-to-value map
   * @param hardTtlMs the hard TTL override ({@code 0} inherits pattern/default)
   * @param softTtlMs the soft TTL override ({@code 0} inherits pattern/default, {@code -1} disables)
   * @param sync      {@code true} to announce every applied entry to peers
   * @param immediate {@code true} to bypass active-transaction {@code afterCommit} deferral
   */
  public void putAll(Map<String, ?> entries, long hardTtlMs, long softTtlMs, boolean sync, boolean immediate) {
    if (entries.isEmpty()) {
      return;
    }
    if (TransactionSupport.isDeferred(immediate)) {
      TransactionSupport.run(false, () -> executePutAll(entries, hardTtlMs, softTtlMs, sync));
    } else {
      executePutAll(entries, hardTtlMs, softTtlMs, sync);
    }
  }

  /**
   * Refreshes an entry's value from a caller {@link Supplier} while preserving the resident's
   * declared hard and soft TTLs.
   *
   * <p>A key with no servable resident is rebuilt under {@code contract} when the caller resolved
   * one — the pattern's declared lifetime — and under the global defaults only when it did not.
   * Without a contract the same key would live under two lifetimes: the one the node that refreshed
   * it stored, and the one every node that read it declared.
   *
   * @param cacheKey the business key to refresh
   * @param reader   the value supplier
   * @param policy   peer sync and active-transaction timing options
   * @param contract the pattern's declared lifetime, or {@code null} when the caller has none
   */
  public void refresh(String cacheKey, Supplier<?> reader, RefreshPolicy policy, @Nullable Ttl contract) {
    refresh(cacheKey, CacheLoader.supplying(reader), policy, contract);
  }

  /**
   * Refreshes an entry's value via {@link CacheLoader#reload} while preserving the resident's
   * declared hard and soft TTLs and honoring {@link CacheLoader#isCacheable}.
   *
   * @param cacheKey the business key to refresh
   * @param loader   the typed loader supplying the refreshed value
   * @param policy   peer sync and active-transaction timing options
   * @param contract the pattern's declared lifetime, or {@code null} when the caller has none
   * @param <V>      the value type
   */
  public <V> void refresh(String cacheKey, CacheLoader<V> loader, RefreshPolicy policy, @Nullable Ttl contract) {
    if (TransactionSupport.isDeferred(policy.isImmediate())) {
      TransactionSupport.run(false, () -> executeRefreshNow(cacheKey, loader, policy.isSync(), contract));
    } else {
      executeRefreshNow(cacheKey, loader, policy.isSync(), contract);
    }
  }

  /**
   * Refreshes a batch of validated distinct keys in one {@link BatchCacheLoader#reloadBatch} call
   * under a single transaction boundary and one pre-read version stamp, preserving each live
   * resident's declared lifetimes and honoring per-key {@link BatchCacheLoader#isCacheable}.
   *
   * @param cacheKeys        the validated, distinct, non-empty business keys to refresh
   * @param loader           the batch loader producing refreshed values and admission verdicts
   * @param policy           peer sync and active-transaction timing options
   * @param contractResolver resolves the pattern's declared lifetime for an absent key
   * @param <V>              the value type
   */
  public <V> void refreshAll(
    List<String> cacheKeys,
    BatchCacheLoader<V> loader,
    RefreshPolicy policy,
    Function<String, @Nullable Ttl> contractResolver
  ) {
    if (TransactionSupport.isDeferred(policy.isImmediate())) {
      TransactionSupport.run(false, () -> executeRefreshAllNow(cacheKeys, loader, policy.isSync(), contractResolver));
    } else {
      executeRefreshAllNow(cacheKeys, loader, policy.isSync(), contractResolver);
    }
  }

  /**
   * Applies an {@link InvalidatePolicy} to a single key: {@code REMOTE} broadcasts only, whereas
   * {@code LOCAL} and {@code BOTH} record a tombstone, remove the L1 entry, drop in-flight dedup,
   * cancel scheduled warming, and optionally broadcast to peers.
   *
   * @param cacheKey the business key to invalidate
   * @param policy   invalidation scope, transaction timing, and peer-sync policy
   */
  public void invalidate(String cacheKey, InvalidatePolicy policy) {
    if (TransactionSupport.isDeferred(policy.isImmediate())) {
      TransactionSupport.run(false, () -> executeInvalidate(cacheKey, policy));
    } else {
      executeInvalidate(cacheKey, policy);
    }
  }

  private void executeInvalidate(String cacheKey, InvalidatePolicy policy) {
    notifyKey(cacheKey);
    long stamp = nextStamp();
    if (policy.scope() != InvalidatePolicy.Scope.REMOTE) {
      dropLocal(cacheKey, stamp);
    }
    if (policy.isSync()) {
      broadcastBuffer.invalidate(cacheKey, stamp);
    }
  }

  /**
   * Batch variant of {@link #invalidate(String, InvalidatePolicy)} allocating contiguous stamp
   * blocks per wire chunk under a single transaction boundary.
   *
   * @param cacheKeys the validated business keys to invalidate
   * @param policy    invalidation scope, transaction timing, and peer-sync policy
   */
  public void invalidate(List<String> cacheKeys, InvalidatePolicy policy) {
    if (cacheKeys.isEmpty()) {
      return;
    }
    // The caller (the facade) hands a freshly allocated list — its own validation pass built it — so
    // a second defensive copy here only duplicates the whole batch on every call.
    if (TransactionSupport.isDeferred(policy.isImmediate())) {
      TransactionSupport.run(false, () -> executeBatchInvalidate(cacheKeys, policy));
    } else {
      executeBatchInvalidate(cacheKeys, policy);
    }
  }

  /**
   * Clears the entire table according to {@code policy}, recording a table-wide clear watermark
   * and sweeping entries at or below the allocated stamp.
   *
   * @param policy invalidation scope, transaction timing, and peer-sync policy
   * @return the allocated clear stamp, or {@code -1} if remote-only or deferred
   */
  public long clear(InvalidatePolicy policy) {
    return doClear(null, policy);
  }

  /**
   * Clears all keys sharing one business key prefix according to {@code policy} without
   * affecting unrelated key families.
   *
   * @param prefix the business key prefix
   * @param policy invalidation scope, transaction timing, and peer-sync policy
   * @return the allocated clear stamp, or {@code -1} if remote-only or deferred
   */
  public long clearPrefix(String prefix, InvalidatePolicy policy) {
    return doClear(prefix, policy);
  }

  /**
   * Invalidates SingleFlight deduplication entries for keys mutated directly through
   * {@link #table()} without modifying L1 or broadcasting.
   *
   * @param cacheKeys the business keys whose in-flight loads must be marked superseded
   */
  public void forgetDedup(String... cacheKeys) {
    for (String key : cacheKeys) {
      singleFlight.invalidate(key);
    }
  }

  /**
   * Extracts the user-facing value from a {@link CacheEntry}.
   *
   * @param raw the cache entry, or {@code null}
   * @param <T> the expected value type
   * @return the stored value, or {@code null} when {@code raw} is {@code null}
   */
  @SuppressWarnings("unchecked")
  public static <T> @Nullable T unwrap(@Nullable CacheEntry raw) {
    return raw != null ? (T) raw.value() : null;
  }

  /**
   * Extracts the user-facing value from a {@link CacheEntry}, throwing {@link ClassCastException}
   * if the non-null value is not assignable to {@code type}.
   *
   * @param raw  the cache entry, or {@code null}
   * @param type the expected value class
   * @param <T>  the expected value type
   * @return the stored value cast to {@code type}, or {@code null}
   * @throws ClassCastException when the stored value is not assignable to {@code type}
   */
  public static <T> @Nullable T unwrapAs(@Nullable CacheEntry raw, Class<T> type) {
    if (raw == null) {
      return null;
    }
    Object value = raw.value();
    return value == null ? null : type.cast(value);
  }

  /**
   * Quietly reads L1 without updating Caffeine stats, read buffer, or TinyLFU recency.
   *
   * @param key the business key to probe
   * @return the raw entry (possibly logically expired), or {@code null} when absent
   */
  private @Nullable CacheEntry quietEntry(String key) {
    return caffeineCache.policy().getIfPresentQuietly(key);
  }

  /**
   * Quietly probes L1 and returns the resident only when hard-live, without evicting expired
   * entries or touching Caffeine stats / recency.
   *
   * @param key the business key to probe
   * @return the hard-live entry, or {@code null}
   */
  private @Nullable CacheEntry liveQuietEntry(String key) {
    return liveQuietEntry(key, TimeSource.monotonicMillis());
  }

  /**
   * Quietly probes L1 and returns the resident only when hard-live at {@code now}, without evicting
   * expired entries or touching Caffeine stats / recency.
   *
   * @param key the business key to probe
   * @param now the per-call monotonic-millisecond sample
   * @return the hard-live entry, or {@code null}
   */
  private @Nullable CacheEntry liveQuietEntry(String key, long now) {
    CacheEntry entry = quietEntry(key);
    return entry != null && !ttlPolicy.isLogicallyExpired(entry, now) ? entry : null;
  }

  /**
   * Probes L1 for {@code key} and evicts it if logically expired, without touching request stats
   * or access counting.
   *
   * @param key the business key to probe
   * @return the live {@link CacheEntry}, or {@code null}
   */
  private @Nullable CacheEntry residentEntry(String key) {
    return residentEntry(key, TimeSource.monotonicMillis());
  }

  /** Probes L1 for {@code key} against a shared clock sample, evicting if logically expired. */
  private @Nullable CacheEntry residentEntry(String key, long now) {
    // Quietly: a diagnostic peek must not feed Caffeine's TinyLFU sketch, recency or stats, or a
    // dashboard polling it would keep cold keys alive and skew the eviction policy it inspects.
    return entryLifecycle.evictIfExpired(key, quietEntry(key), now);
  }

  /** The stale-policy verdict for a hard-live, non-empty entry. */
  private enum HitDecision {
    MISS,
    SERVE,
    SERVE_AND_ARM,
  }

  /**
   * Classifies a hard-live, non-empty entry against {@code stalePolicy} and {@code now}: the one
   * exhaustive policy switch every read path shares, so a new {@link StalePolicy} value fails
   * compilation here instead of silently falling between the serve and arm checks.
   */
  private HitDecision decideHit(CacheEntry live, long now, StalePolicy stalePolicy) {
    return switch (stalePolicy) {
      case RETURN -> HitDecision.SERVE;
      case REVALIDATE -> ttlPolicy.isSoftExpired(live, now) ? HitDecision.MISS : HitDecision.SERVE;
      case SOFT_REFRESH -> ttlPolicy.isSoftExpired(live, now) ? HitDecision.SERVE_AND_ARM : HitDecision.SERVE;
    };
  }

  /**
   * Resolves an already-fetched L1 entry into a hard-live, non-empty entry, evicting a hard-expired
   * resident.
   */
  private @Nullable CacheEntry servableEntry(String cacheKey, CacheEntry entry, long now) {
    CacheEntry live = entryLifecycle.evictIfExpired(cacheKey, entry, now);
    return live != null && live.value() != null ? live : null;
  }

  /** Looks up {@code cacheKey} through the normal L1 path and resolves a servable resident. */
  private @Nullable CacheEntry lookupServableEntry(String cacheKey, long now) {
    CacheEntry entry = caffeineCache.getIfPresent(cacheKey);
    return entry != null ? servableEntry(cacheKey, entry, now) : null;
  }

  /**
   * Applies {@code stalePolicy} to a live entry and records the served hit under {@code report}; a
   * {@link HitDecision#MISS} records nothing.
   *
   * @param cacheKey    the validated business key
   * @param live        the hard-live, non-empty entry
   * @param now         the per-call monotonic-millisecond sample
   * @param stalePolicy the read's stale policy ({@code REVALIDATE} for fresh-only reads)
   * @param report      whether a served hit enters the Worker reporting plane
   * @return the policy verdict for this entry
   */
  private HitDecision serveHit(String cacheKey, CacheEntry live, long now, StalePolicy stalePolicy, boolean report) {
    HitDecision decision = decideHit(live, now, stalePolicy);
    if (decision != HitDecision.MISS) {
      recordHit(cacheKey, report);
    }
    return decision;
  }

  /**
   * Convenience for fresh-only lookups: returns the served entry under
   * {@link StalePolicy#REVALIDATE}, or {@code null} on a miss.
   */
  private @Nullable CacheEntry serveFreshHit(String cacheKey, long now, boolean report) {
    CacheEntry live = lookupServableEntry(cacheKey, now);
    return live != null && serveHit(cacheKey, live, now, StalePolicy.REVALIDATE, report) != HitDecision.MISS
      ? live
      : null;
  }

  /**
   * Whether a served hit should arm a background soft refresh: only when the stale-policy verdict
   * already selected {@link HitDecision#SERVE_AND_ARM} and no refresh is already in flight.
   * Checking the ticket table here avoids building a loader adapter only to have the trigger
   * refused.
   *
   * @param cacheKey the validated business key
   * @param decision the policy verdict from {@link #serveHit}
   * @return whether to arm a background soft refresh
   */
  private boolean shouldArmSoftRefresh(String cacheKey, HitDecision decision) {
    return decision == HitDecision.SERVE_AND_ARM && !backgroundRefresher.isRefreshing(cacheKey);
  }

  /** Extracts the guaranteed non-null value from an entry already verified by {@link #serveHit}. */
  @SuppressWarnings("unchecked")
  private static <T> T requireValue(CacheEntry entry) {
    return (T) Objects.requireNonNull(entry.value());
  }

  /**
   * Executes the single-key read-through flow: probes L1, enforces hard expiry, handles soft
   * expiry per {@link StalePolicy}, records stats/accesses, or falls through to SingleFlight.
   *
   * <p>The supplier overload arrives as a reader rather than a loader so a plain hit allocates no
   * {@link CacheLoader} adapter; only a miss or a soft refresh builds one through
   * {@link CacheLoader#supplying}.
   *
   * @param key         the business key
   * @param reader      the key-free value source, when this is the supplier overload
   * @param loader      the typed value source, when this is the loader overload
   * @param options     per-call read options
   * @param declaredTtl the plan's static lifetime declaration, or {@code null} when it declares none
   * @param <T>         the expected value type
   * @return the served or loaded value, or {@code null}
   */
  private <T> @Nullable T readThrough(
    String key,
    @Nullable Supplier<T> reader,
    @Nullable CacheLoader<T> loader,
    GetPolicy options,
    @Nullable TtlDeclaration declaredTtl
  ) {
    CacheEntry entry = caffeineCache.getIfPresent(key);
    if (entry != null) {
      long now = TimeSource.monotonicMillis();
      CacheEntry live = servableEntry(key, entry, now);
      if (live != null) {
        HitDecision decision = serveHit(key, live, now, options.stalePolicy(), options.report());
        if (decision != HitDecision.MISS) {
          if (shouldArmSoftRefresh(key, decision)) {
            refreshSoftExpire(key, toLoader(reader, loader));
          }
          return requireValue(live);
        }
      }
    }
    requestMisses.increment();
    return loadAndCache(key, toLoader(reader, loader), options, declaredTtl);
  }

  /**
   * Adapts whichever non-null value source the caller supplied for a miss or soft refresh.
   */
  @SuppressWarnings("unchecked")
  private static <T> CacheLoader<Object> toLoader(@Nullable Supplier<T> reader, @Nullable CacheLoader<T> loader) {
    return loader != null ? (CacheLoader<Object>) loader : CacheLoader.supplying(Objects.requireNonNull(reader));
  }

  /**
   * Re-verifies via a quiet probe that {@code key} is still resident and soft-expired at
   * {@code now}, returning the entry to refresh or {@code null} when a concurrent write or
   * eviction superseded {@code observed}.
   */
  private @Nullable CacheEntry confirmSoftRefreshEntry(String key, CacheEntry observed, long now) {
    CacheEntry current = quietEntry(key);
    return current != null && (current == observed || ttlPolicy.isSoftExpired(current, now)) ? current : null;
  }

  /**
   * Submits a background soft refresh for a stale entry just observed on the single-key read path.
   *
   * @param key    the business key
   * @param source the loader supplying the refreshed value and admission verdict
   */
  private void refreshSoftExpire(String key, CacheLoader<Object> source) {
    backgroundRefresher.triggerBackgroundRefresh(key, VersionedValue.stampedReload(key, source, stampClock), value ->
      admitsValue(source, key, value)
    );
  }

  /**
   * Re-verifies each soft-expired hit collected during {@link #getAll} and submits one batched
   * background refresh per circuit-breaker shard via {@link BatchCacheLoader#reloadBatch}.
   */
  private <T> void triggerBatchSoftRefresh(Map<String, CacheEntry> staleHits, BatchCacheLoader<T> loader, long now) {
    Set<String> keys = new LinkedHashSet<>(CollectionSizing.capacity(staleHits.size()));
    for (Map.Entry<String, CacheEntry> hit : staleHits.entrySet()) {
      String key = hit.getKey();
      if (confirmSoftRefreshEntry(key, hit.getValue(), now) != null) {
        keys.add(key);
      }
    }
    if (!keys.isEmpty()) {
      backgroundRefresher.triggerBackgroundRefreshBatch(
        keys,
        stampedBatch(loader::reloadBatch),
        batchAdmission(loader)
      );
    }
  }

  /**
   * Loads a single cache miss through {@link #singleFlight} (or {@link SingleFlight#loadIsolated}
   * when running caller-affine inside a read-write transaction) and commits the loaded value under
   * the lifetime resolved at commit time (plan declaration, pattern contract, or global default).
   *
   * <p>A follower waits for a result it did not produce, and a load that yields no value, is vetoed
   * or is suppressed never creates an entry, so none of them resolves a fill TTL.
   *
   * @param key         the business key to load
   * @param source      the loader supplying the value and admission verdict
   * @param options     per-call read options
   * @param declaredTtl the plan's static lifetime declaration, or {@code null} when it declares none
   * @param <T>         the expected value type
   * @return the loaded or degraded value, or {@code null}
   */
  private <T> @Nullable T loadAndCache(
    String key,
    CacheLoader<Object> source,
    GetPolicy options,
    @Nullable TtlDeclaration declaredTtl
  ) {
    boolean uncommittedVisible = options.callerRunsLoader() && TransactionSupport.isReadWriteTransactionActive();
    Supplier<VersionedValue> stampedReader = () -> stampedLoad(key, source);
    LoaderOutcome<VersionedValue> outcome = uncommittedVisible
      ? singleFlight.loadIsolated(key, stampedReader)
      : singleFlight.load(key, stampedReader, options.callerRunsLoader(), value ->
          commitRead(key, admitsValue(source, key, value.value()), declaredTtl, value)
        );
    return resolveLoaded(key, outcome, options.report());
  }

  /**
   * Fills a batch's misses through one source call per shard, each stamped immediately before its
   * I/O, and commits every admitted value through the per-key version guard.
   *
   * <p>The stamp is a <b>pre-read</b> stamp allocated after election and before
   * {@link BatchCacheLoader#loadBatch}, so every key of the call is written at a version older than
   * anything a concurrent write or invalidation allocates while the I/O runs.
   *
   * <p>A read-write transaction isolates the batch only when the caller also required
   * caller-affine loading: without that requirement the reader runs on the load executor without
   * the caller's transaction, and its answer is committed data that may be shared and stored.
   *
   * @param cacheKeys the missed business keys
   * @param loader    the caller's batch loader
   * @param options   per-call read options
   * @param into      destination map receiving resolved non-null values
   * @param <T>       the value type
   */
  private <T> void fillBatch(
    List<String> cacheKeys,
    BatchCacheLoader<T> loader,
    GetPolicy options,
    Map<String, T> into
  ) {
    Function<Set<String>, Map<String, VersionedValue>> stamped = stampedBatch(loader::loadBatch);
    boolean uncommittedVisible = options.callerRunsLoader() && TransactionSupport.isReadWriteTransactionActive();
    BiPredicate<String, Object> admission = batchAdmission(loader);
    Map<String, LoaderOutcome<VersionedValue>> loaded = uncommittedVisible
      ? singleFlight.loadBatchIsolated(cacheKeys, stamped)
      : singleFlight.loadBatch(cacheKeys, stamped, options.callerRunsLoader(), (key, value) ->
          commitRead(key, admission.test(key, value.value()), null, value)
        );
    mergeOutcomes(cacheKeys, loaded, options.report(), into);
  }

  /**
   * Wraps a batch source into the stamped form the flight and refresh layers commit: one pre-read
   * version per shard call, applied to every non-null value returned for a requested key.
   *
   * <p>Keys not requested are ignored, and all {@code get} calls on the returned map happen here so
   * a custom map throwing on lookup fails the shard as a reader failure.
   *
   * @param batchReader the caller's batch source call
   * @param <T>         the value type
   * @return the stamped batch source call
   */
  private <T> Function<Set<String>, Map<String, VersionedValue>> stampedBatch(
    Function<? super Set<String>, ? extends @Nullable Map<String, T>> batchReader
  ) {
    return keys -> {
      long readStamp = nextStamp();
      return stampBatchMap(keys, batchReader.apply(keys), readStamp);
    };
  }

  private static <T> Map<String, VersionedValue> stampBatchMap(
    Set<String> keys,
    @Nullable Map<String, T> raw,
    long readStamp
  ) {
    if (raw == null || raw.isEmpty()) {
      return Map.of();
    }
    Map<String, VersionedValue> versioned = new HashMap<>(CollectionSizing.capacity(Math.min(keys.size(), raw.size())));
    for (String key : keys) {
      T value = raw.get(key);
      if (value != null) {
        versioned.put(key, new VersionedValue(value, readStamp));
      }
    }
    return versioned;
  }

  /**
   * Adapts a typed batch loader's {@code isCacheable} for the erased {@code VersionedValue} payload,
   * routing every admission through {@link #admitsBatchValue} so a throwing predicate is a refusal.
   */
  private <T> BiPredicate<String, Object> batchAdmission(BatchCacheLoader<T> loader) {
    return (key, value) -> admitsBatchValue(loader, key, value);
  }

  /**
   * Resolves each key's outcome into the caller's map, or throws the first failure with the rest
   * attached as suppressed.
   *
   * <p>Two deduplication rules, both about not drowning the real cause: an exception instance
   * shared by several keys (one reader failure for a whole shard) is attached once by identity,
   * and a {@link ZetaSuppressedException} is attached at most once per
   * {@link ZetaSuppressedException.Reason}, because every suppressed key constructs its own instance
   * from the same machinery — fifty timed-out keys must not produce forty-nine copies of the same
   * "load suppressed" trace.
   *
   * @param cacheKeys the keys whose outcomes were resolved
   * @param loaded    the flight outcomes by key
   * @param report    whether reads feed worker reporting
   * @param into      destination map receiving resolved non-null values
   * @param <T>       the value type
   */
  private <T> void mergeOutcomes(
    List<String> cacheKeys,
    Map<String, LoaderOutcome<VersionedValue>> loaded,
    boolean report,
    Map<String, T> into
  ) {
    BatchFailures failures = null;
    for (String key : cacheKeys) {
      try {
        T value = resolveLoaded(key, loaded.get(key), report);
        if (value != null) {
          into.put(key, value);
        }
      } catch (RuntimeException | Error e) {
        if (failures == null) {
          failures = new BatchFailures(e);
        } else {
          failures.record(e);
        }
      }
    }
    if (failures != null) {
      failures.rethrow();
    }
  }

  /**
   * Resolves a SingleFlight {@link LoaderOutcome} into a return value, degraded stale fallback, or
   * propagated exception. A {@code LOADED} outcome records the access for the key before returning
   * its value.
   *
   * @param key     the business key whose load completed
   * @param outcome the load outcome, or {@code null}
   * @param report  whether reads feed worker reporting
   * @param <T>     the expected value type
   * @return the servable value, or {@code null}
   */
  @SuppressWarnings("unchecked")
  private <T> @Nullable T resolveLoaded(String key, @Nullable LoaderOutcome<VersionedValue> outcome, boolean report) {
    if (outcome == null) {
      return null;
    }
    return switch (outcome.status()) {
      case LOADED -> {
        VersionedValue value = Objects.requireNonNull(outcome.value());
        accessCounter.record(key, report);
        yield (T) value.value();
      }
      // The source answered, and its answer was "no value". Nothing is degraded about that: the
      // breaker recorded the success, so a stale copy would be served for a key the source has
      // already denied.
      case SOURCE_EMPTY -> null;
      case SUPPRESSED_BREAKER -> resolveSuppressed(key, ZetaSuppressedException.Reason.BREAKER_OPEN, report);
      case SUPPRESSED_TIMEOUT -> resolveSuppressed(key, ZetaSuppressedException.Reason.TIMEOUT, report);
      case SUPPRESSED_EXECUTOR -> resolveSuppressed(key, ZetaSuppressedException.Reason.SATURATED, report);
      case FAILED -> resolveFailed(key, outcome.cause(), report);
    };
  }

  /**
   * Handles a suppressed load by serving a hard-valid stale entry if present, or throwing
   * {@link ZetaSuppressedException} so callers can distinguish suppression from empty data.
   *
   * @param key    the business key
   * @param reason the suppression reason
   * @param report whether reads feed worker reporting
   * @param <T>    the expected value type
   * @return the hard-valid stale value
   * @throws ZetaSuppressedException if no hard-valid stale entry exists
   */
  private <T> T resolveSuppressed(String key, ZetaSuppressedException.Reason reason, boolean report) {
    T stale = serveStaleEntry(key, report);
    if (stale != null) {
      log.debug("HotKeyCache load suppressed for key={} (reason={}; returning the stale entry)", key, reason);
      return stale;
    }
    throw new ZetaSuppressedException(key, reason);
  }

  /** Allocates a pre-read stamp and loads one key from {@code source}. */
  private @Nullable VersionedValue stampedLoad(String key, CacheLoader<Object> source) {
    long stamp = nextStamp();
    Object loaded = source.load(key);
    return loaded == null ? null : new VersionedValue(loaded, stamp);
  }

  /**
   * Handles a reader failure: rethrows {@link Error}, serves a hard-valid stale entry if the shard
   * breaker has tripped, and otherwise rethrows unchecked causes or wraps checked causes in
   * {@link CompletionException}.
   *
   * <p><b>Only a tripped shard degrades.</b> A {@code HALF_OPEN} shard still admits its probe, so a
   * failure there — an excluded exception the breaker counts as a success, or a local commit error
   * after the source already answered — is this call's own failure and must reach the caller.
   * Swallowing it would answer a probe with a stale copy and hide the very error the probe ran to
   * observe.
   *
   * <p><b>An interrupted load is a failure, not an empty answer.</b> Reporting it as {@code null}
   * would answer "no such key" for a source that never finished answering — the same confusion
   * {@link ZetaSuppressedException} exists to prevent — and a caller that treats a miss as "create
   * the row" would write a default over live data. The interrupt flag itself is restored by the
   * flight that ran the load ({@code SingleFlight} re-interrupts its own loading thread), which is
   * the only thread that was interrupted; re-setting it here would poison an unrelated follower or
   * pool thread that merely observes the settled failure.
   *
   * @param key    the business key
   * @param cause  the failure cause, or {@code null}
   * @param report whether reads feed worker reporting
   * @param <T>    the expected value type
   * @return the degraded answer when fallback applies
   */
  private <T> T resolveFailed(String key, @Nullable Throwable cause, boolean report) {
    if (cause instanceof Error err) {
      throw err;
    }
    if (singleFlight.isBreakerOpen(key)) {
      T stale = serveStaleEntry(key, report);
      if (stale != null) {
        return stale;
      }
    }
    if (cause instanceof RuntimeException re) {
      throw re;
    }
    throw new CompletionException(cause);
  }

  /**
   * Returns a resident entry's value for degraded fallback only if it has not passed hard expiry,
   * evicting logically expired residents and recording a read only when a value is served.
   *
   * @param key    the business key
   * @param report whether reads feed worker reporting
   * @param <T>    the expected value type
   * @return the stale value, or {@code null} if absent or hard-expired
   */
  private <T> @Nullable T serveStaleEntry(String key, boolean report) {
    T value = unwrap(residentEntry(key));
    if (value == null) {
      return null;
    }
    accessCounter.record(key, report);
    return value;
  }

  private static boolean needsPatternTtl(long hardTtlMs, long softTtlMs) {
    return hardTtlMs == 0L || softTtlMs == 0L;
  }

  private @Nullable Ttl resolvePatternTtl(String key) {
    Function<String, Ttl> resolver = patternTtlResolver;
    return resolver != null ? resolver.apply(key) : null;
  }

  /**
   * Applies a batch write using contiguous stamp blocks per {@link StampClock#MAX_ATOMIC_RANGE}.
   *
   * @param entries   the key-to-value map
   * @param hardTtlMs hard TTL override ({@code 0} inherits pattern/default)
   * @param softTtlMs soft TTL override ({@code 0} inherits pattern/default, {@code -1} disables)
   * @param sync      {@code true} to announce each applied block to peers
   */
  private void executePutAll(Map<String, ?> entries, long hardTtlMs, long softTtlMs, boolean sync) {
    boolean resolvePerKey = needsPatternTtl(hardTtlMs, softTtlMs);
    long fixedHard = resolvePerKey ? 0L : hardTtlMs;
    long fixedSoft = resolvePerKey ? 0L : TtlPolicy.resolveSoftTtl(softTtlMs, 0L);
    var iterator = entries.entrySet().iterator();
    int remaining = entries.size();

    while (iterator.hasNext()) {
      // Same chunk as every other wire-bound batch: one stamp block never exceeds what a single
      // frame may carry, so the sender does not have to split the list again downstream.
      int blockSize = Math.min(remaining, STAMP_BLOCK_SIZE);
      long base = stampClock.nextStamps(blockSize);
      long now = TimeSource.monotonicMillis();
      // One control frame per block replaces a value broadcast per key.
      List<SyncEntry> invalidations = sync ? new ArrayList<>(blockSize) : null;
      int applied = 0;

      while (applied < blockSize && iterator.hasNext()) {
        Map.Entry<String, ?> entry = iterator.next();
        String key = entry.getKey();
        long effectiveHard = fixedHard;
        long effectiveSoft = fixedSoft;
        if (resolvePerKey) {
          Ttl baseTtl = resolvePatternTtl(key);
          effectiveHard = hardTtlMs > 0L ? hardTtlMs : defaultHardTtlMs(baseTtl);
          effectiveSoft = TtlPolicy.resolveSoftTtl(softTtlMs, defaultSoftTtlMs(baseTtl));
        }
        long stamp = base + applied;
        if (
          applyWrite(key, entry.getValue(), stamp, effectiveHard, effectiveSoft, now) != null && invalidations != null
        ) {
          invalidations.add(new SyncEntry(key, stamp));
        }
        applied++;
      }
      if (invalidations != null && !invalidations.isEmpty()) {
        broadcastBuffer.invalidateBatch(invalidations);
      }
      remaining -= applied;
    }
  }

  private <T> void triggerAsyncSoftRefresh(
    String key,
    CacheEntry observed,
    Supplier<? extends CompletionStage<@Nullable T>> asyncReloader,
    @Nullable BiPredicate<String, @Nullable T> admission,
    long now
  ) {
    if (confirmSoftRefreshEntry(key, observed, now) == null || !asyncSoftRefreshes.add(key)) {
      return;
    }
    if (!backgroundRefresher.tryAcquirePermit()) {
      asyncSoftRefreshes.remove(key);
      return;
    }
    long stamp = nextStamp();
    CompletionStage<@Nullable T> stage = null;
    try {
      stage = asyncReloader.get();
    } catch (Throwable failure) {
      log.warn("Async soft refresh threw synchronously for key={}", key, failure);
    }
    if (stage == null) {
      try {
        closeSoftRetryWindow(key, observed);
      } finally {
        asyncSoftRefreshes.remove(key);
        backgroundRefresher.releasePermit();
      }
      return;
    }
    var unused = stage.whenComplete((value, error) -> {
      try {
        if (error == null && value != null && (admission == null || admitsPredicate(admission, key, value))) {
          applyAsyncSoftRefreshWrite(key, value, stamp);
        } else {
          if (error != null) {
            log.warn("Async soft refresh failed for key={}", key, error);
          }
          closeSoftRetryWindow(key, observed);
        }
      } finally {
        asyncSoftRefreshes.remove(key);
        backgroundRefresher.releasePermit();
      }
    });
  }

  private <T> void triggerAsyncBatchSoftRefresh(
    Map<String, CacheEntry> staleHits,
    Function<Set<String>, ? extends CompletionStage<? extends @Nullable Map<String, T>>> batchLoader,
    long now
  ) {
    Map<String, CacheEntry> confirmed = new LinkedHashMap<>(CollectionSizing.capacity(staleHits.size()));
    for (Map.Entry<String, CacheEntry> hit : staleHits.entrySet()) {
      String key = hit.getKey();
      if (confirmSoftRefreshEntry(key, hit.getValue(), now) != null && asyncSoftRefreshes.add(key)) {
        confirmed.put(key, hit.getValue());
      }
    }
    if (confirmed.isEmpty()) {
      return;
    }
    if (!backgroundRefresher.tryAcquirePermit()) {
      asyncSoftRefreshes.removeAll(confirmed.keySet());
      return;
    }
    long stamp = nextStamp();
    Set<String> keySet = Collections.unmodifiableSet(confirmed.keySet());
    CompletionStage<? extends @Nullable Map<String, T>> stage;
    try {
      stage = batchLoader.apply(keySet);
    } catch (Throwable failure) {
      log.warn("Async batch soft refresh threw synchronously for {} keys", confirmed.size(), failure);
      releaseAsyncBatchSoft(confirmed, null, failure, stamp);
      return;
    }
    if (stage == null) {
      releaseAsyncBatchSoft(confirmed, null, null, stamp);
      return;
    }
    var unused = stage.whenComplete((raw, error) -> releaseAsyncBatchSoft(confirmed, raw, error, stamp));
  }

  private <T> void releaseAsyncBatchSoft(
    Map<String, CacheEntry> confirmed,
    @Nullable Map<String, T> raw,
    @Nullable Throwable error,
    long stamp
  ) {
    try {
      if (error != null) {
        log.warn("Async batch soft refresh failed for {} keys", confirmed.size(), error);
      }
      for (Map.Entry<String, CacheEntry> entry : confirmed.entrySet()) {
        String key = entry.getKey();
        T value = error == null && raw != null ? raw.get(key) : null;
        if (value != null) {
          applyAsyncSoftRefreshWrite(key, value, stamp);
        } else {
          closeSoftRetryWindow(key, entry.getValue());
        }
      }
    } catch (RuntimeException failure) {
      log.warn("Async batch soft refresh settlement failed for {} keys", confirmed.size(), failure);
    } finally {
      asyncSoftRefreshes.removeAll(confirmed.keySet());
      backgroundRefresher.releasePermit();
    }
  }

  private void applyAsyncSoftRefreshWrite(String key, Object value, long stamp) {
    CacheEntry written = EntryMutations.applyChanged(caffeineCache, key, entry -> {
      long now = TimeSource.monotonicMillis();
      if (entry == null || ttlPolicy.isLogicallyExpired(entry, now) || writeRefused(key, entry, stamp, now)) {
        return entry;
      }
      long softTtl = entry.getSoftTtlMs();
      long hardExpireAt = entry.getHardExpireAtMs();
      long nextSoft = softTtl > 0L ? Math.min(hardExpireAt, ttlPolicy.softExpireAt(softTtl, now)) : Long.MAX_VALUE;
      return entry.withRefreshed(value, stamp, hardExpireAt, nextSoft);
    });
    if (written != null) {
      notifyKey(key);
    }
  }

  private void closeSoftRetryWindow(String key, CacheEntry observed) {
    EntryMutations.applyChanged(caffeineCache, key, entry -> {
      long now = TimeSource.monotonicMillis();
      if (entry == null || entry != observed || ttlPolicy.isLogicallyExpired(entry, now)) {
        return entry;
      }
      return entry.withSoftExpireAt(entry.getHardExpireAtMs());
    });
  }

  private static <T> boolean admitsPredicate(
    BiPredicate<String, @Nullable T> admission,
    String key,
    @Nullable T value
  ) {
    try {
      return admission.test(key, value);
    } catch (Exception e) {
      log.warn("Async admission predicate failed for key={}, treating the value as declined", key, e);
      return false;
    }
  }

  private <T> void executeRefreshAsyncNow(
    String key,
    Supplier<? extends CompletionStage<@Nullable T>> asyncLoader,
    boolean sync,
    @Nullable Ttl contract,
    CompletableFuture<@Nullable T> result
  ) {
    long stamp = nextStamp();
    CacheEntry sampled = liveQuietEntry(key);
    long fallbackHard = sampled != null ? sampled.getHardTtlMs() : defaultHardTtlMs(contract);
    long fallbackSoft = sampled != null ? sampled.getSoftTtlMs() : defaultSoftTtlMs(contract);
    CompletionStage<@Nullable T> stage;
    try {
      stage = asyncLoader.get();
    } catch (Throwable failure) {
      result.completeExceptionally(failure);
      return;
    }
    if (stage == null) {
      result.complete(null);
      return;
    }
    var unused = stage.whenComplete((value, error) -> {
      if (error != null) {
        result.completeExceptionally(error);
        return;
      }
      if (value == null) {
        result.complete(null);
        return;
      }
      try {
        if (applyRefreshWrite(key, value, stamp, fallbackHard, fallbackSoft) != null && sync) {
          recordRefreshBroadcast(key, stamp);
        }
        result.complete(value);
      } catch (Throwable failure) {
        result.completeExceptionally(failure);
      }
    });
  }

  /**
   * Executes an immediate refresh: allocates a pre-load stamp, probes existing TTL declarations,
   * reloads the value, checks cacheability, and applies the result under the resident's lifetimes.
   *
   * @param key      the business key to refresh
   * @param loader   the loader producing the refreshed value and admission verdict
   * @param sync     {@code true} to broadcast a REFRESH hint after applying the value
   * @param contract the pattern's declared lifetime, or {@code null} when none was resolved
   * @param <V>      the value type
   */
  private <V> void executeRefreshNow(String key, CacheLoader<V> loader, boolean sync, @Nullable Ttl contract) {
    long stamp = nextStamp();
    CacheEntry sampled = liveQuietEntry(key);
    // Fallbacks only: a resident installed while the load is in I/O owns the write and its own TTL
    // must win. Reading the live resident again inside the bin lock is what closes that gap.
    long fallbackHardTtlMs = sampled != null ? sampled.getHardTtlMs() : defaultHardTtlMs(contract);
    long fallbackSoftTtlMs = sampled != null ? sampled.getSoftTtlMs() : defaultSoftTtlMs(contract);

    V value = loader.reload(key);

    if (value == null) {
      log.debug("refresh loader returned null for key={}, refresh skipped (L1 keeps current entry)", key);
      return;
    }
    if (!admitsValue(loader, key, value)) {
      log.debug("refresh loader declined cacheability for key={}, refresh skipped (L1 keeps current entry)", key);
      return;
    }
    if (applyRefreshWrite(key, value, stamp, fallbackHardTtlMs, fallbackSoftTtlMs) != null && sync) {
      recordRefreshBroadcast(key, stamp);
    }
  }

  /**
   * Executes an immediate batch refresh: allocates one pre-read stamp, snapshots live residents'
   * lifetimes, invokes {@link BatchCacheLoader#reloadBatch} once, and applies each admitted non-null
   * value through the version guard.
   */
  private <V> void executeRefreshAllNow(
    List<String> keys,
    BatchCacheLoader<V> loader,
    boolean sync,
    Function<String, @Nullable Ttl> contractResolver
  ) {
    long stamp = nextStamp();
    long now = TimeSource.monotonicMillis();
    int size = keys.size();
    long[] sampledHard = new long[size];
    long[] sampledSoft = new long[size];
    for (int i = 0; i < size; i++) {
      CacheEntry sampled = liveQuietEntry(keys.get(i), now);
      if (sampled != null) {
        sampledHard[i] = sampled.getHardTtlMs();
        sampledSoft[i] = sampled.getSoftTtlMs();
      } else {
        sampledHard[i] = -1L;
      }
    }

    Set<String> keySet = size == 1 ? Set.of(keys.get(0)) : Collections.unmodifiableSet(new LinkedHashSet<>(keys));
    Map<String, V> loaded = loader.reloadBatch(keySet);
    if (loaded == null || loaded.isEmpty()) {
      return;
    }

    for (int i = 0; i < size; i++) {
      String key = keys.get(i);
      V value = loaded.get(key);
      if (value == null) {
        log.debug("refreshAll loader returned null for key={}, refresh skipped (L1 keeps current entry)", key);
        continue;
      }
      if (!admitsBatchValue(loader, key, value)) {
        log.debug("refreshAll loader declined cacheability for key={}, refresh skipped (L1 keeps current entry)", key);
        continue;
      }
      long fallbackHard;
      long fallbackSoft;
      if (sampledHard[i] >= 0L) {
        fallbackHard = sampledHard[i];
        fallbackSoft = sampledSoft[i];
      } else {
        Ttl contract = contractResolver.apply(key);
        fallbackHard = defaultHardTtlMs(contract);
        fallbackSoft = defaultSoftTtlMs(contract);
      }
      if (applyRefreshWrite(key, value, stamp, fallbackHard, fallbackSoft) != null && sync) {
        recordRefreshBroadcast(key, stamp);
      }
    }
  }

  /**
   * Queues a value-less peer REFRESH hint guarded against both tombstones and any newer resident
   * write that landed before the broadcast buffer flushes.
   */
  private void recordRefreshBroadcast(String key, long stamp) {
    broadcastBuffer.record(key, stamp, version -> {
      if (entryLifecycle.staleAgainstInvalidation(key, version)) {
        return false;
      }
      CacheEntry current = quietEntry(key);
      return current == null || current.dataVersion() <= version;
    });
  }

  /**
   * Applies one version-guarded caller write to L1 and, when it lands, retires the key's in-flight
   * dedup entry and offers the new entry to {@link #warmScheduler}.
   *
   * <p>The tail runs only for a write this call applied, detected by the mutation's post-image:
   * a refused write leaves the resident instance untouched, and its version may equal the incoming
   * stamp (a colliding node id, or a tombstone at that stamp), so a version comparison would treat
   * the refusal as an application and drop a flight, re-arm renewal and announce a write that never
   * landed.
   *
   * @param key     the business key
   * @param value   the value to store
   * @param stamp   the pre-allocated data version stamp
   * @param hardTtl resolved hard TTL in milliseconds
   * @param softTtl resolved soft TTL in milliseconds
   * @return the applied entry, or {@code null} when the version guard refused the write
   */
  private @Nullable CacheEntry applyWrite(String key, Object value, long stamp, long hardTtl, long softTtl) {
    return applyWrite(key, value, stamp, hardTtl, softTtl, TimeSource.monotonicMillis());
  }

  private @Nullable CacheEntry applyWrite(String key, Object value, long stamp, long hardTtl, long softTtl, long now) {
    CacheEntry written = entryLifecycle.writeValue(value, stamp, hardTtl, softTtl, now);
    CacheEntry stored = caffeineCache
      .asMap()
      .compute(key, (k, entry) -> writeRefused(key, entry, stamp, now) ? entry : written);
    return finishApplied(key, stored == written ? written : null, WarmSignal.WRITE, true);
  }

  /**
   * Applies a refresh under the TTLs of the resident that is live <em>at write time</em>.
   *
   * <p>Re-reads the live resident inside the bin lock because blocking I/O precedes this write and a
   * concurrent writer may install a custom TTL while the loader runs; when no live resident remains,
   * the pre-load sample is the fallback (design decisions: expiry and refresh).
   *
   * @param key          the business key
   * @param value        the reloaded value
   * @param stamp        the pre-allocated data version stamp
   * @param fallbackHard hard TTL sampled before the load
   * @param fallbackSoft soft TTL sampled before the load
   * @return the applied entry, or {@code null} when the version guard refused the write
   */
  private @Nullable CacheEntry applyRefreshWrite(
    String key,
    Object value,
    long stamp,
    long fallbackHard,
    long fallbackSoft
  ) {
    CacheEntry written = EntryMutations.applyChanged(caffeineCache, key, entry -> {
      long now = TimeSource.monotonicMillis();
      CacheEntry live = entry != null && !ttlPolicy.isLogicallyExpired(entry, now) ? entry : null;
      long hardTtl = live != null ? live.getHardTtlMs() : fallbackHard;
      long softTtl = live != null ? live.getSoftTtlMs() : fallbackSoft;
      if (writeRefused(key, entry, stamp, now)) {
        return entry;
      }
      return entryLifecycle.writeValue(value, stamp, hardTtl, softTtl, now);
    });
    return finishApplied(key, written, WarmSignal.WRITE, true);
  }

  /**
   * The hard lifetime a refresh rebuilds an absent key under: the pattern contract the caller
   * resolved, or the global default when none was resolved.
   *
   * @param contract the pattern's declared contract, or {@code null}
   * @return the resolved hard TTL
   */
  private long defaultHardTtlMs(@Nullable Ttl contract) {
    return contract != null ? contract.hardTtlMs() : ttlPolicy.effectiveHardTtlMs();
  }

  /**
   * The soft lifetime a refresh rebuilds an absent key under: the pattern's declared soft TTL, or
   * disabled when no pattern contract was resolved.
   *
   * @param contract the pattern's declared contract, or {@code null}
   * @return the resolved soft TTL, {@code 0} when disabled
   */
  private long defaultSoftTtlMs(@Nullable Ttl contract) {
    return contract != null ? contract.softTtlMs() : 0L;
  }

  /**
   * Post-apply tail shared by writes and read/prewarm loads: discards a write overtaken by a clear
   * or invalidation watermark, retires the key's in-flight flight when requested, marks any active
   * renewal superseded, and offers the landed entry to {@link #warmScheduler}.
   *
   * @return the applied entry, or {@code null} when the guard refused or a watermark discarded it
   */
  private @Nullable CacheEntry finishApplied(
    String key,
    @Nullable CacheEntry stored,
    @Nullable WarmSignal signal,
    boolean invalidateFlight
  ) {
    if (stored == null || entryLifecycle.discardIfCleared(key, stored)) {
      return null;
    }
    notifyKey(key);
    if (invalidateFlight) {
      singleFlight.invalidate(key);
    }
    backgroundRefresher.markSuperseded(key);
    if (signal != null) {
      offerWarm(key, stored, signal);
    }
    return stored;
  }

  /**
   * Commits an admitted foreground read under the entry's creation-time lifetime: the declaring
   * plan's static TTL when it declared one (inheriting any {@code 0} side from the pattern
   * contract), else the key's pattern TTL contract, else the live global defaults.
   *
   * <p>Admission runs before TTL resolution so a declined value never resolves a contract, and both
   * deadlines resolve outside the L1 bin lock.
   *
   * @param key         the business key
   * @param cacheable   the loader's admission verdict
   * @param declaredTtl the plan's optional static lifetime declaration
   * @param loaded      the loaded value paired with its pre-read stamp
   */
  private void commitRead(String key, boolean cacheable, @Nullable TtlDeclaration declaredTtl, VersionedValue loaded) {
    if (!cacheable) {
      return;
    }
    if (declaredTtl != null && declaredTtl.isComplete()) {
      loadCacheEntry(
        key,
        declaredTtl.hardTtlMs(),
        TtlPolicy.resolveSoftTtl(declaredTtl.softTtlMs(), 0L),
        loaded,
        WarmSignal.READ
      );
      return;
    }
    Function<String, Ttl> resolver = patternTtlResolver;
    Ttl base = resolver != null ? resolver.apply(key) : null;
    long baseHard = defaultHardTtlMs(base);
    long baseSoft = defaultSoftTtlMs(base);
    if (declaredTtl == null) {
      loadCacheEntry(key, baseHard, baseSoft, loaded, WarmSignal.READ);
      return;
    }
    long hard = declaredTtl.hardTtlMs() > 0L ? declaredTtl.hardTtlMs() : baseHard;
    long soft = TtlPolicy.resolveSoftTtl(declaredTtl.softTtlMs(), baseSoft);
    loadCacheEntry(key, hard, soft, loaded, WarmSignal.READ);
  }

  /**
   * Commits a freshly loaded {@link VersionedValue} under resolved TTLs, marks any in-flight
   * background refresh for the key as superseded, and offers the applied entry to
   * {@link #warmScheduler}.
   *
   * <p>The write happens on the thread that produced the load. A load whose value may include the
   * caller's own uncommitted writes never reaches this method with a value to store, so the stamp
   * carried here is always a committed-data stamp and must not wait for an {@code afterCommit} hook:
   * the leader may run on the dedup pool, where no transaction context exists, and a deferred
   * pre-read stamp could outrank an invalidation registered later in the same transaction.
   *
   * @param key     the business key
   * @param hardTtl resolved hard TTL in milliseconds
   * @param softTtl resolved soft TTL in milliseconds
   * @param loaded  the loaded value paired with its pre-read stamp
   * @param signal  reason for the store offered to {@link #warmScheduler}, or {@code null} when the
   *                store must not arm a renewal (a prewarm)
   * @return whether the value was stored (a refused write leaves the resident untouched)
   */
  private boolean loadCacheEntry(
    String key,
    long hardTtl,
    long softTtl,
    VersionedValue loaded,
    @Nullable WarmSignal signal
  ) {
    long now = TimeSource.monotonicMillis();
    long version = loaded.dataVersion();
    CacheEntry written = entryLifecycle.writeValue(loaded.value(), version, hardTtl, softTtl, now);
    CacheEntry stored = caffeineCache
      .asMap()
      .compute(key, (k, entry) -> writeRefused(key, entry, version, now) ? entry : written);
    return finishApplied(key, stored == written ? written : null, signal, false) != null;
  }

  /**
   * Applies the shared admission rule to a loaded value, converting a throwing
   * {@link CacheLoader#isCacheable} into a refusal: a broken predicate must not write an
   * uncacheable value, and it must not escape as a load failure either. The cast is unchecked by
   * design — the value came from this loader, so it is already of the loader's own type.
   */
  @SuppressWarnings("unchecked")
  private <T> boolean admitsValue(CacheLoader<T> loader, String key, Object value) {
    try {
      return loader.isCacheable(key, (T) value);
    } catch (Exception e) {
      log.warn("CacheLoader.isCacheable failed for key={}, treating the value as declined", key, e);
      return false;
    }
  }

  /** Batch counterpart of {@link #admitsValue} for background prewarming. */
  @SuppressWarnings("unchecked")
  private <T> boolean admitsBatchValue(BatchCacheLoader<T> loader, String key, Object value) {
    try {
      return loader.isCacheable(key, (T) value);
    } catch (Exception e) {
      log.warn("BatchCacheLoader.isCacheable failed for key={}, treating the value as declined", key, e);
      return false;
    }
  }

  /**
   * Determines whether an L1 write at {@code stamp} is superseded by an applied invalidation/clear
   * watermark or by a non-expired resident entry carrying an equal or higher stamp.
   *
   * @param key   the business key
   * @param entry the resident entry, or {@code null}
   * @param stamp the incoming write stamp
   * @param now   the current monotonic-millisecond timestamp
   * @return {@code true} if the write must be skipped
   */
  private boolean writeRefused(String key, @Nullable CacheEntry entry, long stamp, long now) {
    if (entryLifecycle.staleAgainstInvalidation(key, stamp)) {
      return true;
    }
    return (
      entry != null && !ttlPolicy.isLogicallyExpired(entry, now) && VersionGuard.shouldSkipValueWrite(entry, stamp)
    );
  }

  /**
   * Performs the local invalidation sequence inside the key's bin: records the tombstone watermark,
   * invalidates SingleFlight, removes the entry at or below {@code stamp} from L1, then retires any
   * scheduled renewal and refresh ticket outside the lock.
   *
   * <p><b>The stamp is judged before the tombstone is written.</b> A resident entry with a newer data
   * version survives a concurrent write and is kept — and a stamp an earlier removal already
   * covered condemns nothing when no resident is left. Writing the tombstone and dropping the
   * flight unconditionally would let a caller stalled after allocating {@code stamp} kill the
   * flight of a strictly newer write that landed meanwhile: the value this call refused to delete
   * would be rebuilt by nobody, because the load that would have rebuilt it was already
   * invalidated at an older stamp.
   *
   * <p>The order also covers the entry that is soft-expired but still resident: it is live for this
   * guard, so a same-stamp invalidation hard-removes it instead of settling as already covered.
   *
   * <p>Both helpers called under the L1 bin lock acquire only their own leaf table's bin lock and
   * run no user code; nothing that holds either leaf table waits on an L1 bin lock, so the nesting
   * cannot invert.
   *
   * @param key   the business key
   * @param stamp the invalidation stamp
   */
  private void dropLocal(String key, long stamp) {
    dropLocal(key, stamp, TimeSource.monotonicMillis());
  }

  @SuppressWarnings("NullAway") // ConcurrentMap.compute passes nullable existing and returns null to remove
  private void dropLocal(String key, long stamp, long now) {
    boolean[] applied = new boolean[1];
    caffeineCache.asMap().compute(key, (k, existing) -> {
      boolean live = existing != null && !ttlPolicy.isLogicallyExpired(existing, now);
      if (live && VersionGuard.shouldSkipRemoval(existing, stamp)) {
        return existing;
      }
      boolean alreadyCovered = entryLifecycle.staleAgainstInvalidation(key, stamp);
      if (!live && alreadyCovered) {
        return null;
      }
      if (!alreadyCovered) {
        entryLifecycle.recordInvalidation(key, stamp);
        singleFlight.invalidate(key);
      }
      applied[0] = true;
      return null;
    });
    if (applied[0]) {
      backgroundRefresher.markSuperseded(key);
      cancelWarm(key, stamp);
    }
  }

  /**
   * Executes batch invalidation in wire-sized contiguous stamp chunks.
   *
   * @param keys   the validated business keys
   * @param policy the invalidation policy
   */
  private void executeBatchInvalidate(List<String> keys, InvalidatePolicy policy) {
    boolean remoteOnly = policy.scope() == InvalidatePolicy.Scope.REMOTE;
    boolean broadcast = policy.isSync();
    forEachStampBlock(keys, (blockKeys, base) -> {
      long now = remoteOnly ? 0L : TimeSource.monotonicMillis();
      List<SyncEntry> entries = broadcast ? new ArrayList<>(blockKeys.size()) : null;
      for (int i = 0; i < blockKeys.size(); i++) {
        String key = blockKeys.get(i);
        notifyKey(key);
        long stamp = base + i;
        if (!remoteOnly) {
          dropLocal(key, stamp, now);
        }
        if (entries != null) {
          entries.add(new SyncEntry(key, stamp));
        }
      }
      if (entries != null) {
        broadcastBuffer.invalidateBatch(entries);
      }
    });
  }

  /**
   * Dispatches a table-wide or prefix-scoped clear either immediately or after transaction commit.
   *
   * @param prefix {@code null} for a table-wide clear, or the business key prefix
   * @param policy the invalidation policy
   * @return the allocated clear stamp, or {@code -1} when deferred or remote-only
   */
  private long doClear(@Nullable String prefix, InvalidatePolicy policy) {
    if (TransactionSupport.isDeferred(policy.isImmediate())) {
      TransactionSupport.run(false, () -> clearNow(prefix, policy));
      return -1L;
    }
    return clearNow(prefix, policy);
  }

  /**
   * Executes an immediate table-wide or prefix-scoped clear: records the watermark, invalidates
   * matching in-flight loads, sweeps matching L1 entries at or below the stamp, and broadcasts.
   *
   * @param prefix {@code null} for a table-wide clear, or the business key prefix
   * @param policy the invalidation policy
   * @return the allocated clear stamp, or {@code -1} for a remote-only clear
   */
  private long clearNow(@Nullable String prefix, InvalidatePolicy policy) {
    if (prefix != null) {
      notifyPrefix(prefix);
    }
    long clearStamp = nextStamp();
    if (policy.scope() == InvalidatePolicy.Scope.REMOTE) {
      broadcastClear(prefix, clearStamp);
      return -1L;
    }

    // A clear an already-swept watermark covers must not run: two concurrent clears can allocate
    // stamps in one order and finish in the other, and the loser would kill the flights a newer clear
    // had already let through (plus pay a full table scan for nothing). The watermark answers that
    // judgment, so its verdict is the gate rather than an ignored side effect.
    boolean advanced =
      prefix == null ? entryLifecycle.recordClear(clearStamp) : entryLifecycle.recordPrefixClear(prefix, clearStamp);
    if (advanced) {
      if (prefix == null) {
        singleFlight.invalidateAll();
      } else {
        singleFlight.invalidatePrefix(prefix);
      }
      sweep(prefix, clearStamp);
    }
    if (policy.isSync()) {
      broadcastClear(prefix, clearStamp);
    }
    return clearStamp;
  }

  /**
   * Broadcasts either a table-wide or prefix-scoped clear message via {@link #broadcastBuffer}.
   *
   * @param prefix     {@code null} for a table-wide clear, or the business key prefix
   * @param clearStamp the allocated clear stamp
   */
  private void broadcastClear(@Nullable String prefix, long clearStamp) {
    if (prefix == null) {
      broadcastBuffer.invalidateAll(clearStamp);
    } else {
      broadcastBuffer.invalidatePrefix(prefix, clearStamp);
    }
  }

  /**
   * Performs a best-effort, version-guarded sweep of L1 entries matching {@code prefix} (or all
   * entries when {@code prefix} is {@code null}) at or below {@code versionCeiling}, cancelling
   * scheduled warm tasks for removed keys.
   *
   * @param prefix         {@code null} for all keys, or the key prefix to match
   * @param versionCeiling entries with {@code dataVersion <= versionCeiling} are removed
   */
  private void sweep(@Nullable String prefix, long versionCeiling) {
    for (Map.Entry<String, CacheEntry> candidate : caffeineCache.asMap().entrySet()) {
      if (candidate.getValue().dataVersion() > versionCeiling) {
        continue;
      }
      String key = candidate.getKey();
      if (prefix != null && !key.startsWith(prefix)) {
        continue;
      }

      CacheEntry remaining = caffeineCache
        .asMap()
        .computeIfPresent(key, (k, entry) -> entry.dataVersion() > versionCeiling ? entry : null);
      if (remaining == null) {
        // A refresh ticket that reserved this entry before the clear and starts after it would load
        // at a newer stamp and resurrect the key; mark it superseded, exactly as a write does.
        backgroundRefresher.markSuperseded(key);
        cancelWarm(key, versionCeiling);
      }
    }
  }

  /**
   * Allocates the next single node-local data version stamp.
   *
   * @return a strictly positive monotonic stamp
   */
  private long nextStamp() {
    return stampClock.nextStamp();
  }

  /**
   * Splits {@code keys} into chunks bounded by {@link #STAMP_BLOCK_SIZE} and
   * {@link StampClock#MAX_ATOMIC_RANGE}, reserving one contiguous stamp range per chunk.
   *
   * @param keys the keys to process in order
   * @param sink consumer receiving each chunk's keys and base stamp
   */
  private void forEachStampBlock(List<String> keys, BlockSink sink) {
    for (int start = 0; start < keys.size(); start += STAMP_BLOCK_SIZE) {
      int end = Math.min(keys.size(), start + STAMP_BLOCK_SIZE);
      List<String> blockKeys = keys.subList(start, end);
      long base = stampClock.nextStamps(blockKeys.size());
      sink.accept(blockKeys, base);
    }
  }

  /** Records one served cache hit in request stats and access detection. */
  private void recordHit(String key, boolean report) {
    requestHits.increment();
    accessCounter.record(key, report);
  }

  /**
   * Offers a newly stored entry to {@link #warmScheduler} when warming is enabled.
   *
   * @param key    the stored business key
   * @param entry  the applied cache entry
   * @param signal the store origin signal
   */
  private void offerWarm(String key, CacheEntry entry, WarmSignal signal) {
    WarmScheduler scheduler = warmScheduler;
    if (scheduler != null) {
      scheduler.scheduleIfEligible(key, entry, signal);
    }
  }

  /**
   * Cancels the renewal for {@code key} when it is bound to a data version at or below
   * {@code versionCeiling}, so a task armed for a newer resident survives.
   *
   * @param key            the removed business key
   * @param versionCeiling the highest data version this removal covers
   */
  private void cancelWarm(String key, long versionCeiling) {
    WarmScheduler scheduler = warmScheduler;
    if (scheduler != null) {
      scheduler.cancel(key, versionCeiling);
    }
  }

  private void notifyKey(String key) {
    Consumer<String> observer = keyObserver;
    if (observer != null) {
      observer.accept(key);
    }
  }

  private void notifyPrefix(String prefix) {
    Consumer<String> observer = prefixObserver;
    if (observer != null) {
      observer.accept(prefix);
    }
  }

  /**
   * Coordinates one {@link #warmBatchAsync} dispatch across circuit-breaker shards: tracks
   * per-shard permits, flight handles, leader commit verdicts, and synchronous dispatch failures.
   *
   * <p><b>Threading.</b> Dispatch runs synchronously on the calling thread inside {@link #run()}:
   * {@code saturated}, {@code flights}, {@code shardGates} and {@code shardFailure} are confined
   * to it. Only {@code leaderOutcomes} is written from leader-commit callbacks on loader threads,
   * which is why it alone is concurrent; reading it in {@link #assembleOutcomes()} is ordered after
   * the gates complete.
   */
  private final class BatchWarm<T> {

    private final List<String> keys;
    private final List<String> cold;
    private final BatchCacheLoader<T> loader;
    private final Function<String, Ttl> ttlResolver;
    private final Map<String, WarmOutcome> immediate;
    private final Map<String, WarmOutcome> leaderOutcomes;
    private final Map<String, WarmOutcome> saturated = new HashMap<>();
    private final Function<Set<String>, Map<String, VersionedValue>> stamped;
    private final List<CompletableFuture<Void>> shardGates = new ArrayList<>();
    private final Map<String, CompletableFuture<LoaderOutcome<VersionedValue>>> flights;

    private @Nullable RuntimeException shardFailure;

    BatchWarm(
      List<String> keys,
      List<String> cold,
      BatchCacheLoader<T> loader,
      Function<String, Ttl> ttlResolver,
      Map<String, WarmOutcome> immediate
    ) {
      int capacity = CollectionSizing.capacity(cold.size());
      this.keys = keys;
      this.cold = cold;
      this.loader = loader;
      this.immediate = immediate;
      this.ttlResolver = ttlResolver;
      this.stamped = stampedBatch(loader::reloadBatch);
      this.flights = new HashMap<>(capacity);
      this.leaderOutcomes = new ConcurrentHashMap<>(capacity);
    }

    CompletionStage<Map<String, WarmOutcome>> run() {
      CircuitBreakerRegistry.forEachShard(cold, singleFlight::shardOf, this::dispatchShardSafely, null);
      return awaitOutcomes();
    }

    private void dispatchShardSafely(String shard, Collection<String> shardKeys) {
      if (shardFailure != null) {
        return;
      }
      try {
        dispatchShard(shard, shardKeys);
      } catch (RuntimeException failure) {
        // Keep the all-or-nothing shape of the returned stage: a shard that refuses synchronously
        // must fail the future instead of escaping to the caller and leaving later shards
        // undispatched; gates already started still release their permits.
        shardFailure = failure;
      }
    }

    private void dispatchShard(String shard, Collection<String> shardKeys) {
      if (!backgroundRefresher.tryAcquirePermit()) {
        for (String key : shardKeys) {
          saturated.put(key, WarmOutcome.SATURATED);
        }
        return;
      }
      boolean releaseScheduled = false;
      try {
        Map<String, CompletableFuture<LoaderOutcome<VersionedValue>>> shardFlights = singleFlight.loadShardAsync(
          shard,
          shardKeys,
          stamped,
          this::commitLeader
        );
        CompletableFuture<?>[] raw = shardFlights.values().toArray(CompletableFuture[]::new);
        CompletableFuture<Void> gate = CompletableFuture.allOf(raw).whenComplete((ignored, error) ->
          backgroundRefresher.releasePermit()
        );
        releaseScheduled = true;
        flights.putAll(shardFlights);
        shardGates.add(gate);
      } catch (RuntimeException | Error failure) {
        if (!releaseScheduled) {
          backgroundRefresher.releasePermit();
        }
        throw failure;
      }
    }

    private void commitLeader(String key, VersionedValue value) {
      // The leader runs the commit for this key, whatever the verdict: a write the version guard
      // refuses must report SUPERSEDED rather than looking like a follower observing another
      // write's resident and reporting STORED.
      if (!admitsBatchValue(loader, key, value.value())) {
        leaderOutcomes.put(key, WarmOutcome.DECLINED);
        return;
      }
      Ttl ttl = ttlResolver.apply(key);
      leaderOutcomes.put(key, storeWarm(key, value, ttl.hardTtlMs(), ttl.softTtlMs()));
    }

    private CompletionStage<Map<String, WarmOutcome>> awaitOutcomes() {
      RuntimeException failure = shardFailure;
      CompletableFuture<Void> allDone = combineGates();
      if (failure != null) {
        CompletableFuture<Map<String, WarmOutcome>> failed = new CompletableFuture<>();
        if (allDone == null) {
          failed.completeExceptionally(failure);
        } else {
          var unused = allDone.whenComplete((ignored, error) -> failed.completeExceptionally(failure));
        }
        return failed;
      }
      if (allDone == null) {
        return CompletableFuture.completedStage(assembleOutcomes());
      }
      return allDone.thenApply(ignored -> assembleOutcomes());
    }

    private @Nullable CompletableFuture<Void> combineGates() {
      if (shardGates.isEmpty()) {
        return null;
      }
      return shardGates.size() == 1
        ? shardGates.get(0)
        : CompletableFuture.allOf(shardGates.toArray(CompletableFuture[]::new));
    }

    private Map<String, WarmOutcome> assembleOutcomes() {
      Map<String, WarmOutcome> outcomes = new LinkedHashMap<>(CollectionSizing.capacity(keys.size()));
      for (String key : keys) {
        WarmOutcome fixed = immediate.get(key);
        if (fixed != null) {
          outcomes.put(key, fixed);
          continue;
        }
        WarmOutcome refused = saturated.get(key);
        if (refused != null) {
          outcomes.put(key, refused);
          continue;
        }
        CompletableFuture<LoaderOutcome<VersionedValue>> flight = Objects.requireNonNull(flights.get(key), key);
        outcomes.put(key, warmOutcome(key, flight.join(), leaderOutcomes.get(key)));
      }
      return Collections.unmodifiableMap(outcomes);
    }
  }

  /**
   * Consumer receiving one contiguous chunk of keys paired with the chunk's base version stamp
   * (where index {@code i} owns stamp {@code base + i}).
   */
  @FunctionalInterface
  private interface BlockSink {
    /**
     * Processes one stamped chunk of keys.
     *
     * @param blockKeys the keys in this chunk
     * @param base      the base stamp for index {@code 0}
     */
    void accept(List<String> blockKeys, long base);
  }
}
