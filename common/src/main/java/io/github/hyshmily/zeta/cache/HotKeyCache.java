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
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.cachesupport.TransactionSupport;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoadStatus;
import io.github.hyshmily.zeta.cache.cachesupport.loader.LoaderOutcome;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.policy.StalePolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryMutations;
import io.github.hyshmily.zeta.cache.cachesupport.raw.ReadContext;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.exception.ZetaSuppressedException;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.model.ZetaCacheStats;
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
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.LongAdder;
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
 * keys and resolve TTL overrides before entering this class, so all methods assume non-null,
 * non-blank keys.
 */
@Slf4j
@Internal
public class HotKeyCache {

  /** Underlying L1 Caffeine table storing {@link CacheEntry} values. */
  private final Cache<String, CacheEntry> caffeineCache;

  /** Executor managing soft-refresh and hard-renewal background tasks. */
  private final BackgroundRefresher backgroundRefresher;

  /** Entry draft factory and TOCTOU invalidation guards. */
  private final EntryLifecycle entryLifecycle;

  /** Shared read-path access counter feeding local detection and worker reporting. */
  private final AccessCounter accessCounter;

  /** Sync-plane send outlet for deferred REFRESH and immediate INVALIDATE messages. */
  private final BroadcastBuffer broadcastBuffer;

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

  /** Optional local renewal scheduler installed after construction; {@code null} disables warming. */
  private volatile @Nullable WarmScheduler warmScheduler;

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
   */
  public HotKeyCache(
    Cache<String, CacheEntry> caffeineCache,
    SingleFlight singleFlight,
    EntryLifecycle entryLifecycle,
    BackgroundRefresher backgroundRefresher,
    AccessCounter accessCounter,
    BroadcastBuffer broadcastBuffer,
    StampClock stampClock
  ) {
    this.caffeineCache = caffeineCache;
    this.singleFlight = singleFlight;
    this.entryLifecycle = entryLifecycle;
    this.backgroundRefresher = backgroundRefresher;
    this.accessCounter = accessCounter;
    this.broadcastBuffer = broadcastBuffer;
    this.stampClock = stampClock;
    this.ttlPolicy = entryLifecycle.ttlPolicy();
  }

  /**
   * Installs or clears the local background renewal scheduler after construction.
   *
   * @param warmScheduler the scheduler receiving newly stored entries, or {@code null} to disable
   */
  public void setWarmScheduler(@Nullable WarmScheduler warmScheduler) {
    this.warmScheduler = warmScheduler;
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
   * @param cacheKey the validated physical key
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
   * @param keyCounts validated map from physical key to positive access count
   * @param mode      the detection/reporting pipeline selection
   */
  public void recordAccess(Map<String, Long> keyCounts, Zeta.TagMode mode) {
    accessCounter.recordAll(keyCounts, mode);
  }

  /**
   * Looks up a cached value without invoking loaders, SingleFlight, request stats, or access
   * counting. Logically expired entries are evicted as a side effect.
   *
   * @param cacheKey the physical key to inspect
   * @param <T>      the expected value type
   * @return the resident value, or {@code null} on a miss or logical expiry
   */
  public <T> @Nullable T peek(String cacheKey) {
    return unwrap(peekEntry(cacheKey));
  }

  /**
   * Serves a fresh L1 hit: the loader-free hit branch of
   * {@link #get(String, CacheLoader, GetPolicy)}, with no read context, no TTL evaluation, no load
   * and no refresh.
   *
   * <p>The value is returned only when the entry is resident and neither hard- nor soft-expired, so
   * a caller that would have to build per-invocation state for the loader can skip it entirely. The
   * access is counted as a request hit and recorded for detection exactly as {@code get} records a
   * hit: a probe that stayed silent would make every hit of a genuinely hot key invisible to
   * detection. {@link #peek(String)} is the stats-quiet counterpart.
   *
   * <p>A {@code null} answer means the caller must take the full read path: the miss count and the
   * stale-while-revalidate arming belong to that follow-up, not to the probe.
   *
   * @param cacheKey the physical key to retrieve
   * @param <T>      the expected value type
   * @return the fresh value, or {@code null} when the caller must take the full read path
   */
  public <T> @Nullable T getIfFresh(String cacheKey) {
    CacheEntry entry = caffeineCache.getIfPresent(cacheKey);
    if (entry == null) {
      return null;
    }

    long now = TimeSource.monotonicMillis();
    CacheEntry live = entryLifecycle.evictIfExpired(cacheKey, entry, now);
    if (live == null || ttlPolicy.isSoftExpired(live, now)) {
      return null;
    }

    T value = unwrap(live);
    if (value == null) {
      return null;
    }

    requestHits.increment();
    accessCounter.record(cacheKey, true);
    return value;
  }

  /**
   * Retrieves a value using a plain {@link Supplier} on misses, admitting every non-null result.
   *
   * <p>TTL suppliers in {@code options} are evaluated lazily only on misses or soft refreshes,
   * never on plain hits. {@code null} results are never cached.
   *
   * @param cacheKey the physical key to retrieve
   * @param reader   the miss supplier, or {@code null} for a cache-only read
   * @param options  per-invocation read policy and lazy TTL suppliers
   * @param <T>      the expected value type
   * @return the cached or loaded value, or {@code null} on a miss
   */
  public <T> @Nullable T get(String cacheKey, @Nullable Supplier<T> reader, GetPolicy options) {
    return readThrough(cacheKey, reader, null, options);
  }

  /**
   * Retrieves a value using a typed {@link CacheLoader}, honoring {@link CacheLoader#isCacheable}
   * on foreground misses and invoking {@link CacheLoader#reload} on background soft refreshes.
   *
   * @param cacheKey the physical key to retrieve
   * @param loader   the typed loader for misses and refreshes
   * @param options  per-invocation read policy and lazy TTL suppliers
   * @param <T>      the expected value type
   * @return the cached or loaded value, or {@code null} on a miss
   */
  public <T> @Nullable T get(String cacheKey, CacheLoader<String, T> loader, GetPolicy options) {
    return readThrough(cacheKey, null, loader, options);
  }

  /**
   * Batch variant of {@link #get(String, Supplier, GetPolicy)}: serves hits without evaluating a
   * TTL supplier, and loads all distinct misses concurrently through SingleFlight.
   *
   * <p>One {@link ReadContext} is built on the first soft-expired hit or the first miss and shared
   * for the rest of the call, so a batch of pure hits evaluates no supplier and allocates no
   * context.
   *
   * @param cacheKeys the validated physical keys
   * @param reader    the per-key loader function, or {@code null} for a cache-only read
   * @param options   shared per-invocation options
   * @param <T>       the expected value type
   * @return map of found or loaded keys to values; missing keys are omitted
   */
  public <T> Map<String, T> get(
    List<String> cacheKeys,
    @Nullable Function<? super String, ? extends T> reader,
    GetPolicy options
  ) {
    if (cacheKeys.isEmpty()) {
      return Map.of();
    }
    Map<String, T> results = new LinkedHashMap<>(CollectionSizing.capacity(cacheKeys.size()));
    Set<String> seen = new HashSet<>(CollectionSizing.capacity(cacheKeys.size()));
    StalePolicy stalePolicy = StalePolicy.orDefault(options.stalePolicy());
    long now = TimeSource.monotonicMillis();
    List<String> misses = null;
    ReadContext ctx = null;

    for (String key : cacheKeys) {
      if (!seen.add(key)) {
        continue;
      }

      CacheEntry entry = caffeineCache.getIfPresent(key);
      CacheEntry live = entry != null ? entryLifecycle.evictIfExpired(key, entry, now) : null;
      if (live != null) {
        boolean softExpired = ttlPolicy.isSoftExpired(live, now);
        if (!(softExpired && stalePolicy == StalePolicy.REVALIDATE)) {
          T value = unwrap(live);
          if (value != null) {
            requestHits.increment();
            accessCounter.record(key, options.report());
            if (
              softExpired &&
              stalePolicy == StalePolicy.SOFT_REFRESH &&
              reader != null &&
              !backgroundRefresher.isRefreshing(key)
            ) {
              if (ctx == null) {
                ctx = ReadContext.of(reader::apply, options);
              }
              refreshSoftExpire(key, live, ctx, now);
            }
            results.put(key, value);
            continue;
          }
        }
      }
      requestMisses.increment();
      if (misses == null) {
        misses = new ArrayList<>(cacheKeys.size());
      }
      misses.add(key);
    }

    if (misses == null) {
      return results;
    }
    if (reader != null && ctx == null) {
      ctx = ReadContext.of(reader::apply, options);
    }
    loadAndCache(misses, ctx, options.report(), results);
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
   * {@link BackgroundRefresher#tryAcquirePermit()} with soft refreshes and renewals: without that,
   * a reconnect snapshot of a few thousand HOT keys submitted one prewarm each and filled the
   * shared interruptible load pool, starving the foreground reads the pool exists for. A refused
   * permit answers {@link WarmOutcome#SATURATED} without allocating a flight.
   *
   * <p><b>A prewarm never arms keep-warm.</b> The landing store is not offered to the renewal
   * scheduler: a caller that wants a resident renewed calls {@code HotKeyContext.armKeepWarm()}.
   * The durations are resolved by the caller; this method assumes a positive hard TTL and a soft TTL
   * of {@code 0} (disabled) or positive.
   *
   * @param key     the physical key to warm
   * @param loader  the background cache loader
   * @param hardTtl the namespace's resolved hard TTL in milliseconds
   * @param softTtl the namespace's resolved soft TTL in milliseconds
   * @return a future completing with the terminal outcome; refusals complete immediately
   */
  public CompletionStage<WarmOutcome> warmAsync(
    String key,
    CacheLoader<String, Object> loader,
    long hardTtl,
    long softTtl
  ) {
    CacheEntry live = caffeineCache.policy().getIfPresentQuietly(key);
    if (ttlPolicy.isLive(live)) {
      return WarmOutcome.ALREADY_RESIDENT.stage();
    }
    if (!backgroundRefresher.tryAcquirePermit()) {
      return WarmOutcome.SATURATED.stage();
    }
    // The reader only loads and stamps; admission belongs to the leader commit. A foreground read
    // may join this flight as a follower, and a value the loader declines to cache must still be
    // served to it — folding that refusal into a null reader result would hand every waiter null
    // and charge an isCacheable failure to the data source on the breaker.
    Supplier<VersionedValue> reader = () -> {
      long stamp = nextStamp();
      Object loaded = loader.reload(key);
      return loaded == null ? null : new VersionedValue(loaded, stamp);
    };
    boolean[] declined = { false };
    boolean[] stored = { false };
    CompletableFuture<LoaderOutcome<VersionedValue>> flight;
    try {
      flight = singleFlight.loadAsync(key, reader, value -> {
        boolean cacheable = admitsValue(loader, key, value.value());
        declined[0] = !cacheable;
        if (cacheable) {
          stored[0] = loadCacheEntry(key, hardTtl, softTtl, value, null);
        }
      });
    } catch (RuntimeException | Error failure) {
      // Nothing was submitted, so the permit must not stay checked out: the limiter is shared.
      backgroundRefresher.releasePermit();
      throw failure;
    }
    return flight
      .whenComplete((outcome, error) -> backgroundRefresher.releasePermit())
      .thenApply(outcome -> warmOutcome(key, outcome, declined[0], stored[0]));
  }

  /**
   * Reloads the resident entry through {@code loader} and re-arms both declared windows, mapping
   * the internal {@link BackgroundRefresher.RenewOutcome} onto the public {@link WarmOutcome} so a
   * caller never sees a background-plane type.
   *
   * @param key    the physical key to renew
   * @param loader the namespace's loader
   * @return a future completing with the terminal outcome
   */
  public CompletionStage<WarmOutcome> renewAsync(String key, CacheLoader<String, Object> loader) {
    return backgroundRefresher
      .renewHard(key, VersionedValue.stampedReload(key, loader, stampClock), loader::isCacheable)
      .thenApply(HotKeyCache::renewOutcome);
  }

  /**
   * Classifies one prewarm flight. A loaded value counts as {@link WarmOutcome#STORED} when a live
   * entry is resident afterwards — this call's own write, or the leader's when this call merely
   * followed — so a follower does not report a refusal for a write that did land.
   */
  private WarmOutcome warmOutcome(String key, LoaderOutcome<VersionedValue> outcome, boolean declined, boolean stored) {
    return switch (outcome.status()) {
      case LOADED -> {
        CacheEntry resident = caffeineCache.policy().getIfPresentQuietly(key);
        if (ttlPolicy.isLive(resident)) {
          yield WarmOutcome.STORED;
        }
        yield declined ? WarmOutcome.DECLINED : stored ? WarmOutcome.STORED : WarmOutcome.SUPERSEDED;
      }
      case SOURCE_EMPTY -> WarmOutcome.EMPTY;
      case SUPPRESSED_BREAKER -> WarmOutcome.BREAKER_OPEN;
      case SUPPRESSED_TIMEOUT -> WarmOutcome.TIMEOUT;
      case SUPPRESSED_EXECUTOR -> WarmOutcome.SATURATED;
      case FAILED -> WarmOutcome.FAILED;
    };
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
      return failed.cause() instanceof java.util.concurrent.TimeoutException ? WarmOutcome.TIMEOUT : WarmOutcome.FAILED;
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
   * Writes a value locally and tells peers to drop their copy of the key.
   *
   * <p>The peer message carries no value: each peer removes the key at this write's
   * {@code dataVersion} and reloads it through its own loader on the next read.
   *
   * @param cacheKey  the physical key to write
   * @param value     the non-null value to store
   * @param hardTtlMs the hard TTL override ({@code <= 0} inherits configured default)
   * @param softTtlMs the soft TTL override ({@code 0} inherits default, {@code < 0} disables)
   */
  public void putThrough(String cacheKey, Object value, long hardTtlMs, long softTtlMs) {
    put(cacheKey, value, hardTtlMs, softTtlMs, true);
  }

  /**
   * Writes a value into the local L1 table without broadcasting to peers.
   *
   * @param cacheKey  the physical key to write
   * @param value     the non-null value to store
   * @param hardTtlMs the hard TTL override ({@code <= 0} inherits configured default)
   * @param softTtlMs the soft TTL override ({@code 0} inherits default, {@code < 0} disables)
   */
  public void putLocal(String cacheKey, Object value, long hardTtlMs, long softTtlMs) {
    put(cacheKey, value, hardTtlMs, softTtlMs, false);
  }

  /**
   * Writes a batch of key-value pairs under one transaction boundary using contiguous stamp blocks.
   *
   * <p>With {@code sync}, each stamp block whose writes landed is announced to peers as one
   * value-less {@code INVALIDATE_BATCH} frame; peers drop those keys and reload them on demand.
   *
   * @param entries   the validated key-to-value map
   * @param hardTtlMs the hard TTL override
   * @param softTtlMs the soft TTL override
   * @param sync      {@code true} to announce every applied entry to peers
   */
  public void putAll(Map<String, ?> entries, long hardTtlMs, long softTtlMs, boolean sync) {
    // A deferred write must not observe later mutations of the caller's map, but the snapshot has to
    // keep the caller's insertion order: Map.copyOf returns an ImmutableCollections.MapN whose salt
    // hash order reshuffles a batch the facade built as an ordered map on purpose.
    Map<String, ?> snapshot = TransactionSupport.isDeferred(false) ? new LinkedHashMap<>(entries) : entries;
    TransactionSupport.run(false, () -> executePutAll(snapshot, hardTtlMs, softTtlMs, sync));
  }

  /**
   * Refreshes an entry's value from a caller {@link Supplier} while preserving the resident's
   * declared hard and soft TTLs.
   *
   * @param cacheKey the physical key to refresh
   * @param reader   the value supplier
   * @param sync     {@code true} to broadcast the refreshed value to peers
   * @param <V>      the value type
   */
  public <V> void refresh(String cacheKey, Supplier<V> reader, boolean sync) {
    TransactionSupport.run(false, () -> executeRefreshNow(cacheKey, reader, null, sync));
  }

  /**
   * Refreshes an entry's value via {@link CacheLoader#reload} while preserving the resident's
   * declared hard and soft TTLs and honoring {@link CacheLoader#isCacheable}.
   *
   * @param cacheKey the physical key to refresh
   * @param loader   the typed loader supplying the refreshed value
   * @param sync     {@code true} to broadcast the refreshed value to peers
   * @param <V>      the value type
   */
  public <V> void refresh(String cacheKey, CacheLoader<String, V> loader, boolean sync) {
    TransactionSupport.run(false, () -> executeRefreshNow(cacheKey, null, loader, sync));
  }

  /**
   * Applies an {@link InvalidatePolicy} to a single key: {@code REMOTE} broadcasts only, whereas
   * {@code LOCAL} and {@code BOTH} record a tombstone, remove the L1 entry, drop in-flight dedup,
   * cancel scheduled warming, and optionally broadcast to peers.
   *
   * @param cacheKey the physical key to invalidate
   * @param policy   invalidation scope, transaction timing, and peer-sync policy
   */
  public void invalidate(String cacheKey, InvalidatePolicy policy) {
    TransactionSupport.run(policy.immediate(), () -> {
      long stamp = nextStamp();
      if (policy.scope() != InvalidatePolicy.Scope.REMOTE) {
        dropLocal(cacheKey, stamp);
      }
      if (policy.sync()) {
        broadcastBuffer.invalidate(cacheKey, stamp);
      }
    });
  }

  /**
   * Batch variant of {@link #invalidate(String, InvalidatePolicy)} allocating contiguous stamp
   * blocks per wire chunk under a single transaction boundary.
   *
   * @param cacheKeys the validated physical keys to invalidate
   * @param policy    invalidation scope, transaction timing, and peer-sync policy
   */
  public void invalidate(List<String> cacheKeys, InvalidatePolicy policy) {
    if (cacheKeys.isEmpty()) {
      return;
    }
    // The caller (the facade) hands a freshly allocated list — its own validation pass built it — so
    // a second defensive copy here only duplicates the whole batch on every call.
    TransactionSupport.run(policy.immediate(), () -> executeBatchInvalidate(cacheKeys, policy));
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
   * Clears all keys sharing one physical namespace prefix according to {@code policy} without
   * affecting unrelated namespaces.
   *
   * @param prefix the physical namespace prefix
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
   * @param cacheKeys the physical keys whose in-flight loads must be marked superseded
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
    return raw != null ? (T) raw.getValue() : null;
  }

  /**
   * Probes L1 for {@code key} and evicts it if logically expired, without touching request stats
   * or access counting.
   *
   * @param key the physical key to probe
   * @return the live {@link CacheEntry}, or {@code null}
   */
  private @Nullable CacheEntry peekEntry(String key) {
    CacheEntry entry = caffeineCache.getIfPresent(key);
    if (entry == null) {
      return null;
    }
    return entryLifecycle.evictIfExpired(key, entry, TimeSource.monotonicMillis());
  }

  /**
   * Executes the single-key read-through flow: probes L1, enforces hard expiry, handles soft
   * expiry per {@link StalePolicy}, records stats/accesses, or falls through to SingleFlight.
   *
   * @param key     the physical key
   * @param reader  optional plain supplier
   * @param loader  optional typed loader
   * @param options per-call read options
   * @param <T>     the expected value type
   * @return the served or loaded value, or {@code null}
   */
  private <T> @Nullable T readThrough(
    String key,
    @Nullable Supplier<T> reader,
    @Nullable CacheLoader<String, T> loader,
    GetPolicy options
  ) {
    CacheEntry entry = caffeineCache.getIfPresent(key);
    if (entry != null) {
      long now = TimeSource.monotonicMillis();
      CacheEntry live = entryLifecycle.evictIfExpired(key, entry, now);
      if (live != null) {
        boolean softExpired = ttlPolicy.isSoftExpired(live, now);
        StalePolicy policy = StalePolicy.orDefault(options.stalePolicy());
        if (!(softExpired && policy == StalePolicy.REVALIDATE)) {
          T value = unwrap(live);
          if (value != null) {
            requestHits.increment();
            accessCounter.record(key, options.report());
            if (
              softExpired &&
              policy == StalePolicy.SOFT_REFRESH &&
              (reader != null || loader != null) &&
              !backgroundRefresher.isRefreshing(key)
            ) {
              // The ticket table is the dedup, so a hit while a refresh is already in flight would
              // build a loader, a ReadContext and (for a SpEL TTL) evaluate the expression only to
              // have the trigger refused. The window lasts as long as the source call, which is
              // precisely when every concurrent read of the hot key lands here.
              refreshSoftExpire(key, live, readContext(reader, loader, options), now);
            }
            return value;
          }
        }
      }
    }
    requestMisses.increment();
    return loadAndCache(key, readContext(reader, loader, options));
  }

  /**
   * Constructs a {@link ReadContext} lazily only when a miss or soft refresh requires one.
   *
   * @param reader  optional plain supplier
   * @param loader  optional typed loader
   * @param options per-call read options
   * @param <T>     the value type
   * @return the constructed {@link ReadContext}
   */
  @SuppressWarnings("unchecked")
  private <T> ReadContext readContext(
    @Nullable Supplier<T> reader,
    @Nullable CacheLoader<String, T> loader,
    GetPolicy options
  ) {
    CacheLoader<String, Object> source = null;
    if (loader != null) {
      source = (CacheLoader<String, Object>) loader;
    } else if (reader != null) {
      source = new SupplierLoader(reader);
    }
    return ReadContext.of(source, options);
  }

  /**
   * Re-verifies entry residency and soft expiry before submitting a background soft refresh to
   * {@link #backgroundRefresher}.
   *
   * @param key   the physical key
   * @param entry the stale entry observed on the read path
   * @param ctx   the per-call read context
   * @param now   the per-call clock sample
   */
  private void refreshSoftExpire(String key, CacheEntry entry, ReadContext ctx, long now) {
    CacheLoader<String, Object> source = ctx.loader();
    if (source == null) {
      return;
    }
    CacheEntry current = caffeineCache.policy().getIfPresentQuietly(key);
    if (current == null || (current != entry && !ttlPolicy.isSoftExpired(current, now))) {
      return;
    }
    long softTtl = ttlPolicy.resolveRefreshSoftTtl(current, ctx.softTtlMs());
    backgroundRefresher.triggerBackgroundRefresh(
      key,
      VersionedValue.stampedReload(key, source, stampClock),
      source::isCacheable,
      softTtl
    );
  }

  /**
   * Loads a single cache miss through {@link #singleFlight} (or {@link SingleFlight#loadIsolated}
   * when running caller-affine inside a read-write transaction) and commits the loaded value under
   * the caller's resolved TTLs.
   *
   * <p>The TTL overrides are resolved by the leader's commit, never before the flight: a follower
   * waits for a result it did not produce, and a load that yields no value, is vetoed or is
   * suppressed never creates an entry, so none of them may pay for a SpEL evaluation.
   *
   * @param key the physical key to load
   * @param ctx the per-call read context carrying source, admission rule, and memoized TTLs
   * @param <T> the expected value type
   * @return the loaded or degraded value, or {@code null}
   */
  private <T> @Nullable T loadAndCache(String key, ReadContext ctx) {
    if (!ctx.hasSource()) {
      return resolveNullAnswer(key, ctx.report());
    }
    boolean uncommittedVisible = ctx.callerRunsLoader() && TransactionSupport.isReadWriteTransactionActive();
    return resolveLoaded(key, loadSingle(key, ctx, uncommittedVisible), ctx.report());
  }

  /**
   * Elects, runs and commits one key's load — the single-key path and every key of a caller-affine
   * batch go through here, so the stamping, the transaction isolation rule and the commit callback
   * cannot drift between the two.
   *
   * <p>An isolated load observes the transaction's own uncommitted writes, so it must not store
   * anything: not inline, and not through an afterCommit hook either (the pre-read stamp could
   * outrank a concurrent invalidation registered later in the same transaction).
   *
   * @param key               the physical key to load
   * @param ctx               the call's read context
   * @param uncommittedVisible whether this load must stay isolated from followers and from L1
   * @return the flight's outcome
   */
  private LoaderOutcome<VersionedValue> loadSingle(String key, ReadContext ctx, boolean uncommittedVisible) {
    // Stamped by the load that owns the key: a block reserved before the reads started would
    // outrank an invalidation that landed in between, and that fill would be refused.
    Supplier<VersionedValue> stampedReader = () -> stampedLoad(key, ctx);
    return uncommittedVisible
      ? singleFlight.loadIsolated(key, stampedReader, value -> {})
      : singleFlight.load(key, stampedReader, ctx.callerRunsLoader(), value ->
          loadCacheEntry(key, ctx, value, WarmSignal.READ)
        );
  }

  /**
   * Loads a batch of cache misses concurrently through {@link #singleFlight}, stores loaded values
   * into L1, populates {@code into}, and rethrows the first failure with secondary failures
   * attached as suppressed.
   *
   * @param cacheKeys the missed physical keys
   * @param ctx       the call's read context carrying the source and the lazy TTL supplies, or
   *                  {@code null} when the call carries no source
   * @param report    whether reads feed worker reporting
   * @param into      destination map receiving resolved non-null values
   * @param <T>       the value type
   */
  private <T> void loadAndCache(
    List<String> cacheKeys,
    @Nullable ReadContext ctx,
    boolean report,
    Map<String, T> into
  ) {
    if (ctx == null || !ctx.hasSource()) {
      for (String key : cacheKeys) {
        T value = resolveNullAnswer(key, report);
        if (value != null) {
          into.put(key, value);
        }
      }
      return;
    }

    Map<String, LoaderOutcome<VersionedValue>> loaded;
    if (ctx.callerRunsLoader()) {
      // Caller-affine batch: each key loads on the calling thread so the reader keeps its
      // transaction, security context and MDC. Inside a read-write transaction that load also has
      // to stay isolated — no sharing with a follower and no L1 store.
      boolean uncommittedVisible = TransactionSupport.isReadWriteTransactionActive();
      loaded = new LinkedHashMap<>(CollectionSizing.capacity(cacheKeys.size()));
      for (String key : cacheKeys) {
        loaded.put(key, loadSingle(key, ctx, uncommittedVisible));
      }
    } else {
      loaded = singleFlight.load(
        cacheKeys,
        k -> stampedLoad(k, ctx),
        (k, value) -> loadCacheEntry(k, ctx, value, WarmSignal.READ)
      );
    }

    Throwable failure = null;
    Set<Throwable> attached = null;
    for (String key : cacheKeys) {
      try {
        T value = resolveLoaded(key, loaded.get(key), report);
        if (value != null) {
          into.put(key, value);
        }
      } catch (RuntimeException | Error e) {
        if (failure == null) {
          failure = e;
        } else if (failure != e) {
          if (attached == null) {
            attached = Collections.newSetFromMap(new IdentityHashMap<>());
            attached.add(failure);
          }
          if (attached.add(e)) {
            failure.addSuppressed(e);
          }
        }
      }
    }
    if (failure != null) {
      if (failure instanceof RuntimeException runtime) {
        throw runtime;
      }
      throw (Error) failure;
    }
  }

  /**
   * Resolves a SingleFlight {@link LoaderOutcome} into a return value, degraded stale fallback, or
   * propagated exception.
   *
   * @param key     the physical key whose load completed
   * @param outcome the load outcome, or {@code null}
   * @param report  whether reads feed worker reporting
   * @param <T>     the expected value type
   * @return the servable value, or {@code null}
   */
  @SuppressWarnings("all")
  private <T> @Nullable T resolveLoaded(String key, @Nullable LoaderOutcome<VersionedValue> outcome, boolean report) {
    if (outcome == null) {
      return resolveNullAnswer(key, report);
    }
    return switch (outcome.status()) {
      case LOADED -> {
        VersionedValue value = outcome.value();
        accessCounter.record(key, report);
        yield (T) value.value();
      }
      case SOURCE_EMPTY -> resolveNullAnswer(key, report);
      case SUPPRESSED_BREAKER, SUPPRESSED_TIMEOUT, SUPPRESSED_EXECUTOR -> resolveSuppressed(
        key,
        outcome.status(),
        report
      );
      case FAILED -> resolveFailed(key, outcome.cause(), report);
    };
  }

  /**
   * Handles a suppressed load by serving a hard-valid stale entry if present, or throwing
   * {@link ZetaSuppressedException} so callers can distinguish suppression from empty data.
   *
   * @param key    the physical key
   * @param status the suppression reason
   * @param report whether reads feed worker reporting
   * @param <T>    the expected value type
   * @return the hard-valid stale value
   * @throws ZetaSuppressedException if no hard-valid stale entry exists
   */
  private <T> T resolveSuppressed(String key, LoadStatus status, boolean report) {
    T stale = serveStaleEntry(key, report);
    if (stale != null) {
      log.debug("HotKeyCache load suppressed for key={} (status={}; returning the stale entry)", key, status);
      return stale;
    }
    throw new ZetaSuppressedException(key, status);
  }

  /** Allocates a pre-read stamp and loads one key from {@code ctx}. */
  private @Nullable VersionedValue stampedLoad(String key, ReadContext ctx) {
    long stamp = nextStamp();
    Object loaded = ctx.loadValue(key);
    return loaded == null ? null : new VersionedValue(loaded, stamp);
  }

  /**
   * Handles a reader failure: rethrows {@link Error}, degrades {@link InterruptedException} to a
   * null answer, serves a hard-valid stale entry if the shard breaker is open, and otherwise
   * rethrows unchecked causes or wraps checked causes in {@link CompletionException}.
   *
   * @param key    the physical key
   * @param cause  the failure cause, or {@code null}
   * @param report whether reads feed worker reporting
   * @param <T>    the expected value type
   * @return the degraded answer when fallback applies
   */
  private <T> @Nullable T resolveFailed(String key, @Nullable Throwable cause, boolean report) {
    if (cause instanceof Error err) {
      throw err;
    }
    if (cause instanceof InterruptedException) {
      return resolveNullAnswer(key, report);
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
   * Resolves a load that yielded no value: returns a hard-valid stale entry when the key's circuit
   * breaker is open, or {@code null} otherwise (nulls are never cached).
   *
   * @param key    the physical key
   * @param report whether reads feed worker reporting
   * @param <T>    the expected value type
   * @return a hard-valid stale value when degraded, otherwise {@code null}
   */
  private <T> @Nullable T resolveNullAnswer(String key, boolean report) {
    return singleFlight.isBreakerOpen(key) ? serveStaleEntry(key, report) : null;
  }

  /**
   * Returns a resident entry's value for degraded fallback only if it has not passed hard expiry,
   * evicting logically expired residents and recording a read only when a value is served.
   *
   * @param key    the physical key
   * @param report whether reads feed worker reporting
   * @param <T>    the expected value type
   * @return the stale value, or {@code null} if absent or hard-expired
   */
  private <T> @Nullable T serveStaleEntry(String key, boolean report) {
    CacheEntry stale = caffeineCache.policy().getIfPresentQuietly(key);
    if (stale == null) {
      return null;
    }
    CacheEntry resident = entryLifecycle.evictIfExpired(key, stale, TimeSource.monotonicMillis());
    if (resident == null) {
      return null;
    }
    T value = unwrap(resident);
    if (value == null) {
      return null;
    }
    accessCounter.record(key, report);
    return value;
  }

  /**
   * Executes a single local or synced write inside {@link TransactionSupport}.
   *
   * @param key       the physical key
   * @param value     the value to store
   * @param hardTtlMs hard TTL override
   * @param softTtlMs soft TTL override
   * @param sync      {@code true} to invalidate the key on peers after applying it locally
   */
  private void put(String key, Object value, long hardTtlMs, long softTtlMs, boolean sync) {
    TransactionSupport.run(false, () -> {
      long effectiveHardTtl = ttlPolicy.resolveHardTtl(hardTtlMs);
      long effectiveSoftTtl = ttlPolicy.resolveSoftTtl(softTtlMs);
      long stamp = nextStamp();
      if (applyWrite(key, value, stamp, effectiveHardTtl, effectiveSoftTtl) != null && sync) {
        broadcastBuffer.invalidate(key, stamp);
      }
    });
  }

  /**
   * Applies a batch write using contiguous stamp blocks per {@link StampClock#MAX_ATOMIC_RANGE}.
   *
   * @param entries   the key-to-value map
   * @param hardTtlMs hard TTL override
   * @param softTtlMs soft TTL override
   * @param sync      {@code true} to announce each applied block to peers
   */
  private void executePutAll(Map<String, ?> entries, long hardTtlMs, long softTtlMs, boolean sync) {
    long effectiveHard = ttlPolicy.resolveHardTtl(hardTtlMs);
    long effectiveSoft = ttlPolicy.resolveSoftTtl(softTtlMs);
    var iterator = entries.entrySet().iterator();
    int remaining = entries.size();

    while (iterator.hasNext()) {
      // Same chunk as every other wire-bound batch: one stamp block never exceeds what a single
      // frame may carry, so the sender does not have to split the list again downstream.
      int blockSize = Math.min(Math.max(1, remaining), Math.min(SyncEntry.MAX_BATCH_ENTRIES, StampClock.MAX_ATOMIC_RANGE));
      long base = stampClock.nextStamps(blockSize);
      // One control frame per block replaces a value broadcast per key.
      List<SyncEntry> invalidations = sync ? new ArrayList<>(blockSize) : null;
      int applied = 0;

      while (applied < blockSize && iterator.hasNext()) {
        Map.Entry<String, ?> entry = iterator.next();
        long stamp = base + applied;
        if (
          applyWrite(entry.getKey(), entry.getValue(), stamp, effectiveHard, effectiveSoft) != null &&
          invalidations != null
        ) {
          invalidations.add(new SyncEntry(entry.getKey(), stamp));
        }
        applied++;
      }
      if (invalidations != null && !invalidations.isEmpty()) {
        broadcastBuffer.invalidateBatch(invalidations);
      }
      remaining -= applied;
    }
  }

  /**
   * Executes an immediate refresh: allocates a pre-load stamp, probes existing TTL declarations,
   * reloads the value, checks cacheability, and applies the result under the resident's lifetimes.
   *
   * @param key    the physical key to refresh
   * @param reader optional plain supplier
   * @param loader optional typed loader
   * @param sync   {@code true} to broadcast a REFRESH hint after applying the value
   * @param <V>    the value type
   */
  @SuppressWarnings("all")
  private <V> void executeRefreshNow(
    String key,
    @Nullable Supplier<V> reader,
    @Nullable CacheLoader<String, V> loader,
    boolean sync
  ) {
    long stamp = nextStamp();
    CacheEntry sampled = caffeineCache.policy().getIfPresentQuietly(key);
    CacheEntry sampledLive = ttlPolicy.isLive(sampled) ? sampled : null;
    // Fallbacks only: a resident installed while the load is in I/O owns the write and its own TTL
    // must win. Reading the live resident again inside the bin lock is what closes that gap.
    long fallbackHardTtlMs = sampledLive != null ? sampledLive.getHardTtlMs() : ttlPolicy.effectiveHardTtlMs();
    long fallbackSoftTtlMs = sampledLive != null ? sampledLive.getSoftTtlMs() : ttlPolicy.effectiveSoftTtlMs();

    V value = loader != null ? loader.reload(key) : reader.get();

    if (value == null) {
      log.debug("refresh loader returned null for key={}, refresh skipped (L1 keeps current entry)", key);
      return;
    }
    if (loader != null && !loader.isCacheable(value)) {
      log.debug("refresh loader declined cacheability for key={}, refresh skipped (L1 keeps current entry)", key);
      return;
    }
    if (applyRefreshWrite(key, value, stamp, fallbackHardTtlMs, fallbackSoftTtlMs) != null && sync) {
      // A REFRESH hint, not a value: peers reload the same key through their own loader.
      //
      // The guard runs at flush time, and it also asks whether this stamp is still the newest fact:
      // a write that landed after the refresh sampled its version has already sent its own
      // INVALIDATE, and a tombstone check alone answers true for it (a put writes no tombstone), so
      // the stale REFRESH would be broadcast after the newer write and make peers reload the old
      // value back. A resident at a version above this stamp is exactly that case.
      broadcastBuffer.record(key, stamp, version -> {
        if (entryLifecycle.staleAgainstInvalidation(key, version)) {
          return false;
        }
        CacheEntry current = caffeineCache.policy().getIfPresentQuietly(key);
        return current == null || current.getDataVersion() <= version;
      });
    }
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
   * @param key     the physical key
   * @param value   the value to store
   * @param stamp   the pre-allocated data version stamp
   * @param hardTtl resolved hard TTL in milliseconds
   * @param softTtl resolved soft TTL in milliseconds
   * @return the applied entry, or {@code null} when the version guard refused the write
   */
  private @Nullable CacheEntry applyWrite(String key, Object value, long stamp, long hardTtl, long softTtl) {
    return finishWrite(
      key,
      EntryMutations.apply(caffeineCache, key, entry -> entryForWrite(key, entry, value, stamp, hardTtl, softTtl))
    );
  }

  /**
   * Applies a refresh under the TTLs of the resident that is live <em>at write time</em>.
   *
   * <p>Re-reads the live resident inside the bin lock because blocking I/O precedes this write and a
   * concurrent writer may install a custom TTL while the loader runs; when no live resident remains,
   * the pre-load sample is the fallback (design decisions: expiry and refresh).
   *
   * @param key          the physical key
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
    return finishWrite(
      key,
      EntryMutations.apply(caffeineCache, key, entry -> {
        CacheEntry live = ttlPolicy.isLive(entry) ? entry : null;
        long hardTtl = live != null ? live.getHardTtlMs() : fallbackHard;
        long softTtl = live != null ? live.getSoftTtlMs() : fallbackSoft;
        return entryForWrite(key, entry, value, stamp, hardTtl, softTtl);
      })
    );
  }

  /**
   * Retires the key's in-flight flight, marks any ticket already reloading this key as superseded,
   * and offers a landed write to {@link #warmScheduler}.
   *
   * <p>The superseded mark is what keeps a slow renewal from resurrecting the value this write just
   * replaced: a renewal that reserved the previous entry can outlive a short-TTL write, find the key
   * absent, and rebuild it from its own pre-write snapshot.
   */
  private @Nullable CacheEntry finishWrite(String key, EntryMutations.Applied applied) {
    CacheEntry stored = applied.changed() ? applied.current() : null;
    if (stored != null) {
      singleFlight.invalidate(key);
      backgroundRefresher.markSuperseded(key);
      offerWarm(key, stored, WarmSignal.WRITE);
    }
    return stored;
  }

  /**
   * Commits a freshly loaded {@link VersionedValue} whose TTLs are still unresolved, then offers the
   * applied entry to {@link #warmScheduler}.
   *
   * <p>Admission comes first: a value the loader vetoes creates no entry, so the caller's TTL
   * declarations — which may be SpEL — are never evaluated for it. Both deadlines are resolved
   * outside the L1 compute below, so a TTL failure leaves the resident entry untouched.
   *
   * @param key    the physical key
   * @param ctx    the read context supplying loader admission and the lazy TTL overrides
   * @param loaded the loaded value paired with its pre-read stamp
   * @param signal reason for the store forwarded to {@link #warmScheduler}
   */
  private void loadCacheEntry(String key, ReadContext ctx, VersionedValue loaded, WarmSignal signal) {
    if (!ctx.admits(loaded.value())) {
      return;
    }
    loadCacheEntry(
      key,
      ttlPolicy.resolveHardTtl(ctx.hardTtlMs()),
      ttlPolicy.resolveSoftTtl(ctx.softTtlMs()),
      loaded,
      signal
    );
  }

  /**
   * Commits a freshly loaded {@link VersionedValue} under resolved TTLs, then offers the applied
   * entry to {@link #warmScheduler}.
   *
   * <p>The write happens on the thread that produced the load. A load whose value may include the
   * caller's own uncommitted writes never reaches this method with a value to store, so the stamp
   * carried here is always a committed-data stamp and must not wait for an {@code afterCommit} hook:
   * the leader may run on the dedup pool, where no transaction context exists, and a deferred
   * pre-read stamp could outrank an invalidation registered later in the same transaction.
   *
   * @param key     the physical key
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
    EntryMutations.Applied applied = EntryMutations.apply(caffeineCache, key, entry ->
      entryForWrite(key, entry, loaded.value(), loaded.dataVersion(), hardTtl, softTtl)
    );

    CacheEntry stored = applied.changed() ? applied.current() : null;
    if (stored == null) {
      return false;
    }
    if (signal != null) {
      offerWarm(key, stored, signal);
    }
    return true;
  }

  /**
   * Applies the shared admission rule to a loaded value, converting a throwing
   * {@link CacheLoader#isCacheable} into a refusal: a broken predicate must not write an
   * uncacheable value, and it must not escape as a load failure either.
   */
  private boolean admitsValue(CacheLoader<String, Object> loader, String key, Object value) {
    try {
      return loader.isCacheable(value);
    } catch (Exception e) {
      log.warn("CacheLoader.isCacheable failed for key={}, treating the value as declined", key, e);
      return false;
    }
  }

  /**
   * Applies the shared L1 write-admission guard and builds a new {@link CacheEntry} if admitted,
   * otherwise returns {@code entry} unchanged.
   *
   * <p>An equal stamp does not apply — the same rule the peer receiver uses
   * ({@link VersionGuard#shouldSkipValueWrite}) — so two nodes colliding on a stamp never keep
   * divergent values for one key (design decisions: review hardening).
   *
   * @param key     the physical key
   * @param entry   the current resident entry, or {@code null}
   * @param value   the value to store
   * @param stamp   the incoming data version stamp
   * @param hardTtl resolved hard TTL in milliseconds
   * @param softTtl resolved soft TTL in milliseconds
   * @return the newly built entry, or {@code entry} unchanged when refused
   */
  private @Nullable CacheEntry entryForWrite(
    String key,
    @Nullable CacheEntry entry,
    Object value,
    long stamp,
    long hardTtl,
    long softTtl
  ) {
    long now = TimeSource.monotonicMillis();
    if (writeRefused(key, entry, stamp, now)) {
      return entry;
    }
    return entryLifecycle.writeValue(value, stamp, hardTtl, softTtl);
  }

  /**
   * Determines whether an L1 write at {@code stamp} is superseded by an applied invalidation/clear
   * watermark or by a non-expired resident entry carrying an equal or higher stamp.
   *
   * @param key   the physical key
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
   * Performs the local invalidation sequence: records the tombstone watermark, invalidates
   * SingleFlight, then removes the entry at or below {@code stamp} from L1 and cancels any
   * scheduled renewal.
   *
   * <p>A resident entry with a newer data version survived a concurrent write and is kept: the
   * tombstone makes that write lose the next version comparison, not this one.
   *
   * @param key   the physical key
   * @param stamp the invalidation stamp
   */
  private void dropLocal(String key, long stamp) {
    entryLifecycle.recordInvalidation(key, stamp);
    singleFlight.invalidate(key);
    CacheEntry remaining = caffeineCache
      .asMap()
      .computeIfPresent(key, (k, entry) -> entry.getDataVersion() > stamp ? entry : null);
    if (remaining == null) {
      cancelWarm(key, stamp);
    }
  }

  /**
   * Executes batch invalidation in wire-sized contiguous stamp chunks.
   *
   * @param keys   the validated physical keys
   * @param policy the invalidation policy
   */
  private void executeBatchInvalidate(List<String> keys, InvalidatePolicy policy) {
    boolean remoteOnly = policy.scope() == InvalidatePolicy.Scope.REMOTE;
    boolean broadcast = policy.sync();
    forEachStampBlock(keys, (blockKeys, base) -> {
      List<SyncEntry> entries = broadcast ? new ArrayList<>(blockKeys.size()) : null;
      for (int i = 0; i < blockKeys.size(); i++) {
        String key = blockKeys.get(i);
        long stamp = base + i;
        if (!remoteOnly) {
          dropLocal(key, stamp);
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
   * @param prefix {@code null} for a table-wide clear, or the physical namespace prefix
   * @param policy the invalidation policy
   * @return the allocated clear stamp, or {@code -1} when deferred or remote-only
   */
  private long doClear(@Nullable String prefix, InvalidatePolicy policy) {
    if (TransactionSupport.isDeferred(policy.immediate())) {
      TransactionSupport.run(false, () -> clearNow(prefix, policy));
      return -1L;
    }
    return clearNow(prefix, policy);
  }

  /**
   * Executes an immediate table-wide or prefix-scoped clear: records the watermark, invalidates
   * matching in-flight loads, sweeps matching L1 entries at or below the stamp, and broadcasts.
   *
   * @param prefix {@code null} for a table-wide clear, or the physical namespace prefix
   * @param policy the invalidation policy
   * @return the allocated clear stamp, or {@code -1} for a remote-only clear
   */
  private long clearNow(@Nullable String prefix, InvalidatePolicy policy) {
    long clearStamp = nextStamp();
    if (policy.scope() == InvalidatePolicy.Scope.REMOTE) {
      broadcastClear(prefix, clearStamp);
      return -1L;
    }

    if (prefix == null) {
      entryLifecycle.recordClear(clearStamp);
      singleFlight.invalidateAll();
    } else {
      entryLifecycle.recordPrefixClear(prefix, clearStamp);
      singleFlight.invalidatePrefix(prefix);
    }

    sweep(prefix, clearStamp);
    if (policy.sync()) {
      broadcastClear(prefix, clearStamp);
    }
    return clearStamp;
  }

  /**
   * Broadcasts either a table-wide or prefix-scoped clear message via {@link #broadcastBuffer}.
   *
   * @param prefix     {@code null} for a table-wide clear, or the physical namespace prefix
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
   * @param prefix         {@code null} for all keys, or the physical prefix to match
   * @param versionCeiling entries with {@code dataVersion <= versionCeiling} are removed
   */
  private void sweep(@Nullable String prefix, long versionCeiling) {
    for (Map.Entry<String, CacheEntry> candidate : caffeineCache.asMap().entrySet()) {
      if (candidate.getValue().getDataVersion() > versionCeiling) {
        continue;
      }
      if (prefix != null && !candidate.getKey().startsWith(prefix)) {
        continue;
      }

      CacheEntry remaining = caffeineCache
        .asMap()
        .computeIfPresent(candidate.getKey(), (key, entry) -> entry.getDataVersion() > versionCeiling ? entry : null);
      if (remaining == null) {
        cancelWarm(candidate.getKey(), versionCeiling);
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
   * Splits {@code keys} into chunks bounded by both {@code chunkSize} and
   * {@link StampClock#MAX_ATOMIC_RANGE}, reserving one contiguous stamp range per chunk.
   *
   * @param keys the keys to process in order
   * @param sink consumer receiving each chunk's keys and base stamp
   */
  private void forEachStampBlock(List<String> keys, BlockSink sink) {
    int blockSize = Math.min(SyncEntry.MAX_BATCH_ENTRIES, StampClock.MAX_ATOMIC_RANGE);
    for (int start = 0; start < keys.size(); start += blockSize) {
      int end = Math.min(keys.size(), start + blockSize);
      List<String> blockKeys = keys.subList(start, end);
      long base = stampClock.nextStamps(blockKeys.size());
      sink.accept(blockKeys, base);
    }
  }

  /**
   * Offers a newly stored entry to {@link #warmScheduler} when warming is enabled.
   *
   * @param key    the stored physical key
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
   * @param key            the removed physical key
   * @param versionCeiling the highest data version this removal covers
   */
  private void cancelWarm(String key, long versionCeiling) {
    WarmScheduler scheduler = warmScheduler;
    if (scheduler != null) {
      scheduler.cancel(key, versionCeiling);
    }
  }

  /**
   * Foreground-only {@link CacheLoader} adapter wrapping a caller's one-shot {@link Supplier}.
   */
  private record SupplierLoader(Supplier<?> reader) implements CacheLoader<String, Object> {
    /**
     * Invokes the wrapped supplier to produce a value for the foreground miss.
     *
     * @param key ignored because the supplier is already bound to its key
     * @return the supplied value, or {@code null}
     */
    @Override
    public @Nullable Object load(String key) {
      return reader.get();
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
