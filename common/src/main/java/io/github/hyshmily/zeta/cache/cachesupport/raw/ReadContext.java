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
package io.github.hyshmily.zeta.cache.cachesupport.raw;

import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy;
import io.github.hyshmily.zeta.util.Internal;
import java.util.function.LongSupplier;
import org.jspecify.annotations.Nullable;

/**
 * Per-call read context for the options-based read paths: the resolved
 * {@link GetPolicy} knobs plus the derived {@code report} flag and
 * the lazily memoized TTL overrides.
 *
 * <p>
 * The TTL suppliers are memoized on first use so the documented
 * at-most-once-per-call contract of {@link GetPolicy} holds structurally,
 * even when several {@link HotKeyCache} methods consume the same override
 * within one call (the SOFT_REFRESH branch reads the override once for the
 * background refresh and once for the entry build). The memo state is two
 * primitive fields, so a call that never consumes a TTL — a plain hit, per the
 * {@link GetPolicy} contract — allocates nothing extra.
 *
 * <p>
 * One source abstraction: a typed {@link CacheLoader} or a plain supplier
 * adapted to one. The context holds no per-call key; {@link #loadValue(String)}
 * receives it from the caller, so a loader call binds the key once instead of
 * storing it in every context. The adapter for a plain supplier is created
 * lazily by {@link HotKeyCache} only when a miss actually needs a context; a
 * plain hit allocates neither the context nor the adapter.
 *
 * <p>
 * One instance per read call, consumed by whichever thread commits the value
 * that creates an entry. A single-key read commits on the invocation thread; a
 * batch read commits each landed key on the thread that ran its loader — the
 * caller for a caller-affine batch, several pool threads at once otherwise — so
 * the memo is published through volatile fields and resolved once under the
 * instance monitor. The loaded value and the loader admission predicate stay
 * the immutable inputs a scheduled background refresh captures; a refresh never
 * reads the memoized TTLs, which are consumed before it is scheduled.
 */
@Internal
public final class ReadContext {

  /**
   * A resolved TTL is any value except {@link #UNRESOLVED}; the sentinel keeps
   * one field per side instead of a value plus a resolved flag.
   */
  private static final long UNRESOLVED = Long.MIN_VALUE;

  private final boolean report;
  private final boolean callerRunsLoader;
  /**
   * The lazy TTL suppliers, memoized once per call. {@link GetPolicy} replaces a
   * {@code null} supplier with a constant zero, so both are always present.
   */
  private final LongSupplier rawHardTtlMs;
  private final LongSupplier rawSoftTtlMs;
  /** The single value source, or {@code null} when this call carries no source. */
  private final @Nullable CacheLoader<String, Object> loader;

  /** Memoized hard TTL override; written once under {@code this}, read lock-free. */
  private volatile long hardTtl = UNRESOLVED;

  /** Memoized soft TTL override; written once under {@code this}, read lock-free. */
  private volatile long softTtl = UNRESOLVED;

  /** Memoized hard TTL supplier/validation failure so a bad lazy supplier evaluates at most once. */
  private volatile @Nullable RuntimeException hardTtlFailure;

  /** Memoized soft TTL supplier/validation failure so a bad lazy supplier evaluates at most once. */
  private volatile @Nullable RuntimeException softTtlFailure;

  private ReadContext(
    @Nullable CacheLoader<String, Object> loader,
    LongSupplier rawHardTtlMs,
    LongSupplier rawSoftTtlMs,
    boolean callerRunsLoader,
    boolean report
  ) {
    this.loader = loader;
    this.rawHardTtlMs = rawHardTtlMs;
    this.rawSoftTtlMs = rawSoftTtlMs;
    this.callerRunsLoader = callerRunsLoader;
    this.report = report;
  }

  /**
   * Single-key read context: the TTL suppliers stay lazy and are memoized once
   * per call, so SpEL-backed expressions are evaluated at most once regardless
   * of how many downstream methods consume them. The loader is the single
   * source; a plain supplier has already been adapted by the caller.
   *
   * @param loader  the value source (may be {@code null} = no load)
   * @param options the resolved per-invocation read options
   * @return the per-call context
   */
  @SuppressWarnings("unchecked")
  public static ReadContext of(@Nullable CacheLoader<String, ?> loader, GetPolicy options) {
    return new ReadContext(
      (CacheLoader<String, Object>) loader,
      options.hardTtlMs(),
      options.softTtlMs(),
      options.callerRunsLoader(),
      options.report()
    );
  }

  /**
   * The single value source, or {@code null} when this context carries only shared batch policy
   * knobs and memoized TTLs.
   *
   * <p>The seam a background refresh captures: the scheduled task takes this
   * reference instead of the context, so a queued refresh cannot pin the call's
   * memoized TTL suppliers or the SpEL scope behind them.
   *
   * @return the loader/reader adapter, or {@code null}
   */
  public @Nullable CacheLoader<String, Object> loader() {
    return loader;
  }

  /**
   * Loads the foreground miss value through the source.
   *
   * @param cacheKey the key to load
   * @return the loaded value; {@code null} when the source produced none
   */
  public @Nullable Object loadValue(String cacheKey) {
    return loader != null ? loader.load(cacheKey) : null;
  }

  /**
   * Whether the given key's non-{@code null} loaded value may be stored in L1. A call with no
   * source, or a plain-supplier adapter whose {@code isCacheable} keeps its default {@code true},
   * admits every non-null value.
   *
   * <p>The key travels with the value because {@link CacheLoader#isCacheable} takes both: the
   * loader was already invoked with this key, so no call site has to derive it again.
   *
   * @param cacheKey the key the value was loaded for
   * @param value    the non-{@code null} loaded value
   * @return {@code true} when the value may take L1 residency
   */
  public boolean admits(String cacheKey, Object value) {
    return loader == null || loader.isCacheable(cacheKey, value);
  }

  /** @return whether this read feeds the Worker detection/reporting plane */
  public boolean report() {
    return report;
  }

  /**
   * Whether the loader must stay on the calling thread. The cache miss path
   * honours this through SingleFlight's caller-runs election; a plain hit and
   * the background refresh path never consult it.
   */
  public boolean callerRunsLoader() {
    return callerRunsLoader;
  }

  /**
   * Memoized lazy hard TTL override ({@code 0} = configured default): the underlying (possibly
   * SpEL-backed) supplier evaluates at most once per call, including when it returns an invalid
   * value or throws. This is the boundary a lazy override is validated at, applying the same
   * declaration rule as {@link GetPolicy}.
   *
   * @return the declared hard TTL override
   * @throws IllegalArgumentException when the supplier returns a negative value, or one above the
   *                                  packed maximum other than {@link Long#MAX_VALUE}
   */
  public long hardTtlMs() {
    long resolved = hardTtl;
    if (resolved != UNRESOLVED) {
      return resolved;
    }
    RuntimeException failed = hardTtlFailure;
    if (failed != null) {
      throw failed;
    }
    synchronized (this) {
      resolved = hardTtl;
      if (resolved != UNRESOLVED) {
        return resolved;
      }
      failed = hardTtlFailure;
      if (failed != null) {
        throw failed;
      }
      try {
        long value = rawHardTtlMs.getAsLong();
        CacheEntry.requireDeclaredHardTtl(value, "hardTtlMs");
        hardTtl = value;
        return value;
      } catch (RuntimeException e) {
        hardTtlFailure = e;
        throw e;
      }
    }
  }

  /**
   * Memoized lazy soft TTL override ({@code 0} = configured default, {@code -1} = disabled), same
   * contract and validation as {@link #hardTtlMs()}.
   *
   * @return the declared soft TTL override
   * @throws IllegalArgumentException when the supplier returns a negative value other than
   *                                  {@code -1}, or one above the packed maximum other than
   *                                  {@link Long#MAX_VALUE}
   */
  public long softTtlMs() {
    long resolved = softTtl;
    if (resolved != UNRESOLVED) {
      return resolved;
    }
    RuntimeException failed = softTtlFailure;
    if (failed != null) {
      throw failed;
    }
    synchronized (this) {
      resolved = softTtl;
      if (resolved != UNRESOLVED) {
        return resolved;
      }
      failed = softTtlFailure;
      if (failed != null) {
        throw failed;
      }
      try {
        long value = rawSoftTtlMs.getAsLong();
        CacheEntry.requireDeclaredSoftTtl(value, "softTtlMs");
        softTtl = value;
        return value;
      } catch (RuntimeException e) {
        softTtlFailure = e;
        throw e;
      }
    }
  }
}
