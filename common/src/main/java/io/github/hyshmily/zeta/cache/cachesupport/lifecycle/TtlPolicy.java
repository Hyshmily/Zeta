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
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import org.jspecify.annotations.Nullable;

/**
 * Pure TTL resolution and expiry arithmetic for {@link CacheEntry}.
 *
 * <p>TTL resolution occurs once at the configuration boundary so entries store only resolved
 * durations and deadlines. Freshness jitter is strictly one-sided (subtractive), guaranteeing that
 * an entry never outlives its declared {@code hardTtl}.
 *
 * <p><b>Deadlines are monotonic instants.</b> Every deadline is minted from and judged against
 * {@link TimeSource#monotonicMillis()}, the per-JVM clock anchored near the wall clock at startup.
 * A deadline never leaves the node that computed it (entries are process-local; no wire message
 * carries one), so the wall clock is never needed for TTL arithmetic — and keeping it out means an
 * NTP step can neither expire a live entry nor extend an expired one.
 */
@Internal
public final class TtlPolicy {

  /** Upper cap on the random jitter bound so {@code bound + 1} never overflows {@code long}. */
  private static final long MAX_JITTER_MS = Long.MAX_VALUE / 2;

  /** Maximum magnitude representable in a packed TTL field. */
  public static final long TTL_MAGNITUDE_MAX = CacheEntry.TTL_MAGNITUDE_MAX;

  /** Maximum finite TTL duration representable in {@link CacheEntry}'s packed storage. */
  public static final long TTL_MAX_MS = CacheEntry.TTL_MAX_MS;

  private final ZetaCacheProperties ttlConfig;

  /**
   * Creates a TTL policy backed by live configuration properties.
   *
   * @param ttlConfig the live cache properties supplying global TTL and jitter defaults
   */
  public TtlPolicy(ZetaCacheProperties ttlConfig) {
    this.ttlConfig = ttlConfig;
  }

  /**
   * Checks whether {@code entry}'s hard expiry deadline has passed as of the current monotonic
   * instant.
   *
   * @param entry the cache entry to inspect
   * @return {@code true} if the hard deadline is finite and has elapsed
   */
  public boolean isLogicallyExpired(CacheEntry entry) {
    return isLogicallyExpired(entry, TimeSource.monotonicMillis());
  }

  /**
   * Checks whether {@code entry}'s hard expiry deadline has passed at the given timestamp.
   *
   * @param entry the cache entry to inspect
   * @param now   the per-call monotonic-millisecond timestamp
   * @return {@code true} if the hard deadline is finite and {@code now >= hardExpireAtMs}
   */
  public boolean isLogicallyExpired(CacheEntry entry, long now) {
    long hardExpireAtMs = entry.getHardExpireAtMs();
    return hardExpireAtMs != Long.MAX_VALUE && now >= hardExpireAtMs;
  }

  /**
   * Whether the entry is servable now: present and not past its hard deadline. The null-safe pair
   * every plane needs before renewing, snapshotting or keeping a resident; {@link
   * EntryView#isLive} is the snapshot-side form of the same rule.
   *
   * @param entry the resident entry, or {@code null} for an absent key
   * @return whether the entry is servable
   */
  public boolean isLive(@Nullable CacheEntry entry) {
    return entry != null && !isLogicallyExpired(entry);
  }

  /**
   * Whether the entry is servable at {@code now}: present and not past its hard deadline.
   *
   * @param entry the resident entry, or {@code null} for an absent key
   * @param now   the per-call monotonic-millisecond timestamp
   * @return whether the entry is servable at {@code now}
   */
  public boolean isLive(@Nullable CacheEntry entry, long now) {
    return entry != null && !isLogicallyExpired(entry, now);
  }

  /**
   * Checks whether {@code cacheEntry} is absent or its soft-refresh window has expired as of the
   * current monotonic instant.
   *
   * @param cacheEntry the cache entry to inspect, or {@code null}
   * @return {@code true} if {@code cacheEntry} is {@code null} or its soft window is enabled and
   *         has elapsed
   */
  public boolean isSoftExpired(@Nullable CacheEntry cacheEntry) {
    return isSoftExpired(cacheEntry, TimeSource.monotonicMillis());
  }

  /**
   * Checks whether {@code cacheEntry} is absent or its soft-refresh window has expired at {@code now}.
   *
   * <p>Only {@link Long#MAX_VALUE} means "no soft window": it is the one deadline that can never be
   * reached on the monotonic axis. Every other stored deadline is compared as-is, so a negative or
   * zero instant — a negative-offset clock, a test clock, or a deadline forced to the sample
   * immediately before it — still reads as expired.
   *
   * @param cacheEntry the cache entry to inspect, or {@code null}
   * @param now        the per-call monotonic-millisecond timestamp
   * @return {@code true} if {@code cacheEntry} is {@code null} or its soft window is enabled and
   *         {@code softExpireAtMs <= now}
   */
  public boolean isSoftExpired(@Nullable CacheEntry cacheEntry, long now) {
    if (cacheEntry == null) {
      return true;
    }
    long softExpireAtMs = cacheEntry.getSoftExpireAtMs();
    return softExpireAtMs != Long.MAX_VALUE && softExpireAtMs <= now;
  }

  /**
   * Snapshots one entry against a single clock sample — the one factory behind every
   * {@link EntryView} the framework hands out, so the value, both deadlines and both expiry
   * judgments come from the same {@code now}.
   *
   * @param entry the resident entry, or {@code null}
   * @param now   the monotonic-millisecond sample shared by both judgments
   * @return the snapshot, or {@code null} when {@code entry} is {@code null}
   */
  public @Nullable EntryView view(@Nullable CacheEntry entry, long now) {
    if (entry == null) {
      return null;
    }
    return new EntryView(
      entry.value(),
      entry.dataVersion(),
      entry.getSoftExpireAtMs(),
      entry.getHardExpireAtMs(),
      isSoftExpired(entry, now),
      isLogicallyExpired(entry, now)
    );
  }

  /**
   * Quietly snapshots a resident key: no access is recorded, and a resident past its hard deadline
   * is returned with {@code hardExpired} set instead of being evicted.
   *
   * @param table the L1 table
   * @param key   the business key
   * @return the snapshot, or {@code null} when the key is absent
   */
  public @Nullable EntryView snapshot(Cache<String, CacheEntry> table, String key) {
    return view(table.policy().getIfPresentQuietly(key), TimeSource.monotonicMillis());
  }

  /**
   * Returns the configured default hard TTL in milliseconds.
   *
   * @return the positive default hard TTL in milliseconds
   */
  public long effectiveHardTtlMs() {
    return ttlConfig.resolvedHardTtlMs();
  }

  /**
   * Resolves a declared hard TTL against an explicit configured default.
   *
   * <p>Only {@code 0} inherits. A negative declaration is refused rather than read as "inherit":
   * the two sentinels mean different things (inherit vs disable), and a hard TTL has nothing to
   * disable, so accepting {@code -1} here would turn a caller's explicit "off" into an unstated
   * lifetime. The refusal happens once, at the boundary that accepted the number.
   *
   * @param declared   the declared hard TTL in milliseconds ({@code 0} inherits {@code configured})
   * @param configured the fallback default hard TTL in milliseconds
   * @return the resolved hard TTL in milliseconds
   * @throws IllegalArgumentException when {@code declared} is negative
   */
  public static long resolveHardTtl(long declared, long configured) {
    if (declared < 0L) {
      throw new IllegalArgumentException(
        "hardTtl must not be negative, but got: " + declared + "; use 0 to inherit the configured default"
      );
    }
    return declared > 0L ? declared : configured;
  }

  /**
   * Resolves a declared soft TTL against an explicit configured default.
   *
   * @param declared   the declared soft TTL in milliseconds ({@code < 0} disables, {@code 0}
   *                   inherits {@code configured})
   * @param configured the fallback default soft TTL in milliseconds
   * @return the resolved soft TTL in milliseconds, or {@code 0} when disabled
   */
  public static long resolveSoftTtl(long declared, long configured) {
    if (declared < 0L) {
      return 0L;
    }
    return declared > 0L ? declared : configured;
  }

  /**
   * Validates and converts a {@link Duration}-shaped argument into the resolved millisecond form —
   * the one rule every {@code Duration} entry point shares.
   *
   * <p>A duration is not a sentinel: {@code 0} and {@code -1} already mean "inherit" and "disabled"
   * in the declaration vocabulary, so a caller that passes a duration is held to it. Truncation is
   * the failure worth refusing — {@code ofNanos(500)} becomes {@code 0ms}, which those sentinels read
   * as "inherit the configured default", and a caller asking for a 500µs lifetime would silently get
   * the five-minute one. An unrepresentable duration fails here, at the boundary that accepted it,
   * rather than during an L1 compute or an after-commit hook.
   *
   * @param ttl  the duration
   * @param role the component name for the error message
   * @return the duration in milliseconds, at least 1 and within the encodable range
   * @throws IllegalArgumentException when the duration is below 1ms, above the packed maximum other
   *                                  than {@link Long#MAX_VALUE}, or not a {@code long} millisecond
   *                                  count
   * @throws NullPointerException     when {@code ttl} is {@code null}
   */
  public static long requireDurationMs(Duration ttl, String role) {
    Objects.requireNonNull(ttl, role);
    long millis;
    try {
      millis = ttl.toMillis();
    } catch (ArithmeticException overflow) {
      throw new IllegalArgumentException(role + " '" + ttl + "' exceeds the long range of milliseconds", overflow);
    }
    if (millis < 1L) {
      throw new IllegalArgumentException(
        role + " must be at least 1ms, but got: " + ttl + "; it carries a duration, not the inherit/disabled sentinel"
      );
    }
    requireEncodableTtl(millis, role);
    return millis;
  }

  /** Validates a declared hard TTL at a public boundary ({@code 0} inherits, positive or permanent). */
  public static void requireDeclaredHardTtl(long ttlMs, String fieldName) {
    requireEncodableTtl(ttlMs, fieldName);
  }

  /** Validates a declared soft TTL at a public boundary ({@code -1} disables, {@code 0} inherits). */
  public static void requireDeclaredSoftTtl(long ttlMs, String fieldName) {
    if (ttlMs == -1L) {
      return;
    }
    requireEncodableTtl(ttlMs, fieldName);
  }

  /** Validates that a resolved TTL duration fits {@link CacheEntry}'s packed storage or is permanent. */
  public static void requireEncodableTtl(long ttlMs, String fieldName) {
    if (!isEncodableTtl(ttlMs)) {
      throw new IllegalArgumentException(
        fieldName + " out of range [0, " + TTL_MAX_MS + "] or Long.MAX_VALUE: " + ttlMs
      );
    }
  }

  /** Whether a resolved TTL fits {@link CacheEntry}'s packed storage or is permanent. */
  public static boolean isEncodableTtl(long ttlMs) {
    return ttlMs == Long.MAX_VALUE || (ttlMs >= 0L && ttlMs <= TTL_MAX_MS);
  }

  /** Validates a resolved hard TTL: strictly positive or {@link Long#MAX_VALUE}. */
  public static void requireResolvedHardTtl(long ttlMs, String fieldName) {
    if (ttlMs <= 0L) {
      throw new IllegalArgumentException(
        fieldName + " must be resolved before it reaches an entry (positive or Long.MAX_VALUE): " + ttlMs
      );
    }
    requireEncodableTtl(ttlMs, fieldName);
  }

  /**
   * Converts a resolved hard TTL duration into an absolute monotonic-millisecond deadline with
   * one-sided subtractive jitter.
   *
   * @param hardTtlMs the resolved hard TTL in milliseconds (positive, or {@link Long#MAX_VALUE}
   *                  for permanent entries)
   * @return the absolute monotonic-millisecond hard deadline
   */
  public long hardExpireAt(long hardTtlMs) {
    return hardExpireAt(hardTtlMs, TimeSource.monotonicMillis());
  }

  /**
   * Converts a resolved hard TTL duration into an absolute monotonic-millisecond deadline relative
   * to an already-sampled {@code now}.
   */
  public long hardExpireAt(long hardTtlMs, long now) {
    return hardTtlMs == Long.MAX_VALUE ? Long.MAX_VALUE : expireAtFrom(hardTtlMs, now);
  }

  /**
   * Converts a resolved soft TTL duration into an absolute monotonic-millisecond deadline with
   * one-sided subtractive jitter.
   *
   * @param softTtlMs the resolved soft TTL in milliseconds ({@code <= 0} means disabled)
   * @return the absolute monotonic-millisecond soft deadline, or {@link Long#MAX_VALUE} when the
   *         window is disabled or never closes
   */
  public long softExpireAt(long softTtlMs) {
    return softExpireAt(softTtlMs, TimeSource.monotonicMillis());
  }

  /**
   * Converts a resolved soft TTL duration into an absolute monotonic-millisecond deadline relative
   * to an already-sampled {@code now}.
   */
  public long softExpireAt(long softTtlMs, long now) {
    return softTtlMs <= 0L || softTtlMs == Long.MAX_VALUE ? Long.MAX_VALUE : expireAtFrom(softTtlMs, now);
  }

  /**
   * Computes a saturating deadline {@code now + max(1, ttlMs + jitterOffset(ttlMs))} so
   * arithmetic never wraps past {@link Long#MAX_VALUE}.
   */
  private long expireAtFrom(long ttlMs, long now) {
    long delta = Math.max(1L, ttlMs + jitterOffset(ttlMs));
    return now > Long.MAX_VALUE - delta ? Long.MAX_VALUE : now + delta;
  }

  /**
   * Samples a non-positive random jitter offset in {@code [-(ttlMs * ratio), 0]} to desynchronize
   * simultaneous expirations without ever extending a declared TTL.
   *
   * @param ttlMs the resolved TTL duration in milliseconds
   * @return a non-positive offset in milliseconds
   */
  private long jitterOffset(long ttlMs) {
    double ratio = ttlConfig.getTtlJitter();
    if (ttlMs <= 0L || !(ratio > 0.0d)) {
      return 0L;
    }
    long baseJitter = (long) (ttlMs * ratio);
    if (baseJitter <= 0L) {
      return 0L;
    }
    long cappedJitter = Math.min(baseJitter, MAX_JITTER_MS);
    return -ThreadLocalRandom.current().nextLong(cappedJitter + 1L);
  }
}
