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
package io.github.hyshmily.zeta.policy;

import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.util.Internal;
import java.time.Duration;
import org.jspecify.annotations.Nullable;

/**
 * Resolved hard/soft lifetime baseline shared across implicit fills (read-through misses, prewarm,
 * absent-key refresh, renewal, cold peer {@code REFRESH}) and omitted-{@code TTL} writes.
 *
 * <p>A lifetime is a property of a pattern, not of a value: every entry of {@code quotes} shares
 * one hard and soft baseline. The policy store records declarations and resolves them against the
 * live global configuration, so an implicit fill can construct an entry under the lifetime the
 * application declared instead of the deployment default. Explicit writes override it:
 * {@code zeta.put} and {@code @ZetaPut} supply their own lifetimes through {@link PutPolicy}; a
 * {@code @ZetaCached} method that declares its own static {@code hardTtl}/{@code softTtl} overrides
 * only the side(s) it declares and inherits any {@code 0} side from this baseline.
 *
 * <p>Uses {@link Duration} with zero sentinel integers on its public factories: {@code null} soft
 * TTL disables the soft window, and {@link #permanent()} / {@link #permanent(Duration)} declare a
 * non-expiring hard lifetime. Both durations are validated eagerly at the boundary instead of being
 * truncated into a sentinel ({@code Duration.ZERO} is below 1 ms and is rejected rather than read
 * as "inherit").
 *
 * <p>Callers read a key's resolved baseline through {@link KeyPolicyView#ttl()}:
 *
 * <pre>{@code
 * Ttl ttl = zeta.warm().resolve("users:vip:42").ttl();
 * long hardMs = ttl.hardTtlMs(); // resolved, positive or Long.MAX_VALUE
 * long softMs = ttl.softTtlMs(); // 0 means the soft window is disabled
 *
 * Ttl custom = Ttl.of(Duration.ofMinutes(5), Duration.ofSeconds(30));
 * Ttl hardOnly = Ttl.of(Duration.ofMinutes(5), null);
 * Ttl forever = Ttl.permanent(Duration.ofMinutes(1));
 * }</pre>
 */
public final class Ttl {

  /** Singleton carrying a permanent hard lifetime with soft expiry disabled. */
  private static final Ttl PERMANENT = new Ttl(Long.MAX_VALUE, 0L);

  /** Resolved hard TTL in milliseconds (positive, or {@link Long#MAX_VALUE} when permanent). */
  private final long hardTtlMs;

  /** Resolved soft TTL in milliseconds ({@code 0} means disabled). */
  private final long softTtlMs;

  private Ttl(long hardTtlMs, long softTtlMs) {
    this.hardTtlMs = hardTtlMs;
    this.softTtlMs = softTtlMs;
  }

  /**
   * Creates a resolved lifetime with an explicit hard TTL and no soft window.
   *
   * <p>Unlike {@link PutPolicy#hardTtl(Duration)}, which leaves the soft window inherited from the
   * pattern contract, a {@code Ttl} is already resolved: the single-argument form means hard-only
   * with soft expiry disabled. Pass an explicit soft TTL to {@link #of(Duration, Duration)} to open
   * a stale-while-revalidate window.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return the resolved lifetime with soft expiry disabled
   * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond, not representable
   *                                  as a {@code long} millisecond count, or above the packed
   *                                  maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static Ttl of(Duration hardTtl) {
    return of(hardTtl, null);
  }

  /**
   * Creates a lifetime with an explicit hard TTL and optional soft window ({@code null} disables).
   *
   * <p>Both durations are validated eagerly at this boundary instead of being truncated into a
   * sentinel: {@code Duration.ZERO} is below 1 ms and is rejected rather than read as "inherit", so
   * a caller asking for a sub-millisecond lifetime never silently gets the deployment default. A
   * value of {@code Long.MAX_VALUE} milliseconds is accepted as a permanent hard lifetime by the
   * shared encodable-TTL guard.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return the resolved lifetime
   * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond, not representable
   *                                  as a {@code long} millisecond count, or above the packed
   *                                  maximum; or when a non-null {@code softTtl} is below 1
   *                                  millisecond or above the packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static Ttl of(Duration hardTtl, @Nullable Duration softTtl) {
    long hard = TtlPolicy.requireDurationMs(hardTtl, "hardTtl");
    long soft = softTtl == null ? 0L : TtlPolicy.requireDurationMs(softTtl, "softTtl");
    return fromMillis(hard, soft);
  }

  /**
   * Returns a permanent hard lifetime with soft expiry disabled: entries stored under it never
   * hard-expire and are removed only by eviction or invalidation.
   *
   * @return the permanent lifetime singleton
   */
  public static Ttl permanent() {
    return PERMANENT;
  }

  /**
   * Returns a permanent hard lifetime with an optional soft refresh window: the entry never
   * hard-expires, but once the soft window elapses a read arms a background refresh under the
   * configured stale policy.
   *
   * @param softTtl the soft window, or {@code null} to disable it
   * @return the permanent lifetime (the {@link #permanent()} singleton when {@code softTtl} is
   *         {@code null})
   * @throws IllegalArgumentException when a non-null {@code softTtl} is below 1 millisecond, not
   *                                  representable as a {@code long} millisecond count, or above the
   *                                  packed maximum
   */
  public static Ttl permanent(@Nullable Duration softTtl) {
    return softTtl == null ? PERMANENT : fromMillis(Long.MAX_VALUE, TtlPolicy.requireDurationMs(softTtl, "softTtl"));
  }

  /**
   * Constructs a {@link Ttl} from already-resolved millisecond values.
   *
   * <p>Validates that the hard side is resolved (positive or {@link Long#MAX_VALUE}) and that both
   * sides fit the packed entry storage; a soft value of {@link Long#MAX_VALUE} is normalized to
   * {@code 0} (disabled), because a soft window that can never elapse is indistinguishable from no
   * soft window.
   *
   * @param hardTtlMs positive hard TTL in ms, or {@link Long#MAX_VALUE} for permanent
   * @param softTtlMs soft TTL in ms ({@code 0} = disabled; {@link Long#MAX_VALUE} normalized to {@code 0})
   * @return the resolved lifetime
   * @throws IllegalArgumentException when the hard TTL is not positive or is outside the packed
   *                                  range, or when the soft TTL is negative or outside the packed
   *                                  range
   */
  @Internal
  public static Ttl fromMillis(long hardTtlMs, long softTtlMs) {
    TtlPolicy.requireResolvedHardTtl(hardTtlMs, "hardTtlMs");
    TtlPolicy.requireEncodableTtl(softTtlMs, "softTtlMs");
    long normalizedSoft = softTtlMs == Long.MAX_VALUE ? 0L : softTtlMs;
    if (hardTtlMs == Long.MAX_VALUE && normalizedSoft == 0L) {
      return PERMANENT;
    }
    return new Ttl(hardTtlMs, normalizedSoft);
  }

  /**
   * Returns the resolved hard TTL in milliseconds ({@link Long#MAX_VALUE} when permanent).
   *
   * @return the hard TTL in milliseconds
   */
  public long hardTtlMs() {
    return hardTtlMs;
  }

  /**
   * Returns the resolved soft TTL in milliseconds ({@code 0} when disabled).
   *
   * @return the soft TTL in milliseconds
   */
  public long softTtlMs() {
    return softTtlMs;
  }

  /**
   * Returns the hard TTL as a {@link Duration}, or {@code null} when permanent.
   *
   * @return the hard TTL duration, or {@code null}
   */
  public @Nullable Duration hardTtl() {
    return hardTtlMs == Long.MAX_VALUE ? null : Duration.ofMillis(hardTtlMs);
  }

  /**
   * Returns the soft TTL as a {@link Duration}, or {@code null} when disabled.
   *
   * @return the soft TTL duration, or {@code null}
   */
  public @Nullable Duration softTtl() {
    return softTtlMs == 0L ? null : Duration.ofMillis(softTtlMs);
  }

  /**
   * Returns whether this lifetime never hard-expires ({@link Long#MAX_VALUE}).
   *
   * @return {@code true} when permanent
   */
  public boolean isPermanent() {
    return hardTtlMs == Long.MAX_VALUE;
  }

  /**
   * Returns whether this lifetime enables a soft refresh window ({@code softTtlMs > 0}).
   *
   * @return {@code true} when soft expiry is active
   */
  public boolean hasSoftTtl() {
    return softTtlMs > 0L;
  }

  /**
   * Two lifetimes are equal when their resolved hard and soft millisecond values both match.
   *
   * @param other the object to compare with
   * @return whether {@code other} is an equivalent lifetime
   */
  @Override
  public boolean equals(@Nullable Object other) {
    return other instanceof Ttl ttl && hardTtlMs == ttl.hardTtlMs && softTtlMs == ttl.softTtlMs;
  }

  @Override
  public int hashCode() {
    return 31 * Long.hashCode(hardTtlMs) + Long.hashCode(softTtlMs);
  }

  @Override
  public String toString() {
    String hard = hardTtlMs == Long.MAX_VALUE ? "permanent" : Duration.ofMillis(hardTtlMs).toString();
    String soft = softTtlMs == 0L ? "off" : Duration.ofMillis(softTtlMs).toString();
    return "Ttl[hard=" + hard + ", soft=" + soft + "]";
  }
}
