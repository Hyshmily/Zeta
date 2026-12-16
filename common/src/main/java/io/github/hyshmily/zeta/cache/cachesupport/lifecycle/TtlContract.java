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

import java.time.Duration;
import org.jspecify.annotations.Nullable;

/**
 * The resolved hard/soft lifetime baseline one pattern declares for its cold path: prewarm, an
 * absent-key refresh and a cold peer {@code REFRESH}.
 *
 * <p>A contract is a property of a pattern, not of a value: every entry of {@code quotes} shares one
 * hard and soft baseline. The policy registry records declarations and resolves them against the
 * live global configuration, so a prewarm, a renewal and a peer value write can construct an entry
 * under the lifetime the application declared instead of the deployment default.
 *
 * <p><b>The cold path, not the call path.</b> An entry created by a call takes the annotation's own
 * {@code hardTtl}/{@code softTtl}, which may be a per-call expression the registry cannot see. This
 * contract is what the paths without an invocation store under; a pattern whose two declarations
 * disagree makes one key live differently depending on who wrote it, so declare one value when that
 * matters.
 *
 * <p>Callers read this record through {@link io.github.hyshmily.zeta.policy.KeyPolicyView#ttl()};
 * explicit-duration warming APIs accept a {@code Duration} pair and resolve it with
 * {@link #of(Duration, Duration)}.
 *
 * <pre>{@code
 * TtlContract contract = zeta.warm().resolve("users:vip:42").ttl();
 * long hardMs = contract.hardTtlMs(); // resolved, positive or Long.MAX_VALUE
 * long softMs = contract.softTtlMs(); // 0 means the soft window is disabled
 *
 * // Build a contract from the same Duration vocabulary the warming verbs accept:
 * TtlContract custom = TtlContract.of(Duration.ofMinutes(5), Duration.ofSeconds(30));
 * TtlContract hardOnly = TtlContract.of(Duration.ofMinutes(5), null);
 * }</pre>
 *
 * @param hardTtlMs the resolved hard TTL in milliseconds (positive, or {@link Long#MAX_VALUE} for a
 *                  permanent entry)
 * @param softTtlMs the resolved soft TTL in milliseconds ({@code 0} means disabled)
 */
public record TtlContract(long hardTtlMs, long softTtlMs) {
  /**
   * Resolves a {@link Duration} pair into a contract using the same rules as the explicit-duration
   * warming verbs: the hard lifetime is required and at least one millisecond; the soft window is
   * optional and {@code null} disables it.
   *
   * <p>Both durations are validated eagerly at this boundary instead of being truncated into a
   * sentinel ({@code Duration.ZERO} is below 1 ms and is rejected rather than read as "inherit").
   * A value of {@code Long.MAX_VALUE} milliseconds is accepted as a permanent hard lifetime by the
   * shared encodable-TTL guard.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return the resolved contract
   * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond, not representable
   *                                  as a {@code long} millisecond count, or above the packed
   *                                  maximum; or when a non-null {@code softTtl} is below 1
   *                                  millisecond or above the packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static TtlContract of(Duration hardTtl, @Nullable Duration softTtl) {
    return new TtlContract(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"), softTtlMs(softTtl));
  }

  /**
   * Resolves a single hard lifetime into a contract with soft expiry disabled ({@code 0}).
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return the resolved contract with soft expiry disabled
   * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond, not representable
   *                                  as a {@code long} millisecond count, or above the packed
   *                                  maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static TtlContract of(Duration hardTtl) {
    return of(hardTtl, null);
  }

  /**
   * Returns a permanent contract ({@code hardTtlMs == Long.MAX_VALUE}) with soft expiry disabled.
   *
   * @return a permanent contract with no soft window
   */
  public static TtlContract permanent() {
    return new TtlContract(Long.MAX_VALUE, 0L);
  }

  /**
   * Returns a permanent contract ({@code hardTtlMs == Long.MAX_VALUE}) with an optional soft
   * refresh window.
   *
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a permanent contract with the resolved soft window
   * @throws IllegalArgumentException when a non-null {@code softTtl} is below 1 millisecond, not
   *                                  representable as a {@code long} millisecond count, or above
   *                                  the packed maximum
   */
  public static TtlContract permanent(@Nullable Duration softTtl) {
    return new TtlContract(Long.MAX_VALUE, softTtlMs(softTtl));
  }

  private static long softTtlMs(@Nullable Duration softTtl) {
    return softTtl == null ? 0L : TtlPolicy.requireDurationMs(softTtl, "softTtl");
  }

  /**
   * Returns whether this contract declares a permanent hard lifetime ({@link Long#MAX_VALUE}).
   *
   * @return {@code true} when entries never hard-expire
   */
  public boolean isPermanent() {
    return hardTtlMs == Long.MAX_VALUE;
  }

  /**
   * Returns whether this contract enables a soft refresh window ({@code softTtlMs > 0}).
   *
   * @return {@code true} when a soft window is configured
   */
  public boolean hasSoftTtl() {
    return softTtlMs > 0L;
  }
}
