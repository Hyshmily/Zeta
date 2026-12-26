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

import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.util.Internal;
import org.jspecify.annotations.Nullable;

/**
 * A static lifetime declaration in the declaration vocabulary ({@code hardTtlMs} {@code 0} =
 * inherit the key's pattern contract or live global hard default, {@code softTtlMs} {@code 0} =
 * inherit the pattern contract and stay disabled without one, {@code -1} = disabled).
 *
 * <p>The declarative read path ({@code @ZetaCached}'s static {@code hardTtl}/{@code softTtl}) carries
 * its lifetime through this record instead of an option record: the declaration is a property of
 * the key family resolved at startup, not a per-invocation read knob. Any {@code 0} side is
 * resolved against the key's pattern {@link Ttl} (or the live global hard default) when an entry
 * is created, through {@link #resolve(Ttl)}.
 *
 * @param hardTtlMs the declared hard TTL in milliseconds ({@code 0} inherits)
 * @param softTtlMs the declared soft TTL in milliseconds ({@code 0} inherits, {@code -1} disables)
 */
@Internal
public record TtlDeclaration(long hardTtlMs, long softTtlMs) {
  /**
   * Validates the declaration against the entry-layer encodable range.
   *
   * @throws IllegalArgumentException when {@code hardTtlMs} is negative or either declared value
   *                                  exceeds the packed maximum
   */
  public TtlDeclaration {
    TtlPolicy.requireDeclaredHardTtl(hardTtlMs, "hardTtlMs");
    TtlPolicy.requireDeclaredSoftTtl(softTtlMs, "softTtlMs");
  }

  /**
   * Returns the declaration for a read plan's folded TTL attributes, or {@code null} when both
   * attributes inherit (the plan declares no lifetime of its own and resolves the key's pattern
   * contract and the global hard default instead).
   *
   * @param hardTtlMs the folded hard TTL declaration ({@code 0} inherits)
   * @param softTtlMs the folded soft TTL declaration ({@code 0} inherits, {@code -1} disables)
   * @return the declaration, or {@code null} when nothing is declared
   * @throws IllegalArgumentException when either value is outside the declaration range
   */
  public static @Nullable TtlDeclaration ofDeclared(long hardTtlMs, long softTtlMs) {
    return hardTtlMs == 0L && softTtlMs == 0L ? null : new TtlDeclaration(hardTtlMs, softTtlMs);
  }

  /**
   * Returns whether both sides of this declaration are concrete (neither inherits {@code 0}), so
   * resolving it needs no pattern-contract lookup.
   *
   * @return {@code true} when {@code hardTtlMs > 0} and {@code softTtlMs != 0}
   */
  public boolean isComplete() {
    return hardTtlMs > 0L && softTtlMs != 0L;
  }

  /**
   * Returns whether this declaration disables the soft refresh window outright ({@code softTtlMs < 0}).
   *
   * @return {@code true} when the soft window is disabled
   */
  public boolean isSoftDisabled() {
    return softTtlMs < 0L;
  }

  /**
   * Resolves this declaration against {@code fallback} (the key's pattern contract or the global
   * hard default with no soft window) for any inheriting ({@code 0}) side.
   *
   * @param fallback the contract supplying defaults for undeclared ({@code 0}) sides
   * @return the resolved contract
   */
  public Ttl resolve(Ttl fallback) {
    long hard = hardTtlMs > 0L ? hardTtlMs : fallback.hardTtlMs();
    long soft = softTtlMs < 0L ? 0L : (softTtlMs > 0L ? softTtlMs : fallback.softTtlMs());
    return Ttl.fromMillis(hard, soft);
  }
}
