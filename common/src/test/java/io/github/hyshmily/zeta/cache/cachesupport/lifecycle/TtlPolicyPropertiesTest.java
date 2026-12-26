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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Tag;
import net.jqwik.api.constraints.DoubleRange;
import net.jqwik.api.constraints.LongRange;

/** Property-based resolution, sentinel, saturation, and subtractive-jitter invariants for {@link TtlPolicy}. */
@Tag("unit")
class TtlPolicyPropertiesTest {

  private static final long MAX_JITTER_MS = Long.MAX_VALUE / 2;

  @Property(tries = 250)
  void resolveHardTtlHandlesInheritPositivePermanentAndRejectsNegative(
    @ForAll long declared,
    @ForAll @LongRange(min = 1L) long configured
  ) {
    if (declared < 0L) {
      assertThatThrownBy(() -> TtlPolicy.resolveHardTtl(declared, configured)).isInstanceOf(
        IllegalArgumentException.class
      );
    } else if (declared == 0L) {
      assertThat(TtlPolicy.resolveHardTtl(declared, configured)).isEqualTo(configured);
    } else {
      assertThat(TtlPolicy.resolveHardTtl(declared, configured)).isEqualTo(declared);
    }
  }

  @Property(tries = 250)
  void resolveSoftTtlHandlesDisableInheritPositiveAndPermanent(
    @ForAll long declared,
    @ForAll @LongRange(min = 0L) long configured
  ) {
    if (declared < 0L) {
      assertThat(TtlPolicy.resolveSoftTtl(declared, configured)).isZero();
    } else if (declared == 0L) {
      assertThat(TtlPolicy.resolveSoftTtl(declared, configured)).isEqualTo(configured);
    } else {
      assertThat(TtlPolicy.resolveSoftTtl(declared, configured)).isEqualTo(declared);
    }
  }

  @Property(tries = 250)
  void permanentAndDisabledSentinelsAlwaysMapToMaxValue(
    @ForAll long now,
    @ForAll @LongRange(min = Long.MIN_VALUE, max = 0L) long disabledSoft,
    @ForAll @DoubleRange(min = 0.0d, max = 1.0d) double ratio
  ) {
    TtlPolicy policy = policy(ratio);

    assertThat(policy.hardExpireAt(Long.MAX_VALUE, now)).isEqualTo(Long.MAX_VALUE);
    assertThat(policy.softExpireAt(Long.MAX_VALUE, now)).isEqualTo(Long.MAX_VALUE);
    assertThat(policy.softExpireAt(disabledSoft, now)).isEqualTo(Long.MAX_VALUE);
  }

  @Property(tries = 300)
  void jitterIsStrictlySubtractiveAndWithinDocumentedBounds(
    @ForAll @LongRange(min = 1L, max = 2_147_483_647_000L) long ttlMs,
    @ForAll @LongRange(min = -1_000_000_000L, max = 1_000_000_000_000L) long now,
    @ForAll @DoubleRange(min = 0.0d, max = 1.0d) double ratio
  ) {
    TtlPolicy policy = policy(ratio);
    long cappedJitter = Math.min(Math.max(0L, (long) (ttlMs * ratio)), MAX_JITTER_MS);
    long minDelta = Math.max(1L, ttlMs - cappedJitter);

    long hardDeadline = policy.hardExpireAt(ttlMs, now);
    long softDeadline = policy.softExpireAt(ttlMs, now);

    assertThat(hardDeadline).isBetween(now + minDelta, now + ttlMs);
    assertThat(softDeadline).isBetween(now + minDelta, now + ttlMs);
  }

  @Property(tries = 200)
  void nearMaxNowSaturatesInsteadOfOverflowing(
    @ForAll @LongRange(min = Long.MAX_VALUE - 500L, max = Long.MAX_VALUE) long now,
    @ForAll @LongRange(min = 1_000L, max = 60_000L) long ttlMs,
    @ForAll @DoubleRange(min = 0.0d, max = 1.0d) double ratio
  ) {
    long deadline = policy(ratio).hardExpireAt(ttlMs, now);
    assertThat(deadline).isGreaterThanOrEqualTo(now);

    assertThat(policy(0.0d).hardExpireAt(ttlMs, now)).isEqualTo(Long.MAX_VALUE);
  }

  @Property(tries = 200)
  void expiryPredicatesMatchDeadlineOrder(@ForAll long hardDeadline, @ForAll long softDeadline, @ForAll long now) {
    TtlPolicy policy = policy(0.0d);
    CacheEntry entry = CacheEntry.create("v", 1L, 10_000L, hardDeadline, 5_000L, softDeadline);

    boolean hardExpired = hardDeadline != Long.MAX_VALUE && now >= hardDeadline;
    boolean softExpired = softDeadline != Long.MAX_VALUE && softDeadline <= now;

    assertThat(policy.isLogicallyExpired(entry, now)).isEqualTo(hardExpired);
    assertThat(policy.isLive(entry, now)).isEqualTo(!hardExpired);
    assertThat(policy.isSoftExpired(entry, now)).isEqualTo(softExpired);
  }

  private static TtlPolicy policy(double jitterRatio) {
    ZetaCacheProperties props = new ZetaCacheProperties();
    props.setTtlJitter(jitterRatio);
    return new TtlPolicy(props);
  }
}
