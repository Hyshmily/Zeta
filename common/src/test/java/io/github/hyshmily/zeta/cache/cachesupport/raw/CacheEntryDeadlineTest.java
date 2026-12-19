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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.util.TimeSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * {@link TtlPolicy} deadline arithmetic under negative and near-ceiling monotonic clocks.
 */
class CacheEntryDeadlineTest {

  @AfterEach
  void resetClock() {
    TimeSource.setTimeOffsetForTest(0L, 0L);
  }

  @Test
  void aFiniteTtlUnderANegativeClockStaysFinite() {
    shiftMonotonicBaseTo(-10_000L);
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaProperties());

    CacheEntry entry = CacheEntry.create("v", 1L, 1_000L, ttlPolicy.hardExpireAt(1_000L), 0L, Long.MAX_VALUE);

    assertThat(entry.getHardExpireAtMs())
      .as("a negative deadline is a valid instant, not an overflow")
      .isNegative()
      .isNotEqualTo(Long.MAX_VALUE);
    assertThat(entry.getHardTtlMs()).isEqualTo(1_000L);
  }

  @Test
  void aTtlThatWouldOverflowSaturatesAtPermanent() {
    shiftMonotonicBaseTo(Long.MAX_VALUE - 5_000L);
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaProperties());

    CacheEntry entry = CacheEntry.create("v", 1L, 10_000L, ttlPolicy.hardExpireAt(10_000L), 0L, Long.MAX_VALUE);

    assertThat(entry.getHardExpireAtMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(entry.getHardTtlMs()).isEqualTo(10_000L);
  }

  @Test
  void aDisabledSoftWindowStaysClosedOnEveryAxis() {
    shiftMonotonicBaseTo(-10_000L);
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaProperties());

    CacheEntry entry = CacheEntry.create("v", 1L, 1_000L, ttlPolicy.hardExpireAt(1_000L), 0L, ttlPolicy.softExpireAt(0L));

    assertThat(entry.getSoftExpireAtMs())
      .as("one sentinel for \"no soft window\", outside the range of any reachable instant")
      .isEqualTo(Long.MAX_VALUE);
    assertThat(ttlPolicy.isSoftExpired(entry, Long.MIN_VALUE)).isFalse();
    assertThat(ttlPolicy.isSoftExpired(entry, Long.MAX_VALUE - 1L)).isFalse();
  }

  @Test
  void aForcedSoftDeadlineBeforeANegativeClockIsStale() {
    shiftMonotonicBaseTo(-10_000L);
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaProperties());
    long now = TimeSource.monotonicMillis();

    CacheEntry entry = CacheEntry.create("v", 1L, 60_000L, ttlPolicy.hardExpireAt(60_000L), 5_000L, now - 1L);

    assertThat(entry.getSoftExpireAtMs()).isNegative();
    assertThat(ttlPolicy.isSoftExpired(entry, now))
      .as("closing the window one millisecond before the sample must read as stale")
      .isTrue();
  }

  @Test
  void aSoftWindowOnANegativeClockStillCloses() {
    shiftMonotonicBaseTo(-10_000L);
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaProperties());
    long now = TimeSource.monotonicMillis();

    CacheEntry entry = CacheEntry.create(
      "v",
      1L,
      60_000L,
      ttlPolicy.hardExpireAt(60_000L, now),
      1_000L,
      ttlPolicy.softExpireAt(1_000L, now)
    );

    assertThat(ttlPolicy.isSoftExpired(entry, now)).isFalse();
    assertThat(ttlPolicy.isSoftExpired(entry, now + 1_001L)).isTrue();
  }

  private static void shiftMonotonicBaseTo(long target) {
    TimeSource.setTimeOffsetForTest(0L, target - TimeSource.monotonicMillis());
  }
}
