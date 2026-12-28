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

import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * {@link TtlPolicy} deadline arithmetic under negative, virtual, and near-ceiling monotonic clocks.
 */
@ZetaContractTest
class CacheEntryDeadlineTest {

  @Test
  void aFiniteTtlUnderANegativeClockStaysFinite() {
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    long now = -10_000L;

    CacheEntry entry = CacheEntry.create("v", 1L, 1_000L, ttlPolicy.hardExpireAt(1_000L, now), 0L, Long.MAX_VALUE);

    assertThat(entry.getHardExpireAtMs())
      .as("a negative deadline is a valid instant, not an overflow")
      .isNegative()
      .isNotEqualTo(Long.MAX_VALUE);
    assertThat(entry.getHardTtlMs()).isEqualTo(1_000L);
  }

  @Test
  void aTtlThatWouldOverflowSaturatesAtPermanent() {
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    long now = Long.MAX_VALUE - 5_000L;

    CacheEntry entry = CacheEntry.create("v", 1L, 10_000L, ttlPolicy.hardExpireAt(10_000L, now), 0L, Long.MAX_VALUE);

    assertThat(entry.getHardExpireAtMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(entry.getHardTtlMs()).isEqualTo(10_000L);
  }

  @Test
  void aDisabledSoftWindowStaysClosedOnEveryAxis() {
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    long now = -10_000L;

    CacheEntry entry = CacheEntry.create(
      "v",
      1L,
      1_000L,
      ttlPolicy.hardExpireAt(1_000L, now),
      0L,
      ttlPolicy.softExpireAt(0L, now)
    );

    assertThat(entry.getSoftExpireAtMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(ttlPolicy.isSoftExpired(entry, Long.MIN_VALUE)).isFalse();
    assertThat(ttlPolicy.isSoftExpired(entry, Long.MAX_VALUE - 1L)).isFalse();
  }

  @Test
  void aForcedSoftDeadlineBeforeANegativeClockIsStale() {
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    long now = -10_000L;

    CacheEntry entry = CacheEntry.create("v", 1L, 60_000L, ttlPolicy.hardExpireAt(60_000L, now), 5_000L, now - 1L);

    assertThat(entry.getSoftExpireAtMs()).isNegative();
    assertThat(ttlPolicy.isSoftExpired(entry, now)).isTrue();
  }

  @Test
  void aSoftWindowOnANegativeClockStillCloses() {
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    long now = -10_000L;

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

  @Test
  void noArgDeadlinesTrackVirtualClockAdvancement(VirtualClock clock) {
    ZetaCacheProperties properties = new ZetaCacheProperties();
    properties.setTtlJitter(0.0d);
    TtlPolicy ttlPolicy = new TtlPolicy(properties);

    CacheEntry entry = CacheEntry.create(
      "v",
      1L,
      5_000L,
      ttlPolicy.hardExpireAt(5_000L),
      1_000L,
      ttlPolicy.softExpireAt(1_000L)
    );
    assertThat(ttlPolicy.isSoftExpired(entry, TimeSource.monotonicMillis())).isFalse();
    assertThat(ttlPolicy.isLogicallyExpired(entry, TimeSource.monotonicMillis())).isFalse();

    clock.advanceMono(Duration.ofMillis(1_000L));
    assertThat(ttlPolicy.isSoftExpired(entry, TimeSource.monotonicMillis())).isTrue();
    assertThat(ttlPolicy.isLogicallyExpired(entry, TimeSource.monotonicMillis())).isFalse();

    clock.advanceMono(Duration.ofMillis(4_000L));
    assertThat(ttlPolicy.isLogicallyExpired(entry, TimeSource.monotonicMillis())).isTrue();
  }
}
