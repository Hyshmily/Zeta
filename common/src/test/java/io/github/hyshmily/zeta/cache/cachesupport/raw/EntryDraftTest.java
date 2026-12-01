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
 * {@link EntryDraft.SYSTEM} deadline arithmetic. The saturation decision belongs to the clock
 * sample, not the sum: the monotonic base is negative under a test clock or a negative-offset base,
 * and a finite TTL still has to produce a finite future instant there.
 */
class EntryDraftTest {

  @AfterEach
  void resetClock() {
    TimeSource.setTimeOffsetForTest(0L, 0L);
  }

  @Test
  void aFiniteTtlUnderANegativeClockStaysFinite() {
    // Shift the monotonic base to -10s: a 1s TTL expires at -9s, far inside the long range.
    shiftMonotonicBaseTo(-10_000L);

    CacheEntry entry = EntryDraft.blank(null).value("v").version(1L).ttl(1_000L, 0L).build();

    assertThat(entry.getHardExpireAtMs())
      .as("a negative deadline is a valid instant, not an overflow")
      .isNegative()
      .isNotEqualTo(Long.MAX_VALUE);
    assertThat(entry.getHardTtlMs()).isEqualTo(1_000L);
  }

  @Test
  void aTtlThatWouldOverflowSaturatesAtPermanent() {
    // Within one 10s TTL of the ceiling, with headroom so clock drift cannot wrap the base itself.
    shiftMonotonicBaseTo(Long.MAX_VALUE - 5_000L);

    CacheEntry entry = EntryDraft.blank(null).value("v").version(1L).ttl(10_000L, 0L).build();

    assertThat(entry.getHardExpireAtMs()).isEqualTo(Long.MAX_VALUE);
    assertThat(entry.getHardTtlMs()).isEqualTo(10_000L);
  }

  @Test
  void aDisabledSoftWindowStaysClosedOnEveryAxis() {
    shiftMonotonicBaseTo(-10_000L);
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaProperties());

    CacheEntry entry = EntryDraft.blank(null).value("v").version(1L).ttl(1_000L, 0L).build();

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

    CacheEntry entry = EntryDraft.blank(ttlPolicy)
      .value("v")
      .version(1L)
      .ttl(60_000L, 5_000L)
      .softExpiryAt(now - 1L)
      .build();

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

    CacheEntry entry = EntryDraft.blank(ttlPolicy).value("v").version(1L).ttl(60_000L, 1_000L).build();

    assertThat(ttlPolicy.isSoftExpired(entry, now)).isFalse();
    assertThat(ttlPolicy.isSoftExpired(entry, now + 1_001L)).isTrue();
  }

  private static void shiftMonotonicBaseTo(long target) {
    TimeSource.setTimeOffsetForTest(0L, target - TimeSource.monotonicMillis());
  }
}
