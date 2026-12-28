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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Unit contracts for {@link TtlPolicy} overloads, snapshots, duration bounds, and jitter arithmetic. */
@ZetaUnitTest
class TtlPolicyTest {

  private static final long MAX_JITTER_MS = Long.MAX_VALUE / 2;
  private static final long MAX_ENCODABLE_MS = (long) Integer.MAX_VALUE * 1_000L;

  @Test
  void clockOverloadsViewAndSnapshotReflectCurrentDeadlines() {
    ZetaCacheProperties props = new ZetaCacheProperties();
    props.setHardTtl("12345");
    TtlPolicy policy = new TtlPolicy(props);

    long now = TimeSource.monotonicMillis();
    CacheEntry live = CacheEntry.create("live", 1L, 60_000L, now + 60_000L, 60_000L, now + 60_000L);
    CacheEntry expired = CacheEntry.create("old", 2L, 1_000L, now - 1_000L, 1_000L, now - 1_000L);

    assertThat(policy.effectiveHardTtlMs()).isEqualTo(12_345L);
    assertThat(TtlPolicy.resolveSoftTtl(0L, 0L)).isZero();
    assertThat(TtlPolicy.resolveSoftTtl(6_789L, 0L)).isEqualTo(6_789L);
    assertThat(TtlPolicy.resolveSoftTtl(-1L, 0L)).isZero();
    assertThat(policy.isLogicallyExpired(live)).isFalse();
    assertThat(policy.isLogicallyExpired(expired)).isTrue();
    assertThat(policy.isLive(null)).isFalse();
    assertThat(policy.isLive(live)).isTrue();
    assertThat(policy.isLive(expired)).isFalse();
    assertThat(policy.isSoftExpired(null)).isTrue();
    assertThat(policy.isSoftExpired(live)).isFalse();
    assertThat(policy.isSoftExpired(expired)).isTrue();

    assertThat(policy.view(null, now)).isNull();
    EntryView liveView = policy.view(live, now);
    assertThat(liveView).isNotNull();
    assertThat(liveView.value()).isEqualTo("live");
    assertThat(liveView.isSoftExpired()).isFalse();
    assertThat(liveView.isHardExpired()).isFalse();

    Cache<String, CacheEntry> table = Caffeine.newBuilder().build();
    table.put("k", expired);
    assertThat(policy.snapshot(table, "missing")).isNull();
    EntryView snap = policy.snapshot(table, "k");
    assertThat(snap).isNotNull();
    assertThat(snap.value()).isEqualTo("old");
    assertThat(snap.isSoftExpired()).isTrue();
    assertThat(snap.isHardExpired()).isTrue();
  }

  @Test
  void requireDurationMsAcceptsOneMsAndRejectsAboveEncodableRange() {
    assertThat(TtlPolicy.requireDurationMs(Duration.ofMillis(1L), "hardTtl")).isEqualTo(1L);
    assertThat(TtlPolicy.requireDurationMs(Duration.ofMillis(MAX_ENCODABLE_MS), "hardTtl")).isEqualTo(MAX_ENCODABLE_MS);
    assertThatThrownBy(() -> TtlPolicy.requireDurationMs(Duration.ofNanos(999_999L), "hardTtl"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("at least 1ms");
    assertThatThrownBy(() -> TtlPolicy.requireDurationMs(Duration.ofMillis(MAX_ENCODABLE_MS + 1L), "hardTtl"))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("out of range");
  }

  @Test
  void expireAtAppliesSubtractiveJitterWithinBoundsAndLeavesPermanentUnchanged() {
    ZetaCacheProperties props = new ZetaCacheProperties();
    props.setTtlJitter(0.25d);
    TtlPolicy policy = new TtlPolicy(props);

    for (int i = 0; i < 50; i++) {
      assertThat(policy.hardExpireAt(1_000L, 500L)).isBetween(1_250L, 1_500L);
      assertThat(policy.softExpireAt(1_000L, 500L)).isBetween(1_250L, 1_500L);
    }
    assertThat(policy.hardExpireAt(Long.MAX_VALUE, 0L)).isEqualTo(Long.MAX_VALUE);
    assertThat(policy.softExpireAt(Long.MAX_VALUE, 0L)).isEqualTo(Long.MAX_VALUE);

    props.setTtlJitter(0.9d);
    assertThat(policy.hardExpireAt(Long.MAX_VALUE - 1L, 0L)).isBetween(
      Long.MAX_VALUE - 1L - MAX_JITTER_MS,
      Long.MAX_VALUE - 1L
    );
  }

  @Test
  void expireAtSkipsJitterForNonPositiveOrNanInputsAndSaturatesAtMax() {
    ZetaCacheProperties props = new ZetaCacheProperties();
    TtlPolicy strict = new TtlPolicy(props);

    props.setTtlJitter(Double.NaN);
    assertThat(strict.hardExpireAt(1_000L, 10L)).isEqualTo(1_010L);

    props.setTtlJitter(-0.5d);
    assertThat(strict.hardExpireAt(1_000L, 10L)).isEqualTo(1_010L);

    props.setTtlJitter(0.5d);
    assertThat(strict.hardExpireAt(0L, 10L)).isEqualTo(11L);
    assertThat(strict.hardExpireAt(-5L, 10L)).isEqualTo(11L);
    assertThat(strict.hardExpireAt(1L, 10L)).isEqualTo(11L);

    props.setTtlJitter(0.0d);
    assertThat(strict.hardExpireAt(100L, Long.MAX_VALUE - 100L)).isEqualTo(Long.MAX_VALUE);
    assertThat(strict.hardExpireAt(100L, Long.MAX_VALUE - 101L)).isEqualTo(Long.MAX_VALUE - 1L);
  }
}
