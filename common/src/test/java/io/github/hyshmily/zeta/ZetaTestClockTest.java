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
package io.github.hyshmily.zeta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

/** Tests {@link ZetaTestClock} deterministic freezing, advancement, validation, and Caffeine ticker integration. */
@ZetaUnitTest
@ResourceLock(ZetaLocks.TIME_SOURCE)
class ZetaTestClockTest {

  @Test
  void fixedAndAdvanceDriveTimeSourceAndTickerDeterministically() {
    try (ZetaTestClock clock = ZetaTestClock.fixed(5_000L, 200L)) {
      assertThat(clock.wallMillis()).isEqualTo(5_000L);
      assertThat(clock.monoMillis()).isEqualTo(200L);
      assertThat(TimeSource.currentTimeMillis()).isEqualTo(5_000L);
      assertThat(TimeSource.monotonicMillis()).isEqualTo(200L);
      assertThat(clock.read()).isEqualTo(TimeUnit.MILLISECONDS.toNanos(200L));

      clock.advance(Duration.ofSeconds(3)).advanceMillis(250L);

      assertThat(clock.wallMillis()).isEqualTo(8_250L);
      assertThat(clock.monoMillis()).isEqualTo(3_450L);
      assertThat(TimeSource.currentTimeMillis()).isEqualTo(8_250L);
      assertThat(TimeSource.monotonicMillis()).isEqualTo(3_450L);
      assertThat(clock.read()).isEqualTo(TimeUnit.MILLISECONDS.toNanos(3_450L));
    }
    assertThat(TimeSource.currentTimeMillis()).isGreaterThan(8_250L);
  }

  @Test
  void defaultFactoryAndValidationMatchContract() {
    try (ZetaTestClock clock = ZetaTestClock.fixed()) {
      assertThat(clock.wallMillis()).isPositive();
      assertThat(clock.monoMillis()).isPositive();
      assertThatThrownBy(() -> clock.advance(null)).isInstanceOf(NullPointerException.class);
      assertThatThrownBy(() -> clock.advance(Duration.ofMillis(-1))).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> clock.advanceMillis(-1L)).isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void customizerInstallsClockAsCaffeineTicker() {
    try (ZetaTestClock clock = ZetaTestClock.fixed()) {
      Caffeine<String, CacheEntry> caffeine = (Caffeine<String, CacheEntry>) (Caffeine<
        ?,
        ?
      >) Caffeine.newBuilder().expireAfterWrite(Duration.ofSeconds(5));
      clock.customizer().customize(new ZetaCacheBuilder(caffeine, new TtlPolicy(new ZetaCacheProperties())));
      Cache<String, CacheEntry> cache = caffeine.build();

      cache.put("k", CacheEntry.create("v", 1L, 5_000L, Long.MAX_VALUE, 0L, Long.MAX_VALUE));
      assertThat(cache.getIfPresent("k")).isNotNull();

      clock.advance(Duration.ofSeconds(6));
      assertThat(cache.getIfPresent("k")).isNull();
    }
  }
}
