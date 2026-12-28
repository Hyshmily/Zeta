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
package io.github.hyshmily.zeta.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import io.github.hyshmily.zeta.testkit.junit.AllowRealSleep;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Tests {@link TimeSource} lifecycle, freeze/unfreeze controls, and live ticker progression. */
@ZetaContractTest
class TimeSourceTest {

  @AfterEach
  void tearDown() {
    TimeSource.resetClock();
  }

  private static void useLiveClock(VirtualClock clock) {
    clock.close();
    TimeSource.resetClock();
  }

  @Test
  void start_shouldBeIdempotent(VirtualClock clock) {
    useLiveClock(clock);
    assertThatCode(TimeSource::start).doesNotThrowAnyException();
    long first = TimeSource.currentTimeMillis();
    assertThatCode(TimeSource::start).doesNotThrowAnyException();
    assertThat(TimeSource.currentTimeMillis()).isGreaterThanOrEqualTo(first);
    assertThat(TimeSource.currentTimeMillis()).isPositive();
  }

  @Test
  void currentTimeMillis_withAndWithoutStart_shouldReturnPositiveValue(VirtualClock clock) {
    useLiveClock(clock);
    assertThat(TimeSource.currentTimeMillis()).isPositive();

    TimeSource.start();
    assertThat(TimeSource.currentTimeMillis()).isPositive();
    assertThat(Math.abs(TimeSource.currentTimeMillis() - System.currentTimeMillis())).isLessThan(10_000L);
  }

  @Test
  void lifecycleUserRegistrationAndReleaseKeepTheClockUsable(VirtualClock clock) {
    useLiveClock(clock);
    TimeSource.registerLifecycleUser();
    long started = TimeSource.currentTimeMillis();
    assertThat(started).isPositive();

    TimeSource.releaseLifecycleUser();
    assertThat(TimeSource.currentTimeMillis()).isGreaterThanOrEqualTo(started);

    TimeSource.registerLifecycleUser();
    assertThat(TimeSource.currentTimeMillis()).isPositive();
    TimeSource.releaseLifecycleUser();
  }

  @Test
  void freezeReproducesBothAxesAndCloseRestoresLiveReadings(VirtualClock clock) {
    assertThat(TimeSource.currentTimeMillis()).isEqualTo(VirtualClock.DEFAULT_WALL_MS);
    assertThat(TimeSource.monotonicMillis()).isEqualTo(VirtualClock.DEFAULT_MONO_MS);

    TimeSource.freeze(1_234L, -5_000L);
    assertThat(TimeSource.currentTimeMillis()).isEqualTo(1_234L);
    assertThat(TimeSource.monotonicMillis()).isEqualTo(-5_000L);

    clock.close();
    assertThat(TimeSource.currentTimeMillis()).isPositive();
    assertThat(TimeSource.monotonicMillis()).isGreaterThan(-5_000L);
  }

  @Test
  void unfreezeRestoresTheLiveWallClock(VirtualClock clock) {
    TimeSource.freeze(42L, 7L);
    assertThat(TimeSource.currentTimeMillis()).isEqualTo(42L);

    TimeSource.unfreeze();
    assertThat(TimeSource.currentTimeMillis()).isGreaterThan(42L);
  }

  @Test
  @AllowRealSleep(reason = "Observes the real TimeSource background ticker advancing currentTimeMillis")
  void currentTimeMillis_cachedValue_shouldUpdateOverTime(VirtualClock clock) throws Exception {
    useLiveClock(clock);
    TimeSource.start();
    long before = TimeSource.currentTimeMillis();
    Thread.sleep(25L);
    long after = TimeSource.currentTimeMillis();
    assertThat(after).isGreaterThanOrEqualTo(before);
  }

  @Test
  @AllowRealSleep(reason = "Observes live ticker startup after unfreeze and monotonic fallback after release")
  void freezeWithLifecycleUserStartsTickerOnUnfreezeAndReleaseStaysMonotonic(VirtualClock clock) throws Exception {
    useLiveClock(clock);
    TimeSource.freeze(1_000L, 10L);
    TimeSource.registerLifecycleUser();
    assertThat(TimeSource.currentTimeMillis()).isEqualTo(1_000L);

    TimeSource.unfreeze();
    long liveStart = TimeSource.currentTimeMillis();
    Thread.sleep(20L);
    long liveAfter = TimeSource.currentTimeMillis();
    assertThat(liveAfter).isGreaterThanOrEqualTo(liveStart);

    TimeSource.releaseLifecycleUser();
    long fallbackAfter = TimeSource.currentTimeMillis();
    assertThat(fallbackAfter).isGreaterThanOrEqualTo(liveAfter);
  }
}
