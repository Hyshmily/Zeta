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
package io.github.hyshmily.zeta.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.testkit.time.ClockControl;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Verifies axis advancement, wall skew clamping, reset, close, and {@link ClockControl} delegation. */
@ZetaUnitTest
class VirtualClockTest {

  @Test
  void advancesAxesSkewsWallAndDelegatesToClockControl() {
    StubClockControl control = new StubClockControl();
    try (VirtualClock clock = new VirtualClock(control)) {
      assertThat(control.wallMs).isEqualTo(VirtualClock.DEFAULT_WALL_MS);
      assertThat(control.monoMs).isEqualTo(VirtualClock.DEFAULT_MONO_MS);

      clock.advance(Duration.ofSeconds(10));
      assertThat(clock.wallMillis()).isEqualTo(VirtualClock.DEFAULT_WALL_MS + 10_000L);
      assertThat(clock.monoMillis()).isEqualTo(VirtualClock.DEFAULT_MONO_MS + 10_000L);
      assertThat(clock.nanoSource().getAsLong()).isEqualTo((VirtualClock.DEFAULT_MONO_MS + 10_000L) * 1_000_000L);

      clock.advanceMono(Duration.ofSeconds(5));
      assertThat(clock.wallMillis()).isEqualTo(VirtualClock.DEFAULT_WALL_MS + 10_000L);
      assertThat(clock.monoMillis()).isEqualTo(VirtualClock.DEFAULT_MONO_MS + 15_000L);

      clock.skewWall(Duration.ofSeconds(-20));
      assertThat(clock.wallMillis()).isEqualTo(VirtualClock.DEFAULT_WALL_MS - 10_000L);
      assertThat(control.wallMs).isEqualTo(clock.wallMillis());
      assertThat(control.monoMs).isEqualTo(clock.monoMillis());

      clock.skewWall(Duration.ofMillis(-VirtualClock.DEFAULT_WALL_MS));
      assertThat(clock.wallMillis()).isEqualTo(1L);

      clock.reset();
      assertThat(clock.wallMillis()).isEqualTo(VirtualClock.DEFAULT_WALL_MS);
      assertThat(clock.monoMillis()).isEqualTo(VirtualClock.DEFAULT_MONO_MS);
      assertThat(control.resets).isEqualTo(1);
    }
    assertThat(control.clears).isEqualTo(1);
  }

  private static final class StubClockControl implements ClockControl {

    private int clears;
    private int resets;
    private long monoMs;
    private long wallMs;

    @Override
    public void freeze(long wallMs, long monoMs) {
      this.wallMs = wallMs;
      this.monoMs = monoMs;
    }

    @Override
    public void clear() {
      clears++;
    }

    @Override
    public void reset() {
      resets++;
    }
  }
}
