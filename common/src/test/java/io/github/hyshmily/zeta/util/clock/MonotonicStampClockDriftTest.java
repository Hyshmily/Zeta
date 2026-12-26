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
package io.github.hyshmily.zeta.util.clock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.contract.StampClockContract;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Tests anti-drift bounds, pre-EPOCH rejection, skew retention, and {@link StampClockContract}. */
@ZetaContractTest
class MonotonicStampClockDriftTest implements StampClockContract {

  @Override
  public StampClock createClock(long nodeId, long maxForwardDriftMs) {
    return new MonotonicStampClock(nodeId, maxForwardDriftMs, () -> VirtualClock.DEFAULT_WALL_MS);
  }

  @Test
  void rejectsInvalidConstructorArgumentsAndPreEpochClock() {
    assertThatThrownBy(() -> new MonotonicStampClock(-1L, 1_000L, () -> VirtualClock.DEFAULT_WALL_MS)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new MonotonicStampClock(1_024L, 1_000L, () -> VirtualClock.DEFAULT_WALL_MS)).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() -> new MonotonicStampClock(1L, -1L, () -> VirtualClock.DEFAULT_WALL_MS)).isInstanceOf(
      IllegalArgumentException.class
    );

    MonotonicStampClock preEpoch = new MonotonicStampClock(1L, 1_000L, () -> StampClock.EPOCH - 1L);
    assertThatThrownBy(preEpoch::nextStamp).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void acceptsStampAtExactForwardDriftBoundAndRejectsOneMillisBeyond(VirtualClock clock) {
    AtomicLong wall = new AtomicLong(VirtualClock.DEFAULT_WALL_MS);
    long boundMs = 5_000L;
    MonotonicStampClock stampClock = new MonotonicStampClock(1L, boundMs, wall::get);

    long atBound = ((wall.get() + boundMs - StampClock.EPOCH) << StampClock.TIMESTAMP_SHIFT) | (9L << 12);
    long beyondBound = ((wall.get() + boundMs + 1L - StampClock.EPOCH) << StampClock.TIMESTAMP_SHIFT) | (9L << 12);

    assertThat(stampClock.observe(atBound)).isTrue();
    assertThat(stampClock.nextStamp()).isGreaterThan(atBound);

    assertThat(stampClock.observe(beyondBound)).isFalse();
    assertThat(stampClock.skewMillis()).isGreaterThanOrEqualTo(boundMs);

    clock.advanceMono(Duration.ofSeconds(61));
    assertThat(stampClock.skewMillis()).isEqualTo(boundMs + 1L);
  }
}
