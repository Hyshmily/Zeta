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
package io.github.hyshmily.zeta.worker.detection.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaLocks;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

/** The wheel count is aligned so masked selection keeps every wheel on its own registry stripes. */
@ZetaUnitTest
@ResourceLock(value = ZetaLocks.TIME_SOURCE, mode = ResourceAccessMode.READ)
class CoolingWheelsTest {

  @Test
  void alignPowerOfTwoRoundsUpWithinTheBound() {
    assertThat(CoolingWheels.alignPowerOfTwo(1)).isEqualTo(1);
    assertThat(CoolingWheels.alignPowerOfTwo(2)).isEqualTo(2);
    assertThat(CoolingWheels.alignPowerOfTwo(3)).isEqualTo(4);
    assertThat(CoolingWheels.alignPowerOfTwo(5)).isEqualTo(8);
    assertThat(CoolingWheels.alignPowerOfTwo(64)).isEqualTo(64);
    assertThat(CoolingWheels.alignPowerOfTwo(100)).isEqualTo(128);
    assertThat(CoolingWheels.alignPowerOfTwo(0)).as("a non-positive request still yields one wheel").isEqualTo(1);
    assertThat(CoolingWheels.alignPowerOfTwo(1_000)).as("the bound keeps the alignment finite").isEqualTo(128);
  }

  @Test
  void aNonPowerOfTwoRequestStartsTheAlignedNumberOfWheels() {
    assertThat(new CoolingWheels(3).size()).isEqualTo(4);
    assertThat(new CoolingWheels(8).size()).isEqualTo(8);
  }

  /**
   * The wheel index is the low bits of the same spread hash the registry masks for its stripe, so a
   * stripe belongs to exactly one wheel: two cooling threads never wait on the same lock, and the
   * stripe array (at least 256 entries) always covers the wheel mask.
   */
  @Test
  void aStripeBelongsToOneWheel() {
    CoolingWheels wheels = new CoolingWheels(3);
    int stripeMask = 255;
    Map<Integer, TimerWheel> wheelByStripe = new HashMap<>();
    for (int hash = 0; hash < 100_000; hash++) {
      int spread = hash ^ (hash >>> 16);
      int stripe = spread & stripeMask;
      TimerWheel wheel = wheels.select(spread);
      TimerWheel previous = wheelByStripe.putIfAbsent(stripe, wheel);
      assertThat(previous == null || previous == wheel)
        .as("stripe %d stays on one wheel", stripe)
        .isTrue();
    }
    assertThat(new HashSet<>(wheelByStripe.values())).as("every aligned wheel owns stripes").hasSize(4);
  }
}
