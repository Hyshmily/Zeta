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
package io.github.hyshmily.zeta.counter;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.StressOptions;
import org.jetbrains.lincheck.datastructures.Validate;
import org.junit.jupiter.api.Test;

/**
 * Verifies count conservation on {@link WaveCounter.Ceils} under concurrent single-writer updates
 * and single-drainer delta merges.
 */
@ZetaConcurrencyTest
public class WaveCounterCeilsLincheckTest {

  private static final String[] KEYS = { "k0", "k1", "k2" };
  private static final int[] HASHES = { hashOf(KEYS[0]), hashOf(KEYS[1]), hashOf(KEYS[2]) };

  private final WaveCounter owner = new WaveCounter(snapshot -> {}, 0, null, 500L);
  private final WaveCounter.Reservoir reservoir = new WaveCounter.Reservoir();
  private final WaveCounter.Ceils ceils = new WaveCounter.Ceils();
  private final long[] expected = new long[KEYS.length];

  private static int hashOf(String key) {
    int h = key.hashCode();
    return h == 0 ? Integer.MIN_VALUE : h;
  }

  @Operation(nonParallelGroup = "writer")
  public void add(
    @Param(gen = IntGen.class, conf = "0:2") int keyIndex,
    @Param(gen = IntGen.class, conf = "1:4") int delta
  ) {
    String key = KEYS[keyIndex];
    int hash = HASHES[keyIndex];
    if (!ceils.tryFastAdd(key, delta) && ceils.tryDirectHit(key, delta, hash) != WaveCounter.Ceils.DIRECT_HIT) {
      assertThat(ceils.addOrBypass(owner, key, delta, hash, -1)).isTrue();
    }
    expected[keyIndex] += delta;
  }

  @Operation(nonParallelGroup = "writer")
  public void discharge() {
    ceils.dischargeInto(owner, reservoir);
  }

  @Operation(nonParallelGroup = "drainer")
  public void drain() {
    if (ceils.hasAnyOccupied()) {
      ceils.tryDrainInto(owner, reservoir);
    }
  }

  @Validate
  public void validate() {
    ceils.drainFinal(owner, reservoir);
    for (int i = 0; i < KEYS.length; i++) {
      WaveCounter.ColdAdder adder = reservoir.map.get(KEYS[i]);
      long actual = adder == null ? 0L : adder.sum();
      assertThat(actual).as("key=%s", KEYS[i]).isEqualTo(expected[i]);
    }
  }

  @Test
  void countConservation() {
    new StressOptions()
      .actorsBefore(1)
      .threads(2)
      .actorsPerThread(3)
      .actorsAfter(1)
      .iterations(30)
      .invocationsPerIteration(300)
      .check(getClass());
  }
}
