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

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;

/**
 * Verifies release/acquire publication between {@link WaveCounter.Ceils#addOrBypass} and
 * {@link WaveCounter.Ceils#tryDrainInto} across the occupancy bitmap.
 */
@JCStressTest
@Outcome(id = "0, 7", expect = ACCEPTABLE, desc = "Drain ran before occupancy publication; arbiter merged the slot.")
@Outcome(id = "7, 7", expect = ACCEPTABLE, desc = "Drain observed the complete slot and arbiter stayed exact.")
@Outcome(expect = FORBIDDEN, desc = "Drain observed a partial or corrupted slot entry.")
@State
public class WaveCounterCeilsJCStressTest {

  private static final int HASH = 0x1234_5678;
  private static final String KEY = "hot";

  private final WaveCounter owner = new WaveCounter(snapshot -> {}, 0, null, 500L);
  private final WaveCounter.Reservoir reservoir = new WaveCounter.Reservoir();
  private final WaveCounter.Ceils ceils = new WaveCounter.Ceils();

  @Actor
  public void write() {
    ceils.addOrBypass(owner, KEY, 7L, HASH, -1);
  }

  @Actor
  public void drain(II_Result r) {
    ceils.tryDrainInto(owner, reservoir);
    WaveCounter.ColdAdder adder = reservoir.map.get(KEY);
    r.r1 = adder == null ? 0 : (int) adder.sum();
  }

  @Arbiter
  public void check(II_Result r) {
    ceils.tryDrainInto(owner, reservoir);
    WaveCounter.ColdAdder adder = reservoir.map.get(KEY);
    r.r2 = adder == null ? -1 : (int) adder.sum();
  }
}
