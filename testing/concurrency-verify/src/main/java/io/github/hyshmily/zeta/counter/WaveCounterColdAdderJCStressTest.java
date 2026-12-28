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
 * Verifies base-to-overflow spill visibility and exact sum conservation in
 * {@link WaveCounter.ColdAdder}.
 */
@JCStressTest
@Outcome(id = "1, 7", expect = ACCEPTABLE, desc = "Reader observed initial seed; final sum is exact.")
@Outcome(id = "3, 7", expect = ACCEPTABLE, desc = "Reader observed +2; final sum is exact.")
@Outcome(id = "5, 7", expect = ACCEPTABLE, desc = "Reader observed +4; final sum is exact.")
@Outcome(id = "7, 7", expect = ACCEPTABLE, desc = "Reader observed both updates; final sum is exact.")
@Outcome(expect = FORBIDDEN, desc = "Lost update, double count, or torn base/overflow observation.")
@State
public class WaveCounterColdAdderJCStressTest {

  private final WaveCounter.ColdAdder adder = new WaveCounter.ColdAdder(1L);

  @Actor
  public void addTwo() {
    adder.add(2L);
  }

  @Actor
  public void addFour() {
    adder.add(4L);
  }

  @Actor
  public void read(II_Result r) {
    r.r1 = (int) adder.sum();
  }

  @Arbiter
  public void check(II_Result r) {
    r.r2 = (int) adder.sum();
  }
}
