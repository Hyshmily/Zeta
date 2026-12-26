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
package io.github.hyshmily.zeta.worker.detection.window;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.I_Result;

/**
 * Verifies that publishing {@link SlidingWindowDetector.KeyWindow#slices} never exposes a ring
 * missing the migrated {@link SlidingWindowDetector.KeyWindow#singleSlot} count.
 */
@JCStressTest
@Outcome(id = "5", expect = ACCEPTABLE, desc = "Observed migrated count before the slice-11 add.")
@Outcome(id = "12", expect = ACCEPTABLE, desc = "Observed both the migrated count and the slice-11 add.")
@Outcome(id = "-2", expect = ACCEPTABLE, desc = "Observed the INFLATED sentinel before ring publication.")
@Outcome(id = "0", expect = FORBIDDEN, desc = "Observed a ring missing both counts.")
@Outcome(id = "7", expect = FORBIDDEN, desc = "Observed the slice-11 add without the migrated slice-10 count.")
@State
public class KeyWindowMigrationJCStressTest {

  private static final WindowGeometry GEOMETRY = WindowGeometry.of(100L, 4);
  private static final long INFLATED = -1L;

  private final SlidingWindowDetector detector = new SlidingWindowDetector(GEOMETRY, 16L);
  private final SlidingWindowDetector.KeyWindow window = new SlidingWindowDetector.KeyWindow(10L, 5);

  @Actor
  public void migrate() {
    long[] ring = detector.inflate(window);
    detector.addToSlot(window, ring, 7, 11L);
  }

  @Actor
  public void read(I_Result r) {
    long[] ring = window.slices;
    if (ring != null) {
      r.r1 = (int) SlidingWindowDetector.sumRange(ring, 11L, 5);
      return;
    }
    long slot = window.singleSlot;
    r.r1 = slot == INFLATED ? -2 : SlidingWindowDetector.count(slot);
  }
}
