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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.ModelCheckingOptions;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.Validate;
import org.junit.jupiter.api.Test;

/**
 * Verifies linearizability of {@link SlidingWindowDetector} on single-slice admission/additions and
 * cross-slice record-then-sum histories.
 */
@ZetaConcurrencyTest
public class SlidingWindowDetectorLincheckTest {

  private static final long SLICE_MS = 25L;
  private static final WindowGeometry GEOMETRY = WindowGeometry.of(100L, 4);

  @Test
  void singleSliceLinearizability() {
    new ModelCheckingOptions()
      .actorsBefore(1)
      .threads(2)
      .actorsPerThread(2)
      .actorsAfter(1)
      .iterations(30)
      .invocationsPerIteration(500)
      .check(SingleSliceScenario.class);
  }

  @Test
  void crossSliceRecordAndSumLinearizability() {
    new ModelCheckingOptions()
      .actorsBefore(1)
      .threads(2)
      .actorsPerThread(2)
      .actorsAfter(1)
      .iterations(30)
      .invocationsPerIteration(500)
      .check(CrossSliceScenario.class);
  }

  /** Same-slice additions stay on the single-slot CAS path alongside stale eviction and exact sums. */
  public static class SingleSliceScenario {

    private final SlidingWindowDetector detector = new SlidingWindowDetector(GEOMETRY, 16L);

    @Operation
    public long addCount(@Param(gen = IntGen.class, conf = "1:3") int delta) {
      return detector.addCountAtSlice("k", delta, 1L);
    }

    @Operation
    public void evictStale(@Param(gen = IntGen.class, conf = "25:100") int staleMs) {
      detector.evictStale(staleMs);
    }

    @Operation
    public long windowSum(@Param(gen = IntGen.class, conf = "0:5") int slice) {
      return detector.windowSumAt("k", slice * SLICE_MS);
    }
  }

  /** Cross-slice recording triggers ring inflation alongside stale eviction and quiescent invariants. */
  public static class CrossSliceScenario {

    private final SlidingWindowDetector detector = new SlidingWindowDetector(GEOMETRY, 16L);

    @Operation
    public void recordCount(
      @Param(gen = IntGen.class, conf = "1:3") int delta,
      @Param(gen = IntGen.class, conf = "0:3") int slice
    ) {
      detector.recordCountAtSlice("k", delta, slice);
    }

    @Operation
    public void evictStale(@Param(gen = IntGen.class, conf = "25:100") int staleMs) {
      detector.evictStale(staleMs);
    }

    @Validate
    public void validate() {
      assertThat(detector.activeWindows()).isBetween(0, 1);
      assertThat(detector.windowSumAt("k", 3 * SLICE_MS)).isNotNegative();
    }
  }
}
