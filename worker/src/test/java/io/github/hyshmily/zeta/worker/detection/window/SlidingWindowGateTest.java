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

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * The 4-bit counting admission gate: cold keys up to the threshold are absorbed into rotating
 * two-block 4-bit counter pairs, and the report that pushes the sum past the threshold carries the
 * prior absorbed count into the window table exactly once.
 */
@ZetaContractTest
class SlidingWindowGateTest {

  private static SlidingWindowDetector gated() {
    return new SlidingWindowDetector(WindowGeometry.of(4, 4), 0, 1);
  }

  private static SlidingWindowDetector gated(int threshold) {
    return new SlidingWindowDetector(WindowGeometry.of(4, 4), 0, threshold);
  }

  @Test
  void admitThresholdForScalesSafelyAcrossRuleThresholds() {
    assertThat(SlidingWindowDetector.admitThresholdFor(0)).isZero();
    assertThat(SlidingWindowDetector.admitThresholdFor(1)).isZero();
    assertThat(SlidingWindowDetector.admitThresholdFor(2)).isZero();
    assertThat(SlidingWindowDetector.admitThresholdFor(3)).isEqualTo(1);
    assertThat(SlidingWindowDetector.admitThresholdFor(8)).isEqualTo(1);
    assertThat(SlidingWindowDetector.admitThresholdFor(9)).isEqualTo(2);
    assertThat(SlidingWindowDetector.admitThresholdFor(12)).isEqualTo(2);
    assertThat(SlidingWindowDetector.admitThresholdFor(13)).isEqualTo(3);
    assertThat(SlidingWindowDetector.admitThresholdFor(16)).isEqualTo(3);
    assertThat(SlidingWindowDetector.admitThresholdFor(17)).isEqualTo(4);
    assertThat(SlidingWindowDetector.admitThresholdFor(32)).isEqualTo(7);
    assertThat(SlidingWindowDetector.admitThresholdFor(33)).isEqualTo(8);
    assertThat(SlidingWindowDetector.admitThresholdFor(Long.MAX_VALUE)).isEqualTo(8);
  }

  @Test
  void theFirstSingleAccessIsAbsorbedAndTheSecondCarriesBoth() {
    SlidingWindowDetector detector = gated();

    assertThat(detector.addCountAtSlice("scan", 1, 100))
      .as("the first hit is still traffic")
      .isEqualTo(1);
    assertThat(detector.activeWindows()).as("a one-hit key costs one bit, not a window").isZero();

    assertThat(detector.addCountAtSlice("scan", 1, 101))
      .as("the absorbed hit comes back with the second")
      .isEqualTo(2);
    assertThat(detector.activeWindows()).isOne();
  }

  /** A batched report carries its own access count; folding it would lose all but one of them. */
  @Test
  void aBatchOfMoreThanOneAccessIsNeverAbsorbed() {
    SlidingWindowDetector detector = gated();

    assertThat(detector.addCountAtSlice("batch", 500, 100)).isEqualTo(500);
    assertThat(detector.activeWindows()).isOne();
  }

  /** The gate is armed per deployment: without it the first hit creates the window immediately. */
  @Test
  void anUngatedDetectorCreatesTheWindowOnTheFirstHit() {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);

    assertThat(detector.addCountAtSlice("scan", 1, 100)).isEqualTo(1);
    assertThat(detector.activeWindows()).isOne();
  }

  /** A returning key keeps accumulating in its window; the gate only ever sees brand-new keys. */
  @Test
  void aResidentKeyIsNeverConsultedAgain() {
    SlidingWindowDetector detector = gated();
    detector.addCountAtSlice("scan", 1, 100);
    detector.addCountAtSlice("scan", 1, 101);

    assertThat(detector.addCountAtSlice("scan", 1, 102)).isEqualTo(3);
    assertThat(detector.activeWindows()).isOne();
  }

  /**
   * A batch sampled before a window boundary must not clear the block the newer window took over.
   * Clearing it erases the bit the newer window just recorded and rolls the rotation marker back, so
   * the key's next report is absorbed a second time and its window starts one access short.
   */
  @Test
  void aBatchSampledBeforeTheBoundaryDoesNotClearTheNewerWindowsBlock() {
    SlidingWindowDetector detector = gated();

    assertThat(detector.addCountAtSlice("late", 1, 4))
      .as("the first hit costs one bit")
      .isEqualTo(1);
    assertThat(detector.addCountAtSlice("stale", 1, 1))
      .as("a batch from the window that just rotated out")
      .isEqualTo(1);
    assertThat(detector.addCountAtSlice("late", 1, 5))
      .as("the newer window's bit survived the stale batch")
      .isEqualTo(2);
  }

  /**
   * With threshold 1, concurrent first hits never lose an absorbed count: the sole claimant carries
   * the absorbed hit into the window exactly once, so every batch sums to its real access count in
   * one window.
   */
  @Test
  void concurrentFirstHitsAbsorbAtMostOne() throws Exception {
    SlidingWindowDetector detector = gated();
    int threads = 4;
    int rounds = 200;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int round = 0; round < rounds; round++) {
        String key = "scan-" + round;
        long slice = 1_000L + round;
        int before = detector.activeWindows();
        List<Future<Integer>> reports = new ArrayList<>(threads);
        for (int thread = 0; thread < threads; thread++) {
          reports.add(pool.submit(() -> (int) detector.addCountAtSlice(key, 1, slice)));
        }

        for (Future<Integer> report : reports) {
          assertThat(report.get(10, TimeUnit.SECONDS)).isPositive();
        }
        assertThat(detector.activeWindows() - before)
          .as("round %d created one window", round)
          .isOne();
        assertThat(detector.windowSumAt(key, slice))
          .as("round %d: no absorbed hit lost or duplicated", round)
          .isEqualTo(threads);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(3, TimeUnit.SECONDS);
    }
  }

  /**
   * The absorbed access belongs to exactly one window. Handing it to every concurrent loser of the
   * window creation counted it once per loser: four reports of one access each were summed as six,
   * and eight as fourteen, so a key below its threshold could be promoted as HOT.
   */
  @Test
  void concurrentSingleHitsSumToTheirRealAccessCount() throws Exception {
    SlidingWindowDetector detector = gated();
    int threads = 8;
    int rounds = 200;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int round = 0; round < rounds; round++) {
        String key = "burst-" + round;
        long slice = 1_000L + round;
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> reports = new ArrayList<>(threads);
        for (int thread = 0; thread < threads; thread++) {
          reports.add(
            pool.submit(() -> {
              start.await();
              return detector.addCountAtSlice(key, 1, slice);
            })
          );
        }
        start.countDown();
        for (Future<Long> report : reports) {
          report.get(10, TimeUnit.SECONDS);
        }

        assertThat(detector.windowSumAt(key, slice))
          .as("round %d: one access per report, absorbed hit included exactly once", round)
          .isEqualTo(threads);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(3, TimeUnit.SECONDS);
    }
  }

  @Test
  void countingGateAbsorbsUpToThresholdAndCarriesPriorCountOnAdmission() {
    SlidingWindowDetector detector = gated(8);

    assertThat(detector.addCountAtSlice("cold-2", 2, 100)).isEqualTo(2);
    assertThat(detector.addCountAtSlice("cold-2", 2, 101)).isEqualTo(4);
    assertThat(detector.addCountAtSlice("cold-2", 2, 102)).isEqualTo(6);
    assertThat(detector.addCountAtSlice("cold-2", 2, 103)).isEqualTo(8);
    assertThat(detector.activeWindows()).isZero();

    assertThat(detector.addCountAtSlice("cold-2", 2, 104)).isEqualTo(10);
    assertThat(detector.activeWindows()).isOne();
    assertThat(detector.windowSumAt("cold-2", 104)).isEqualTo(10);
  }

  @Test
  void bypassGateCreatesWindowImmediatelyEvenWhenBelowThreshold() {
    SlidingWindowDetector detector = gated(8);

    assertThat(detector.addCountAtSlice("exact", 2, 100, true)).isEqualTo(2);
    assertThat(detector.activeWindows()).isOne();
  }

  @Test
  void deltaAboveThresholdBypassesGateDirectly() {
    SlidingWindowDetector detector = gated(4);

    assertThat(detector.addCountAtSlice("batch", 5, 100)).isEqualTo(5);
    assertThat(detector.activeWindows()).isOne();
  }

  @Test
  void carryFromPreviousBlockStopsAtThresholdAndIgnoresAdmittedSentinel() {
    SlidingWindowDetector detector = gated(4);

    assertThat(detector.addCountAtSlice("carry", 4, 4)).isEqualTo(4);
    assertThat(detector.activeWindows()).isZero();
    assertThat(detector.addCountAtSlice("carry", 1, 8)).isEqualTo(5);
    assertThat(detector.activeWindows()).isOne();

    detector.evictStale(0);
    assertThat(detector.addCountAtSlice("carry", 1, 12))
      .as("ADMITTED sentinel in predecessor block does not carry phantom counts")
      .isEqualTo(1);
    assertThat(detector.activeWindows()).isZero();
  }

  @Test
  void dynamicThresholdReloadWorksWhenBoundedDetectorStartsDisabled() {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 100, 0);

    assertThat(detector.addCountAtSlice("k0", 2, 100)).isEqualTo(2);
    assertThat(detector.activeWindows()).isOne();

    detector.setAdmitThreshold(8);
    assertThat(detector.addCountAtSlice("k8", 2, 100)).isEqualTo(2);
    assertThat(detector.addCountAtSlice("k8", 6, 100)).isEqualTo(8);
    assertThat(detector.activeWindows()).isOne();

    detector.setAdmitThreshold(0);
    assertThat(detector.addCountAtSlice("k0b", 2, 100)).isEqualTo(2);
    assertThat(detector.activeWindows()).isEqualTo(2);
  }

  @Test
  void concurrentMixedDeltasSumToExactTotalUnderCountingGate() throws Exception {
    SlidingWindowDetector detector = gated(8);
    int[] deltas = { 1, 2, 3, 2, 1, 4, 2, 3 };
    int expected = 0;
    for (int delta : deltas) {
      expected += delta;
    }
    int rounds = 200;
    ExecutorService pool = Executors.newFixedThreadPool(deltas.length);
    try {
      for (int round = 0; round < rounds; round++) {
        String key = "mixed-" + round;
        long slice = 2_000L + round;
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Long>> reports = new ArrayList<>(deltas.length);
        for (int delta : deltas) {
          reports.add(
            pool.submit(() -> {
              start.await();
              return detector.addCountAtSlice(key, delta, slice);
            })
          );
        }
        start.countDown();
        for (Future<Long> report : reports) {
          report.get(10, TimeUnit.SECONDS);
        }
        assertThat(detector.windowSumAt(key, slice))
          .as("round %d: mixed deltas preserve exact sum", round)
          .isEqualTo(expected);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(3, TimeUnit.SECONDS);
    }
  }
}
