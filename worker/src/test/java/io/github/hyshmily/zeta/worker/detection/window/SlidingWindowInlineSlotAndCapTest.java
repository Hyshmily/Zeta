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
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Inline single-slot packing, ring inflation, and tracked-key capacity reclamation contracts. */
@ZetaContractTest
class SlidingWindowInlineSlotAndCapTest {

  private static SlidingWindowDetector detector(long windowMs, int slices, long maxTrackedKeys) {
    return new SlidingWindowDetector(WindowGeometry.of(windowMs, slices), maxTrackedKeys);
  }

  private static long addCount(SlidingWindowDetector detector, String key, long count) {
    return detector.addCountAtSlice(key, count, detector.sliceIndex(TimeSource.monotonicMillis()));
  }

  @Test
  void capacityReclaimReleasesEveryIdleWindowInOneSample(VirtualClock clock) {
    SlidingWindowDetector detector = detector(64, 4, 2);
    addCount(detector, "idle-a", 1);
    addCount(detector, "idle-b", 1);

    clock.advanceMono(Duration.ofMillis(200));
    assertThat(addCount(detector, "new", 1)).isEqualTo(1);
    assertThat(detector.activeWindows()).isOne();
    assertThat(detector.capacityEvictions()).isEqualTo(2);
  }

  @Test
  void aSingleSliceKeyCarriesNoRing() {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    assertThat(addCount(detector, "one-slice", 5)).isEqualTo(5);

    assertThat(detector.activeWindows()).isOne();
    assertThat(detector.windowSumAt("one-slice", TimeSource.monotonicMillis())).isEqualTo(5);
  }

  @Test
  void aRepeatedWriteInTheSameSliceStaysInTheSlot() {
    SlidingWindowDetector detector = detector(4, 4, 0);
    assertThat(detector.addCountAtSlice("same", 3, 100)).isEqualTo(3);
    assertThat(detector.addCountAtSlice("same", 4, 100)).isEqualTo(7);
    assertThat(detector.windowSumAt("same", 100)).isEqualTo(7);
  }

  @Test
  void aWriteAfterTheResidentSliceSlidOutReusesTheSlot() {
    SlidingWindowDetector detector = detector(4, 4, 0);
    assertThat(detector.addCountAtSlice("cold", 2, 100)).isEqualTo(2);
    assertThat(detector.addCountAtSlice("cold", 3, 105)).isEqualTo(3);

    assertThat(detector.windowSumAt("cold", 105)).isEqualTo(3);
  }

  @Test
  void theFirstWriteInASecondSliceKeepsTheInlineCountAtItsOwnSlice() {
    SlidingWindowDetector detector = detector(4, 4, 0);

    assertThat(detector.addCountAtSlice("span", 10, 100)).isEqualTo(10);
    assertThat(detector.addCountAtSlice("span", 5, 102)).isEqualTo(15);

    assertThat(detector.windowSumAt("span", 104L)).isEqualTo(15);
    assertThat(detector.windowSumAt("span", 105L)).isEqualTo(5);
  }

  @Test
  void theInlineToRingMigrationLosesNoConcurrentAdd() throws Exception {
    WindowGeometry geometry = WindowGeometry.of(60_000, 4);
    SlidingWindowDetector detector = new SlidingWindowDetector(geometry, 0);
    long first = 10L;
    int threads = 4;
    int adds = 500;
    ExecutorService pool = Executors.newFixedThreadPool(threads + 1);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<?>> tasks = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        tasks.add(
          pool.submit(() -> {
            start.await();
            for (int n = 0; n < adds; n++) {
              detector.addCountAtSlice("migrate", 1, first);
            }
            return null;
          })
        );
      }
      tasks.add(
        pool.submit(() -> {
          start.await();
          detector.addCountAtSlice("migrate", 1, first + 2);
          return null;
        })
      );
      start.countDown();
      for (Future<?> task : tasks) {
        task.get(30, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(2, TimeUnit.SECONDS);
    }

    assertThat(detector.windowSumAt("migrate", (first + 2) * geometry.sliceMs() + 1L)).isEqualTo(
      (long) threads * adds + 1L
    );
  }

  @Test
  void rejectedAdmissionAtTheCapArmsReliefOnce() {
    SlidingWindowDetector detector = detector(60_000, 16, 1);
    addCount(detector, "resident", 1);
    assertThat(detector.consumeReliefRequest()).isFalse();

    assertThat(addCount(detector, "hot-0", 1)).isZero();
    assertThat(detector.rejectedNewKeys()).isEqualTo(1);
    assertThat(detector.consumeReliefRequest()).isTrue();
    assertThat(detector.consumeReliefRequest()).isFalse();
    assertThat(detector.activeWindows()).isOne();
  }

  @Test
  void atTheCapReclaimsIdleWindowsBeforeWaitingForTheSweep(VirtualClock clock) {
    SlidingWindowDetector detector = detector(64, 4, 10);
    for (int i = 0; i < 18; i++) {
      addCount(detector, "hot-" + i, 1);
    }
    assertThat(detector.activeWindows()).isEqualTo(10);

    clock.advanceMono(Duration.ofMillis(200));
    assertThat(addCount(detector, "new", 1)).isEqualTo(1);
    assertThat(detector.activeWindows()).isOne();
    assertThat(detector.capacityEvictions()).isEqualTo(10);
  }

  @Test
  void recordCountFeedsTheWindowWithoutReturningASum() {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    detector.recordCountAtSlice("k", 42, detector.sliceIndex(TimeSource.monotonicMillis()));
    assertThat(detector.windowSum("k")).isEqualTo(42);
  }

  @Test
  void anAlreadyHotReportAtTheTrackedKeyCapStillRecordsItsWindow() {
    WindowGeometry geometry = WindowGeometry.of(64, 4);
    SlidingWindowDetector detector = new SlidingWindowDetector(geometry, 1);
    long sliceMs = geometry.sliceMs();
    long slice = detector.sliceIndex(TimeSource.monotonicMillis());
    long nowMs = slice * sliceMs;
    assertThat(detector.addCountAtSlice("flood", 1, slice)).isEqualTo(1);
    assertThat(detector.activeWindows()).isOne();

    detector.recordCountAtSlice("hot", 7, slice);

    assertThat(detector.windowSumAt("hot", nowMs)).isEqualTo(7);
    assertThat(detector.activeWindows()).isEqualTo(2);
    assertThat(detector.rejectedNewKeys()).isZero();
  }

  @Test
  void churnAtTheCapNeverWedgesTheTable(VirtualClock clock) {
    WindowGeometry geometry = WindowGeometry.of(64, 4);
    SlidingWindowDetector detector = new SlidingWindowDetector(geometry, 2);
    long sliceMs = geometry.sliceMs();

    for (int round = 0; round < 32; round++) {
      assertThat(addCount(detector, "a", 1))
        .as("round %d admits a", round)
        .isEqualTo(1);
      assertThat(addCount(detector, "b", 1))
        .as("round %d admits b", round)
        .isEqualTo(1);

      clock.advanceMono(Duration.ofMillis(2 * sliceMs));
      detector.evictStale(0);
      assertThat(detector.activeWindows()).as("round %d reclaimed", round).isZero();
    }

    assertThat(addCount(detector, "probe", 1)).isEqualTo(1);
    assertThat(detector.rejectedNewKeys()).isZero();
  }

  @Test
  void aRacedFirstTouchInstallsOneWindowAndLosesNoCount() throws Exception {
    WindowGeometry geometry = WindowGeometry.of(60_000, 64);
    SlidingWindowDetector detector = new SlidingWindowDetector(geometry, 1_000);
    int threads = 8;
    int adds = 200;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<?>> tasks = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        tasks.add(
          pool.submit(() -> {
            start.await();
            for (int round = 0; round < adds; round++) {
              detector.addCountAtSlice("cold", 1, detector.sliceIndex(TimeSource.monotonicMillis()));
            }
            return null;
          })
        );
      }
      start.countDown();
      for (Future<?> task : tasks) {
        task.get(30, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(2, TimeUnit.SECONDS);
    }

    assertThat(detector.activeWindows()).isEqualTo(1);
    assertThat(detector.windowSum("cold")).isEqualTo((long) threads * adds);
    assertThat(detector.rejectedNewKeys()).isZero();
  }
}
