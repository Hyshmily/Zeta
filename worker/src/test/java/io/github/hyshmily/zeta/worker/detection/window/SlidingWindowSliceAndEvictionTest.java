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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Slice alignment, rolling summation, stale eviction, and negative monotonic timestamps. */
@ZetaContractTest
class SlidingWindowSliceAndEvictionTest {

  private static SlidingWindowDetector detector(long windowMs, int slices, long maxTrackedKeys) {
    return new SlidingWindowDetector(WindowGeometry.of(windowMs, slices), maxTrackedKeys);
  }

  private static long addCount(SlidingWindowDetector detector, String key, long count) {
    return detector.addCountAtSlice(key, count, detector.sliceIndex(TimeSource.monotonicMillis()));
  }

  @Test
  void geometryAlignsSliceCountAndSliceLength() {
    WindowGeometry geometry = WindowGeometry.of(1_000, 10);

    assertThat(geometry.alignedSlices()).isEqualTo(16);
    assertThat(geometry.sliceMs()).isEqualTo(62);
  }

  @Test
  void shouldReturnWindowSumExceedingThreshold() {
    SlidingWindowDetector detector = detector(1_000, 10, 0);
    assertThat(addCount(detector, "key1", 5)).isEqualTo(5);
  }

  @Test
  void shouldReturnWindowSumBelowThreshold() {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    assertThat(addCount(detector, "key2", 1)).isEqualTo(1);
  }

  @Test
  void shouldReturnWindowSumForTrackedKey() {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    assertThat(addCount(detector, "key3", 42)).isPositive();
  }

  @Test
  void shouldReturnZeroForUnknownKey() {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    assertThat(detector.windowSum("unknown")).isZero();
  }

  @Test
  void shouldEvictStaleKeys(VirtualClock clock) {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    addCount(detector, "staleKey", 1);
    assertThat(detector.activeWindows()).isEqualTo(1);

    clock.advanceMono(Duration.ofSeconds(2));
    detector.evictStale(1);

    assertThat(detector.activeWindows()).isZero();
  }

  @Test
  void shouldReportActiveKeyCount() {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    assertThat(detector.activeWindows()).isZero();
    addCount(detector, "a", 1);
    addCount(detector, "b", 1);
    addCount(detector, "c", 1);
    assertThat(detector.activeWindows()).isEqualTo(3);
  }

  @Test
  void shouldReturnWindowSumWhenEqualsThreshold() {
    SlidingWindowDetector detector = detector(1_000, 10, 0);
    assertThat(addCount(detector, "key", 5)).isEqualTo(5);
  }

  @Test
  void shouldReturnZeroForEvictedKey(VirtualClock clock) {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    assertThat(addCount(detector, "ephemeral", 42)).isPositive();

    clock.advanceMono(Duration.ofSeconds(2));
    detector.evictStale(1);

    assertThat(detector.windowSum("ephemeral")).isZero();
  }

  @Test
  void shouldAggregateAcrossMultipleSlices(VirtualClock clock) {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    addCount(detector, "key", 30);
    clock.advanceMono(Duration.ofMillis(150));

    assertThat(addCount(detector, "key", 20)).isEqualTo(50);
  }

  @Test
  void shouldTreatAZeroStaleTimeoutAsOneSlice(VirtualClock clock) {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    addCount(detector, "key", 1);

    clock.advanceMono(Duration.ofSeconds(1));
    detector.evictStale(0);
    assertThat(detector.activeWindows()).isOne();

    clock.advanceMono(Duration.ofSeconds(1));
    detector.evictStale(0);
    assertThat(detector.activeWindows()).isZero();
  }

  @Test
  void shouldSaturateAtIntRange() {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    assertThat(addCount(detector, "key", Long.MAX_VALUE)).isEqualTo(Integer.MAX_VALUE);
    assertThat(detector.windowSum("key")).isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void shouldExcludeTrafficOlderThanTheWindow(VirtualClock clock) {
    SlidingWindowDetector detector = detector(5_000, 5, 0);
    addCount(detector, "key", 100);
    clock.advanceMono(Duration.ofMillis(2_100));

    assertThat(addCount(detector, "key", 50)).isEqualTo(150);
  }

  @Test
  void addCount_shouldPreserveCountsAfterSliceAdvance(VirtualClock clock) {
    SlidingWindowDetector detector = detector(5_000, 5, 0);
    addCount(detector, "gap-key", 100);
    clock.advanceMono(Duration.ofMillis(1_500));

    assertThat(addCount(detector, "gap-key", 50)).isEqualTo(150);
  }

  @Test
  void addCount_shouldMaintainCorrectSumAfterMultipleSliceAdvances(VirtualClock clock) {
    SlidingWindowDetector detector = detector(5_000, 5, 0);
    addCount(detector, "rot-key", 100);
    clock.advanceMono(Duration.ofMillis(800));
    addCount(detector, "rot-key", 20);
    clock.advanceMono(Duration.ofMillis(900));

    assertThat(addCount(detector, "rot-key", 5)).isEqualTo(125);
  }

  @Test
  void shouldHandleNullKey() {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    assertThatThrownBy(() -> addCount(detector, null, 1)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void addCount_shouldHandleFreshKey() {
    SlidingWindowDetector detector = detector(5_000, 5, 0);
    assertThatCode(() -> addCount(detector, "fresh", 42)).doesNotThrowAnyException();
    assertThat(detector.windowSum("fresh")).isEqualTo(42);
  }

  @Test
  void evictStale_shouldNotRemoveRecentlyAccessedKey(VirtualClock clock) {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    addCount(detector, "keepMe", 1);
    clock.advanceMono(Duration.ofMillis(1));
    detector.evictStale(3_600_000);
    assertThat(detector.activeWindows()).isOne();
  }

  @Test
  void evictStale_thenAddCount_recreatesFreshWindowWithoutOrphans(VirtualClock clock) {
    SlidingWindowDetector detector = detector(10_000, 10, 0);
    addCount(detector, "stale-key", 100);
    clock.advanceMono(Duration.ofSeconds(2));

    detector.evictStale(10);
    assertThat(detector.activeWindows()).isZero();
    assertThat(addCount(detector, "stale-key", 42)).isEqualTo(42);
    assertThat(detector.activeWindows()).isOne();
  }

  @Test
  void windowSum_shouldReturnZeroForZeroedWindowSlice() {
    SlidingWindowDetector detector = detector(5_000, 5, 0);
    addCount(detector, "expired", 100);
    assertThat(detector.windowSum("never-tracked")).isZero();
  }

  @Test
  void sequentialSliceAdvancesKeepOnlyTheCurrentWindow(VirtualClock clock) {
    WindowGeometry geometry = WindowGeometry.of(10_000, 10);
    SlidingWindowDetector detector = new SlidingWindowDetector(geometry, 0);
    long sliceMs = geometry.sliceMs();

    addCount(detector, "seq", 100);
    for (int step = 1; step <= 6; step++) {
      clock.advanceMono(Duration.ofMillis(sliceMs + 10));
      long sum = addCount(detector, "seq", 10);
      assertThat(sum)
        .as("sum after step %d", step)
        .isBetween((long) step * 10, 100L + (long) step * 10);
    }
  }

  @Test
  void anAddOlderThanTheWindowIsDroppedInsteadOfBeingMovedToTheNewestSlice() {
    SlidingWindowDetector detector = detector(4, 4, 0);

    assertThat(detector.addCountAtSlice("stale", 10, 100)).isEqualTo(10);
    assertThat(detector.addCountAtSlice("stale", 5, 104)).isEqualTo(15);
    assertThat(detector.addCountAtSlice("stale", 7, 95)).isEqualTo(15);
  }

  @Test
  void addCount_repeatedAddsInSameSlice_produceExactSums() {
    SlidingWindowDetector detector = detector(5_000, 5, 0);
    long sum = 0;
    for (int i = 1; i <= 500; i++) {
      sum = addCount(detector, "burst", 2);
    }
    assertThat(sum).isEqualTo(1_000);
  }

  @Test
  void addCount_sameSliceBurstsAcrossSliceCrossings_keepSumExact(VirtualClock clock) {
    WindowGeometry geometry = WindowGeometry.of(5_000, 5);
    SlidingWindowDetector detector = new SlidingWindowDetector(geometry, 0);
    long sliceMs = geometry.sliceMs();
    long sum = 0;
    for (int round = 0; round < 3; round++) {
      for (int i = 0; i < 50; i++) {
        sum = addCount(detector, "burst-cross", 1);
      }
      if (round < 2) {
        clock.advanceMono(Duration.ofMillis(sliceMs + 10));
      }
    }
    assertThat(sum).isEqualTo(150);
  }

  @Test
  void evictStale_continuouslyAccessedKeySurvives_thenIdleKeyIsEvicted(VirtualClock clock) {
    SlidingWindowDetector detector = detector(8, 8, 0);
    for (int tick = 0; tick < 5; tick++) {
      addCount(detector, "hot-loop", 1);
      clock.advanceMono(Duration.ofMillis(1));
    }

    detector.evictStale(50);
    assertThat(detector.activeWindows()).as("continuously accessed key survives").isEqualTo(1);

    clock.advanceMono(Duration.ofMillis(100));
    detector.evictStale(50);
    assertThat(detector.activeWindows()).as("idle key is evicted").isZero();
  }

  @Test
  void windowSum_afterAFullSilentWindow_returnsZero(VirtualClock clock) {
    SlidingWindowDetector detector = detector(1_000, 16, 0);
    assertThat(addCount(detector, "k", 42L)).isEqualTo(42L);

    clock.advanceMono(Duration.ofSeconds(5));
    assertThat(detector.windowSum("k")).isZero();
  }

  /** A negative monotonic timestamp is a live coordinate distinct from the eviction tombstone. */
  @Test
  void aNegativeMonotonicTimestampIsNotTheEvictionTombstone() {
    TimeSource.freeze(1L, -1L);
    try {
      SlidingWindowDetector detector = detector(1_000, 16, 0);

      assertThat(addCount(detector, "minus-one", 5)).isEqualTo(5);
      assertThat(detector.windowSum("minus-one")).isEqualTo(5);
      assertThat(detector.activeWindows()).isOne();
    } finally {
      TimeSource.unfreeze();
    }
  }

  /**
   * An expired single-slot window re-tags cleanly instead of reviving old traffic, and a resident
   * key whose slice advances across a full window boundary drops prior mass without throwing.
   */
  @Test
  void staleWindowReTagsAndEvictedEntryCountsStaleEvictions() {
    SlidingWindowDetector detector = detector(4, 4, 0);
    assertThat(detector.addCountAtSlice("ghost", 10, 1)).isEqualTo(10);
    assertThat(detector.addCountAtSlice("ghost", 3, 20)).isEqualTo(3);

    TimeSource.freeze(1L, 40L);
    try {
      detector.evictStale(4L);
      assertThat(detector.activeWindows()).isZero();
      assertThat(detector.staleEvictions()).isEqualTo(1L);
      assertThat(detector.windowSum("ghost")).isZero();
    } finally {
      TimeSource.unfreeze();
    }
  }

  @Test
  void nonReentrantResidentSliceCrossingDropsExpiredRingSlotsAndTracksNewSlice() {
    SlidingWindowDetector detector = detector(4, 4, 0);
    assertThat(detector.addCountAtSlice("res", 10, 10)).isEqualTo(10);
    // Inflates to ring because slice 12 is still inside the 4-slice window.
    assertThat(detector.addCountAtSlice("res", 5, 12)).isEqualTo(15);
    // Advances past the entire window without eviction; old slots must not leak into the new sum.
    assertThat(detector.addCountAtSlice("res", 2, 20)).isEqualTo(2);
    assertThat(detector.addCountAtSlice("res", 4, 21)).isEqualTo(6);
  }
}
