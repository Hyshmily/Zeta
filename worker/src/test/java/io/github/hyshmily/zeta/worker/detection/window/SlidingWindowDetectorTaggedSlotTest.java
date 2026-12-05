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

import org.junit.jupiter.api.Test;

/**
 * Pins the packed-slot contract: a count carries the absolute slice that wrote it, so a slot left
 * by a writer that stalled across a rotation is ignored instead of being read as current traffic.
 */
class SlidingWindowDetectorTaggedSlotTest {

  private static final int WINDOW = 4;
  private static final int MASK = 2 * WINDOW - 1;

  @Test
  void sumRangeIgnoresASlotWhoseTagBelongsToAnotherRotation() {
    long[] slots = new long[2 * WINDOW];
    // A writer sampled slice 1, stalled, and landed after the row had rotated. Its count sits in
    // the slot that slice 9 reuses.
    slots[1 & MASK] = SlidingWindowDetector.pack(1L, 100);
    slots[6 & MASK] = SlidingWindowDetector.pack(6L, 1);

    long sum = SlidingWindowDetector.sumRange(slots, 9L, WINDOW + 1);

    assertThat(sum).as("the stale slice-1 count is not attributed to slice 9").isEqualTo(1L);
  }

  /** The forward walk must add both contiguous runs when the range crosses the ring's end. */
  @Test
  void sumRangeWalksBothRunsAcrossTheRingEnd() {
    long[] slots = new long[2 * WINDOW];
    long endSlice = 9L;
    for (long slice = endSlice - WINDOW; slice <= endSlice; slice++) {
      slots[(int) (slice & MASK)] = SlidingWindowDetector.pack(slice, (int) (slice - 4L));
    }

    assertThat(SlidingWindowDetector.sumRange(slots, endSlice, WINDOW + 1))
      .as("counts 1..5 from slices 5..9")
      .isEqualTo(15L);
  }

  @Test
  void aNewWriterToAReusedSlotStartsAtZeroAndKeepsItsOwnCount() {
    // 1 ms slices: absolute slice 9 reuses the ring slot written by slice 1.
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);

    assertThat(detector.addCountAtSlice("k", 100, 1L)).isEqualTo(100L);
    assertThat(detector.addCountAtSlice("k", 1, 9L)).isEqualTo(1L);
  }

  /**
   * The signed tag difference cannot tell a newer rotation from a tag written between {@code 2^31}
   * and {@code 2^32} slices ago. The window's 64-bit last write disambiguates: a real rotation is at
   * least {@code 2 * windowSize} ahead, so a last write still inside the summation range proves the
   * tag is stale and the slot must be replaced from zero instead of dropping the add.
   */
  @Test
  void aTagPastHalfTheTagCycleDoesNotDropTheWrite() {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);
    long written = 1L;
    long later = written + (1L << 31) + 2L * WINDOW;

    assertThat(detector.addCountAtSlice("k", 100, written)).isEqualTo(100L);
    assertThat(detector.addCountAtSlice("k", 1, later))
      .as("the half-cycle-old tag is stale, not a newer rotation")
      .isEqualTo(1L);
  }

  /**
   * A writer that stalled across a full rotation must not replace the newer rotation's word. Its own
   * slice is already outside every reader's range, so dropping the add loses no visible traffic;
   * overwriting would erase the count the current window still sums.
   */
  @Test
  void aStaleAddDoesNotReplaceANewerRotation() {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);
    long stale = 1L;
    long newer = stale + 2L * WINDOW;
    int index = (int) (newer & MASK);
    SlidingWindowDetector.KeyWindow window = new SlidingWindowDetector.KeyWindow(newer, 7);
    long[] slots = detector.inflate(window);

    detector.addToSlot(window, slots, 100, stale);

    assertThat(slots[index]).isEqualTo(SlidingWindowDetector.pack(newer, 7));
  }

  /**
   * The migration writes the frozen word through at its own tag, so the count keeps the slice it was
   * written at rather than moving to the slice that triggered the expansion.
   */
  @Test
  void inflateMigratesTheFrozenCountAtItsOwnSlice() {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);
    long firstSlice = 1L;
    SlidingWindowDetector.KeyWindow window = new SlidingWindowDetector.KeyWindow(firstSlice, 100);
    // A concurrent writer advanced the 64-bit last write; the frozen word still belongs to the slice
    // the count was recorded at.
    window.lastSlice = firstSlice + 2L * WINDOW;

    long[] slots = detector.inflate(window);

    assertThat(SlidingWindowDetector.sumRange(slots, firstSlice, WINDOW))
      .as("a reader anchored on the older slice still sees the migrated count")
      .isEqualTo(100L);
  }

  /**
   * The migration is unconditional: the frozen word is already the packed slot, so it is written
   * through at its own tag and the ring's tag check is what keeps it out of every sum. A frozen
   * count a whole ring behind every readable range therefore stays where it was written.
   */
  @Test
  void aFrozenCountOutsideEveryRangeStaysAtItsOwnTag() {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);
    SlidingWindowDetector.KeyWindow window = new SlidingWindowDetector.KeyWindow(1L, 100);
    long anchor = 1L + 3L * WINDOW;

    long[] slots = detector.inflate(window);

    assertThat(slots[(int) (1L & MASK)])
      .as("migrated at the slice it was written at")
      .isEqualTo(SlidingWindowDetector.pack(1L, 100));
    assertThat(SlidingWindowDetector.sumRange(slots, anchor, WINDOW)).as("no sum reaches a slice that old").isZero();
  }

  /**
   * The expander decides to inflate at its own slice, then stalls; a concurrent writer re-tags the
   * single slot at a much later slice carrying the newest traffic. Freezing the slot and dropping the
   * word because the caller's anchor is stale loses that traffic for good — the ring is where every
   * later read looks, and the newest count is the one it must see.
   */
  @Test
  void inflateKeepsACountAConcurrentWriterReTaggedAhead() {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);
    SlidingWindowDetector.KeyWindow window = new SlidingWindowDetector.KeyWindow(107L, 999);

    long[] slots = detector.inflate(window);

    assertThat(SlidingWindowDetector.sumRange(slots, 107L, WINDOW + 1))
      .as("the newest count is not dropped because the expander's anchor is older")
      .isEqualTo(999L);
  }

  /**
   * A tag exactly {@code 2^31} slices away wraps to {@link Integer#MIN_VALUE} as a difference, so
   * negating it to test the "slid out of the window" branch is a no-op. Comparing against
   * {@code -windowSize} instead keeps the branch true and re-tags the slot, which is what a write
   * that far from the resident slice is.
   */
  @Test
  void aTagHalfTheCycleBehindStillReTagsTheSlot() throws Exception {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);
    long firstSlice = 1L;
    assertThat(detector.addCountAtSlice("k", 1, firstSlice)).isEqualTo(1);

    assertThat(detector.addCountAtSlice("k", 1, firstSlice + (1L << 31)))
      .as("the write is kept, at its own slice")
      .isEqualTo(1);
    assertThat(windowOf(detector, "k").slices).as("a slot that slid out is re-tagged, not expanded").isNull();
  }

  /**
   * A report whose slice is older than the window the newer write opened cannot be summed by anyone:
   * expanding for it allocates a ring and takes the monitor only for the add to be dropped by its
   * tag.
   */
  @Test
  void aWriteAlreadyOutsideTheWindowDoesNotExpandTheSlot() throws Exception {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(4, 4), 0);
    assertThat(detector.addCountAtSlice("k", 10, 100)).isEqualTo(10);
    assertThat(detector.addCountAtSlice("k", 5, 105)).isEqualTo(5);

    assertThat(detector.addCountAtSlice("k", 7, 95))
      .as("the stale write adds nothing and the window still reports its own count")
      .isEqualTo(5);
    assertThat(windowOf(detector, "k").slices)
      .as("an unreachable write is dropped instead of expanding the window")
      .isNull();
  }

  private static SlidingWindowDetector.KeyWindow windowOf(SlidingWindowDetector detector, String key) throws Exception {
    java.lang.reflect.Field windowsField = SlidingWindowDetector.class.getDeclaredField("windows");
    windowsField.setAccessible(true);
    @SuppressWarnings("unchecked")
    java.util.concurrent.ConcurrentHashMap<String, SlidingWindowDetector.KeyWindow> windows =
      (java.util.concurrent.ConcurrentHashMap<String, SlidingWindowDetector.KeyWindow>) windowsField.get(detector);
    return windows.get(key);
  }
}
