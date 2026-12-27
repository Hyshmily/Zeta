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
package io.github.hyshmily.zeta.worker.detection.rule;

import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

/**
 * Lock-free striped sliding-window total counter for one share-gated rule or tenant report plane.
 *
 * <p>Each stripe owns an independent doubled ring ({@code 2 * alignedSlices}) of slice-tagged
 * {@code long} slots: the high 32 bits store the absolute slice tag and the low 32 bits store a
 * non-negative saturating count capped at {@link Integer#MAX_VALUE}. Sums cover the closed interval
 * {@code [nowSlice - alignedSlices, nowSlice]}, matching {@code SlidingWindowDetector}'s span.
 */
@Internal
public final class SliceTotalWindow {

  private static final VarHandle SLOTS = MethodHandles.arrayElementVarHandle(long[].class);
  private static final int STRIPE_MASK = 3;
  private static final int STRIPES = 4;

  private final long[][] stripes;
  private final int windowSize;
  private final int sliceShift;
  private final long sliceMs;
  private final int mask;

  public SliceTotalWindow(WindowGeometry window) {
    this.sliceMs = window.sliceMs();
    this.windowSize = window.alignedSlices();
    this.sliceShift = Long.bitCount(sliceMs) == 1 ? Long.numberOfTrailingZeros(sliceMs) : -1;
    int ringLength = windowSize << 1;
    this.mask = ringLength - 1;
    this.stripes = new long[STRIPES][];
    for (int i = 0; i < STRIPES; i++) {
      this.stripes[i] = new long[ringLength];
    }
  }

  /**
   * Adds {@code delta} into the calling thread's stripe at {@code nowSlice}. Late writes belonging
   * to an older rotation are dropped without modifying the slot.
   *
   * @param nowSlice absolute slice index
   * @param delta    positive access count to add
   */
  @SuppressWarnings("deprecation") // Thread.getId() keeps Java 17 compatibility.
  public void record(long nowSlice, long delta) {
    int add = (int) Math.min(delta, Integer.MAX_VALUE);
    long[] slots = stripes[(int) Thread.currentThread().getId() & STRIPE_MASK];
    int tag = (int) nowSlice;
    int index = tag & mask;
    long current = (long) SLOTS.getOpaque(slots, index);
    for (;;) {
      int nextCount = add;
      if (current != 0L) {
        int ahead = (int) (current >>> 32) - tag;
        if (ahead == 0) {
          int base = (int) current;
          if (base == Integer.MAX_VALUE) {
            return;
          }
          nextCount = base >= Integer.MAX_VALUE - add ? Integer.MAX_VALUE : base + add;
        } else if (ahead > 0) {
          return;
        }
      }
      long next = ((long) tag << 32) | (nextCount & 0xffff_ffffL);
      long witness = (long) SLOTS.compareAndExchange(slots, index, current, next);
      if (witness == current) {
        return;
      }
      current = witness;
    }
  }

  /**
   * Returns the total traffic recorded across all stripes in {@code [nowSlice - windowSize, nowSlice]}.
   *
   * @param nowSlice absolute slice index
   * @return summed access count as a non-negative {@code long}
   */
  public long sum(long nowSlice) {
    long total = 0L;
    int slotCount = windowSize + 1;
    int capacity = mask + 1;
    int startTag = (int) (nowSlice - windowSize);
    int start = startTag & mask;
    int firstRun = Math.min(slotCount, capacity - start);
    int remaining = slotCount - firstRun;
    for (long[] slots : stripes) {
      int sliceTag = startTag;
      for (int i = start, end = start + firstRun; i < end; i++, sliceTag++) {
        long packed = (long) SLOTS.getOpaque(slots, i);
        if ((int) (packed >>> 32) == sliceTag) {
          total += packed & 0xffff_ffffL;
        }
      }
      for (int i = 0; i < remaining; i++, sliceTag++) {
        long packed = (long) SLOTS.getOpaque(slots, i);
        if ((int) (packed >>> 32) == sliceTag) {
          total += packed & 0xffff_ffffL;
        }
      }
    }
    return total;
  }

  /** Returns the total traffic at monotonic instant {@code nowMonoMs}. */
  public long sumAt(long nowMonoMs) {
    return sum(sliceIndex(nowMonoMs));
  }

  private long sliceIndex(long timestampMillis) {
    return sliceShift >= 0 ? timestampMillis >> sliceShift : Math.floorDiv(timestampMillis, sliceMs);
  }
}
