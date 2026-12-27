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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;

/**
 * Bounded per-key EWMA baseline tracker for rules configured with {@code surge-ratio}.
 *
 * <p>Each completed window folds its accumulated count into {@code ewmaBaseline} with smoothing
 * factor {@link #ALPHA} and decays across idle windows so the current window's live spike never
 * inflates its own baseline. Rules without {@code surge-ratio} never allocate this tracker.
 */
@Internal
final class SurgeTracker {

  private static final int MAX_DECAY_STEPS = 64;
  private static final double ALPHA = 0.25d;
  private static final double DECAY = 1.0d - ALPHA;

  private final Cache<String, BaselineSlot> slots;
  private final int alignedSlices;
  private final int windowShift;

  SurgeTracker(WindowGeometry window, long maxEntries) {
    this.alignedSlices = window.alignedSlices();
    this.windowShift = Integer.bitCount(alignedSlices) == 1 ? Integer.numberOfTrailingZeros(alignedSlices) : -1;
    this.slots = Caffeine.newBuilder().maximumSize(Math.max(1L, maxEntries)).build();
  }

  /**
   * Adds {@code count} into {@code key}'s current window bucket and returns the prior EWMA
   * baseline before the current window rotates in.
   *
   * <p>During a key's first window before any baseline window completes, this method returns
   * {@link Double#POSITIVE_INFINITY} so steady traffic cannot falsely promote on cold start; after
   * one completed window (or after idle decay past {@link #MAX_DECAY_STEPS}), it returns the
   * non-negative EWMA baseline. Late writes from an older window leave the active window untouched
   * and return that same baseline.
   *
   * @param key      cache key
   * @param nowSlice absolute slice index
   * @param count    positive access count
   * @return {@link Double#POSITIVE_INFINITY} before the first window completes, otherwise the
   *         prior completed-window EWMA baseline ({@code >= 0.0})
   */
  double record(String key, long nowSlice, long count) {
    long windowIdx = windowIndex(nowSlice);
    BaselineSlot slot = slots.get(key, ignored -> new BaselineSlot(windowIdx));
    synchronized (slot) {
      if (windowIdx > slot.windowIdx) {
        if (!slot.initialized) {
          slot.ewmaBaseline = slot.currentSum;
          slot.initialized = true;
        } else {
          slot.ewmaBaseline = ALPHA * slot.currentSum + DECAY * slot.ewmaBaseline;
        }
        long gap = windowIdx - slot.windowIdx - 1L;
        if (gap >= MAX_DECAY_STEPS) {
          slot.ewmaBaseline = 0.0d;
        } else if (gap > 0L) {
          slot.ewmaBaseline *= Math.pow(DECAY, gap);
        }
        slot.windowIdx = windowIdx;
        slot.currentSum = count;
        return slot.ewmaBaseline;
      }
      if (windowIdx == slot.windowIdx) {
        slot.currentSum += count;
      }
      return slot.initialized ? slot.ewmaBaseline : Double.POSITIVE_INFINITY;
    }
  }

  private long windowIndex(long nowSlice) {
    return windowShift >= 0 ? nowSlice >> windowShift : Math.floorDiv(nowSlice, alignedSlices);
  }

  private static final class BaselineSlot {

    @GuardedBy("this")
    long windowIdx;

    @GuardedBy("this")
    double currentSum;

    @GuardedBy("this")
    double ewmaBaseline;

    @GuardedBy("this")
    boolean initialized;

    BaselineSlot(long windowIdx) {
      this.windowIdx = windowIdx;
    }
  }
}
