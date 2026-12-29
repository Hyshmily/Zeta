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
  private static final double[] DECAY_POWERS = new double[MAX_DECAY_STEPS];

  static {
    DECAY_POWERS[0] = 1.0d;
    for (int i = 1; i < MAX_DECAY_STEPS; i++) {
      DECAY_POWERS[i] = DECAY_POWERS[i - 1] * DECAY;
    }
  }

  private final Cache<String, BaselineSlot> slots;
  private final int windowShift;

  SurgeTracker(WindowGeometry window, long maxEntries) {
    this.windowShift = Integer.numberOfTrailingZeros(window.alignedSlices());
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
    long windowIdx = nowSlice >> windowShift;
    BaselineSlot slot = slots.get(key, ignored -> new BaselineSlot(windowIdx));
    synchronized (slot) {
      if (windowIdx > slot.windowIdx) {
        slot.ewmaBaseline = !Double.isFinite(slot.ewmaBaseline)
          ? slot.currentSum
          : ALPHA * slot.currentSum + DECAY * slot.ewmaBaseline;
        long gap = windowIdx - slot.windowIdx - 1L;
        if (gap >= MAX_DECAY_STEPS) {
          slot.ewmaBaseline = 0.0d;
        } else if (gap > 0L) {
          slot.ewmaBaseline *= DECAY_POWERS[(int) gap];
        }
        slot.windowIdx = windowIdx;
        slot.currentSum = count;
        return slot.ewmaBaseline;
      }
      if (windowIdx == slot.windowIdx) {
        slot.currentSum += count;
      }
      return slot.ewmaBaseline;
    }
  }

  /**
   * Computes the read-only EWMA baseline for {@code key} as of {@code nowSlice}, applying window
   * rollover and idle decay without mutating or allocating a slot.
   *
   * @param key      cache key
   * @param nowSlice absolute slice index
   * @return {@link Double#POSITIVE_INFINITY} when no baseline window has completed yet, otherwise
   *         the decayed completed-window EWMA baseline ({@code >= 0.0})
   */
  double currentBaseline(String key, long nowSlice) {
    long windowIdx = nowSlice >> windowShift;
    BaselineSlot slot = slots.getIfPresent(key);
    if (slot == null) {
      return Double.POSITIVE_INFINITY;
    }
    synchronized (slot) {
      if (windowIdx > slot.windowIdx) {
        double baseline = !Double.isFinite(slot.ewmaBaseline)
          ? slot.currentSum
          : ALPHA * slot.currentSum + DECAY * slot.ewmaBaseline;
        long gap = windowIdx - slot.windowIdx - 1L;
        if (gap >= MAX_DECAY_STEPS) {
          return 0.0d;
        }
        return gap > 0L ? baseline * DECAY_POWERS[(int) gap] : baseline;
      }
      return slot.ewmaBaseline;
    }
  }

  private static final class BaselineSlot {

    @GuardedBy("this")
    long windowIdx;

    @GuardedBy("this")
    long currentSum;

    @GuardedBy("this")
    double ewmaBaseline = Double.POSITIVE_INFINITY;

    BaselineSlot(long windowIdx) {
      this.windowIdx = windowIdx;
    }
  }
}
