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
package io.github.hyshmily.zeta.benchmark.accuracy;

import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/**
 * Exact per-key sliding-window truth oracle over the same aligned {@link WindowGeometry} as the
 * Worker detector, with no sampling, admission gate, capacity cap, or sketch approximation.
 *
 * <p>For {@code hot-share} rules, the oracle tracks the exact sliding-window total of keys matching
 * the rule prefix. For {@code surge-ratio} rules, the oracle tracks each key's completed-window
 * EWMA baseline ({@code alpha = 0.25}) and suppresses promotion during window 0 so steady keys are
 * never labeled as surges on cold start.
 */
final class ExactWindowOracle {

  private static final int MAX_DECAY_STEPS = 64;
  private static final double SURGE_ALPHA = 0.25d;
  private static final double SURGE_DECAY = 1.0d - SURGE_ALPHA;
  private static final long CLEANUP_INTERVAL_MS = 1_000L;

  /** Callback invoked when the oracle transitions a key between COOL and HOT. */
  interface TransitionListener {
    void onOracleHot(String key, long nowMonoMs);

    void onOracleCool(String key, long nowMonoMs);
  }

  private final Map<String, KeyState> states = new HashMap<>();
  private final Set<String> everTrueHot = new HashSet<>();
  private final Set<String> touched = new HashSet<>();
  private final Set<String> hotSet = new HashSet<>();
  private final ExactRing ruleTotalRing;
  private final WindowGeometry geometry;
  private final String rulePrefix;
  private final HotKeyRule rule;
  private final int windowShift;
  private final int sliceCount;
  private final long sliceMs;

  private long nextCleanupMonoMs;
  private long uniqueKeysSeen;

  ExactWindowOracle(WindowGeometry geometry, HotKeyRule rule, String rulePrefix, long startMonoMs) {
    this.rule = rule;
    this.geometry = geometry;
    this.rulePrefix = rulePrefix;
    this.sliceMs = geometry.sliceMs();
    this.sliceCount = geometry.alignedSlices();
    this.windowShift = Integer.bitCount(sliceCount) == 1 ? Integer.numberOfTrailingZeros(sliceCount) : -1;
    this.ruleTotalRing = rule.hasShare() ? new ExactRing(sliceCount) : null;
    this.nextCleanupMonoMs = startMonoMs + CLEANUP_INTERVAL_MS;
  }

  /** Records one raw access event into the exact sliding window. */
  void record(String key, long count, long nowMonoMs) {
    long nowSlice = Math.floorDiv(nowMonoMs, sliceMs);
    if (ruleTotalRing != null && (rulePrefix == null || key.startsWith(rulePrefix))) {
      ruleTotalRing.add(nowSlice, count);
    }
    KeyState state = states.get(key);
    if (state == null) {
      state = new KeyState(sliceCount, rule.hasSurge() ? windowIndex(nowSlice) : 0L);
      states.put(key, state);
      uniqueKeysSeen++;
    }
    state.ring.add(nowSlice, count);
    if (rule.hasSurge()) {
      state.recordSurge(windowIndex(nowSlice), count);
    }
    touched.add(key);
  }

  /**
   * Evaluates exact HOT/COOL transitions for every key touched this tick and every currently HOT
   * key, emitting transition callbacks with {@code nowMonoMs}.
   */
  void evaluateTransitions(long nowMonoMs, TransitionListener listener) {
    long nowSlice = Math.floorDiv(nowMonoMs, sliceMs);
    long ruleTotal = ruleTotalRing != null ? ruleTotalRing.sum(nowSlice) : 0L;

    if (!hotSet.isEmpty()) {
      Iterator<String> it = hotSet.iterator();
      while (it.hasNext()) {
        String key = it.next();
        KeyState state = states.get(key);
        if (state == null) {
          it.remove();
          continue;
        }
        long sum = state.ring.sum(nowSlice);
        if (!rule.belowCoolBand(sum, ruleTotal)) {
          state.belowSince = Long.MIN_VALUE;
          continue;
        }
        if (state.belowSince == Long.MIN_VALUE) {
          state.belowSince = nowMonoMs;
        }
        if (nowMonoMs - state.belowSince >= rule.lowQpsForMs()) {
          state.belowSince = Long.MIN_VALUE;
          state.hot = false;
          it.remove();
          listener.onOracleCool(key, nowMonoMs);
        }
      }
    }

    if (!touched.isEmpty()) {
      for (String key : touched) {
        if (hotSet.contains(key)) {
          continue;
        }
        if (rulePrefix != null && !key.startsWith(rulePrefix)) {
          continue;
        }
        KeyState state = states.get(key);
        if (state == null) {
          continue;
        }
        long sum = state.ring.sum(nowSlice);
        if (sum < rule.hotCount()) {
          continue;
        }
        double baseline = rule.hasSurge() ? state.surgeBaselineAt(windowIndex(nowSlice)) : 0.0d;
        long total = rule.hasShare() ? Math.max(ruleTotal, sum) : 0L;
        if (rule.eligible(sum, total, baseline)) {
          state.hot = true;
          state.belowSince = Long.MIN_VALUE;
          hotSet.add(key);
          everTrueHot.add(key);
          listener.onOracleHot(key, nowMonoMs);
        }
      }
      touched.clear();
    }

    if (nowMonoMs >= nextCleanupMonoMs) {
      cleanupIdle(nowSlice);
      nextCleanupMonoMs = nowMonoMs + CLEANUP_INTERVAL_MS;
    }
  }

  /** Returns the exact set of currently true-HOT keys. */
  Set<String> currentHot() {
    return Collections.unmodifiableSet(hotSet);
  }

  /** Returns every distinct key that entered the true-HOT set at least once. */
  Set<String> everTrueHot() {
    return Collections.unmodifiableSet(everTrueHot);
  }

  /** Total distinct keys observed by the oracle, including evicted one-shot cold keys. */
  long uniqueKeysSeen() {
    return uniqueKeysSeen;
  }

  /** Number of distinct observed keys that never entered the true-HOT set. */
  long nonHotUniverseCount() {
    return Math.max(0L, uniqueKeysSeen - everTrueHot.size());
  }

  WindowGeometry geometry() {
    return geometry;
  }

  private long windowIndex(long nowSlice) {
    return windowShift >= 0 ? nowSlice >> windowShift : Math.floorDiv(nowSlice, sliceCount);
  }

  private void cleanupIdle(long nowSlice) {
    long idleCutoff = nowSlice - sliceCount - 1L;
    states.entrySet().removeIf(entry -> !entry.getValue().hot && entry.getValue().ring.lastSlice < idleCutoff);
  }

  private static final class ExactRing {

    private final long[] tags;
    private final long[] counts;
    private final int windowSize;
    private final int mask;
    private long lastSlice = Long.MIN_VALUE;

    ExactRing(int windowSize) {
      this.windowSize = windowSize;
      int len = windowSize << 1;
      this.tags = new long[len];
      this.counts = new long[len];
      this.mask = len - 1;
      for (int i = 0; i < len; i++) {
        tags[i] = Long.MIN_VALUE;
      }
    }

    void add(long nowSlice, long delta) {
      if (nowSlice > lastSlice) {
        lastSlice = nowSlice;
      }
      int idx = (int) nowSlice & mask;
      if (tags[idx] == nowSlice) {
        counts[idx] += delta;
      } else if (tags[idx] < nowSlice) {
        tags[idx] = nowSlice;
        counts[idx] = delta;
      }
    }

    long sum(long nowSlice) {
      if (lastSlice == Long.MIN_VALUE || nowSlice - lastSlice > windowSize) {
        return 0L;
      }
      long start = nowSlice - windowSize;
      long total = 0L;
      for (long slice = start; slice <= nowSlice; slice++) {
        int idx = (int) slice & mask;
        if (tags[idx] == slice) {
          total += counts[idx];
        }
      }
      return total;
    }
  }

  private static final class KeyState {

    final ExactRing ring;
    long belowSince = Long.MIN_VALUE;
    long windowIdx;
    double currentSum;
    double ewmaBaseline;
    boolean initialized;
    boolean hot;

    KeyState(int windowSize, long initialWindowIdx) {
      this.ring = new ExactRing(windowSize);
      this.windowIdx = initialWindowIdx;
    }

    void recordSurge(long newWindowIdx, long count) {
      if (newWindowIdx > windowIdx) {
        if (!initialized) {
          ewmaBaseline = currentSum;
          initialized = true;
        } else {
          ewmaBaseline = SURGE_ALPHA * currentSum + SURGE_DECAY * ewmaBaseline;
        }
        long gap = newWindowIdx - windowIdx - 1L;
        if (gap >= MAX_DECAY_STEPS) {
          ewmaBaseline = 0.0d;
        } else if (gap > 0L) {
          ewmaBaseline *= Math.pow(SURGE_DECAY, gap);
        }
        windowIdx = newWindowIdx;
        currentSum = count;
      } else if (newWindowIdx == windowIdx) {
        currentSum += count;
      }
    }

    /** Requires one completed baseline window so steady keys are not labeled surges on cold start. */
    double surgeBaselineAt(long newWindowIdx) {
      if (newWindowIdx > windowIdx) {
        return initialized
          ? SURGE_ALPHA * currentSum + SURGE_DECAY * ewmaBaseline
          : (currentSum > 0.0d ? currentSum : Double.POSITIVE_INFINITY);
      }
      return initialized ? ewmaBaseline : Double.POSITIVE_INFINITY;
    }
  }
}
