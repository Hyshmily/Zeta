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
package io.github.hyshmily.zeta.worker.detection;

import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import java.util.function.BooleanSupplier;

/**
 * The detection entry point: window first, rules only when the sum is worth resolving.
 *
 * <p>
 * Two cheap exits keep the expensive work off the hot and cold paths. An <b>already-hot</b> key pays
 * one map read: the count still enters the window for the cool-down, but the sum is not computed
 * because the cooling check re-reads it under the key lock. A report <b>below the floor</b> pays one
 * integer compare against the smallest {@code hotCount} the floor can gate; an effective
 * {@code EXACT} rule is checked by its own O(1) index first and its own threshold decides. Only a key
 * between the floor and its rule's threshold pays for a resolution.
 *
 * <p>
 * During {@link WorkerState#WARMING}, reports warm the window table, share totals, and surge
 * baselines under the normal admission gate and cap without summing or promoting. During
 * {@link WorkerState#DRAINING}, only already-hot keys and share denominators update.
 *
 * <p>
 * The pipeline owns no detection state: the window, the rules, the HOT set and the cool-down wheels
 * are each owned by exactly one component.
 *
 * <p>
 * design decisions: worker pipeline
 */
public class DetectionPipeline {

  private final SlidingWindowDetector detector;
  private final HotKeyRegistry registry;
  private final DecisionSink dispatcher;
  private final RuleResolver rules;

  private final long retentionMs;
  private final boolean enabled;

  /**
   * Creates the pipeline.
   *
   * @param detector    the shared window table
   * @param rules       the published rule set and its match cache
   * @param registry    the authoritative HOT set
   * @param dispatcher  the single decision submission point
   * @param retentionMs idle-window reclamation threshold
   * @param enabled     the detection switch; the ingest consumer skips evaluation and counts the
   *                    reports when it is {@code false}
   */
  public DetectionPipeline(
    SlidingWindowDetector detector,
    RuleResolver rules,
    HotKeyRegistry registry,
    DecisionSink dispatcher,
    long retentionMs,
    boolean enabled
  ) {
    this.rules = rules;
    this.enabled = enabled;
    this.detector = detector;
    this.registry = registry;
    this.dispatcher = dispatcher;
    this.retentionMs = retentionMs;
  }

  /**
   * The window slice a batch timestamp belongs to, for the batch path.
   *
   * @param nowMs the batch's monotonic sample
   * @return the absolute slice number
   */
  public long sliceIndex(long nowMs) {
    return detector.sliceIndex(nowMs);
  }

  /** Captures the active rule-resolution view once per report batch. */
  public RuleResolver.View snapshotView() {
    return rules.current();
  }

  /**
   * Feeds one reported count as {@link WorkerState#ACTIVE} with the batch's precomputed window slice.
   *
   * @param key      the cache key
   * @param count    the positive access count
   * @param nowSlice the slice sampled once for the whole batch
   */
  public void onReport(String key, long count, long nowSlice) {
    onReport(rules.current(), key, count, nowSlice, WorkerState.ACTIVE);
  }

  /**
   * Feeds one reported count as {@link WorkerState#ACTIVE} against a batch-captured
   * {@link RuleResolver.View} and precomputed window slice.
   */
  public void onReport(RuleResolver.View view, String key, long count, long nowSlice) {
    onReport(view, key, count, nowSlice, WorkerState.ACTIVE);
  }

  /**
   * Feeds one reported count against a batch-captured {@link RuleResolver.View}, window slice, and
   * lifecycle state.
   */
  public void onReport(RuleResolver.View view, String key, long count, long nowSlice, WorkerState state) {
    if (state == WorkerState.DRAINING) {
      if (view.hasShareRules()) {
        RuleBinding binding = view.resolveBinding(key);
        if (binding.hasShare()) {
          binding.recordTraffic(nowSlice, count);
        }
      }
      if (registry.isHot(key)) {
        detector.recordCountAtSlice(key, count, nowSlice);
      }
      return;
    }

    boolean promoteAllowed = state == WorkerState.ACTIVE;
    if (!view.hasShareRules() && !view.hasSurgeRules()) {
      if (registry.isHot(key)) {
        detector.recordCountAtSlice(key, count, nowSlice);
        return;
      }

      RuleBinding exact = view.exactRule(key);
      if (!promoteAllowed) {
        detector.recordWarmingCountAtSlice(key, count, nowSlice, exact != null);
        return;
      }
      // The window sum never exceeds the batch that just entered it, so the maximum only repairs
      // a refused admission at the tracked-key cap or a write older than the window.
      long sum = Math.max(detector.addCountAtSlice(key, count, nowSlice, exact != null), count);
      RuleBinding binding = view.resolveIfEligible(key, sum, exact);
      if (binding != null) {
        promote(key, binding);
      }
      return;
    }

    RuleBinding binding = view.resolveBinding(key);
    if (binding.hasShare()) {
      binding.recordTraffic(nowSlice, count);
    }
    double baseline = binding.hasSurge() ? binding.recordSurge(key, nowSlice, count) : 0.0d;
    if (registry.isHot(key)) {
      detector.recordCountAtSlice(key, count, nowSlice);
      return;
    }

    boolean bypassGate = binding.rule().type() == MatchType.EXACT;
    if (!promoteAllowed) {
      detector.recordWarmingCountAtSlice(key, count, nowSlice, bypassGate);
      return;
    }
    long sum = Math.max(detector.addCountAtSlice(key, count, nowSlice, bypassGate), count);
    if (sum < binding.rule().hotCount()) {
      return;
    }
    long ruleTotal = binding.hasShare() ? Math.max(binding.trafficSum(nowSlice), sum) : 0L;
    if (!binding.rule().eligible(sum, ruleTotal, baseline)) {
      return;
    }
    binding.recordMatch();
    promote(key, binding);
  }

  /**
   * Walks live windows above the current rule-set floor once after {@code WARMING -> ACTIVE} and
   * promotes every eligible key without waiting for a follow-up report.
   *
   * @return the number of keys promoted during this sweep
   */
  public long promoteWarmKeys() {
    return promoteWarmKeys(() -> true);
  }

  /**
   * Walks live windows above the current rule-set floor after {@code WARMING -> ACTIVE}, stopping
   * immediately if {@code keepPromoting} turns {@code false}.
   *
   * @param keepPromoting guard checked before and during the walk
   * @return the number of keys promoted during this sweep
   */
  public long promoteWarmKeys(BooleanSupplier keepPromoting) {
    if (!enabled || !keepPromoting.getAsBoolean()) {
      return 0L;
    }
    long nowSlice = detector.sliceIndex(TimeSource.monotonicMillis());
    RuleResolver.View view = rules.current();
    long[] promotedCount = new long[1];
    detector.forEachWindowAbove(nowSlice, view.globalFloor(), (key, sum) -> {
      if (!keepPromoting.getAsBoolean() || registry.isHot(key)) {
        return;
      }
      RuleBinding binding;
      if (!view.hasShareRules() && !view.hasSurgeRules()) {
        binding = view.resolveIfEligible(key, sum);
        if (binding == null) {
          return;
        }
      } else {
        binding = view.resolveBinding(key);
        if (sum < binding.rule().hotCount()) {
          return;
        }
        long ruleTotal = binding.hasShare() ? Math.max(binding.trafficSum(nowSlice), sum) : 0L;
        double baseline = binding.hasSurge() ? binding.currentSurgeBaseline(key, nowSlice) : 0.0d;
        if (!binding.rule().eligible(sum, ruleTotal, baseline)) {
          return;
        }
        binding.recordMatch();
      }
      if (promote(key, binding)) {
        promotedCount[0]++;
      }
    });
    return promotedCount[0];
  }

  private boolean promote(String key, RuleBinding binding) {
    HE promoted = registry.promote(key, binding);
    if (promoted == null) {
      return false;
    }
    dispatcher.submit(promoted);
    return true;
  }

  /**
   * Periodic housekeeping: reclaim idle windows, then re-link overdue cool-down checks.
   *
   * @return the number of overdue cool-down checks the repair pass re-linked
   */
  public int sweep() {
    if (detector.consumeReliefRequest()) {
      detector.evictIdle();
    } else {
      detector.evictStale(retentionMs);
    }
    return registry.repair();
  }

  /** @return whether evaluation is enabled */
  public boolean enabled() {
    return enabled;
  }
}
