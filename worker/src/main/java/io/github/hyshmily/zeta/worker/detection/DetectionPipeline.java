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
import io.github.hyshmily.zeta.worker.detection.rule.ShadowTracker;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import org.jspecify.annotations.Nullable;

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

  private final @Nullable ShadowTracker shadowTracker;
  private final Predicate<String> hasSubscriber;
  private final SlidingWindowDetector detector;
  private final HotKeyRegistry registry;
  private final DecisionSink dispatcher;
  private final RuleResolver rules;

  private final long retentionMs;
  private final boolean enabled;

  /**
   * Creates a pipeline without shadow evaluation.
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
    this(detector, rules, registry, dispatcher, null, key -> true, retentionMs, enabled);
  }

  /**
   * Creates a pipeline with optional {@link ShadowTracker} evaluation.
   *
   * @param detector      the shared window table
   * @param rules         the published rule set and its match cache
   * @param registry      the authoritative HOT set
   * @param dispatcher    the single decision submission point
   * @param shadowTracker isolated shadow state table, or {@code null} when shadow tracking is disabled
   * @param retentionMs   idle-window reclamation threshold
   * @param enabled       the detection switch
   */
  public DetectionPipeline(
    SlidingWindowDetector detector,
    RuleResolver rules,
    HotKeyRegistry registry,
    DecisionSink dispatcher,
    @Nullable ShadowTracker shadowTracker,
    long retentionMs,
    boolean enabled
  ) {
    this(detector, rules, registry, dispatcher, shadowTracker, key -> true, retentionMs, enabled);
  }

  /**
   * Creates a pipeline with optional {@link ShadowTracker} evaluation and subscription gating.
   *
   * @param detector      the shared window table
   * @param rules         the published rule set and its match cache
   * @param registry      the authoritative HOT set
   * @param dispatcher    the single decision submission point
   * @param shadowTracker isolated shadow state table, or {@code null} when shadow tracking is disabled
   * @param hasSubscriber predicate returning whether promoting {@code key} has at least one target subscriber
   * @param retentionMs   idle-window reclamation threshold
   * @param enabled       the detection switch
   */
  public DetectionPipeline(
    SlidingWindowDetector detector,
    RuleResolver rules,
    HotKeyRegistry registry,
    DecisionSink dispatcher,
    @Nullable ShadowTracker shadowTracker,
    Predicate<String> hasSubscriber,
    long retentionMs,
    boolean enabled
  ) {
    this.rules = rules;
    this.enabled = enabled;
    this.detector = detector;
    this.registry = registry;
    this.dispatcher = dispatcher;
    this.retentionMs = retentionMs;
    this.hasSubscriber = hasSubscriber;
    this.shadowTracker = shadowTracker;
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
   * Feeds one reported count as {@link WorkerState#ACTIVE} with the batch's precomputed window
   * slice.
   *
   * <p>
   * The caller owns the enablement gate: {@code ReportConsumer} calls this only while
   * {@link #enabled()} is {@code true}, so the report path pays no second switch. The promotion
   * instant is not the batch sample: {@link HotKeyRegistry#promote} reads the clock under its
   * stripe lock, so a large batch or a pause during the walk cannot backdate an entry's lifetime.
   *
   * @param key      the cache key
   * @param count    the accesses reported for it; callers drop non-positive counts before this point
   * @param nowSlice the slice sampled once for the whole batch
   */
  public void onReport(String key, long count, long nowSlice) {
    onReport(rules.current(), key, count, nowSlice, WorkerState.ACTIVE);
  }

  /**
   * Feeds one reported count as {@link WorkerState#ACTIVE} against a batch-captured
   * {@link RuleResolver.View} and precomputed window slice, eliminating per-key volatile view reads
   * and duplicate exact-rule lookups.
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
    if (view.isStaticActiveOnly()) {
      if (registry.isHot(key)) {
        // The count still feeds the cool-down window; the sum is re-read under the key lock when
        // the cooling check runs, so computing it here would only be discarded.
        detector.recordCountAtSlice(key, count, nowSlice);
        return;
      }

      RuleBinding exact = view.exactRule(key);
      if (!promoteAllowed) {
        detector.recordWarmingCountAtSlice(key, count, nowSlice, exact != null);
        return;
      }
      // The window sum never exceeds the batch that just entered it, so the maximum only repairs
      // the two paths that drop the add: a refused admission at the tracked-key cap and a write
      // that arrived after its slice had slid out of the window.
      long sum = Math.max(detector.addCountAtSlice(key, count, nowSlice, exact != null), count);
      // Effective EXACT rules are indexed before the floor so a low EXACT threshold cannot pull
      // every warm key into the match cache.
      RuleBinding binding = view.resolveIfEligible(key, sum, exact);
      if (binding != null) {
        promote(key, binding);
      }
      return;
    }

    boolean activeHot = registry.isHot(key);
    ShadowTracker tracker = this.shadowTracker;
    boolean hasShadow = tracker != null && view.hasShadowRules();
    boolean shadowHot = hasShadow && tracker != null && tracker.isHot(key);
    RuleBinding activeBinding = view.hasShareRules() || view.hasSurgeRules() ? view.resolveBinding(key) : null;
    if (activeBinding != null && activeBinding.hasShare()) {
      // Count every report (including already-hot and single-hit keys) in the rule's traffic total.
      activeBinding.recordTraffic(nowSlice, count);
    }
    double activeBaseline =
      activeBinding != null && activeBinding.hasSurge() ? activeBinding.recordSurge(key, nowSlice, count) : 0.0d;

    RuleBinding shadowBinding = hasShadow ? view.resolveShadow(key) : null;
    if (shadowBinding != null && shadowBinding.hasShare()) {
      shadowBinding.recordTraffic(nowSlice, count);
    }
    double shadowBaseline =
      shadowBinding != null && shadowBinding.hasSurge() ? shadowBinding.recordSurge(key, nowSlice, count) : 0.0d;

    if (activeHot) {
      if (!hasShadow || shadowBinding == null || shadowHot || !promoteAllowed) {
        detector.recordCountAtSlice(key, count, nowSlice);
        return;
      }
      // Active-hot key already bypasses cap and gate; read the sum from the single write for shadow.
      long sum = Math.max(detector.addCountAtSlice(key, count, nowSlice, true, true), count);
      evaluateShadow(view, key, shadowBinding, sum, nowSlice, shadowBaseline, true);
      return;
    }

    RuleBinding activeExact = activeBinding == null ? view.exactRule(key) : null;
    boolean activeExactMatch =
      activeBinding != null ? activeBinding.rule().type() == MatchType.EXACT : activeExact != null;
    boolean shadowExactMatch = shadowBinding != null && shadowBinding.rule().type() == MatchType.EXACT;
    boolean bypassGate = activeExactMatch || shadowExactMatch || shadowHot;
    if (!promoteAllowed) {
      detector.recordWarmingCountAtSlice(key, count, nowSlice, activeExactMatch || shadowExactMatch);
      return;
    }
    long sum = Math.max(detector.addCountAtSlice(key, count, nowSlice, bypassGate, shadowHot), count);

    if (activeBinding != null) {
      if (sum >= activeBinding.rule().hotCount()) {
        long ruleTotal = activeBinding.hasShare() ? Math.max(activeBinding.trafficSum(nowSlice), sum) : 0L;
        if (activeBinding.rule().eligible(sum, ruleTotal, activeBaseline)) {
          activeBinding.recordMatch();
          promote(key, activeBinding);
        }
      }
    } else {
      RuleBinding resolved = view.resolveIfEligible(key, sum, activeExact);
      if (resolved != null) {
        promote(key, resolved);
      }
    }

    if (shadowBinding != null && !shadowHot) {
      evaluateShadow(view, key, shadowBinding, sum, nowSlice, shadowBaseline, promoteAllowed);
    }
  }

  private void evaluateShadow(
    RuleResolver.View view,
    String key,
    RuleBinding shadowBinding,
    long sum,
    long nowSlice,
    double baseline,
    boolean promoteAllowed
  ) {
    if (!promoteAllowed || sum < shadowBinding.rule().hotCount()) {
      return;
    }
    long ruleTotal = shadowBinding.hasShare() ? Math.max(shadowBinding.trafficSum(nowSlice), sum) : 0L;
    if (!shadowBinding.rule().eligible(sum, ruleTotal, baseline)) {
      return;
    }
    shadowBinding.recordMatch();
    promoteShadow(view, key, shadowBinding);
  }

  private void promoteShadow(RuleResolver.View view, String key, RuleBinding shadowBinding) {
    if (shadowTracker != null) {
      shadowTracker.promote(key, shadowBinding, view);
    }
  }

  /**
   * Walks live windows above the current rule-set floor after {@code WARMING -> ACTIVE}, stopping
   * immediately if {@code keepPromoting} turns {@code false}.
   *
   * @param keepPromoting guard checked before and during the walk
   * @return the number of active keys promoted during this sweep
   */
  public long promoteWarmKeys(BooleanSupplier keepPromoting) {
    if (!enabled || !keepPromoting.getAsBoolean()) {
      return 0L;
    }
    long nowSlice = detector.sliceIndex(TimeSource.monotonicMillis());
    RuleResolver.View view = rules.current();
    ShadowTracker tracker = this.shadowTracker;
    boolean hasShadow = tracker != null && view.hasShadowRules();
    long[] promotedCount = new long[1];
    detector.forEachWindowAbove(nowSlice, view.warmWalkFloor(), (key, sum) -> {
      if (!keepPromoting.getAsBoolean()) {
        return;
      }
      if (!registry.isHot(key) && sum >= view.globalFloor()) {
        RuleBinding binding;
        if (!view.hasShareRules() && !view.hasSurgeRules()) {
          binding = view.resolveIfEligible(key, sum);
        } else {
          binding = view.resolveBinding(key);
          if (sum < binding.rule().hotCount()) {
            binding = null;
          } else {
            long ruleTotal = binding.hasShare() ? Math.max(binding.trafficSum(nowSlice), sum) : 0L;
            double baseline = binding.hasSurge() ? binding.currentSurgeBaseline(key, nowSlice) : 0.0d;
            if (!binding.rule().eligible(sum, ruleTotal, baseline)) {
              binding = null;
            } else {
              binding.recordMatch();
            }
          }
        }
        if (binding != null && promote(key, binding)) {
          promotedCount[0]++;
        }
      }
      if (hasShadow && tracker != null && !tracker.isHot(key) && keepPromoting.getAsBoolean()) {
        RuleBinding shadowBinding = view.resolveShadow(key);
        if (shadowBinding != null) {
          double baseline = shadowBinding.hasSurge() ? shadowBinding.currentSurgeBaseline(key, nowSlice) : 0.0d;
          evaluateShadow(view, key, shadowBinding, sum, nowSlice, baseline, true);
        }
      }
    });
    return promotedCount[0];
  }

  private boolean promote(String key, RuleBinding binding) {
    if (!hasSubscriber.test(key)) {
      return false;
    }
    HE promoted = registry.promote(key, binding);
    if (promoted == null) {
      return false;
    }
    // From here the dispatcher owns delivery and returns the seat if the HOT is refused, dropped
    // before it reaches the wire, or the submission itself fails (design decisions: decision
    // delivery). The entry carries the key and version, so the decision needs no second map lookup.
    dispatcher.submit(promoted);
    return true;
  }

  /**
   * Periodic housekeeping: reclaim idle windows, then re-link overdue cool-down checks.
   *
   * <p>
   * A rejected admission at the tracked-key cap arms the reclaimer's relief signal, so the next scan
   * uses the detector's window-aligned idle boundary instead of the configured retention: a key is
   * locked out for at most one sweep interval. The configured retention remains the explicit memory
   * bound.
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

  /** Runs one cool-down sweep across {@link ShadowTracker}; no-op when shadow tracking is disabled or empty. */
  public void sweepShadow() {
    if (shadowTracker != null) {
      shadowTracker.sweep(TimeSource.monotonicMillis(), detector::windowSumAt, rules.current());
    }
  }

  /** @return whether evaluation is enabled */
  public boolean enabled() {
    return enabled;
  }
}
