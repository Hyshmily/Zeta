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
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingTarget;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.concurrent.atomic.LongAdder;
import org.jspecify.annotations.Nullable;

/**
 * A published rule paired with its cumulative counters, optional share/surge windows, and cooling
 * route target.
 *
 * <p>A promotion captures the binding, so the report path and the cooling check read thresholds and
 * advance that rule's counters directly without re-resolving the rule set. {@link RuleCounters} are
 * shared across reloads of the same rule id so cumulative totals and Micrometer
 * {@link io.micrometer.core.instrument.FunctionCounter}s remain monotonic.
 */
@Internal
public final class RuleBinding {

  private final @Nullable SliceTotalWindow trafficWindow;
  private final @Nullable SurgeTracker surgeTracker;
  private final RuleCounters counters;
  private final HotKeyRule rule;

  private volatile @Nullable CoolingTarget coolingTarget;

  RuleBinding(HotKeyRule rule) {
    this(rule, new RuleCounters(), null, null, null);
  }

  RuleBinding(HotKeyRule rule, RuleCounters counters, @Nullable SliceTotalWindow trafficWindow) {
    this(rule, counters, trafficWindow, null, null);
  }

  RuleBinding(
    HotKeyRule rule,
    RuleCounters counters,
    @Nullable SliceTotalWindow trafficWindow,
    @Nullable SurgeTracker surgeTracker,
    @Nullable CoolingTarget coolingTarget
  ) {
    this.rule = rule;
    this.counters = counters;
    this.trafficWindow = trafficWindow;
    this.surgeTracker = surgeTracker;
    this.coolingTarget = coolingTarget;
  }

  /** @return the rule this binding was published with */
  public HotKeyRule rule() {
    return rule;
  }

  RuleCounters counters() {
    return counters;
  }

  @Nullable
  SliceTotalWindow trafficWindow() {
    return trafficWindow;
  }

  @Nullable
  SurgeTracker surgeTracker() {
    return surgeTracker;
  }

  /** @return tenant routing target for a shared cooling scheduler, or {@code null} in standalone tests */
  public @Nullable CoolingTarget coolingTarget() {
    return coolingTarget;
  }

  void attachCoolingTarget(CoolingTarget coolingTarget) {
    this.coolingTarget = coolingTarget;
  }

  /** Registers this binding's counters under {@code rule.id()} for its active or shadow plane. */
  void bind(WorkerDetectionMetrics metrics) {
    if (rule.isShadow()) {
      counters.bindShadow(rule.id(), metrics);
    } else {
      counters.bind(rule.id(), metrics);
    }
  }

  /** @return {@code true} when this binding belongs to the shadow plane */
  public boolean isShadow() {
    return rule.isShadow();
  }

  /** @return {@code true} when this binding tracks rule-level traffic for share gating */
  public boolean hasShare() {
    return trafficWindow != null;
  }

  /** @return {@code true} when this binding tracks per-key EWMA baselines for surge gating */
  public boolean hasSurge() {
    return surgeTracker != null;
  }

  /** Records reported traffic for a share-gated rule; no-op when share mode is disabled. */
  public void recordTraffic(long nowSlice, long count) {
    if (trafficWindow != null) {
      trafficWindow.record(nowSlice, count);
    }
  }

  /** Records reported traffic for a surge-gated rule and returns the prior EWMA baseline. */
  public double recordSurge(String key, long nowSlice, long count) {
    return surgeTracker != null ? surgeTracker.record(key, nowSlice, count) : 0.0d;
  }

  /** Returns the read-only EWMA baseline for a surge-gated rule without mutating tracker state. */
  public double currentSurgeBaseline(String key, long nowSlice) {
    return surgeTracker != null ? surgeTracker.currentBaseline(key, nowSlice) : 0.0d;
  }

  /** Returns total rule traffic at {@code nowSlice}, or {@code 0} when share mode is disabled. */
  public long trafficSum(long nowSlice) {
    return trafficWindow != null ? trafficWindow.sum(nowSlice) : 0L;
  }

  /** Returns total rule traffic at monotonic instant {@code nowMonoMs}, or {@code 0} when disabled. */
  public long trafficSumAt(long nowMonoMs) {
    return trafficWindow != null ? trafficWindow.sumAt(nowMonoMs) : 0L;
  }

  /** @return eligible-report count */
  public long matches() {
    return counters.matches.sum();
  }

  /** @return promotion count */
  public long promotions() {
    return counters.promotions.sum();
  }

  /** @return aborted-promotion count */
  public long aborts() {
    return counters.aborts.sum();
  }

  /** @return cool-out count */
  public long cools() {
    return counters.cools.sum();
  }

  /** Records one resolved key against the rule. */
  public void recordMatch() {
    counters.matches.increment();
  }

  /** Records one promotion against the rule. */
  public void recordPromotion() {
    counters.promotions.increment();
  }

  /** Records one promotion whose HOT decision never reached the wire. */
  public void recordAbort() {
    counters.aborts.increment();
  }

  /** Records one cool-down against the rule. */
  public void recordCool() {
    counters.cools.increment();
  }

  /** Shared per-rule-id cumulative adders retained across reloads. */
  static final class RuleCounters {

    final LongAdder promotions = new LongAdder();
    final LongAdder matches = new LongAdder();
    final LongAdder aborts = new LongAdder();
    final LongAdder cools = new LongAdder();

    void bind(String ruleId, WorkerDetectionMetrics metrics) {
      metrics.ruleMatches(ruleId, matches);
      metrics.rulePromotions(ruleId, promotions);
      metrics.ruleCools(ruleId, cools);
      metrics.ruleAborts(ruleId, aborts);
    }

    void bindShadow(String ruleId, WorkerDetectionMetrics metrics) {
      metrics.shadowMatches(ruleId, matches);
      metrics.shadowPromotions(ruleId, promotions);
      metrics.shadowCools(ruleId, cools);
    }
  }
}
