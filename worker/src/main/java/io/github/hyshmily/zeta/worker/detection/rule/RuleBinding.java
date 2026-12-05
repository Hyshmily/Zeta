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
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.concurrent.atomic.LongAdder;

/**
 * A published rule paired with the counters that belong to its id.
 *
 * <p>A promotion captures the binding, so the report path and the cooling check read thresholds and
 * advance that rule's counters directly instead of chasing a second lookup through the published
 * rule set and the metrics maps. The resolver builds and publishes the rule set once, so an entry
 * keeps the binding that judged it.
 *
 * <p>Every total is a {@link LongAdder} read by the endpoint. The three Micrometer meters are
 * {@link io.micrometer.core.instrument.FunctionCounter}s bound to those adders, so one rule event
 * is one add: a per-step {@code Counter} would report a delta instead of a total on a step registry
 * (OTLP, Datadog, StatsD, ...) and zero forever on a meter-less one.
 */
@Internal
public final class RuleBinding {

  private final LongAdder promotions = new LongAdder();
  private final LongAdder matches = new LongAdder();
  private final LongAdder aborts = new LongAdder();
  private final LongAdder cools = new LongAdder();
  private final HotKeyRule rule;

  /**
   * Creates a binding over one published rule. The rule is immutable, so every threshold read is a
   * direct final-field access.
   *
   * @param rule the published rule; never {@code null}
   */
  RuleBinding(HotKeyRule rule) {
    this.rule = rule;
  }

  /** @return the rule this binding was published with */
  public HotKeyRule rule() {
    return rule;
  }

  /**
   * Registers this rule's meters under its id. Called once while the resolver builds the published
   * rule set.
   *
   * @param metrics the detection meters
   */
  void bind(WorkerDetectionMetrics metrics) {
    String ruleId = rule.id();
    metrics.ruleMatches(ruleId, matches);
    metrics.rulePromotions(ruleId, promotions);
    metrics.ruleCools(ruleId, cools);
  }

  /** @return eligible-report count */
  public long matches() {
    return matches.sum();
  }

  /** @return promotion count */
  public long promotions() {
    return promotions.sum();
  }

  /** @return aborted-promotion count */
  public long aborts() {
    return aborts.sum();
  }

  /** @return cool-out count */
  public long cools() {
    return cools.sum();
  }

  /** Records one resolved key against the rule. */
  public void recordMatch() {
    matches.increment();
  }

  /** Records one promotion against the rule. */
  public void recordPromotion() {
    promotions.increment();
  }

  /** Records one promotion whose HOT decision never reached the wire. */
  public void recordAbort() {
    aborts.increment();
  }

  /** Records one cool-down against the rule. */
  public void recordCool() {
    cools.increment();
  }
}
