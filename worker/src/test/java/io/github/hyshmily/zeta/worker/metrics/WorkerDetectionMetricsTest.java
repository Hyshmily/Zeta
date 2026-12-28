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
package io.github.hyshmily.zeta.worker.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Meter names, tags, baseUnits, and FunctionCounter/Gauge wiring for {@link WorkerDetectionMetrics}. */
@ZetaContractTest
class WorkerDetectionMetricsTest {

  private SimpleMeterRegistry registry;
  private WorkerDetectionMetrics metrics;

  @BeforeEach
  void setUp() {
    registry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(registry);
  }

  @AfterEach
  void tearDown() {
    registry.close();
  }

  private static long addCount(SlidingWindowDetector detector, String key, long count) {
    return detector.addCountAtSlice(key, count, detector.sliceIndex(TimeSource.monotonicMillis()));
  }

  @Test
  void countsEveryDecisionAndReportOutcomeAsFunctionCounters() {
    metrics.countSentDecision(DecisionKind.HOT);
    metrics.countSentDecision(DecisionKind.COOL);
    metrics.countDroppedDecision(DecisionKind.HOT);
    metrics.countUndeliveredDecision(DecisionKind.COOL);
    metrics.countElidedDecision(DecisionKind.COOL);
    metrics.countSupersededDecision(DecisionKind.HOT);
    metrics.countExpiredDecision(DecisionKind.COOL);
    metrics.countAbortedPromotion();
    metrics.countRecheck();
    metrics.countDisabledReport(3L);
    metrics.countEpochDroppedReport();

    assertThat(decision("hot", "sent")).isEqualTo(1.0d);
    assertThat(decision("cool", "sent")).isEqualTo(1.0d);
    assertThat(decision("hot", "dropped")).isEqualTo(1.0d);
    assertThat(decision("cool", "undelivered")).isEqualTo(1.0d);
    assertThat(decision("cool", "elided")).isEqualTo(1.0d);
    assertThat(decision("hot", "superseded")).isEqualTo(1.0d);
    assertThat(decision("cool", "expired")).isEqualTo(1.0d);
    assertThat(registry.get(WorkerDetectionMetrics.METRIC_HOT_ABORTED).functionCounter().count()).isEqualTo(1.0d);
    assertThat(registry.get(WorkerDetectionMetrics.METRIC_COOLING_RECHECK).functionCounter().count()).isEqualTo(1.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_REPORTS_DROPPED).tag("reason", "disabled").functionCounter().count()
    ).isEqualTo(3.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_REPORTS_DROPPED).tag("reason", "epoch").functionCounter().count()
    ).isEqualTo(1.0d);
  }

  private double decision(String kind, String outcome) {
    return registry
      .get(WorkerDetectionMetrics.METRIC_DECISIONS)
      .tag("kind", kind)
      .tag("outcome", outcome)
      .functionCounter()
      .count();
  }

  @Test
  void tagsAllFourRuleCountersAndCoolReasons() {
    HotKeyRule rule = new HotKeyRule("user-prefix", MatchType.PREFIX, "user:", 0, 0, 1, 0L, 0L, 60_000L, null);
    HotKeyRule defaults = new HotKeyRule(
      "defaults",
      MatchType.REGEX,
      ".*",
      Integer.MIN_VALUE,
      -1,
      100,
      0L,
      0L,
      60_000L,
      null
    );
    RuleResolver resolver = new RuleResolver(RuleSet.of(List.of(rule), defaults), 1, metrics);
    RuleBinding binding = resolver.binding("user-prefix");
    binding.recordMatch();
    binding.recordPromotion();
    binding.recordCool();
    binding.recordAbort();
    metrics.countCoolReason(WorkerDetectionMetrics.CoolReason.EXPIRE);

    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_RULE_PROMOTED).tag("rule", "user-prefix").functionCounter().count()
    ).isEqualTo(1.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_RULE_COOLED).tag("rule", "user-prefix").functionCounter().count()
    ).isEqualTo(1.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_RULE_MATCHED).tag("rule", "user-prefix").functionCounter().count()
    ).isEqualTo(1.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_RULE_ABORTS).tag("rule", "user-prefix").functionCounter().count()
    ).isEqualTo(1.0d);
    assertThat(
      registry
        .get(WorkerDetectionMetrics.METRIC_RULE_ABORTS)
        .tag("app", "default")
        .tag("rule", "user-prefix")
        .functionCounter()
        .count()
    ).isEqualTo(1.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_COOLING_REASON).tag("reason", "expire").functionCounter().count()
    ).isEqualTo(1.0d);

    metrics.ruleWindowTotal("user-prefix", () -> 42L);
    assertThat(
      registry
        .get(WorkerDetectionMetrics.METRIC_RULE_WINDOW_TOTAL)
        .tag("app", "default")
        .tag("rule", "user-prefix")
        .gauge()
        .value()
    ).isEqualTo(42.0d);

    metrics.unbindRule("user-prefix");
    metrics.unbindRule("missing-rule");
    assertThat(registry.find(WorkerDetectionMetrics.METRIC_RULE_MATCHED).tag("rule", "user-prefix").meter()).isNull();
    assertThat(registry.find(WorkerDetectionMetrics.METRIC_RULE_PROMOTED).tag("rule", "user-prefix").meter()).isNull();
    assertThat(registry.find(WorkerDetectionMetrics.METRIC_RULE_COOLED).tag("rule", "user-prefix").meter()).isNull();
    assertThat(registry.find(WorkerDetectionMetrics.METRIC_RULE_ABORTS).tag("rule", "user-prefix").meter()).isNull();
    assertThat(
      registry.find(WorkerDetectionMetrics.METRIC_RULE_WINDOW_TOTAL).tag("rule", "user-prefix").meter()
    ).isNull();
    assertThat(registry.find(WorkerDetectionMetrics.METRIC_RULE_MATCHED).tag("rule", "defaults").meter()).isNotNull();
  }

  @Test
  void bindsGaugesAndEvictionCountersToLiveComponents(VirtualClock clock) {
    SlidingWindowDetector detector = new SlidingWindowDetector(WindowGeometry.of(64, 4), 1);
    addCount(detector, "resident", 1);
    assertThat(addCount(detector, "second", 1)).isZero();

    clock.advanceMono(Duration.ofMillis(200));
    assertThat(addCount(detector, "admitted", 1)).isEqualTo(1);
    clock.advanceMono(Duration.ofMillis(200));
    detector.evictStale(64L);

    HotKeyRegistry hot = new HotKeyRegistry(4, metrics, new AtomicLong(), detector::windowSumAt, new CoolingWheels(1));
    metrics.bindMeters(
      detector::activeWindows,
      detector::staleEvictions,
      detector::capacityEvictions,
      detector::rejectedNewKeys,
      hot::size,
      hot::capacity,
      hot::rejected,
      () -> 2,
      () -> 3,
      () -> 4
    );

    assertThat(registry.get(WorkerDetectionMetrics.METRIC_WINDOW_TRACKED_KEYS).gauge().value()).isZero();
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_WINDOW_EVICTIONS).tag("reason", "capacity").functionCounter().count()
    ).isEqualTo(1.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_WINDOW_EVICTIONS).tag("reason", "stale").functionCounter().count()
    ).isEqualTo(1.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_WINDOW_CAPACITY_REJECTIONS).functionCounter().count()
    ).isEqualTo(1.0d);
    assertThat(registry.get(WorkerDetectionMetrics.METRIC_HOT_ACTIVE).gauge().value()).isZero();
    assertThat(registry.get(WorkerDetectionMetrics.METRIC_HOT_CAPACITY).gauge().value()).isEqualTo(4.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_BROADCAST_QUEUE_DEPTH).tag("kind", "hot").gauge().value()
    ).isEqualTo(2.0d);
    assertThat(
      registry.get(WorkerDetectionMetrics.METRIC_BROADCAST_QUEUE_DEPTH).tag("kind", "cool").gauge().value()
    ).isEqualTo(3.0d);
    assertThat(registry.get(WorkerDetectionMetrics.METRIC_COOLING_SCHEDULED).gauge().value()).isEqualTo(4.0d);
  }
}
