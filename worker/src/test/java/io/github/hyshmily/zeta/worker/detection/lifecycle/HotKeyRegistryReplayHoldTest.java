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
package io.github.hyshmily.zeta.worker.detection.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** Replay hold, seamless graduation, immediate replay expiry, and non-leaking hold count invariants. */
@ZetaContractTest
class HotKeyRegistryReplayHoldTest {

  private static final HotKeyRule DEFAULT = new HotKeyRule(
    "defaults",
    MatchType.REGEX,
    ".*",
    Integer.MIN_VALUE,
    -1,
    1_000,
    0L,
    0L,
    60_000L,
    null
  );

  private static RuleBinding bind(HotKeyRule rule, WorkerDetectionMetrics metrics) {
    RuleSet set = RuleSet.of(List.of(rule), DEFAULT);
    return Objects.requireNonNull(
      new RuleResolver(set, 4, metrics, WindowGeometry.of(1_000L, 16), null).binding(rule.id())
    );
  }

  private static void assertAccountingInvariant(HotKeyRegistry registry, RuleBinding binding) {
    assertThat(registry.availableSeats() + registry.size()).isEqualTo(registry.capacity());
    assertThat(binding.promotions()).isEqualTo(binding.cools() + binding.aborts() + registry.size());
  }

  @Test
  void lowQpsHoldGraduatesWhenRecoveredAndCoolsImmediatelyWhenBelowBand(VirtualClock clock) {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meterRegistry, "shop");
      AtomicLong sum = new AtomicLong(0L);
      HotKeyRegistry registry = new HotKeyRegistry(
        2,
        metrics,
        new AtomicLong(),
        (k, now) -> sum.get(),
        new CoolingWheels(1)
      );
      HotKeyRule rule = new HotKeyRule("low", MatchType.PREFIX, "p:", 0, 0, 100L, 10L, 30_000L, 1_000L, null);
      RuleBinding binding = bind(rule, metrics);

      HE hotKey = registry.promoteReplay("p:live", binding, 60_000L);
      HE coldKey = registry.promoteReplay("p:cold", binding, 60_000L);
      assertThat(hotKey).isNotNull();
      assertThat(coldKey).isNotNull();
      assertThat(registry.replayHoldCount()).isEqualTo(2);
      assertThat(hotKey.isReplayHold()).isTrue();
      assertThat(hotKey.belowSince()).isEqualTo(HE.NOT_BELOW);

      // Hold deadline has not elapsed yet; zero-hit ticks do not cool.
      clock.advanceMono(Duration.ofSeconds(30));
      assertThat(registry.evaluate(coldKey)).isNull();
      assertThat(registry.replayHoldCount()).isEqualTo(2);

      // At hold end: coldKey cools immediately with replay_expire (no 30s low-QPS dwell).
      clock.advanceMono(Duration.ofSeconds(30));
      ZetaDecision cool = registry.evaluate(coldKey);
      assertThat(cool).isNotNull();
      assertThat(cool.kind()).isEqualTo(DecisionKind.COOL);
      assertThat(registry.replayHoldCount()).isEqualTo(1);
      assertThat(
        meterRegistry
          .get(WorkerDetectionMetrics.METRIC_COOLING_REASON)
          .tag("app", "shop")
          .tag("reason", WorkerDetectionMetrics.CoolReason.REPLAY_EXPIRE.tag())
          .functionCounter()
          .count()
      ).isEqualTo(1.0d);

      // At hold end: hotKey is above cool band and graduates seamlessly with zero COOL decision.
      sum.set(10L);
      assertThat(registry.evaluate(hotKey)).isNull();
      assertThat(hotKey.isReplayHold()).isFalse();
      assertThat(hotKey.belowSince()).isEqualTo(HE.NOT_BELOW);
      assertThat(hotKey.nextCheckAt()).isEqualTo(clock.monoMillis() + 1_000L);
      assertThat(registry.replayHoldCount()).isZero();
      assertThat(
        meterRegistry.get(WorkerDetectionMetrics.METRIC_REPLAY_GRADUATED).tag("app", "shop").functionCounter().count()
      ).isEqualTo(1.0d);
      assertAccountingInvariant(registry, binding);
    } finally {
      meterRegistry.close();
    }
  }

  @Test
  void expireRuleGraduatesUsingTwoArgEligibilityExcludingSurgeRatio(VirtualClock clock) {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meterRegistry, "shop");
      AtomicLong sum = new AtomicLong(100L);
      HotKeyRegistry registry = new HotKeyRegistry(
        2,
        metrics,
        new AtomicLong(),
        (k, now) -> sum.get(),
        new CoolingWheels(1)
      );
      HotKeyRule surgeExpire = new HotKeyRule(
        "surge-exp",
        MatchType.PREFIX,
        "s:",
        0,
        0,
        100L,
        0L,
        0L,
        5_000L,
        null,
        0.0d,
        10.0d
      );
      RuleBinding binding = bind(surgeExpire, metrics);

      HE live = registry.promoteReplay("s:live", binding, 10_000L);
      assertThat(live).isNotNull();
      clock.advanceMono(Duration.ofSeconds(10));

      // Eligible by hotCount=100 alone (surgeRatio=10.0 intentionally ignored on graduation).
      assertThat(registry.evaluate(live)).isNull();
      assertThat(live.isReplayHold()).isFalse();
      assertThat(live.nextCheckAt()).isEqualTo(clock.monoMillis() + 5_000L);
      assertThat(registry.replayHoldCount()).isZero();

      // Normal expire cycle after graduation cools with EXPIRE.
      clock.advanceMono(Duration.ofSeconds(5));
      assertThat(registry.evaluate(live)).isNotNull();
      assertThat(
        meterRegistry
          .get(WorkerDetectionMetrics.METRIC_COOLING_REASON)
          .tag("app", "shop")
          .tag("reason", WorkerDetectionMetrics.CoolReason.EXPIRE.tag())
          .functionCounter()
          .count()
      ).isEqualTo(1.0d);

      // Below hotCount at hold expiry cools immediately with REPLAY_EXPIRE.
      sum.set(50L);
      HE cold = registry.promoteReplay("s:cold", binding, 10_000L);
      assertThat(cold).isNotNull();
      clock.advanceMono(Duration.ofSeconds(10));
      assertThat(registry.evaluate(cold)).isNotNull();
      assertThat(registry.replayHoldCount()).isZero();
      assertThat(
        meterRegistry
          .get(WorkerDetectionMetrics.METRIC_COOLING_REASON)
          .tag("app", "shop")
          .tag("reason", WorkerDetectionMetrics.CoolReason.REPLAY_EXPIRE.tag())
          .functionCounter()
          .count()
      ).isEqualTo(1.0d);
      assertAccountingInvariant(registry, binding);
    } finally {
      meterRegistry.close();
    }
  }

  @Test
  void abortBeforeRetireDecrementsReplayHoldCountAndSkipsOrganicRejected() {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    try {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meterRegistry, "shop");
      HotKeyRegistry registry = new HotKeyRegistry(1, metrics, new AtomicLong(), (k, now) -> 0L, new CoolingWheels(1));
      HotKeyRule rule = new HotKeyRule("low", MatchType.PREFIX, "k:", 0, 0, 10L, 2L, 5_000L, 1_000L, null);
      RuleBinding binding = bind(rule, metrics);

      HE entry = registry.promoteReplay("k:1", binding, 60_000L);
      assertThat(entry).isNotNull();
      assertThat(registry.replayHoldCount()).isEqualTo(1);
      assertThat(registry.promoteReplay("k:1", binding, 60_000L)).isNull();
      assertThat(registry.promoteReplay("k:2", binding, 60_000L)).isNull();
      assertThat(registry.rejected()).isZero();

      // Undelivered abort checks isReplayHold() before retire() overwrites belowSince.
      registry.abort("k:1", entry.version());
      assertThat(registry.replayHoldCount()).isZero();
      assertThat(entry.retired()).isTrue();
      assertAccountingInvariant(registry, binding);

      // Long.MAX_VALUE hold saturates cleanly without wrapping into the past.
      HE saturated = registry.promoteReplay("k:max", binding, Long.MAX_VALUE);
      assertThat(saturated).isNotNull();
      assertThat(saturated.nextCheckAt()).isEqualTo(Long.MAX_VALUE);
      assertThat(registry.evaluate(saturated)).isNull();
      assertThat(registry.replayHoldCount()).isEqualTo(1);
      registry.abort("k:max", saturated.version());
      assertThat(registry.replayHoldCount()).isZero();
      assertAccountingInvariant(registry, binding);
    } finally {
      meterRegistry.close();
    }
  }
}
