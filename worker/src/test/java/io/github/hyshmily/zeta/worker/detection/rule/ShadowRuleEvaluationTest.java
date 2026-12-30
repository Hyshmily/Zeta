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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.detection.DecisionSink;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Contracts for shadow coexistence, gate calibration, cap bypass, sweep cooling, and seat bounds. */
@ZetaContractTest
class ShadowRuleEvaluationTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_000L, 8);
  private static final HotKeyRule DEFAULTS = new HotKeyRule(
    "defaults",
    MatchType.REGEX,
    ".*",
    Integer.MIN_VALUE,
    -1,
    100L,
    10L,
    2_000L,
    1_000L,
    null,
    0.0d,
    0.0d,
    HotKeyRule.Mode.ACTIVE
  );

  private SimpleMeterRegistry meterRegistry;
  private WorkerDetectionMetrics metrics;
  private CoolingWheels wheels;

  @BeforeEach
  void setUp() {
    meterRegistry = new SimpleMeterRegistry();
    metrics = new WorkerDetectionMetrics(meterRegistry, "orders");
    wheels = new CoolingWheels(2);
  }

  @AfterEach
  void tearDown() {
    meterRegistry.close();
  }

  @Test
  void candidatePrecedenceRespectsHigherSpecificityActiveAndRanksEqualSlotShadowAhead() {
    HotKeyRule activeVip = lowQpsRule(
      "vip-active",
      MatchType.PREFIX,
      "product:vip:",
      0,
      0,
      50L,
      5L,
      HotKeyRule.Mode.ACTIVE
    );
    HotKeyRule activeBroad = lowQpsRule(
      "prod-active",
      MatchType.PREFIX,
      "product:",
      0,
      1,
      50L,
      5L,
      HotKeyRule.Mode.ACTIVE
    );
    HotKeyRule shadowBroad = lowQpsRule(
      "prod-shadow",
      MatchType.PREFIX,
      "product:",
      0,
      2,
      10L,
      2L,
      HotKeyRule.Mode.SHADOW
    );
    HotKeyRule shadowDup = lowQpsRule(
      "prod-shadow-dup",
      MatchType.PREFIX,
      "product:",
      0,
      3,
      5L,
      1L,
      HotKeyRule.Mode.SHADOW
    );
    HotKeyRule activeExact = lowQpsRule(
      "exact-active",
      MatchType.EXACT,
      "product:hero",
      0,
      4,
      80L,
      8L,
      HotKeyRule.Mode.ACTIVE
    );
    HotKeyRule shadowExact = lowQpsRule(
      "exact-shadow",
      MatchType.EXACT,
      "product:hero",
      0,
      5,
      10L,
      2L,
      HotKeyRule.Mode.SHADOW
    );

    RuleSet set = RuleSet.of(
      List.of(activeVip, activeBroad, shadowBroad, shadowDup, activeExact, shadowExact),
      DEFAULTS
    );

    assertThat(set.activeRules())
      .extracting(HotKeyRule::id)
      .containsExactly("exact-active", "vip-active", "prod-active");
    assertThat(set.shadowRules())
      .extracting(HotKeyRule::id)
      .containsExactly("exact-shadow", "prod-shadow", "prod-shadow-dup");
    assertThat(set.unreachableShadowRuleIds()).containsExactly("prod-shadow-dup");
    assertThat(set.minHotCount()).isEqualTo(50L);
    assertThat(set.admitMinHotCount()).isEqualTo(5L);

    assertThat(set.resolveActive("product:vip:1").id()).isEqualTo("vip-active");
    assertThat(set.resolveCandidate("product:vip:1").id()).isEqualTo("vip-active");
    assertThat(set.resolveActive("product:42").id()).isEqualTo("prod-active");
    assertThat(set.resolveCandidate("product:42").id()).isEqualTo("prod-shadow");
    assertThat(set.resolveActive("product:hero").id()).isEqualTo("exact-active");
    assertThat(set.resolveCandidate("product:hero").id()).isEqualTo("exact-shadow");

    RuleResolver resolver = new RuleResolver(set, 16, metrics, WINDOW, null);
    assertThat(resolver.current().isStaticActiveOnly()).isFalse();
    assertThat(resolver.resolveShadowReadOnly("product:vip:1")).isNull();
    assertThat(resolver.resolveShadowReadOnly("product:42").rule().id()).isEqualTo("prod-shadow");
    assertThat(resolver.resolveShadowReadOnly("product:hero").rule().id()).isEqualTo("exact-shadow");
    assertThat(resolver.current().exactRule("product:hero").rule().id()).isEqualTo("exact-active");
    assertThat(resolver.current().shadowExactRule("product:hero").rule().id()).isEqualTo("exact-shadow");
    assertThat(resolver.current().shadowExactRule("product:42")).isNull();
  }

  @Test
  void rejectsShadowDefaultAndCountsModeFlipInFingerprint() {
    HotKeyRule shadowDefault = DEFAULTS.withMode(HotKeyRule.Mode.SHADOW);
    assertThatThrownBy(() -> RuleSet.of(List.of(), shadowDefault))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("ACTIVE");

    HotKeyRule activeRule = lowQpsRule("r", MatchType.PREFIX, "p:", 0, 0, 20L, 2L, HotKeyRule.Mode.ACTIVE);
    HotKeyRule shadowRule = activeRule.withMode(HotKeyRule.Mode.SHADOW);
    assertThat(activeRule.definition()).isNotEqualTo(shadowRule.definition());
    assertThat(RuleSet.of(List.of(activeRule), DEFAULTS).hash()).isNotEqualTo(
      RuleSet.of(List.of(shadowRule), DEFAULTS).hash()
    );
    assertThatThrownBy(() -> RuleSet.of(List.of(activeRule, shadowRule), DEFAULTS))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("duplicate rule id");
  }

  @Test
  void admissionGateCalibratesFromAdmitMinHotCountAndExactShadowBypassesGate(VirtualClock clock) {
    HotKeyRule shadowLow = lowQpsRule("low-shadow", MatchType.PREFIX, "low:", 0, 0, 5L, 1L, HotKeyRule.Mode.SHADOW);
    HotKeyRule shadowExact = lowQpsRule("exact-shadow", MatchType.EXACT, "vip:1", 0, 1, 3L, 1L, HotKeyRule.Mode.SHADOW);
    HotKeyRule activeHighPrio = lowQpsRule(
      "block-exact",
      MatchType.PREFIX,
      "blocked:",
      10,
      2,
      100L,
      10L,
      HotKeyRule.Mode.ACTIVE
    );
    HotKeyRule shadowedExact = lowQpsRule(
      "shadowed-exact",
      MatchType.EXACT,
      "blocked:1",
      0,
      3,
      2L,
      1L,
      HotKeyRule.Mode.SHADOW
    );
    RuleSet set = RuleSet.of(List.of(shadowLow, shadowExact, activeHighPrio, shadowedExact), DEFAULTS);

    assertThat(set.minHotCount()).isEqualTo(100L);
    assertThat(set.admitMinHotCount()).isEqualTo(5L);
    int admitThreshold = SlidingWindowDetector.admitThresholdFor(set.admitMinHotCount());
    assertThat(admitThreshold).isEqualTo(1);

    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 100L, admitThreshold);
    ShadowTracker shadow = new ShadowTracker(16);
    RuleResolver resolver = new RuleResolver(set, 16, metrics, WINDOW, null, 0L, shadow);
    RecordingDecisionSink sink = new RecordingDecisionSink();
    HotKeyRegistry registry = new HotKeyRegistry(16, metrics, new AtomicLong(), detector::windowSumAt, wheels);
    DetectionPipeline pipeline = new DetectionPipeline(detector, resolver, registry, sink, shadow, 15_000L, true);

    assertThat(resolver.current().shadowExactRule("blocked:1")).isNull();
    assertThat(resolver.current().shadowExactRule("vip:1")).isNotNull();

    long slice = pipeline.sliceIndex(clock.monoMillis());
    pipeline.onReport("vip:1", 1L, slice);
    assertThat(detector.windowSumAt("vip:1", clock.monoMillis())).isEqualTo(1L);

    pipeline.onReport("low:1", 1L, slice);
    pipeline.onReport("low:1", 1L, slice);
    pipeline.onReport("low:1", 3L, slice);
    assertThat(shadow.isHot("low:1")).isTrue();
    assertThat(detector.windowSumAt("low:1", clock.monoMillis())).isEqualTo(5L);
    assertThat(registry.isHot("low:1")).isFalse();
    assertThat(sink.submitted()).isEmpty();
  }

  @Test
  void capBypassPreventsShadowHotOscillationUnderColdFlood(VirtualClock clock) {
    HotKeyRule shadowRule = lowQpsRule("s", MatchType.PREFIX, "s:", 0, 0, 5L, 2L, HotKeyRule.Mode.SHADOW);
    RuleSet set = RuleSet.of(List.of(shadowRule), DEFAULTS);
    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 2L, 0);
    ShadowTracker shadow = new ShadowTracker(16);
    RuleResolver resolver = new RuleResolver(set, 16, metrics, WINDOW, null, 0L, shadow);
    HotKeyRegistry registry = new HotKeyRegistry(16, metrics, new AtomicLong(), detector::windowSumAt, wheels);
    DetectionPipeline pipeline = new DetectionPipeline(
      detector,
      resolver,
      registry,
      new RecordingDecisionSink(),
      shadow,
      15_000L,
      true
    );

    long slice = pipeline.sliceIndex(clock.monoMillis());
    pipeline.onReport("s:hot", 5L, slice);
    assertThat(shadow.isHot("s:hot")).isTrue();
    assertThat(resolver.binding("s").promotions()).isEqualTo(1L);

    clock.advanceMono(Duration.ofSeconds(2));
    detector.evictIdle();
    long floodedSlice = pipeline.sliceIndex(clock.monoMillis());
    pipeline.onReport("cold:1", 1L, floodedSlice);
    pipeline.onReport("cold:2", 1L, floodedSlice);

    pipeline.onReport("s:hot", 3L, floodedSlice);
    assertThat(detector.windowSumAt("s:hot", clock.monoMillis())).isEqualTo(3L);
    pipeline.sweepShadow();
    assertThat(shadow.isHot("s:hot")).isTrue();
    assertThat(resolver.binding("s").promotions()).isEqualTo(1L);
    assertThat(resolver.binding("s").cools()).isZero();
  }

  @Test
  void steadyHotDoesNotSpamAndActiveHotStillEvaluatesTighterShadowRule(VirtualClock clock) {
    HotKeyRule activeLooser = lowQpsRule("a", MatchType.PREFIX, "k:", 0, 0, 5L, 1L, HotKeyRule.Mode.ACTIVE);
    HotKeyRule shadowTighter = new HotKeyRule(
      "s",
      MatchType.PREFIX,
      "k:",
      0,
      1,
      10L,
      3L,
      2_000L,
      1_000L,
      null,
      0.10d,
      0.0d,
      HotKeyRule.Mode.SHADOW
    );
    RuleSet set = RuleSet.of(List.of(activeLooser, shadowTighter), DEFAULTS);
    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 100L, 0);
    ShadowTracker shadow = new ShadowTracker(16);
    RuleResolver resolver = new RuleResolver(set, 16, metrics, WINDOW, null, 0L, shadow);
    RecordingDecisionSink sink = new RecordingDecisionSink();
    HotKeyRegistry registry = new HotKeyRegistry(16, metrics, new AtomicLong(), detector::windowSumAt, wheels);
    DetectionPipeline pipeline = new DetectionPipeline(detector, resolver, registry, sink, shadow, 15_000L, true);

    long slice = pipeline.sliceIndex(clock.monoMillis());
    pipeline.onReport("k:1", 5L, slice);
    assertThat(registry.isHot("k:1")).isTrue();
    assertThat(shadow.isHot("k:1")).isFalse();
    assertThat(sink.submitted()).hasSize(1);

    pipeline.onReport("k:1", 5L, slice);
    assertThat(detector.windowSumAt("k:1", clock.monoMillis())).isEqualTo(10L);
    assertThat(shadow.isHot("k:1")).isTrue();
    assertThat(resolver.binding("s").promotions()).isEqualTo(1L);
    assertThat(resolver.binding("s").trafficSum(slice)).isEqualTo(10L);
    assertThat(sink.submitted()).hasSize(1);

    pipeline.onReport("k:1", 20L, slice);
    assertThat(resolver.binding("s").promotions()).isEqualTo(1L);
    assertThat(resolver.binding("s").trafficSum(slice)).isEqualTo(30L);
    assertThat(
      meterRegistry.get(WorkerDetectionMetrics.METRIC_SHADOW_WINDOW_TOTAL).tag("rule", "s").gauge().value()
    ).isEqualTo(30.0d);
    assertThat(meterRegistry.find(WorkerDetectionMetrics.METRIC_RULE_WINDOW_TOTAL).tag("rule", "s").meter()).isNull();
  }

  @Test
  void sweepOnlyCoolingEnforcesLowQpsDwellRecoveryAndExpire(VirtualClock clock) {
    HotKeyRule lowQpsShadow = lowQpsRule("low", MatchType.PREFIX, "low:", 0, 0, 10L, 4L, HotKeyRule.Mode.SHADOW);
    HotKeyRule expireShadow = new HotKeyRule(
      "exp",
      MatchType.PREFIX,
      "exp:",
      0,
      1,
      10L,
      0L,
      0L,
      2_000L,
      null,
      0.0d,
      0.0d,
      HotKeyRule.Mode.SHADOW
    );
    RuleSet set = RuleSet.of(List.of(lowQpsShadow, expireShadow), DEFAULTS);
    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 100L, 0);
    ShadowTracker shadow = new ShadowTracker(16);
    RuleResolver resolver = new RuleResolver(set, 16, metrics, WINDOW, null, 0L, shadow);
    HotKeyRegistry registry = new HotKeyRegistry(16, metrics, new AtomicLong(), detector::windowSumAt, wheels);
    DetectionPipeline pipeline = new DetectionPipeline(
      detector,
      resolver,
      registry,
      new RecordingDecisionSink(),
      shadow,
      15_000L,
      true
    );

    long slice = pipeline.sliceIndex(clock.monoMillis());
    pipeline.onReport("low:1", 10L, slice);
    pipeline.onReport("exp:1", 10L, slice);
    assertThat(shadow.activeCount()).isEqualTo(2);

    // First due check at +1s starts LOW_QPS dwell; key stays shadow-hot.
    clock.advanceMono(Duration.ofSeconds(2));
    pipeline.sweepShadow();
    assertThat(shadow.isHot("low:1")).isTrue();
    assertThat(shadow.isHot("exp:1")).isFalse();
    assertThat(resolver.binding("exp").cools()).isEqualTo(1L);

    // Recover above coolCount inside the window before the re-check at t=3000ms -> resets dwell.
    clock.advanceMono(Duration.ofMillis(500));
    pipeline.onReport("low:1", 6L, pipeline.sliceIndex(clock.monoMillis()));
    clock.advanceMono(Duration.ofMillis(500));
    pipeline.sweepShadow();
    assertThat(shadow.isHot("low:1")).isTrue();
    assertThat(resolver.binding("low").cools()).isZero();

    // Go silent past checkInterval (t=4000ms) + lowQpsForMs (2000ms -> t=6000ms) -> cools cleanly.
    clock.advanceMono(Duration.ofSeconds(2));
    pipeline.sweepShadow();
    assertThat(shadow.isHot("low:1")).isTrue();
    clock.advanceMono(Duration.ofSeconds(2));
    pipeline.sweepShadow();
    assertThat(shadow.isHot("low:1")).isFalse();
    assertThat(resolver.binding("low").cools()).isEqualTo(1L);
    assertThat(shadow.availableSeats()).isEqualTo(shadow.capacity());
  }

  @Test
  void capacityRejectionAndInvalidationEvictionConserveSeatsWithoutInflatingCools(VirtualClock clock) {
    HotKeyRule s1 = lowQpsRule("s1", MatchType.PREFIX, "s1:", 0, 0, 5L, 1L, HotKeyRule.Mode.SHADOW);
    HotKeyRule s2 = lowQpsRule("s2", MatchType.PREFIX, "s2:", 0, 1, 5L, 1L, HotKeyRule.Mode.SHADOW);
    RuleSet set = RuleSet.of(List.of(s1, s2), DEFAULTS);
    ShadowTracker shadow = new ShadowTracker(2);
    RuleResolver resolver = new RuleResolver(set, 16, metrics, WINDOW, null, 0L, shadow);
    metrics.bindShadowCapacityRejected(shadow::rejected);

    RuleBinding b1 = resolver.binding("s1");
    RuleBinding b2 = resolver.binding("s2");
    assertThat(shadow.promote("s1:a", b1, resolver.current())).isTrue();
    assertThat(shadow.promote("s2:b", b2, resolver.current())).isTrue();
    assertThat(shadow.promote("s1:c", b1, resolver.current())).isFalse();
    assertThat(shadow.rejected()).isEqualTo(1L);
    assertThat(shadow.availableSeats() + shadow.activeCount()).isEqualTo(shadow.capacity());
    assertThat(
      meterRegistry.get(WorkerDetectionMetrics.METRIC_SHADOW_CAPACITY_REJECTED).functionCounter().count()
    ).isEqualTo(1.0d);

    // Removing s1 evicts s1:a and releases its seat without incrementing shadow.cooled.
    resolver.reload(RuleSet.of(List.of(s2), DEFAULTS));
    assertThat(shadow.isHot("s1:a")).isFalse();
    assertThat(shadow.isHot("s2:b")).isTrue();
    assertThat(b1.cools()).isZero();
    assertThat(shadow.availableSeats() + shadow.activeCount()).isEqualTo(shadow.capacity());
    assertThat(shadow.availableSeats()).isEqualTo(1);
    assertThat(meterRegistry.find(WorkerDetectionMetrics.METRIC_SHADOW_ACTIVE).tag("rule", "s1").meter()).isNull();
    assertThat(meterRegistry.find(WorkerDetectionMetrics.METRIC_SHADOW_PROMOTED).tag("rule", "s1").meter()).isNull();
  }

  private static HotKeyRule lowQpsRule(
    String id,
    MatchType type,
    String pattern,
    int priority,
    int order,
    long hotCount,
    long coolCount,
    HotKeyRule.Mode mode
  ) {
    return new HotKeyRule(
      id,
      type,
      pattern,
      priority,
      order,
      hotCount,
      coolCount,
      2_000L,
      1_000L,
      null,
      0.0d,
      0.0d,
      mode
    );
  }

  private static final class RecordingDecisionSink implements DecisionSink {

    private final List<HE> promoted = new ArrayList<>();

    @Override
    public void submit(HE entry) {
      promoted.add(entry);
    }

    @Override
    public void submit(ZetaDecision decision) {}

    List<HE> submitted() {
      return promoted;
    }
  }
}
