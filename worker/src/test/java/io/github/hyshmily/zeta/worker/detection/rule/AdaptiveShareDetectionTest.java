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

import io.github.hyshmily.zeta.heat.DecisionKind;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/** End-to-end adaptive share gating, denominator accounting, cooling, reload, and gate toggling. */
@ZetaContractTest
class AdaptiveShareDetectionTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_024L, 16);

  @Test
  void enforcesFloorOffPeakAndShareAtTenXPeak(VirtualClock clock) {
    HotKeyRule share = new HotKeyRule("sku", MatchType.PREFIX, "sku:", 0, 0, 100L, 10L, 1_000L, 100L, null, 0.20d);
    HotKeyRule defaults = new HotKeyRule(
      "defaults",
      MatchType.REGEX,
      ".*",
      Integer.MIN_VALUE,
      -1,
      10_000L,
      0L,
      0L,
      60_000L,
      null
    );
    Fixture fixture = new Fixture(RuleSet.of(List.of(share), defaults), 0);
    long slice = fixture.pipeline.sliceIndex(clock.monoMillis());

    // Off-peak: 100 hits out of 100 total clears both the floor and 20% share.
    fixture.pipeline.onReport("sku:offpeak", 100L, slice);
    assertThat(fixture.promotedKeys()).containsExactly("sku:offpeak");

    // Cool offpeak key before peak test so only peak traffic fills the next window.
    clock.advanceMono(Duration.ofMillis(2_200));
    slice = fixture.pipeline.sliceIndex(clock.monoMillis());

    // 10x peak: 1_000 total accesses (900 spread + 100 candidate) => candidate share is 10% (< 20%).
    fixture.pipeline.onReport("sku:bg", 900L, slice);
    // "sku:bg" promoted with 900/900 (100%). Now 100 more hits for candidate makes total 1_000.
    fixture.pipeline.onReport("sku:cand", 100L, slice);
    assertThat(fixture.promotedKeys()).containsExactly("sku:offpeak", "sku:bg");

    // Candidate rising to 250 gives 250 / 1_150 = 21.7% (>= 20%), so it promotes.
    fixture.pipeline.onReport("sku:cand", 150L, slice);
    assertThat(fixture.promotedKeys()).containsExactly("sku:offpeak", "sku:bg", "sku:cand");
  }

  @Test
  void countsAlreadyHotAndSingleHitKeysInRuleDenominator(VirtualClock clock) {
    HotKeyRule share = new HotKeyRule("item", MatchType.PREFIX, "item:", 0, 0, 100L, 10L, 1_000L, 100L, null, 0.25d);
    HotKeyRule defaults = new HotKeyRule(
      "defaults",
      MatchType.REGEX,
      ".*",
      Integer.MIN_VALUE,
      -1,
      10_000L,
      0L,
      0L,
      60_000L,
      null
    );
    Fixture fixture = new Fixture(RuleSet.of(List.of(share), defaults), 1);
    long slice = fixture.pipeline.sliceIndex(clock.monoMillis());

    fixture.pipeline.onReport("item:hot", 100L, slice);
    assertThat(fixture.registry.isHot("item:hot")).isTrue();

    // Already-hot traffic and absorbed single-hit cold keys both enter the denominator.
    fixture.pipeline.onReport("item:hot", 200L, slice);
    for (int i = 0; i < 100; i++) {
      fixture.pipeline.onReport("item:cold-" + i, 1L, slice);
    }
    assertThat(fixture.resolver.binding("item").trafficSum(slice)).isEqualTo(400L);

    // 100 hits against 500 total is 20% (< 25%) even though it clears the floor of 100.
    fixture.pipeline.onReport("item:challenger", 100L, slice);
    assertThat(fixture.registry.isHot("item:challenger")).isFalse();
  }

  @Test
  void coolsUnderPeakTrafficViaDerivedCoolShare(VirtualClock clock) {
    HotKeyRule share = new HotKeyRule("p", MatchType.PREFIX, "p:", 0, 0, 100L, 20L, 500L, 100L, null, 0.20d);
    HotKeyRule defaults = new HotKeyRule(
      "defaults",
      MatchType.REGEX,
      ".*",
      Integer.MIN_VALUE,
      -1,
      10_000L,
      0L,
      0L,
      60_000L,
      null
    );
    Fixture fixture = new Fixture(RuleSet.of(List.of(share), defaults), 0);
    long slice = fixture.pipeline.sliceIndex(clock.monoMillis());

    // Derived coolShare = 0.20 * (20 / 100) = 0.04.
    fixture.pipeline.onReport("p:a", 100L, slice);
    HE entryA = fixture.registry.entry("p:a");
    assertThat(entryA).isNotNull();

    // Flood total traffic to 5_000 so cool band = 5_000 * 0.04 = 200 (> p:a's 100).
    fixture.pipeline.onReport("p:whale", 4_900L, slice);

    clock.advanceMono(Duration.ofMillis(100));
    assertThat(fixture.registry.evaluate(entryA)).isNull();
    assertThat(entryA.belowSince()).isEqualTo(clock.monoMillis());

    clock.advanceMono(Duration.ofMillis(500));
    ZetaDecision cool = fixture.registry.evaluate(entryA);
    assertThat(cool).isNotNull();
    assertThat(cool.kind()).isEqualTo(DecisionKind.COOL);
    assertThat(fixture.registry.isHot("p:a")).isFalse();
    assertThat(fixture.registry.isHot("p:whale")).isTrue();
  }

  @Test
  void preservesLiveHotLeaseAndTogglesSingleHitGateAcrossReload(VirtualClock clock) {
    HotKeyRule initialRule = new HotKeyRule("k", MatchType.PREFIX, "k:", 0, 0, 50L, 10L, 1_000L, 100L, null, 0.10d);
    HotKeyRule defaults = new HotKeyRule(
      "defaults",
      MatchType.REGEX,
      ".*",
      Integer.MIN_VALUE,
      -1,
      10_000L,
      0L,
      0L,
      60_000L,
      null
    );
    Fixture fixture = new Fixture(RuleSet.of(List.of(initialRule), defaults), 1);
    long slice = fixture.pipeline.sliceIndex(clock.monoMillis());

    // Admission gate starts enabled, so first 1-hit report does not allocate a window.
    fixture.pipeline.onReport("k:once", 1L, slice);
    assertThat(fixture.detector.activeWindows()).isZero();

    fixture.pipeline.onReport("k:live", 60L, slice);
    HE live = fixture.registry.entry("k:live");
    assertThat(live).isNotNull();

    // Reload raises threshold for new promotions and drops hotCount to 2 on a second rule.
    HotKeyRule retuned = new HotKeyRule("k", MatchType.PREFIX, "k:", 0, 0, 200L, 40L, 1_000L, 100L, null, 0.50d);
    HotKeyRule low = new HotKeyRule("low", MatchType.PREFIX, "low:", 0, 1, 2L, 1L, 1_000L, 100L, null);
    assertThat(fixture.resolver.reload(RuleSet.of(List.of(retuned, low), defaults))).isTrue();

    assertThat(fixture.registry.entry("k:live")).isSameAs(live);
    assertThat(live.rule()).isSameAs(initialRule);
    assertThat(fixture.resolver.binding("k").promotions()).isEqualTo(1L);

    // Reloading to minHotCount <= 2 disables the admission gate immediately.
    fixture.pipeline.onReport("low:single", 1L, slice);
    assertThat(fixture.detector.activeWindows()).isEqualTo(2);

    // Reloading back above 2 re-enables the admission gate.
    assertThat(fixture.resolver.reload(RuleSet.of(List.of(retuned), defaults))).isTrue();
    fixture.pipeline.onReport("k:after-reenable", 1L, slice);
    assertThat(fixture.detector.activeWindows()).isEqualTo(2);
  }

  private static final class Fixture {

    final SlidingWindowDetector detector;
    final HotKeyRegistry registry;
    final DetectionPipeline pipeline;
    final RuleResolver resolver;
    final RecordingSink sink = new RecordingSink();

    Fixture(RuleSet initial, int admitThreshold) {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null);
      this.detector = new SlidingWindowDetector(WINDOW, 1_000L, admitThreshold);
      this.resolver = new RuleResolver(initial, 16, metrics, WINDOW, ruleSet ->
        detector.setAdmitThreshold(SlidingWindowDetector.admitThresholdFor(ruleSet.minHotCount()))
      );
      this.registry = new HotKeyRegistry(16, metrics, new AtomicLong(), detector::windowSumAt, new CoolingWheels(1));
      this.pipeline = new DetectionPipeline(detector, resolver, registry, sink, 15_000L, true);
    }

    List<String> promotedKeys() {
      return sink.promoted.stream().map(HE::key).toList();
    }
  }

  private static final class RecordingSink implements DecisionSink {

    final List<HE> promoted = new ArrayList<>();

    @Override
    public void submit(HE entry) {
      promoted.add(entry);
    }

    @Override
    public void submit(ZetaDecision decision) {}
  }
}
