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
import io.github.hyshmily.zeta.worker.config.DetectionSettings;
import io.github.hyshmily.zeta.worker.config.WorkerProperties;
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

/** Surge detection validation, EWMA baseline isolation, flash-crowd promotion, and tracker reuse across reloads. */
@ZetaContractTest
class SurgeDetectionTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_024L, 16);

  @Test
  void validatesSurgeRatioBoundsInSettingsAndRuleRecord() {
    WorkerProperties props = new WorkerProperties();
    props.setWindow(Duration.ofMillis(1_024));
    props.getDefaults().setHotQps(50);
    props.getDefaults().setSurgeRatio(1.0d);
    assertThatThrownBy(() -> DetectionSettings.of(props))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("surge-ratio");

    props.getDefaults().setSurgeRatio(Double.NaN);
    assertThatThrownBy(() -> DetectionSettings.of(props))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("surge-ratio");

    assertThatThrownBy(() ->
      new HotKeyRule("bad", MatchType.PREFIX, "p:", 0, 0, 50L, 0L, 0L, 60_000L, null, 0.0d, 0.5d)
    ).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void suppressesColdStartWindowAndPromotesSurgeOverMeasuredBaseline(VirtualClock clock) {
    HotKeyRule surge = new HotKeyRule("sku", MatchType.PREFIX, "sku:", 0, 0, 50L, 5L, 2_000L, 100L, null, 0.0d, 5.0d);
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
    Fixture fixture = new Fixture(RuleSet.of(List.of(surge), defaults));

    // A brand-new steady key above hotCount has an uninitialized (+Infinity) baseline in window 0
    // and stays cold in window 1 once its baseline measures 80.0 (80 < 80 * 5.0).
    long slice = fixture.pipeline.sliceIndex(clock.monoMillis());
    fixture.pipeline.onReport("sku:coldstart", 80L, slice);
    assertThat(fixture.promotedKeys()).isEmpty();
    clock.advanceMono(Duration.ofMillis(1_024));
    slice = fixture.pipeline.sliceIndex(clock.monoMillis());
    fixture.pipeline.onReport("sku:coldstart", 80L, slice);
    assertThat(fixture.registry.isHot("sku:coldstart")).isFalse();

    // Low steady baseline (10/window for 3 windows) stays cold, then spikes to 150 (>= 10 * 5.0).
    for (int w = 0; w < 3; w++) {
      clock.advanceMono(Duration.ofMillis(1_024));
      slice = fixture.pipeline.sliceIndex(clock.monoMillis());
      fixture.pipeline.onReport("sku:spike", 10L, slice);
    }
    assertThat(fixture.registry.isHot("sku:spike")).isFalse();
    clock.advanceMono(Duration.ofMillis(1_024));
    slice = fixture.pipeline.sliceIndex(clock.monoMillis());
    fixture.pipeline.onReport("sku:spike", 150L, slice);
    assertThat(fixture.registry.isHot("sku:spike")).isTrue();
    // Second report in same spike window must not inflate its own baseline.
    SurgeTracker tracker = fixture.resolver.binding("sku").surgeTracker();
    assertThat(tracker).isNotNull();
    assertThat(tracker.record("sku:spike", slice, 100L)).isEqualTo(10.0d);
    assertThat(tracker.record("sku:spike", slice + 16L, 10L)).isEqualTo(0.25d * 250.0d + 0.75d * 10.0d);
  }

  @Test
  void decaysIdleBaselineAndIgnoresLateWrites() {
    SurgeTracker tracker = new SurgeTracker(WINDOW, 64L);
    assertThat(tracker.record("k", 0L, 100L)).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(tracker.record("k", 16L, 20L)).isEqualTo(100.0d);
    // Late write for window 0 leaves active window 1 intact.
    assertThat(tracker.record("k", 0L, 999L)).isEqualTo(100.0d);
    // Jump ahead 3 windows (2 idle windows of gap => 0.75^2 decay after rolling 20 into 100 -> 80).
    double expectedDecayed = (0.25d * 20.0d + 0.75d * 100.0d) * 0.75d * 0.75d;
    assertThat(tracker.currentBaseline("k", 64L)).isEqualTo(expectedDecayed);
    assertThat(tracker.record("k", 64L, 5L)).isEqualTo(expectedDecayed);
    // Read-only past max decay steps returns 0.0 without mutating the slot.
    assertThat(tracker.currentBaseline("k", 16L * 100L)).isZero();
    assertThat(tracker.record("k", 16L * 100L, 5L)).isZero();
  }

  @Test
  void suppressesSteadyKeyWhoseBaselineTracksRealTrafficAndReusesTrackerOnReload(VirtualClock clock) {
    HotKeyRule surge = new HotKeyRule("k", MatchType.EXACT, "k:steady", 0, 0, 50L, 5L, 2_000L, 100L, null, 0.0d, 5.0d);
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
    Fixture fixture = new Fixture(RuleSet.of(List.of(surge), defaults));

    // Seed baseline at 40 (below hotCount 50) across 3 windows.
    long slice = 0L;
    for (int w = 0; w < 3; w++) {
      slice = fixture.pipeline.sliceIndex(clock.monoMillis());
      fixture.pipeline.onReport("k:steady", 40L, slice);
      clock.advanceMono(Duration.ofMillis(1_024));
    }
    // Jumping to 80 clears hotCount (50) but fails 80 >= 40 * 5.0 (200), so it stays cold.
    slice = fixture.pipeline.sliceIndex(clock.monoMillis());
    fixture.pipeline.onReport("k:steady", 80L, slice);
    assertThat(fixture.registry.isHot("k:steady")).isFalse();

    // Reload changing only surgeRatio keeps the same SurgeTracker instance and prior baseline.
    SurgeTracker before = fixture.resolver.binding("k").surgeTracker();
    HotKeyRule tighter = new HotKeyRule(
      "k",
      MatchType.EXACT,
      "k:steady",
      0,
      0,
      50L,
      5L,
      2_000L,
      100L,
      null,
      0.0d,
      4.0d
    );
    assertThat(fixture.resolver.reload(RuleSet.of(List.of(tighter), defaults))).isTrue();
    assertThat(fixture.resolver.binding("k").surgeTracker()).isSameAs(before);
    assertThat(fixture.resolver.hasSurgeRules()).isTrue();
  }

  @Test
  void nonSurgeRulesAllocateNoSurgeTracker() {
    HotKeyRule plain = new HotKeyRule("plain", MatchType.PREFIX, "p:", 0, 0, 50L, 5L, 2_000L, 100L, null);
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
    Fixture fixture = new Fixture(RuleSet.of(List.of(plain), defaults));

    assertThat(fixture.resolver.hasSurgeRules()).isFalse();
    assertThat(fixture.resolver.binding("plain").surgeTracker()).isNull();
    assertThat(fixture.resolver.binding("plain").hasSurge()).isFalse();
  }

  private static final class Fixture {

    final SlidingWindowDetector detector;
    final HotKeyRegistry registry;
    final DetectionPipeline pipeline;
    final RuleResolver resolver;
    final RecordingSink sink = new RecordingSink();

    Fixture(RuleSet initial) {
      WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null);
      this.detector = new SlidingWindowDetector(WINDOW, 1_000L, 0);
      this.resolver = new RuleResolver(initial, 16, metrics, WINDOW, null, 1_000L);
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
