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
package io.github.hyshmily.zeta.worker.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.worker.detection.DecisionSink;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Pins {@link WorkerLifecycle} lazy arming, heartbeat-before-promotion ordering, draining cancellation, and warm promotion. */
@ZetaContractTest
class WorkerLifecycleTest {

  private static final WindowGeometry WINDOW = WindowGeometry.of(1_024L, 16);

  @Test
  void rejectsNegativeWarmupDuration() {
    assertThatThrownBy(() ->
      new WorkerLifecycle("app", -1L, new ManualScheduledExecutor(), Runnable::run, () -> {}, () -> {})
    ).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void zeroDurationStartsActiveAndIgnoresArmWarmup() {
    ManualScheduledExecutor control = new ManualScheduledExecutor();
    WorkerLifecycle lifecycle = new WorkerLifecycle("app", 0L, control, Runnable::run, () -> {}, () -> {});

    assertThat(lifecycle.state()).isEqualTo(WorkerState.ACTIVE);
    assertThat(lifecycle.isActive()).isTrue();
    assertThat(lifecycle.isPromoteEnabled()).isTrue();
    assertThat(lifecycle.warmupRemainingMs()).isZero();

    lifecycle.armWarmup();
    assertThat(control.pendingCount()).isZero();
  }

  @Test
  void armsLazilyEmitsActiveHeartbeatBeforeEnablingPromotionAndOffloadsActivation(VirtualClock clock) {
    ManualScheduledExecutor control = new ManualScheduledExecutor();
    RecordingExecutor activation = RecordingExecutor.manual();
    List<String> events = new ArrayList<>();
    AtomicReference<WorkerLifecycle> ref = new AtomicReference<>();
    WorkerLifecycle lifecycle = new WorkerLifecycle(
      "orders",
      2_000L,
      control,
      activation,
      () -> {
        WorkerLifecycle lc = ref.get();
        events.add("heartbeat:" + lc.state() + ":promote=" + lc.isPromoteEnabled());
      },
      () -> events.add("promoteWarmKeys")
    );
    ref.set(lifecycle);
    lifecycle.onActivated(() -> events.add("hook"));

    assertThat(lifecycle.state()).isEqualTo(WorkerState.WARMING);
    assertThat(lifecycle.isPromoteEnabled()).isFalse();
    assertThat(lifecycle.warmupRemainingMs()).isEqualTo(2_000L);
    assertThat(control.pendingCount()).isZero();

    // Idempotent armWarmup schedules exactly one timer.
    lifecycle.armWarmup();
    lifecycle.armWarmup();
    assertThat(control.pendingCount()).isEqualTo(1);
    clock.advanceMono(Duration.ofMillis(750));
    assertThat(lifecycle.warmupRemainingMs()).isEqualTo(1_250L);

    control.advanceMillis(2_000L);
    assertThat(lifecycle.state()).isEqualTo(WorkerState.ACTIVE);
    assertThat(lifecycle.isPromoteEnabled()).isTrue();
    assertThat(lifecycle.warmupRemainingMs()).isZero();
    // Heartbeat(ACTIVE) MUST run while promoteEnabled is still false; activation work is offloaded.
    assertThat(events).containsExactly("heartbeat:ACTIVE:promote=false");

    activation.runAll();
    assertThat(events).containsExactly("heartbeat:ACTIVE:promote=false", "promoteWarmKeys", "hook");
  }

  @Test
  void markDrainingCancelsPendingWarmupAndSuppressesQueuedActivation() {
    ManualScheduledExecutor control = new ManualScheduledExecutor();
    RecordingExecutor activation = RecordingExecutor.manual();
    AtomicInteger heartbeats = new AtomicInteger();
    AtomicBoolean promoted = new AtomicBoolean();
    AtomicBoolean hooked = new AtomicBoolean();
    WorkerLifecycle lifecycle = new WorkerLifecycle(
      "orders",
      5_000L,
      control,
      activation,
      heartbeats::incrementAndGet,
      () -> promoted.set(true)
    );
    lifecycle.onActivated(() -> hooked.set(true));

    lifecycle.armWarmup();
    assertThat(control.pendingCount()).isEqualTo(1);
    lifecycle.markDraining();
    assertThat(lifecycle.state()).isEqualTo(WorkerState.DRAINING);
    assertThat(lifecycle.isPromoteEnabled()).isFalse();
    assertThat(control.pendingCount()).isZero();
    assertThat(heartbeats).hasValue(1);

    // Advancing past warmupDuration must not activate or promote.
    control.advanceMillis(10_000L);
    activation.runAll();
    assertThat(lifecycle.state()).isEqualTo(WorkerState.DRAINING);
    assertThat(promoted).isFalse();
    assertThat(hooked).isFalse();

    // Draining racing between completeWarmup unlock and activationExecutor skips promotion and hooks.
    WorkerLifecycle racing = new WorkerLifecycle(
      "orders",
      1_000L,
      control,
      activation,
      () -> {},
      () -> promoted.set(true)
    );
    racing.onActivated(() -> hooked.set(true));
    racing.armWarmup();
    control.advanceMillis(1_000L);
    racing.markDraining();
    activation.runAll();
    assertThat(promoted).isFalse();
    assertThat(hooked).isFalse();
  }

  @Test
  void closeCancelsPendingWarmupTimerWithoutEnablingPromotions() {
    ManualScheduledExecutor control = new ManualScheduledExecutor();
    WorkerLifecycle lifecycle = new WorkerLifecycle("orders", 5_000L, control, Runnable::run, () -> {}, () -> {});
    lifecycle.armWarmup();
    assertThat(control.pendingCount()).isEqualTo(1);

    lifecycle.close();
    assertThat(control.pendingCount()).isZero();
    assertThat(lifecycle.state()).isEqualTo(WorkerState.DRAINING);
    assertThat(lifecycle.isPromoteEnabled()).isFalse();
  }

  @Test
  void warmingPipelineRespectsCapSkipsPromotionAndPromoteWarmKeysRecordsMatches(VirtualClock clock) {
    HotKeyRule defaults = new HotKeyRule(
      "defaults",
      MatchType.REGEX,
      ".*",
      Integer.MIN_VALUE,
      -1,
      10L,
      2L,
      2_000L,
      100L,
      null
    );
    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(null);
    SlidingWindowDetector detector = new SlidingWindowDetector(WINDOW, 2L, 0);
    RuleResolver rules = new RuleResolver(RuleSet.of(List.of(), defaults), 16, metrics, WINDOW, null, 2L);
    HotKeyRegistry registry = new HotKeyRegistry(
      16,
      metrics,
      new AtomicLong(),
      detector::windowSumAt,
      new CoolingWheels(1)
    );
    List<String> sent = new ArrayList<>();
    DecisionSink sink = new DecisionSink() {
      @Override
      public void submit(HE entry) {
        sent.add(entry.key());
      }

      @Override
      public void submit(ZetaDecision decision) {}
    };
    DetectionPipeline pipeline = new DetectionPipeline(detector, rules, registry, sink, 15_000L, true);
    long slice = pipeline.sliceIndex(clock.monoMillis());
    RuleResolver.View view = pipeline.snapshotView();

    // WARMING fills windows up to max-tracked-keys (2) without promoting.
    pipeline.onReport(view, "hot:1", 20L, slice, WorkerState.WARMING);
    pipeline.onReport(view, "cold:1", 4L, slice, WorkerState.WARMING);
    pipeline.onReport(view, "overflow:1", 20L, slice, WorkerState.WARMING);
    assertThat(sent).isEmpty();
    assertThat(registry.isHot("hot:1")).isFalse();
    assertThat(detector.rejectedNewKeys()).isGreaterThanOrEqualTo(1L);

    // Activating promotes only warm eligible keys and records match counters.
    long promoted = pipeline.promoteWarmKeys();
    assertThat(promoted).isEqualTo(1L);
    assertThat(sent).containsExactly("hot:1");
    assertThat(registry.isHot("hot:1")).isTrue();
    assertThat(rules.binding("defaults").matches()).isGreaterThanOrEqualTo(1L);

    // DRAINING updates already-hot keys only and never admits new windows or promotes.
    int windowsBefore = detector.activeWindows();
    pipeline.onReport(view, "hot:1", 5L, slice, WorkerState.DRAINING);
    pipeline.onReport(view, "drain:new", 100L, slice, WorkerState.DRAINING);
    assertThat(detector.activeWindows()).isEqualTo(windowsBefore);
    assertThat(registry.isHot("drain:new")).isFalse();
  }
}
