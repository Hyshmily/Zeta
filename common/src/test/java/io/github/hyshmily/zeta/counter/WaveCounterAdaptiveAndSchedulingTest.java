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
package io.github.hyshmily.zeta.counter;

import static io.github.hyshmily.zeta.counter.WaveCounters.activeBeaconSize;
import static io.github.hyshmily.zeta.counter.WaveCounters.advancingNanos;
import static io.github.hyshmily.zeta.counter.WaveCounters.isBeaconMember;
import static io.github.hyshmily.zeta.counter.WaveCounters.markHot;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.counter.WaveCounter.MoonsTidalForce;
import io.github.hyshmily.zeta.counter.WaveCounter.TidePacer;
import io.github.hyshmily.zeta.counter.WaveCounter.TideReading;
import io.github.hyshmily.zeta.counter.WaveCounters.RecordingScheduler;
import io.github.hyshmily.zeta.testkit.junit.WithSeededRandom;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link TidePacer}, {@link MoonsTidalForce}, cadence ownership, scheduling, and simulator invariants. */
@ZetaContractTest
@WithSeededRandom
class WaveCounterAdaptiveAndSchedulingTest {

  private static final long WINDOW_MS = 500L;

  private List<Map<String, Long>> batches;
  private RecordingScheduler scheduler;
  private WaveCounter counter;

  @BeforeEach
  void setUp(VirtualClock clock) {
    batches = new ArrayList<>();
    scheduler = new RecordingScheduler();
    counter = new WaveCounter(b -> batches.add(b.toMap()), 0, scheduler, WINDOW_MS, advancingNanos(clock.nanos()));
  }

  @AfterEach
  void tearDown() {
    counter.destroy();
  }

  private void onTide(double renewal, int active, int limit, int blocked, long boundary, double ratio) {
    onTide(renewal, active, limit, blocked, boundary, ratio, 2_000L, 100, WINDOW_MS);
  }

  private void onTide(
    double renewal,
    int active,
    int limit,
    int blocked,
    long boundary,
    double ratio,
    long volume,
    int distinct,
    long intervalMs
  ) {
    MoonsTidalForce g = counter.moonsTidalForce;
    g.onVolume(volume, intervalMs);
    g.onTide(new TideReading(renewal, active, limit, blocked, boundary, ratio, distinct, intervalMs));
  }

  private int floor() {
    return counter.moonsTidalForce.positions.floor;
  }

  private boolean retreating() {
    return counter.moonsTidalForce.state.retreatStage != MoonsTidalForce.RETREAT_STAGE_STOPPED;
  }

  private long lastDelay() {
    return scheduler.delaysMillis.get(scheduler.delaysMillis.size() - 1);
  }

  private void runTide(VirtualClock clock) {
    clock.advance(Duration.ofMillis(WINDOW_MS));
    counter.clearPendingTide();
    counter.tide();
  }

  private long delayOf() {
    TidePacer p = counter.pacer;
    if (p.emptyStreak > 0) {
      return Math.min(WINDOW_MS << Math.min(p.emptyStreak - 1, 1), 1_000L);
    }
    return counter.computeNextTideDelayMs((int) p.smoothed);
  }

  // ---------------- TidePacer & scheduling ----------------

  @Test
  void pacerFastAttackSlowReleaseStillBandAndEmptyLadder() {
    TidePacer pacer = counter.pacer;
    assertThat(counter.computeNextTideDelayMs(pacer.pressure(20_000))).isEqualTo(50L);
    long released = counter.computeNextTideDelayMs(pacer.pressure(0));
    assertThat(released).isBetween(51L, 499L);
    assertThat(counter.computeNextTideDelayMs(pacer.pressure(15_000))).isEqualTo(released);
    assertThat(counter.computeNextTideDelayMs(pacer.pressure(17_000))).isEqualTo(released);

    assertThat(pacer.emptyDelay(500L)).isEqualTo(500L);
    assertThat(pacer.emptyDelay(500L)).isEqualTo(1_000L);
    assertThat(pacer.emptyDelay(500L)).isEqualTo(1_000L);
    pacer.pressure(1);
    assertThat(pacer.emptyDelay(500L)).isEqualTo(500L);
  }

  @Test
  void degenerateDelayClampsUpAndEarlyTideRearms() {
    counter.scheduleTide(0L);
    counter.scheduleTide(-7L);
    assertThat(scheduler.delaysMillis).containsExactly(50L, 50L);

    counter.afterPropertiesSet();
    int before = scheduler.delaysMillis.size();
    counter.tide();
    assertThat(scheduler.delaysMillis).hasSize(before + 1);
  }

  @Test
  void tideFailureRearmsChainOnEveryFailure(VirtualClock clock) {
    RecordingScheduler rec = new RecordingScheduler();
    WaveCounter failing = new WaveCounter(
      ignored -> {
        throw new IllegalStateException("boom");
      },
      0,
      rec,
      WINDOW_MS,
      advancingNanos(clock.nanos())
    );
    failing.afterPropertiesSet();
    failing.deliveryStarted = true;
    int before = rec.delaysMillis.size();
    for (int i = 0; i < 3; i++) {
      failing.clearPendingTide();
      failing.count("hot-key", 1);
      failing.tide();
    }
    assertThat(rec.delaysMillis).hasSize(before + 3);
    failing.destroy();
  }

  @Test
  void adjustDeliverIntervalClampsAndTransfersOwnership(VirtualClock clock) {
    WaveCounter clamped = new WaveCounter(
      b -> batches.add(b.toMap()),
      0,
      null,
      WINDOW_MS,
      advancingNanos(clock.nanos())
    );
    assertThat(clamped.deliverIntervalMs()).isEqualTo(500L);
    clamped.adjustDeliverIntervalMs(-5L);
    assertThat(clamped.deliverIntervalMs()).isEqualTo(50L);
    clamped.adjustDeliverIntervalMs(0L);
    assertThat(clamped.deliverIntervalMs()).isEqualTo(50L);
    clamped.destroy();

    counter.afterPropertiesSet();
    counter.adjustDeliverIntervalMs(1_000L);
    assertThat(scheduler.delaysMillis).containsExactly(500L);
    runTide(clock);
    assertThat(scheduler.delaysMillis).containsExactly(500L, 1_000L);
    runTide(clock);
    assertThat(scheduler.delaysMillis).containsExactly(500L, 1_000L, 2_000L);
    for (int i = 0; i < 20_000; i++) {
      counter.count("k" + i, 1);
    }
    runTide(clock);
    assertThat(lastDelay()).isEqualTo(1_000L);
    runTide(clock);
    assertThat(lastDelay()).isEqualTo(1_000L);

    counter.destroy();
    counter.adjustDeliverIntervalMs(999L);
    assertThat(counter.deliverIntervalMs()).isEqualTo(1_000L);

    RecordingScheduler pacerSched = new RecordingScheduler();
    WaveCounter pacerOwned = new WaveCounter(m -> {}, 0, pacerSched, WINDOW_MS, advancingNanos(clock.nanos()));
    try {
      pacerOwned.afterPropertiesSet();
      for (int i = 0; i < 20_000; i++) {
        pacerOwned.count("k" + i, 1);
      }
      pacerOwned.clearPendingTide();
      pacerOwned.tide();
      assertThat(pacerSched.delaysMillis.get(pacerSched.delaysMillis.size() - 1)).isEqualTo(50L);
    } finally {
      pacerOwned.destroy();
    }
  }

  // ---------------- MoonsTidalForce ----------------

  @Test
  void governorHealthyAndOverEarningDistressHoldFloor() {
    for (int i = 0; i < 10; i++) {
      onTide(0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floor()).isEqualTo(10);
    for (int i = 0; i < 12; i++) {
      onTide(0.2, 100, 1024, 10, 2, 1.5);
    }
    assertThat(floor()).isEqualTo(10);
  }

  @Test
  void governorRaiseWalkArmsStepsStridesAndJumpsDeadZone() {
    MoonsTidalForce g = counter.moonsTidalForce;
    onTide(0.2, 16, 16, 10, 2, 0.5);
    assertThat(floor()).isEqualTo(10);
    assertThat(g.walk).isNull();
    onTide(0.2, 16, 16, 10, 2, 0.5);
    assertThat(floor()).isEqualTo(18);
    assertThat(g.walk).isNotNull();

    g.positions.floor = 10;
    g.walk = null;
    g.rates.reset();
    g.state.reset();
    onTide(0.2, 16, 16, 10, 2, 2.0);
    onTide(0.2, 16, 16, 10, 2, 2.0);
    assertThat(floor()).isEqualTo(11);
    int guard = 0;
    while (floor() > 10 && guard++ < 20) {
      onTide(0.2, 16, 16, 10, 2, 2.0);
    }
    assertThat(floor()).isEqualTo(10);

    g.ladder.raise.left = 0;
    g.ladder.raise.rung = 1;
    g.ladder.raise.crashStreak = 0;
    g.rates.reset();
    g.state.reset();
    onTide(0.2, 16, 16, 10, 2, 0.9);
    onTide(0.2, 16, 16, 10, 2, 0.9);
    assertThat(floor()).isEqualTo(11);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    assertThat(floor()).isEqualTo(19);

    g.walk = null;
    g.positions.floor = 10;
    g.rates.reset();
    g.state.reset();
    onTide(0.2, 16, 16, 10, 15, 0.5);
    onTide(0.2, 16, 16, 10, 15, 0.5);
    assertThat(floor()).isEqualTo(15);
  }

  @Test
  void governorRaiseWalkConfirmsCrashesRecoversAndPricesBudget() {
    MoonsTidalForce g = counter.moonsTidalForce;
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(1.0, 3, 16, 0, 2, 1.5);
    onTide(1.0, 3, 16, 0, 2, 1.5);
    assertThat(g.walk).isNotNull();
    onTide(1.0, 3, 16, 0, 2, 1.5);
    assertThat(g.walk).isNull();
    assertThat(floor()).isEqualTo(18);
    assertThat(g.positions.anchorD).isEqualTo(10);
    assertThat(g.positions.anchorD_Renewal).isGreaterThanOrEqualTo(1.0);
    assertThat(g.ladder.raise.left).isPositive();
    assertThat(g.ladder.raise.rung).isEqualTo(1);

    // Crash path undoes to base after 4 distressed tides.
    g.positions.reset();
    g.ladder.raise.left = 0;
    g.ladder.raise.rung = 1;
    g.ladder.raise.crashStreak = 0;
    g.rates.reset();
    g.state.reset();
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 3; i++) {
      onTide(0.2, 3, 16, 5, 2, 0.5);
    }
    assertThat(g.walk).isNotNull();
    onTide(0.2, 3, 16, 5, 2, 0.5);
    assertThat(g.ladder.raise.left).isPositive();
    int guard = 0;
    while (floor() != 10 && guard++ < 20) {
      onTide(1.0, 3, 16, 0, 2, 1.5);
    }
    assertThat(floor()).isEqualTo(10);

    // Alternating recovery resets crash streak.
    g.positions.reset();
    g.ladder.raise.left = 0;
    g.ladder.raise.rung = 1;
    g.ladder.raise.crashStreak = 0;
    g.rates.reset();
    g.state.reset();
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 10; i++) {
      onTide(i % 2 == 0 ? 0.1 : 0.3, 3, 16, 5, 2, 0.5);
    }
    assertThat(g.walk).isNotNull();
    assertThat(g.ladder.raise.left).isZero();

    // Budget spent prices as FAILED experiment.
    g.walk = null;
    g.positions.reset();
    g.ladder.raise.left = 0;
    g.ladder.raise.rung = 1;
    g.ladder.raise.crashStreak = 0;
    g.rates.reset();
    g.state.reset();
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 16; i++) {
      onTide(i % 2 == 0 ? 1.0 : 0.2, 3, 16, i % 2 == 0 ? 0 : 5, 2, 0.5);
    }
    assertThat(g.walk).isNull();
    assertThat(g.ladder.raise.rung).isEqualTo(4);
    assertThat(g.ladder.raise.crashStreak).isZero();
  }

  @Test
  void governorVetoRetreatRetestProbeAndSlopePivot() {
    MoonsTidalForce g = counter.moonsTidalForce;
    onTide(0.25, 16, 16, 10, 2, 0.5);
    onTide(0.25, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 3; i++) {
      onTide(1.0, 3, 16, 0, 2, 1.5);
    }
    int guard = 0;
    while (g.positions.retreatTarget != 10 && guard++ < 20) {
      onTide(0.1, 100, 1024, 0, 4, 1.5);
    }
    assertThat(g.positions.retreatTarget).isEqualTo(10);
    guard = 0;
    while (floor() != 10 && guard++ < 20) {
      onTide(0.1, 100, 1024, 0, 4, 1.5);
    }
    onTide(0.1, 100, 1024, 0, 4, 1.5);
    onTide(0.1, 100, 1024, 0, 4, 1.5);
    assertThat(g.positions.anchorD).isZero();
    assertThat(retreating()).isFalse();

    // Earning anchor survives retest.
    g.positions.reset();
    g.rates.reset();
    g.state.reset();
    g.positions.floor = 40;
    g.positions.anchorD = 10;
    g.positions.anchorD_Renewal = 0.45;
    guard = 0;
    while (g.state.retreatStage == -1 && guard++ < 30) {
      onTide(0.42, 100, 1024, 0, 4, 1.5);
    }
    guard = 0;
    while (floor() != 10 && guard++ < 20) {
      onTide(0.42, 100, 1024, 0, 4, 1.5);
    }
    onTide(0.42, 100, 1024, 0, 4, 1.5);
    onTide(0.42, 100, 1024, 0, 4, 1.5);
    assertThat(g.positions.anchorD).isEqualTo(10);

    // Recovery during probe cancels retreat and re-plants anchor.
    g.positions.reset();
    g.rates.reset();
    g.state.reset();
    g.ladder.raise.left = 0;
    g.ladder.raise.rung = 1;
    g.ladder.raise.crashStreak = 0;
    onTide(0.25, 16, 16, 10, 2, 0.5);
    onTide(0.25, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 3; i++) {
      onTide(1.0, 3, 16, 0, 2, 1.5);
    }
    guard = 0;
    while (g.state.retreatStage != 2 && guard++ < 40) {
      onTide(0.1, 100, 1024, 0, 4, 1.5);
    }
    onTide(1.0, 3, 16, 0, 2, 1.5);
    assertThat(floor()).isEqualTo(18);
    assertThat(retreating()).isFalse();
    assertThat(g.positions.anchorD).isEqualTo(18);

    // Persistent slope worsening pivots above stale anchor.
    g.positions.reset();
    g.rates.reset();
    g.positions.floor = 40;
    g.positions.anchorD = 10;
    g.positions.anchorD_Renewal = 0.7;
    g.state.reset();
    guard = 0;
    while (g.state.retreatStage != 2 && guard++ < 40) {
      onTide(Math.max(0.05, 0.01 * (floor() - 10)), 100, 1024, 0, 26, 1.5);
    }
    guard = 0;
    while (retreating() && guard++ < 20) {
      onTide(Math.max(0.05, 0.01 * (floor() - 10)), 100, 1024, 0, 26, 1.5);
    }
    assertThat(floor()).isGreaterThan(10);
    assertThat(g.positions.anchorD).isZero();
  }

  @Test
  void governorClampsAuditReleaseCrashConfirmDeepFailAndBackoffIsolation() {
    MoonsTidalForce g = counter.moonsTidalForce;
    g.positions.floor = 250;
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    assertThat(floor()).isEqualTo(256);
    for (int i = 0; i < 200; i++) {
      onTide(0.9, 1024, 1024, 0, 1, 1.5);
    }
    assertThat(floor()).isEqualTo(10);

    // Audit releases ratchet and crash undoes to frozen base.
    g.walk = null;
    g.positions.reset();
    g.rates.reset();
    g.state.reset();
    g.positions.floor = 56;
    for (int i = 0; i < 9; i++) {
      onTide(0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floor()).isEqualTo(48);
    for (int i = 0; i < 3; i++) {
      onTide(0.6, 100, 1024, 0, 4, 1.5);
    }
    assertThat(g.ladder.release.left).isPositive();
    int guard = 0;
    while (floor() != 56 && guard++ < 20) {
      onTide(0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floor()).isEqualTo(56);

    // Deep-fail doubles audit wait.
    g.walk = null;
    g.positions.reset();
    g.rates.reset();
    g.state.reset();
    g.ladder.release.left = 0;
    g.ladder.release.rung = 32;
    g.ladder.release.crashStreak = 0;
    g.positions.floor = 56;
    for (int i = 0; i < 9; i++) {
      onTide(0.85, 100, 1024, 0, 4, 1.5);
    }
    for (int i = 0; i < 16; i++) {
      onTide(0.76, 100, 1024, 0, 4, 1.5);
    }
    assertThat(g.ladder.release.rung).isEqualTo(32);
    assertThat(g.ladder.deepFail).isTrue();
    assertThat(g.auditWait()).isEqualTo(64);

    // Release backoff holds, raise backoff does not block release, release backoff does not block raise.
    g.walk = null;
    g.positions.reset();
    g.rates.reset();
    g.state.reset();
    g.ladder.deepFail = false;
    g.positions.floor = 56;
    g.ladder.raise.left = 3;
    g.ladder.release.left = 0;
    g.ladder.release.rung = 1;
    onTide(0.9, 950, 1024, 0, 4, 1.5);
    assertThat(floor()).isEqualTo(48);

    g.walk = null;
    g.positions.reset();
    g.rates.reset();
    g.state.reset();
    g.positions.floor = 56;
    g.ladder.raise.left = 0;
    g.ladder.release.left = 3;
    onTide(0.9, 950, 1024, 0, 4, 1.5);
    onTide(0.9, 950, 1024, 0, 4, 1.5);
    assertThat(floor()).isEqualTo(56);
    onTide(0.9, 950, 1024, 0, 4, 1.5);
    assertThat(floor()).isEqualTo(48);

    g.walk = null;
    g.positions.reset();
    g.rates.reset();
    g.state.reset();
    g.positions.floor = 26;
    g.ladder.raise.left = 0;
    g.ladder.release.left = 3;
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    assertThat(floor()).isEqualTo(34);
  }

  @Test
  void governorLadderSingleCrashHoldsRungAndConsecutiveDoubles() {
    MoonsTidalForce g = counter.moonsTidalForce;
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 4; i++) {
      onTide(0.2, 3, 16, 5, 2, 0.5);
    }
    assertThat(g.ladder.raise.left).isEqualTo(4);
    assertThat(g.ladder.raise.rung).isEqualTo(1);
    int guard = 0;
    while (g.ladder.raise.rung == 1 && guard++ < 40) {
      onTide(0.2, 3, 16, 5, 2, 0.5);
    }
    assertThat(g.ladder.raise.rung).isEqualTo(4);
  }

  @Test
  void governorRegimeSwitchesQuietBypassFloodEmptySetAndWorkloadShift() {
    MoonsTidalForce g = counter.moonsTidalForce;
    for (int i = 0; i < 4; i++) {
      onTide(0.0, 0, 1024, 0, 1, Double.MAX_VALUE, 30L, 20, WINDOW_MS);
    }
    assertThat(floor()).isEqualTo(1);
    g.walk = new MoonsTidalForce.Walk(1, 0.5, 0.5, 0.1, true);
    g.positions.anchorD = 40;
    onTide(1.0, 300, 1024, 0, 1, 2.0, 10_000L, 300, WINDOW_MS);
    assertThat(floor()).isEqualTo(10);
    assertThat(g.walk).isNull();
    assertThat(g.positions.anchorD).isZero();

    // Flood collapses stale raised floor and locks re-arm until volume drops.
    onTide(0.2, 16, 16, 10, 2, 0.5, 2_000L, 100, WINDOW_MS);
    onTide(0.2, 16, 16, 10, 2, 0.5, 2_000L, 100, WINDOW_MS);
    assertThat(floor()).isEqualTo(18);
    onTide(0.0, 10, 1024, 40, 4, 0.0, 10_000L, 300, WINDOW_MS);
    assertThat(floor()).isEqualTo(10);
    onTide(0.2, 16, 16, 10, 2, 0.5, 10_000L, 300, WINDOW_MS);
    assertThat(floor()).isEqualTo(10);

    // Workload shift stands down references while preserving decayed audit clock.
    g.state.reset();
    g.rates.reset();
    g.positions.reset();
    for (int i = 0; i < 5; i++) {
      onTide(0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(g.state.auditTides).isEqualTo(5);
    onTide(0.1, 100, 1024, 0, 4, 1.5);
    assertThat(g.rates.smoothedRenewal).isEqualTo(0.1);
    assertThat(g.rates.renewalDeviation).isEqualTo(0.05);
    assertThat(g.state.auditTides).isEqualTo(4);
    assertThat(floor()).isEqualTo(10);

    // Positional anchor discard.
    g.positions.anchorD = 10;
    g.positions.anchorD_Renewal = 0.9;
    g.positions.floor = 13;
    g.rates.smoothedRenewal = 0.9;
    g.rates.renewalDeviation = 0.05;
    onTide(0.5, 100, 1024, 0, 4, 1.5);
    assertThat(g.positions.anchorD).isZero();

    g.positions.anchorD = 10;
    g.positions.anchorD_Renewal = 0.9;
    g.positions.floor = 40;
    g.rates.smoothedRenewal = 0.9;
    g.rates.renewalDeviation = 0.05;
    onTide(0.3, 100, 1024, 0, 4, 1.5);
    assertThat(g.positions.anchorD).isEqualTo(10);
  }

  @Test
  void governorEmptySetCollapseResetsAndPricesWalk() {
    MoonsTidalForce g = counter.moonsTidalForce;
    onTide(0.2, 16, 16, 10, 2, 0.5);
    onTide(0.2, 16, 16, 10, 2, 0.5);
    assertThat(floor()).isEqualTo(18);
    onTide(0.1, 0, 1024, 0, 4, 1.5);
    assertThat(floor()).isEqualTo(10);
    assertThat(g.state.distressTides).isZero();
    assertThat(g.state.auditTides).isZero();
    assertThat(g.positions.anchorD).isZero();
    assertThat(g.ladder.raise.left).isPositive();
  }

  @Test
  void integrationDriftHoldsFloorAndRepromotesTopKey(VirtualClock clock) {
    markHot(counter, "top");
    counter.count("top", 80);
    WaveCounters.countKeys(counter, "k", 500, 5);
    runTide(clock);
    assertThat(floor()).isEqualTo(10);
    assertThat(isBeaconMember(counter, "top")).isTrue();

    WaveCounters.countKeys(counter, "k", 500, 5);
    runTide(clock);
    assertThat(floor()).isEqualTo(10);

    for (int t = 0; t < 9; t++) {
      counter.count("top", 80);
      WaveCounters.countKeys(counter, "k", 500, 5);
      runTide(clock);
      assertThat(isBeaconMember(counter, "top")).isTrue();
    }
    assertThat(floor()).isEqualTo(10);
  }

  // ---------------- Simulator ----------------

  @Test
  void simulatorZipfBurstQuietAndQuietSubmin(VirtualClock clock, RandomGenerator rng) {
    double[] cdf = zipfCdf(2_000, 1.0);
    double sumRenewal = 0.0;
    for (int t = 0; t < 20; t++) {
      for (int i = 0; i < 2_000; i++) {
        counter.count("k" + sampleZipf(cdf, rng), 1);
      }
      runTide(clock);
      Map<String, Long> snap = batches.get(batches.size() - 1);
      int members = 0;
      for (String k : snap.keySet()) {
        if (isBeaconMember(counter, k)) {
          members++;
        }
      }
      int slots = activeBeaconSize(counter);
      sumRenewal += slots == 0 ? 0.0 : (double) members / slots;
      assertThat(isBeaconMember(counter, "k0")).isTrue();
      assertThat(delayOf()).isBetween(50L, 500L);
      assertThat(floor()).isEqualTo(10);
    }
    assertThat(sumRenewal / 20.0).isGreaterThanOrEqualTo(0.5);

    List<Long> release = new ArrayList<>();
    WaveCounters.countKeys(counter, "b", 25_000, 1);
    runTide(clock);
    assertThat(delayOf()).isEqualTo(50L);
    for (int t = 0; t < 5; t++) {
      WaveCounters.countKeys(counter, "q", 30, 1);
      runTide(clock);
      release.add(delayOf());
    }
    assertThat(release.get(1)).isGreaterThan(release.get(0));
    assertThat(release.get(4)).isGreaterThan(release.get(1)).isLessThan(500L);
    for (int t = 0; t < 3; t++) {
      runTide(clock);
    }
    assertThat(delayOf()).isEqualTo(1_000L);

    WaveCounter quiet = new WaveCounter(m -> {}, 0, new RecordingScheduler(), WINDOW_MS, advancingNanos(clock.nanos()));
    try {
      for (int t = 0; t < 10; t++) {
        WaveCounters.countKeys(quiet, "s", 10, 2);
        clock.advance(Duration.ofMillis(WINDOW_MS));
        quiet.tide();
      }
      assertThat(quiet.moonsTidalForce.positions.floor).isEqualTo(1);
      for (int i = 0; i < 10; i++) {
        assertThat(isBeaconMember(quiet, "s" + i)).isTrue();
      }
    } finally {
      quiet.destroy();
    }
  }

  private static double[] zipfCdf(int items, double alpha) {
    double sum = 0.0;
    double[] weights = new double[items];
    for (int i = 1; i <= items; i++) {
      weights[i - 1] = 1.0 / Math.pow(i, alpha);
      sum += weights[i - 1];
    }
    double acc = 0.0;
    double[] cdf = new double[items];
    for (int i = 0; i < items; i++) {
      acc += weights[i] / sum;
      cdf[i] = acc;
    }
    return cdf;
  }

  private static int sampleZipf(double[] cdf, RandomGenerator rng) {
    double u = rng.nextDouble();
    int lo = 0;
    int hi = cdf.length - 1;
    while (lo < hi) {
      int mid = (lo + hi) >>> 1;
      if (cdf[mid] < u) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }
}
