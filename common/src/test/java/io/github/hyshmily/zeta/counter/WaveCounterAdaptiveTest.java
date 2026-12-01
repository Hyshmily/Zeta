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

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Adaptive controls (WindowClimber borrowings): the TidePacer
 * (fast-attack / slow-release EWMA cadence with a still band, and the
 * empty-tide stretch ladder) and the MoonsTidalForce promotion floor
 * (renewal-disambiguated governor: under-earning distress arms bounded
 * raise-walks, healthy tides admit blocked keys by dropping toward the
 * boundary, with anchor-memory crash bars, noise-adaptive veto margins,
 * idle collapse, veto-return and audit release as defense — design decisions: sketch).
 * The design decisions were validated first on simulated sequences in a
 * desktop sandbox; these tests pin the real implementations.
 */
class WaveCounterAdaptiveTest {

  /** Resolves a field on the type or any superclass (the cache-line pads split the field blocks). */
  private static Field declaredField(Class<?> type, String name) throws NoSuchFieldException {
    for (Class<?> c = type; c != null; c = c.getSuperclass()) {
      try {
        Field field = c.getDeclaredField(name);
        field.setAccessible(true);
        return field;
      } catch (NoSuchFieldException ignored) {
        // walk up
      }
    }
    throw new NoSuchFieldException(name);
  }

  private WaveCounter counter;

  @BeforeEach
  void setUp() {
    counter = new WaveCounter(ignored -> {});
  }

  // ---------------- TidePacer ----------------

  private static Object pacerOf(WaveCounter c) throws Exception {
    Field f = declaredField(WaveCounter.class, "pacer");
    f.setAccessible(true);
    return f.get(c);
  }

  private static long pressureOf(Object pacer, WaveCounter c, int raw) throws Exception {
    Method m = pacer.getClass().getDeclaredMethod("pressure", int.class);
    m.setAccessible(true);
    return c.computeNextTideDelayMs((int) m.invoke(pacer, raw));
  }

  private static long emptyDelayOf(Object pacer, long baseMs) throws Exception {
    Method m = pacer.getClass().getDeclaredMethod("emptyDelay", long.class);
    m.setAccessible(true);
    return (long) m.invoke(pacer, baseMs);
  }

  /**
   * A burst folds into the smoothed reference FULLY at once (unchanged
   * burst latency — 50ms on the next tide), quiet tides release at the
   * EMA rate (140ms, not a snap back to 500ms), and in-band jitter
   * (within the 1000-key still band) moves nothing.
   */
  @Test
  void pacer_fastAttack_slowRelease_stillBand() throws Exception {
    Object pacer = pacerOf(counter);
    assertThat(pressureOf(pacer, counter, 20_000)).as("burst attacks instantly").isEqualTo(50);
    long released = pressureOf(pacer, counter, 0);
    assertThat(released).as("release is gradual, not a snap").isBetween(51L, 499L);
    assertThat(pressureOf(pacer, counter, 15_000)).as("in-band jitter below is still").isEqualTo(released);
    assertThat(pressureOf(pacer, counter, 17_000)).as("in-band jitter above is still").isEqualTo(released);
  }

  /**
   * The empty-tide ladder stretches the cadence per consecutive empty
   * tide, caps at 2x the base, and resets on any non-empty tide.
   */
  @Test
  void pacer_emptyLadder_stretchesAndResets() throws Exception {
    Object pacer = pacerOf(counter);
    assertThat(emptyDelayOf(pacer, 500)).isEqualTo(500);
    assertThat(emptyDelayOf(pacer, 500)).isEqualTo(1_000);
    assertThat(emptyDelayOf(pacer, 500)).as("capped at 2x").isEqualTo(1_000);
    pressureOf(pacer, counter, 1); // any non-empty tide is the confirm
    assertThat(emptyDelayOf(pacer, 500)).as("ladder reset").isEqualTo(500);
  }

  // ---------------- MoonsTidalForce (promotion floor governor) ----------------

  /**
   * A healthy hot set (renewal at/above target, not saturated) never moves the floor: the release
   * audit needs {@code AUDIT_WAIT} still tides and the seed floor is not above itself, so nothing
   * arms.
   */
  @Test
  void governor_healthy_shouldNotMove() throws Exception {
    for (int i = 0; i < 10; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).isEqualTo(10);
  }

  /** Distress without a density shortfall and without saturation holds the floor. */
  @Test
  void governor_distress_overEarning_shouldHold() throws Exception {
    for (int i = 0; i < 12; i++) {
      onTide(counter, 0.2, 100, 1024, 10, 2, 1.5);
    }
    assertThat(floorOf(counter)).as("over-earning, not saturated — no raise evidence").isEqualTo(10);
  }

  /**
   * A raise arms on the SECOND consecutive distressed tide and takes its first step in the same
   * tide. The step is density-priced: ratio 0.5 strides the full initial step (10 -> 18).
   */
  @Test
  void governor_raiseWalk_armsAndStepsOnSecondDistress() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(floorOf(counter)).as("one distressed tide does not arm").isEqualTo(10);
    assertThat(walkOf(counter)).isNull();

    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(floorOf(counter)).as("the arm tide takes its first step").isEqualTo(18);
    assertThat(walkOf(counter)).as("the walk is in flight").isNotNull();
  }

  /**
   * A saturated set that is not under-earning by density still arms and creeps one count per tide:
   * the raise sheds the marginal slot, and a walk that could never step would burn a probe and a
   * ladder crash every cycle.
   */
  @Test
  void governor_saturatedDistress_creepsAndCrashesBack() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 2.0);
    onTide(counter, 0.2, 16, 16, 10, 2, 2.0);
    assertThat(floorOf(counter)).as("a saturated distressed set arms at +1").isEqualTo(11);
    assertThat(walkOf(counter)).isNotNull();

    int guard = 0;
    while (floorOf(counter) > 10 && guard++ < 20) {
      onTide(counter, 0.2, 16, 16, 10, 2, 2.0);
    }
    assertThat(floorOf(counter)).as("the crash undoes the creep to the frozen base").isEqualTo(10);
  }

  /** Three consecutive at-target tides confirm the raise: the position is kept, the anchor planted. */
  @Test
  void governor_raiseWalk_confirmsAfterThreeHealthyTides() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(floorOf(counter)).isEqualTo(18);

    onTide(counter, 1.0, 3, 16, 0, 2, 1.5);
    onTide(counter, 1.0, 3, 16, 0, 2, 1.5);
    assertThat(walkOf(counter)).as("two at-target tides are not enough").isNotNull();
    onTide(counter, 1.0, 3, 16, 0, 2, 1.5);

    assertThat(walkOf(counter)).as("three consecutive at-target tides confirm").isNull();
    assertThat(floorOf(counter)).as("the confirmed position is kept").isEqualTo(18);
    assertThat(governorField(counter, "anchorFloor")).as("anchor at the base the raise left").isEqualTo(10);
    assertThat(governorDoubleField(counter, "anchorRenewal"))
      .as("the anchor reference is the CONFIRMED renewal, not the distress arm sample")
      .isGreaterThanOrEqualTo(1.0);
    assertThat(ladderField(counter, "raiseLadder", "left")).as("the confirm shield holds the re-arm").isPositive();
    assertThat(ladderField(counter, "raiseLadder", "rung")).as("the shield is not an escalation").isEqualTo(1);
  }

  /**
   * A raise that never recovers crashes after the beacon memory (4 tides) — a correct raise must
   * not be aborted before the old noise has decayed out — and the undo returns to the frozen base.
   */
  @Test
  void governor_raiseWalk_crashesAfterBeaconMemory_undoesToBase() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(floorOf(counter)).isEqualTo(18);

    for (int i = 0; i < 3; i++) {
      onTide(counter, 0.2, 3, 16, 5, 2, 0.5);
    }
    assertThat(walkOf(counter)).as("three below-target tides do not crash the raise").isNotNull();
    onTide(counter, 0.2, 3, 16, 5, 2, 0.5);
    assertThat(ladderField(counter, "raiseLadder", "left")).as("the crash armed the retry backoff").isPositive();

    int guard = 0;
    while (floorOf(counter) != 10 && guard++ < 20) {
      onTide(counter, 1.0, 3, 16, 0, 2, 1.5);
    }
    assertThat(floorOf(counter)).as("the crash undid the raise to the frozen base").isEqualTo(10);
  }

  /**
   * A recovering stride (the renewal improves by more than the recovery delta) resets the crash
   * streak: a set climbing out of distress is not evidence that the raise failed.
   */
  @Test
  void governor_raiseWalk_recoveringStrideResetsCrashStreak() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 10; i++) {
      onTide(counter, (i % 2 == 0) ? 0.1 : 0.3, 3, 16, 5, 2, 0.5);
    }
    assertThat(walkOf(counter)).as("an alternating recovery never accumulates a crash").isNotNull();
    assertThat(ladderField(counter, "raiseLadder", "left")).isZero();
  }

  /**
   * The walk budget binds: a 1:1 oscillation never reaches a 3-tide streak in either direction, so
   * the 16-tide budget prices it as a completed FAILED experiment (undo + ladder escalation).
   */
  @Test
  void governor_raiseWalk_budgetSpent_pricesAsFailedExperiment() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 16; i++) {
      onTide(counter, (i % 2 == 0) ? 1.0 : 0.2, 3, 16, (i % 2 == 0) ? 0 : 5, 2, 0.5);
    }
    assertThat(walkOf(counter)).as("the hard budget ends the walk").isNull();
    assertThat(ladderField(counter, "raiseLadder", "rung"))
      .as("budget-spent prices as a failed experiment")
      .isEqualTo(4);
    assertThat(ladderField(counter, "raiseLadder", "crashStreak")).as("failure resets the crash run").isZero();
    int guard = 0;
    while (floorOf(counter) != 10 && guard++ < 20) {
      onTide(counter, 1.0, 3, 16, 0, 2, 1.5);
    }
    assertThat(floorOf(counter)).as("the failed walk undid to its frozen base").isEqualTo(10);
  }

  /** The density-priced stride: near the gate it creeps by one, at 0.5 it strides the full step. */
  @Test
  void governor_raiseWalk_densityPricedStride() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.9);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.9);
    assertThat(floorOf(counter)).as("a ratio near the gate creeps by one").isEqualTo(11);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(floorOf(counter)).as("a ratio of 0.5 strides the full initial step").isEqualTo(19);
  }

  /**
   * The dead-zone crossing: a boundary above the floor jumps the raise straight to it in one tide —
   * the floor no longer crawls through [floor, boundary] in 8-count steps. It stops AT the cutoff,
   * never past it: the keys tied at the cutoff are members the top-k already selected, and
   * excluding the whole tie band would empty the candidate set for one tide.
   */
  @Test
  void governor_raiseWalk_crossesDeadZoneInOneStep() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 15, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 15, 0.5);
    assertThat(floorOf(counter)).as("the arm lands at the boundary").isEqualTo(15);
  }

  /**
   * A confirmed raise that re-distresses retreats to the anchor: the veto needs five distress
   * tides (the streak plus the direction probe), the descent lands at the anchor and the landing
   * re-test then DISCARDS the stale claim (the anchor position no longer earns its reference).
   */
  @Test
  void governor_confirmedRaiseThenDistress_retreatsAndRetests() throws Exception {
    onTide(counter, 0.25, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.25, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 3; i++) {
      onTide(counter, 1.0, 3, 16, 0, 2, 1.5);
    }
    assertThat(floorOf(counter)).isEqualTo(18);

    int guard = 0;
    while (governorField(counter, "retreatTarget") != 10 && guard++ < 20) {
      onTide(counter, 0.1, 100, 1024, 0, 4, 1.5);
    }
    assertThat(governorField(counter, "retreatTarget")).as("the veto targets the confirmed anchor").isEqualTo(10);
    guard = 0;
    while (floorOf(counter) != 10 && guard++ < 20) {
      onTide(counter, 0.1, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).as("the geometric return lands on the anchor").isEqualTo(10);

    // Two re-test tides: the landing does not earn the anchor's reference -> the claim is dropped.
    onTide(counter, 0.1, 100, 1024, 0, 4, 1.5);
    onTide(counter, 0.1, 100, 1024, 0, 4, 1.5);
    assertThat(governorField(counter, "anchorFloor")).as("a landing that cannot earn its claim is discarded").isZero();
    assertThat(booleanGovernorField(counter, "retreating")).isFalse();
  }

  /** A landing that still earns the anchor's reference keeps the claim (the re-test passes). */
  @Test
  void governor_retreatLanding_retestKeepsEarningAnchor() throws Exception {
    setGovernorField(counter, "floor", 40);
    setGovernorField(counter, "anchorFloor", 10);
    setGovernorDoubleField(counter, "anchorRenewal", 0.45);

    int guard = 0;
    while (governorField(counter, "retreatStage") == -1 && guard++ < 30) {
      onTide(counter, 0.42, 100, 1024, 0, 4, 1.5);
    }
    guard = 0;
    while (floorOf(counter) != 10 && guard++ < 20) {
      onTide(counter, 0.42, 100, 1024, 0, 4, 1.5);
    }
    onTide(counter, 0.42, 100, 1024, 0, 4, 1.5);
    onTide(counter, 0.42, 100, 1024, 0, 4, 1.5);
    assertThat(governorField(counter, "anchorFloor"))
      .as("an anchor that still earns its reference survives the re-test")
      .isEqualTo(10);
  }

  /**
   * A recovery inside the veto's direction probe keeps the raised position and re-plants the
   * anchor there: the probe's verdict beats the blind descent.
   */
  @Test
  void governor_vetoProbe_recoveryKeepsRaise() throws Exception {
    onTide(counter, 0.25, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.25, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 3; i++) {
      onTide(counter, 1.0, 3, 16, 0, 2, 1.5);
    }
    int guard = 0;
    while (governorField(counter, "retreatStage") != 2 && guard++ < 40) {
      onTide(counter, 0.1, 100, 1024, 0, 4, 1.5);
    }
    assertThat(governorField(counter, "retreatStage")).as("the veto opens the direction probe").isEqualTo(2);
    onTide(counter, 1.0, 3, 16, 0, 2, 1.5);
    assertThat(floorOf(counter)).as("the probe's recovery keeps the confirmed raise").isEqualTo(18);
    assertThat(booleanGovernorField(counter, "retreating")).as("the retreat is cancelled").isFalse();
    assertThat(governorField(counter, "anchorFloor")).as("the anchor re-plants at the verified position").isEqualTo(18);
  }

  /** A descent that keeps under-earning its own start pivots and discards the stale claim. */
  @Test
  void governor_retreatSlope_persistentWorseningPivots() throws Exception {
    setGovernorField(counter, "floor", 40);
    setGovernorField(counter, "anchorFloor", 10);
    setGovernorDoubleField(counter, "anchorRenewal", 0.7);
    // The renewal improves upward: every descent rung earns less than the one before it.
    int guard = 0;
    while (governorField(counter, "retreatStage") != 2 && guard++ < 40) {
      onTide(counter, Math.max(0.05, 0.01 * (floorOf(counter) - 10)), 100, 1024, 0, 26, 1.5);
    }
    guard = 0;
    while (booleanGovernorField(counter, "retreating") && guard++ < 20) {
      onTide(counter, Math.max(0.05, 0.01 * (floorOf(counter) - 10)), 100, 1024, 0, 26, 1.5);
    }
    assertThat(floorOf(counter))
      .as("the falsified descent pivots above the stale anchor instead of dumping to it")
      .isGreaterThan(10);
    assertThat(governorField(counter, "anchorFloor")).as("the stale claim is discarded with the pivot").isZero();
  }

  /** The floor never leaves [10, 256]. */
  @Test
  void governor_clamps() throws Exception {
    setGovernorField(counter, "floor", 250);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(floorOf(counter)).as("upper clamp").isEqualTo(256);
    for (int i = 0; i < 200; i++) {
      onTide(counter, 0.2, 3, 16, 5, 2, 0.5);
    }
    assertThat(floorOf(counter)).isBetween(10, 256);
    for (int i = 0; i < 200; i++) {
      onTide(counter, 0.9, 1024, 1024, 0, 1, 1.5);
    }
    assertThat(floorOf(counter)).as("lower clamp after release walk").isEqualTo(10);
  }

  // ---------------- release walk ----------------

  /**
   * Sustained health audits a raised floor back down: the audit fires on the (WAIT + 1)-th healthy
   * tide and the release walk strides by the frozen noise-priced law.
   */
  @Test
  void governor_audit_releasesRatchet() throws Exception {
    setGovernorField(counter, "floor", 56);
    for (int i = 0; i < 9; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).isEqualTo(48);
    for (int i = 0; i < 18; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).as("audit released to the base").isEqualTo(10);
  }

  /** Saturation (healthy but full) lowers a raised floor faster than the audit. */
  @Test
  void governor_saturation_lowersRaisedFloor() throws Exception {
    setGovernorField(counter, "floor", 56);
    for (int i = 0; i < 8; i++) {
      onTide(counter, 0.9, 950, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).as("saturated health lowers toward the base").isEqualTo(10);
  }

  /**
   * The release crash bar is FROZEN at the arm (smoothed renewal minus the noise margin): three
   * tides below it undo the descent to the base, and the ladder prices a backoff.
   */
  @Test
  void governor_release_crashOnFrozenBar() throws Exception {
    setGovernorField(counter, "floor", 56);
    for (int i = 0; i < 9; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).isEqualTo(48);
    for (int i = 0; i < 3; i++) {
      onTide(counter, 0.6, 100, 1024, 0, 4, 1.5);
    }
    assertThat(ladderField(counter, "releaseLadder", "left")).as("the crash armed the backoff").isPositive();
    int guard = 0;
    while (floorOf(counter) != 56 && guard++ < 20) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).as("the crash undid the descent to the frozen base").isEqualTo(56);
  }

  /**
   * A release that keeps beating its frozen baseline confirms at the end of the budget and keeps
   * the descended position.
   */
  @Test
  void governor_release_confirmsWhenBeatingBase() throws Exception {
    setGovernorField(counter, "floor", 56);
    for (int i = 0; i < 9; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).isEqualTo(48);
    for (int i = 0; i < 16; i++) {
      onTide(counter, 0.9, 100, 1024, 0, 4, 1.5);
    }
    assertThat(walkOf(counter)).as("confirmed: no walk in flight").isNull();
    assertThat(ladderField(counter, "releaseLadder", "rung")).as("a confirmed walk rewards the ladder").isEqualTo(1);
    assertThat(floorOf(counter)).as("the descended position is kept").isEqualTo(10);
  }

  /**
   * A budget spent below the frozen baseline (never three consecutive below-bar tides, never a
   * beat) is a failed experiment: the release undoes to its base and doubles the rung.
   */
  @Test
  void governor_release_budgetBelowBase_fails() throws Exception {
    setGovernorField(counter, "floor", 56);
    for (int i = 0; i < 9; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(floorOf(counter)).isEqualTo(48);
    for (int i = 0; i < 16; i++) {
      onTide(counter, 0.76, 100, 1024, 0, 4, 1.5);
    }
    assertThat(governorField(counter, "retreatTarget"))
      .as("budget below the base is a failed experiment, not a confirm")
      .isEqualTo(56);
    assertThat(ladderField(counter, "releaseLadder", "rung")).as("FAILED doubles the rung").isEqualTo(4);
  }

  /**
   * A completed FAILED release at the deepest rung plants the deep-fail mark: the next audit waits
   * the doubled interval.
   */
  @Test
  void governor_deepFailedRelease_doublesAuditWait() throws Exception {
    setGovernorField(counter, "floor", 56);
    setLadderField(counter, "releaseLadder", "rung", 32);
    for (int i = 0; i < 9; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    for (int i = 0; i < 16; i++) {
      onTide(counter, 0.76, 100, 1024, 0, 4, 1.5);
    }
    assertThat(ladderField(counter, "releaseLadder", "rung")).as("fail doubles, clamped at max").isEqualTo(32);
    assertThat(ladderBoolField(counter, "releaseLadder", "deepFail"))
      .as("deepest-rung FAILED plants the audit reschedule mark")
      .isTrue();
    assertThat(auditWaitOf(counter)).as("the next audit waits the doubled interval").isEqualTo(64);
  }

  /** The retry ledgers are per-direction: a raise backoff must not delay the corrective release. */
  @Test
  void governor_raiseBackoff_doesNotBlockRelease() throws Exception {
    setGovernorField(counter, "floor", 56);
    setLadderField(counter, "raiseLadder", "left", 3);
    onTide(counter, 0.9, 950, 1024, 0, 4, 1.5);
    assertThat(floorOf(counter)).as("release walks despite the raise ladder's backoff").isEqualTo(48);
  }

  /** ... and a crashed release's backoff must not block the re-probe. */
  @Test
  void governor_releaseBackoff_doesNotBlockRaise() throws Exception {
    setGovernorField(counter, "floor", 26);
    setLadderField(counter, "releaseLadder", "left", 3);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(floorOf(counter)).as("raise arms despite the release ladder's backoff").isEqualTo(34);
  }

  /**
   * The ladder's crash pricing: a single crashed walk holds the rung — the re-probe waits the
   * initial backoff — and only a consecutive crash run doubles it.
   */
  @Test
  void governor_ladder_singleCrashHoldsRung_consecutiveDoubles() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 4; i++) {
      onTide(counter, 0.2, 3, 16, 5, 2, 0.5);
    }
    assertThat(ladderField(counter, "raiseLadder", "left")).as("first crash waits the initial backoff").isEqualTo(4);
    assertThat(ladderField(counter, "raiseLadder", "rung")).as("a single crash holds the rung").isEqualTo(1);
    int guard = 0;
    while (ladderField(counter, "raiseLadder", "rung") == 1 && guard++ < 40) {
      onTide(counter, 0.2, 3, 16, 5, 2, 0.5);
    }
    assertThat(ladderField(counter, "raiseLadder", "rung")).as("a consecutive crash run doubles").isEqualTo(4);
  }

  /** Backoff refractory: a saturated tide HOLDS while the release ladder is unpaid. */
  @Test
  void governor_releaseBackoff_holdsPosition() throws Exception {
    setGovernorField(counter, "floor", 56);
    setLadderField(counter, "releaseLadder", "left", 3);
    onTide(counter, 0.9, 950, 1024, 0, 4, 1.5);
    assertThat(floorOf(counter)).as("backoff holds the position").isEqualTo(56);
    onTide(counter, 0.9, 950, 1024, 0, 4, 1.5);
    assertThat(floorOf(counter)).as("backoff still holds").isEqualTo(56);
    onTide(counter, 0.9, 950, 1024, 0, 4, 1.5);
    assertThat(floorOf(counter)).as("backoff expired: a fresh walk arms").isEqualTo(48);
  }

  // ---------------- regime switches ----------------

  /**
   * P1 quiet bypass: a low-volume regime with an empty hot set drops the floor to 1 after the
   * wall-clock confirm, so any key routes hot; the seed floor re-engages once the volume crosses the
   * hysteresis threshold.
   */
  @Test
  void governor_quietBypass_dropsFloorToOneAndReengages() throws Exception {
    for (int i = 0; i < 4; i++) {
      onTide(counter, 0.0, 0, 1024, 0, 1, Double.MAX_VALUE, 30L, 20, 500L);
    }
    assertThat(floorOf(counter)).as("4 x 500ms of quiet -> bypass floor").isEqualTo(1);
    onTide(counter, 0.0, 0, 1024, 0, 1, Double.MAX_VALUE, 30L, 20, 500L);
    assertThat(floorOf(counter)).as("bypass is sticky while quiet").isEqualTo(1);
    onTide(counter, 1.0, 300, 1024, 0, 1, 2.0, 10_000L, 300, 500L);
    assertThat(floorOf(counter)).as("volume up -> seed floor re-engages").isEqualTo(10);
  }

  /** The quiet exit is a full regime switch: an in-flight probe and the old anchor are discarded. */
  @Test
  void governor_quietExit_discardsProbesAndAnchors() throws Exception {
    for (int i = 0; i < 4; i++) {
      onTide(counter, 0.0, 0, 1024, 0, 1, Double.MAX_VALUE, 30L, 20, 500L);
    }
    assertThat(floorOf(counter)).as("the quiet bypass engaged").isEqualTo(1);

    Object governor = governorOf(counter);
    Class<?> walkType = Class.forName("io.github.hyshmily.zeta.counter.WaveCounter$MoonsTidalForce$Walk");
    Constructor<?> ctor = walkType.getDeclaredConstructor(
      int.class,
      double.class,
      double.class,
      double.class,
      boolean.class
    );
    ctor.setAccessible(true);
    Field walkField = governor.getClass().getDeclaredField("walk");
    walkField.setAccessible(true);
    walkField.set(governor, ctor.newInstance(1, 0.5, 0.5, 0.1, true));
    setGovernorField(counter, "anchorFloor", 40);

    onTide(counter, 1.0, 300, 1024, 0, 1, 2.0, 10_000L, 300, 500L);

    assertThat(floorOf(counter)).as("the seed floor is restored").isEqualTo(10);
    assertThat(walkOf(counter)).as("an in-flight probe is cancelled by the regime switch").isNull();
    assertThat(governorField(counter, "anchorFloor")).as("the old regime's anchor is discarded").isZero();
  }

  /** An in-flight raise is cancelled by the quiet bypass (its samples belong to the old regime). */
  @Test
  void governor_quietBypass_cancelsAnInFlightWalk() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(walkOf(counter)).as("a raise-walk is in flight").isNotNull();

    for (int i = 0; i < 3; i++) {
      onTide(counter, 0.0, 0, 16, 0, 0, 0.0, 0, 0, 1_000L);
    }
    assertThat(floorOf(counter)).as("the quiet floor engages").isEqualTo(1);
    assertThat(walkOf(counter)).as("the stale walk is cancelled").isNull();
    assertThat(booleanGovernorField(counter, "retreating")).as("no stale retreat survives").isFalse();
  }

  /**
   * P2 flood collapse: a raised floor whose whole high-volume distribution is blocked collapses in
   * one tide, and the flood lock suppresses the re-arm until the volume drops.
   */
  @Test
  void governor_floodCollapse_collapsesStaleFloorAndLocksArm() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5, 2_000L, 100, 500L);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5, 2_000L, 100, 500L);
    assertThat(floorOf(counter)).as("raise-walk stepped up").isEqualTo(18);
    onTide(counter, 0.0, 10, 1024, 40, 4, 0.0, 10_000L, 300, 500L);
    assertThat(floorOf(counter)).as("flood collapses the stale floor in one tide").isEqualTo(10);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5, 10_000L, 300, 500L);
    assertThat(floorOf(counter)).as("flood lock suppresses the re-arm").isEqualTo(10);

    int guard = 0;
    while (floorOf(counter) == 10 && guard++ < 12) {
      onTide(counter, 0.2, 16, 16, 10, 2, 0.5, 1_000L, 100, 500L);
    }
    assertThat(floorOf(counter)).as("machinery resumes after the flood window").isEqualTo(18);
  }

  /** A high-volume quiet window under the SEED floor is designed behavior: no flood, no arm. */
  @Test
  void governor_seedFloor_highVolumeQuietWindowDoesNotFlood() throws Exception {
    for (int i = 0; i < 5; i++) {
      onTide(counter, 0.0, 0, 1024, 40, 4, 0.0, 10_000L, 300, 500L);
    }
    assertThat(floorOf(counter)).as("seed floor under a high-volume quiet window is designed behavior").isEqualTo(10);
  }

  /** The empty-set collapse is a full regime change: every reference and the ladder reset. */
  @Test
  void governor_emptySet_regimeChangeResetsFullState() throws Exception {
    setGovernorField(counter, "floor", 56);
    onTide(counter, 0.1, 100, 1024, 0, 4, 1.5);
    for (int i = 0; i < 5; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(governorField(counter, "auditTides")).isEqualTo(5);
    onTide(counter, 0.1, 100, 1024, 0, 4, 1.5);
    onTide(counter, 0.1, 0, 1024, 0, 4, 1.5);
    assertThat(floorOf(counter)).isEqualTo(10);
    assertThat(governorField(counter, "distressTides")).as("distress history reset").isZero();
    assertThat(governorField(counter, "auditTides")).as("audit run reset").isZero();
    assertThat(governorField(counter, "anchorFloor")).as("anchor reset").isZero();

    onTide(counter, 0.1, 100, 1024, 5, 2, 0.5);
    onTide(counter, 0.1, 100, 1024, 5, 2, 0.5);
    assertThat(walkOf(counter)).as("a fresh raise-walk arms from the seed").isNotNull();
  }

  /** An empty-set collapse that kills a walk prices the walk's own ladder (the backoff survives). */
  @Test
  void governor_emptySet_collapse_pricesInFlightWalk() throws Exception {
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.2, 16, 16, 10, 2, 0.5);
    assertThat(floorOf(counter)).isEqualTo(18);
    onTide(counter, 0.1, 0, 1024, 0, 4, 1.5);
    assertThat(floorOf(counter)).isEqualTo(10);
    assertThat(ladderField(counter, "raiseLadder", "left"))
      .as("the walk-inflicted collapse priced the backoff")
      .isPositive();
  }

  // ---------------- workload shift ----------------

  /**
   * A single-tide move at or above the noise-adaptive bar re-learns the references, keeps the
   * floor, decays the audit clock and re-seeds the EMA pair from the shift tide's sample.
   */
  @Test
  void governor_workloadShift_standsDownReferences() throws Exception {
    for (int i = 0; i < 5; i++) {
      onTide(counter, 0.85, 100, 1024, 0, 4, 1.5);
    }
    assertThat(governorField(counter, "auditTides")).isEqualTo(5);
    onTide(counter, 0.1, 100, 1024, 0, 4, 1.5);
    assertThat(governorDoubleField(counter, "smoothedRenewal"))
      .as("the shift tide's sample seeds the re-learned reference")
      .isEqualTo(0.1);
    assertThat(governorDoubleField(counter, "renewalDeviation")).isEqualTo(0.05);
    assertThat(governorField(counter, "auditTides")).as("the audit clock survives (decayed)").isEqualTo(4);
    assertThat(floorOf(counter)).as("the floor is deliberately untouched").isEqualTo(10);
  }

  /** A shift that stays inside the distressed band must NOT reset the distress streak. */
  @Test
  void governor_workloadShift_withinDistressBand_keepsDistressStreak() throws Exception {
    setGovernorField(counter, "floor", 40);
    setGovernorField(counter, "anchorFloor", 10);
    setGovernorDoubleField(counter, "anchorRenewal", 0.9);
    for (int i = 0; i < 3; i++) {
      onTide(counter, 0.20, 100, 1024, 0, 4, 1.5);
    }
    int before = governorField(counter, "distressTides");
    assertThat(before).isGreaterThan(0);
    onTide(counter, 0.26, 100, 1024, 0, 4, 1.5);
    assertThat(governorField(counter, "distressTides"))
      .as("a jitter inside the distressed band is not a regime change")
      .isEqualTo(before + 1);
  }

  /** Anchor discard is positional: a shift at the anchor drops the claim, a shift away keeps it. */
  @Test
  void governor_workloadShift_anchorDiscardIsPositional() throws Exception {
    onTide(counter, 0.25, 16, 16, 10, 2, 0.5);
    onTide(counter, 0.25, 16, 16, 10, 2, 0.5);
    for (int i = 0; i < 3; i++) {
      onTide(counter, 1.0, 3, 16, 0, 2, 1.5);
    }
    assertThat(governorField(counter, "anchorFloor")).isEqualTo(10);

    setGovernorField(counter, "floor", 13); // within the band of the anchor
    setGovernorDoubleField(counter, "smoothedRenewal", 0.9);
    setGovernorDoubleField(counter, "renewalDeviation", 0.05);
    onTide(counter, 0.5, 100, 1024, 0, 4, 1.5); // shift at the anchor position
    assertThat(governorField(counter, "anchorFloor"))
      .as("a claim tested at its own position and found wrong is discarded")
      .isZero();

    setGovernorField(counter, "anchorFloor", 10);
    setGovernorDoubleField(counter, "anchorRenewal", 0.9);
    setGovernorField(counter, "floor", 40);
    setGovernorDoubleField(counter, "smoothedRenewal", 0.9);
    setGovernorDoubleField(counter, "renewalDeviation", 0.05);
    onTide(counter, 0.3, 100, 1024, 0, 4, 1.5); // shift far from the anchor
    assertThat(governorField(counter, "anchorFloor"))
      .as("a shift far from the anchor leaves the reference in place")
      .isEqualTo(10);
  }

  // ---------------- integration: real tides ----------------

  /**
   * End-to-end: a stable hot key keeps the floor at 10; when it drifts
   * for one tide (renewal 0 with 500 noise keys blocked behind the seed
   * floor) the floor must NOT rise — the admit keeps it at the boundary —
   * and the key re-promotes on return.
   */
  @Test
  void integration_drift_floorHolds_topRepromotes() throws Exception {
    markHot(counter, "top");
    counter.count("top", 80);
    for (int i = 0; i < 500; i++) {
      counter.count("k" + i, 5);
    }
    invokeDeliver(counter);
    assertThat(floorOf(counter)).isEqualTo(10);
    assertThat(isBeaconMember(counter, "top")).isTrue();

    for (int i = 0; i < 500; i++) {
      counter.count("k" + i, 5); // top quiet this tide
    }
    invokeDeliver(counter);
    assertThat(floorOf(counter)).as("drift cannot raise the floor").isEqualTo(10);

    for (int t = 0; t < 9; t++) {
      counter.count("top", 80);
      for (int i = 0; i < 500; i++) {
        counter.count("k" + i, 5);
      }
      invokeDeliver(counter);
      assertThat(isBeaconMember(counter, "top")).as("re-promoted after the drift").isTrue();
    }
    assertThat(floorOf(counter)).as("floor never left the base").isEqualTo(10);
  }

  // ---------------- helpers ----------------

  private static Object governorOf(WaveCounter c) throws Exception {
    return declaredField(WaveCounter.class, "moonsTidalForce").get(c);
  }

  /** Reads one of the governor's state wrappers (positions/state/rates/ladder). */
  private static Object governorWrapperField(WaveCounter c, String name) throws Exception {
    Object governor = governorOf(c);
    Field f = governor.getClass().getDeclaredField(name);
    f.setAccessible(true);
    return f.get(governor);
  }

  private static Object positionsOf(WaveCounter c) throws Exception {
    return governorWrapperField(c, "positions");
  }

  private static Object stateOf(WaveCounter c) throws Exception {
    return governorWrapperField(c, "state");
  }

  private static Object ladderOf(WaveCounter c) throws Exception {
    return governorWrapperField(c, "ladder");
  }

  private static Object ratesOf(WaveCounter c) throws Exception {
    return governorWrapperField(c, "rates");
  }

  /** Maps a test accessor name to the production field. */
  private static String renamedField(String accessor) {
    switch (accessor) {
      case "anchorFloor":
        return "anchorD";
      case "retreatWorseStreak":
        return "retreatWorseCount";
      case "anchorRenewal":
        return "anchorD_Renewal";
      default:
        return accessor;
    }
  }

  /** The wrapper instance owning the given accessor. */
  private static Object governorWrapper(WaveCounter c, String accessor) throws Exception {
    switch (renamedField(accessor)) {
      case "floor":
      case "retreatTarget":
      case "anchorD":
      case "anchorD_Renewal":
        return positionsOf(c);
      case "smoothedRenewal":
      case "renewalDeviation":
        return ratesOf(c);
      default:
        return stateOf(c);
    }
  }

  private static int floorOf(WaveCounter c) throws Exception {
    Object positions = positionsOf(c);
    Field f = positions.getClass().getDeclaredField("floor");
    f.setAccessible(true);
    return f.getInt(positions);
  }

  private static void onTide(
    WaveCounter c,
    double renewal,
    int activeSlots,
    int hotLimit,
    int blockedKeys,
    long boundary,
    double ratio
  ) throws Exception {
    onTide(c, renewal, activeSlots, hotLimit, blockedKeys, boundary, ratio, 2_000L, 100, 500L);
  }

  /** Drives the governor with explicit volume/scale signals. */
  private static void onTide(
    WaveCounter c,
    double renewal,
    int activeSlots,
    int hotLimit,
    int blockedKeys,
    long boundary,
    double ratio,
    long volumeSeed,
    int distinct,
    long intervalMs
  ) throws Exception {
    Object governor = governorOf(c);
    Method fold = governor.getClass().getDeclaredMethod("onVolume", long.class, long.class);
    fold.setAccessible(true);
    fold.invoke(governor, volumeSeed, intervalMs);
    Method m = governor.getClass().getDeclaredMethod("onTide", tideReadingType());
    m.setAccessible(true);
    m.invoke(
      governor,
      newTideReading(renewal, activeSlots, hotLimit, blockedKeys, boundary, ratio, distinct, intervalMs)
    );
  }

  private static Class<?> tideReadingType() throws Exception {
    return Class.forName("io.github.hyshmily.zeta.counter.WaveCounter$TideReading");
  }

  private static Object newTideReading(
    double renewal,
    int activeSlots,
    int hotLimit,
    int blockedKeys,
    long boundary,
    double ratio,
    int distinct,
    long intervalMs
  ) throws Exception {
    Constructor<?> ctor = tideReadingType().getDeclaredConstructor(
      double.class,
      int.class,
      int.class,
      int.class,
      long.class,
      double.class,
      int.class,
      long.class
    );
    ctor.setAccessible(true);
    return ctor.newInstance(renewal, activeSlots, hotLimit, blockedKeys, boundary, ratio, distinct, intervalMs);
  }

  private static int governorField(WaveCounter c, String accessor) throws Exception {
    String field = renamedField(accessor);
    Object wrapper = governorWrapper(c, field);
    Field f = wrapper.getClass().getDeclaredField(field);
    f.setAccessible(true);
    return f.getInt(wrapper);
  }

  private static Object walkOf(WaveCounter c) throws Exception {
    Field f = governorOf(c).getClass().getDeclaredField("walk");
    f.setAccessible(true);
    return f.get(governorOf(c));
  }

  /** "retreating" is computed: a retreat is in flight while the stage differs from STOPPED. */
  private static boolean booleanGovernorField(WaveCounter c, String accessor) throws Exception {
    if ("retreating".equals(accessor)) {
      Object governor = governorOf(c);
      Field stateField = governor.getClass().getDeclaredField("state");
      stateField.setAccessible(true);
      Object state = stateField.get(governor);
      Field stageField = state.getClass().getDeclaredField("retreatStage");
      stageField.setAccessible(true);
      Field stoppedField = governor.getClass().getDeclaredField("RETREAT_STAGE_STOPPED");
      stoppedField.setAccessible(true);
      return stageField.getInt(state) != stoppedField.getInt(null);
    }
    String field = renamedField(accessor);
    Object wrapper = governorWrapper(c, field);
    Field f = wrapper.getClass().getDeclaredField(field);
    f.setAccessible(true);
    return f.getBoolean(wrapper);
  }

  private static void setGovernorField(WaveCounter c, String accessor, int value) throws Exception {
    String field = renamedField(accessor);
    Object wrapper = governorWrapper(c, field);
    Field f = wrapper.getClass().getDeclaredField(field);
    f.setAccessible(true);
    f.setInt(wrapper, value);
  }

  private static void setGovernorDoubleField(WaveCounter c, String name, double value) throws Exception {
    String field = renamedField(name);
    Object wrapper = governorWrapper(c, field);
    Field f = wrapper.getClass().getDeclaredField(field);
    f.setAccessible(true);
    f.setDouble(wrapper, value);
  }

  private static Object ladderLedgerOf(WaveCounter c, String ladderName) throws Exception {
    Object ladder = ladderOf(c);
    Field f = ladder.getClass().getDeclaredField("raiseLadder".equals(ladderName) ? "raise" : "release");
    f.setAccessible(true);
    return f.get(ladder);
  }

  private static int ladderField(WaveCounter c, String ladderName, String fieldName) throws Exception {
    Object ledger = ladderLedgerOf(c, ladderName);
    Field f = ledger.getClass().getDeclaredField(fieldName);
    f.setAccessible(true);
    return f.getInt(ledger);
  }

  private static void setLadderField(WaveCounter c, String ladderName, String fieldName, int value) throws Exception {
    Object ledger = ladderLedgerOf(c, ladderName);
    Field f = ledger.getClass().getDeclaredField(fieldName);
    f.setAccessible(true);
    f.setInt(ledger, value);
  }

  private static boolean ladderBoolField(WaveCounter c, String ladderName, String fieldName) throws Exception {
    Object ladder = ladderOf(c);
    Field f = ladder.getClass().getDeclaredField(fieldName);
    f.setAccessible(true);
    return f.getBoolean(ladder);
  }

  private static double governorDoubleField(WaveCounter c, String name) throws Exception {
    String field = renamedField(name);
    Object wrapper = governorWrapper(c, field);
    Field f = wrapper.getClass().getDeclaredField(field);
    f.setAccessible(true);
    return f.getDouble(wrapper);
  }

  private static int auditWaitOf(WaveCounter c) throws Exception {
    Method m = governorOf(c).getClass().getDeclaredMethod("auditWait");
    m.setAccessible(true);
    return (int) m.invoke(governorOf(c));
  }

  private static void invokeDeliver(WaveCounter c) {
    try {
      Method m = WaveCounter.class.getDeclaredMethod("tide");
      m.setAccessible(true);
      m.invoke(c);
    } catch (ReflectiveOperationException e) {
      throw new RuntimeException(e);
    }
  }

  private static boolean isBeaconMember(WaveCounter c, String key) throws Exception {
    Field f = declaredField(WaveCounter.class, "beacon");
    f.setAccessible(true);
    long[] beacon = (long[]) f.get(c);
    Field m = declaredField(WaveCounter.class, "beaconMask");
    m.setAccessible(true);
    int mask = (int) m.get(c);
    int h = mixHash(key.hashCode());
    int bit1 = h & mask;
    int count = (int) ((beacon[bit1 >>> 4] >>> ((bit1 & 15) << 2)) & 0x3);
    if (count == 0) {
      return false;
    }
    int bit2 = rehash(h) & mask;
    return ((beacon[bit2 >>> 4] >>> (((bit2 & 15) << 2) + 2)) & 0x3) >= 1;
  }

  private static void markHot(WaveCounter c, String key) throws Exception {
    Field f = declaredField(WaveCounter.class, "beacon");
    f.setAccessible(true);
    long[] beacon = (long[]) f.get(c);
    Field m = declaredField(WaveCounter.class, "beaconMask");
    m.setAccessible(true);
    int mask = (int) m.get(c);
    int h = mixHash(key.hashCode());
    int bit1 = h & mask;
    beacon[bit1 >>> 4] = beacon[bit1 >>> 4] | (2L << ((bit1 & 15) << 2));
    int bit2 = rehash(h) & mask;
    beacon[bit2 >>> 4] = beacon[bit2 >>> 4] | (2L << (((bit2 & 15) << 2) + 2));
  }

  private static int mixHash(int h) {
    h ^= h >>> 17;
    h *= 0xed5ad4bb;
    h ^= h >>> 11;
    h *= 0xac4c1b51;
    h ^= h >>> 15;
    return h;
  }

  private static int rehash(int h) {
    h *= 0x31848bab;
    h ^= h >>> 14;
    return h;
  }
}
