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
package io.github.hyshmily.zeta.hotkeydetector.heavykeeper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.util.Hashes;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** Boundary, PRNG-deterministic decay, deadband, and listener contracts for {@link HeavyKeeper}. */
@ZetaUnitTest
class HeavyKeeperBoundaryTest {

  private static RandomGenerator doubleSequence(double... values) {
    AtomicInteger cursor = new AtomicInteger();
    return new RandomGenerator() {
      @Override
      public long nextLong() {
        return 0L;
      }

      @Override
      public double nextDouble() {
        int index = cursor.getAndIncrement();
        return values[Math.min(index, values.length - 1)];
      }

      @Override
      public double nextGaussian() {
        throw new AssertionError("unexpected nextGaussian() call");
      }
    };
  }

  private static RandomGenerator fixedGaussian(double value) {
    return new RandomGenerator() {
      @Override
      public long nextLong() {
        return 0L;
      }

      @Override
      public double nextDouble() {
        throw new AssertionError("unexpected nextDouble() call");
      }

      @Override
      public double nextGaussian() {
        return value;
      }
    };
  }

  private static ListAppender<ILoggingEvent> threadAppender(String thread) {
    ListAppender<ILoggingEvent> appender = new ListAppender<>() {
      @Override
      protected void append(ILoggingEvent event) {
        if (thread.equals(event.getThreadName())) {
          super.append(event);
        }
      }
    };
    appender.start();
    return appender;
  }

  private static long memberCount(HeavyKeeper hk, String key) {
    return hk
      .list()
      .stream()
      .filter(item -> item.key().equals(key))
      .mapToLong(Item::count)
      .findFirst()
      .orElse(0L);
  }

  @Test
  void constructorValidatesBoundsAlignsDimensionsAndWarnsOnNonPowerOfTwoWidth() {
    String thread = Thread.currentThread().getName();
    Logger logger = (Logger) LoggerFactory.getLogger(HeavyKeeper.class);
    ListAppender<ILoggingEvent> appender = threadAppender(thread);
    logger.addAppender(appender);
    try {
      HeavyKeeper aligned = new HeavyKeeper(2, 3, 1, 0.9d, 1, 8, 3, true);
      assertThat(aligned.estimatedSize()).isZero();
      assertThat(appender.list)
        .filteredOn(event -> event.getThreadName().equals(thread) && event.getLevel() == Level.INFO)
        .extracting(ILoggingEvent::getFormattedMessage)
        .anySatisfy(msg -> assertThat(msg).contains("Auto-aligned width from 3 to 4"))
        .anySatisfy(msg -> assertThat(msg).contains("Auto-aligned windowCount from 3 to 4"));

      appender.list.clear();
      HeavyKeeper nonPow2 = new HeavyKeeper(3, 3, 1, 0.0d, 1, 8, 4, false);
      assertThat(appender.list)
        .filteredOn(event -> event.getThreadName().equals(thread) && event.getLevel() == Level.WARN)
        .extracting(ILoggingEvent::getFormattedMessage)
        .anySatisfy(msg -> assertThat(msg).contains("Width 3 is not a power of two"));

      for (int i = 0; i < 40; i++) {
        nonPow2.addDirect("slot-" + i, 10L);
      }
      assertThat(nonPow2.list()).hasSize(3);
    } finally {
      logger.detachAppender(appender);
    }

    assertThatThrownBy(() -> new HeavyKeeper(1, (1 << 30) + 1, 1, 0.9d, 1, 4, 2, true))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("width");
    assertThatThrownBy(() -> new HeavyKeeper(1, 4, 1, 0.9d, 1, 4, (1 << 20) + 1, false))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("windowCount");
    assertThatThrownBy(() -> new HeavyKeeper(1, 4, Integer.MAX_VALUE, 0.9d, 1, 4, 2, false))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("too large");
  }

  @Test
  void ingestBatchArraySkipsInvalidEntriesAndRespectsSize() {
    HeavyKeeper hk = new HeavyKeeper(4, 64, 2, 0.9d, 1, 8, 4, false);
    String[] keys = { "a", null, "b", "c", "ignored" };
    long[] counts = { 10L, 5L, 0L, -3L, 99L };

    hk.ingestBatch(keys, counts, 4);
    assertThat(hk.total()).isEqualTo(10L);
    assertThat(hk.contains("a")).isTrue();
    assertThat(hk.contains("b")).isFalse();
    assertThat(hk.contains("c")).isFalse();
    assertThat(hk.contains("ignored")).isFalse();

    hk.ingestBatch(new String[] { null, "zero" }, new long[] { 5L, 0L }, 2);
    assertThat(hk.total()).isEqualTo(10L);
  }

  @Test
  void fadingRotatesWindowRingForwardAndClearsOldWindowsOnTakeover() {
    HeavyKeeper hk = new HeavyKeeper(4, 1024, 2, 1.0d, 1, 8, 4, false);
    hk.addDirect("w0", 10L);
    hk.fading();
    hk.addDirect("w1", 20L);
    hk.fading();
    hk.addDirect("w2", 30L);
    hk.fading();
    hk.fading();

    assertThat(hk.contains("w0")).isFalse();
    assertThat(hk.contains("w1")).isTrue();
    assertThat(hk.contains("w2")).isTrue();

    HeavyKeeper takeover = new HeavyKeeper(4, 1, 1, 1.0d, 1, 8, 4, false);
    takeover.addDirect("occ", 10L);
    takeover.fading();
    takeover.addDirect("new", 15L);
    assertThat(takeover.probeSketch(Hashes.mix64("new"))).isEqualTo(5L);
    takeover.fading();
    takeover.fading();
    takeover.fading();
    assertThat(takeover.probeSketch(Hashes.mix64("new"))).isEqualTo(5L);
    takeover.fading();
    assertThat(takeover.probeSketch(Hashes.mix64("new"))).isZero();
  }

  @Test
  void applyIncrementSaturatesAndUpdatesActiveWindow() {
    HeavyKeeper hk = new HeavyKeeper(2, 16, 1, 0.9d, 1, 8, 4, false);
    hk.addDirect("big", Integer.MAX_VALUE - 10);
    hk.addDirect("big", 50L);
    assertThat(hk.probeSketch(Hashes.mix64("big"))).isEqualTo(Integer.MAX_VALUE);

    HeavyKeeper rotated = new HeavyKeeper(2, 16, 1, 0.9d, 1, 8, 4, false);
    rotated.fading();
    rotated.addDirect("k", 25L);
    rotated.addDirect("k", 15L);
    assertThat(rotated.probeSketch(Hashes.mix64("k"))).isEqualTo(40L);
  }

  @Test
  void decayCollisionSlotAppliesBresenhamCarryAndPreservesOtherRowMax() {
    double decay = 0.9d;
    RandomGenerator rng = doubleSequence(0.1d, 0.1d, 0.1d, 0.9d);
    HeavyKeeper hk = new HeavyKeeper(4, 1, 1, decay, 1, 8, 4, false, () -> rng);

    hk.addDirect("occ", 5L);
    hk.fading();
    hk.addDirect("occ", 5L);
    assertThat(hk.addDirect("col", 10L).isHotKey()).isFalse();

    long occHash = Hashes.mix64("occ");
    assertThat(hk.probeSketch(occHash)).isEqualTo(7L);
    hk.fading();
    assertThat(hk.probeSketch(occHash)).isEqualTo(7L);
    hk.fading();
    assertThat(hk.probeSketch(occHash)).isEqualTo(7L);
    hk.fading();
    assertThat(hk.probeSketch(occHash)).isEqualTo(3L);
    hk.fading();
    assertThat(hk.probeSketch(occHash)).isZero();

    String occ = "row-occ";
    String col = findKeyWithRowRelation(occ, 4, true, false);
    HeavyKeeper multi = new HeavyKeeper(4, 4, 3, 1.0d, 1, 8, 4, false);
    multi.addDirect(occ, 20L);
    assertThat(multi.addDirect(col, 40L).isHotKey()).isTrue();
    assertThat(multi.probeSketch(Hashes.mix64(occ))).isEqualTo(20L);

    String occ2 = "max-occ";
    String col2 = findKeyWithRowRelation(occ2, 4, false, true);
    RandomGenerator partial = doubleSequence(0.1d, 0.9d);
    HeavyKeeper keepMax = new HeavyKeeper(4, 4, 2, 0.9d, 1, 8, 4, false, () -> partial);
    keepMax.addDirect(occ2, 10L);
    AddResult colResult = keepMax.addDirect(col2, 10L);
    assertThat(colResult.isHotKey()).isTrue();
    assertThat(memberCount(keepMax, col2)).isEqualTo(10L);
  }

  @Test
  void decayProbabilityAboveLookupTableRespectsCutoff() {
    RandomGenerator alwaysHit = doubleSequence(0.0d);
    HeavyKeeper active = new HeavyKeeper(2, 1, 1, 0.995d, 1, 8, 4, false, () -> alwaysHit);
    active.addDirect("occ", 300L);
    active.addDirect("col", 5L);
    assertThat(active.probeSketch(Hashes.mix64("occ"))).isEqualTo(295L);

    HeavyKeeper clamped = new HeavyKeeper(2, 1, 1, 0.9d, 1, 8, 4, false, () -> alwaysHit);
    clamped.addDirect("occ", 300L);
    clamped.addDirect("col", 5L);
    assertThat(clamped.probeSketch(Hashes.mix64("occ"))).isEqualTo(300L);
  }

  @Test
  void sampleBinomialExercisesComplementDirectNormalAndPoissonBranches() {
    RandomGenerator complementRng = doubleSequence(0.1d, 0.1d, 0.1d, 0.9d);
    HeavyKeeper complement = new HeavyKeeper(2, 1, 1, 0.95d, 1, 8, 4, false, () -> complementRng);
    complement.addDirect("occ", 5L);
    complement.addDirect("col", 5L);
    assertThat(complement.probeSketch(Hashes.mix64("occ"))).isEqualTo(3L);

    double[] directSeq = new double[64];
    for (int i = 0; i < 64; i++) {
      directSeq[i] = i < 10 ? 0.1d : 0.9d;
    }
    HeavyKeeper direct = new HeavyKeeper(2, 1, 1, 0.986d, 1, 8, 4, false, () -> doubleSequence(directSeq));
    direct.addDirect("occ", 100L);
    direct.addDirect("col", 64L);
    assertThat(direct.probeSketch(Hashes.mix64("occ"))).isEqualTo(90L);

    double normalDecay = 0.99654d;
    double np = 100.0d * Math.pow(normalDecay, 200.0d);
    double npq = np * (1.0d - Math.pow(normalDecay, 200.0d));
    long expectedNormal = Math.round(np + Math.sqrt(npq) * 2.0d);
    HeavyKeeper normal = new HeavyKeeper(2, 1, 1, normalDecay, 1, 8, 4, false, () -> fixedGaussian(2.0d));
    normal.addDirect("occ", 200L);
    normal.addDirect("col", 100L);
    assertThat(normal.probeSketch(Hashes.mix64("occ"))).isEqualTo(200L - expectedNormal);

    HeavyKeeper clampedLow = new HeavyKeeper(2, 1, 1, normalDecay, 1, 8, 4, false, () -> fixedGaussian(-100.0d));
    clampedLow.addDirect("occ", 200L);
    clampedLow.addDirect("col", 100L);
    assertThat(clampedLow.probeSketch(Hashes.mix64("occ"))).isEqualTo(200L);

    RandomGenerator poissonRng = doubleSequence(0.5d);
    HeavyKeeper poisson = new HeavyKeeper(2, 1, 1, 0.9616d, 1, 8, 4, false, () -> poissonRng);
    poisson.addDirect("occ", 100L);
    poisson.addDirect("col", 100L);
    assertThat(poisson.probeSketch(Hashes.mix64("occ"))).isEqualTo(98L);
  }

  @Test
  void admissionListenerNotifiesOnceDetachesAndIsolatesFailures() {
    List<String> admitted = new ArrayList<>();
    HeavyKeeper hk = new HeavyKeeper(4, 64, 2, 0.9d, 5, 8, 4, false);
    hk.setAdmissionListener(admitted::add);

    hk.addDirect("a", 10L);
    hk.addDirect("a", 10L);
    assertThat(admitted).containsExactly("a");

    hk.setAdmissionListener(null);
    hk.addDirect("b", 10L);
    assertThat(admitted).containsExactly("a");

    hk.setAdmissionListener(key -> {
      throw new IllegalStateException("boom");
    });
    assertThat(hk.addDirect("c", 10L).isHotKey()).isTrue();
    assertThat(hk.contains("c")).isTrue();
  }

  @Test
  void offerExpelledRateLimitsOverflowWarningsAt1024() {
    String thread = Thread.currentThread().getName();
    Logger logger = (Logger) LoggerFactory.getLogger(HeavyKeeper.class);
    ListAppender<ILoggingEvent> appender = threadAppender(thread);
    logger.addAppender(appender);
    try {
      HeavyKeeper hk = new HeavyKeeper(1, 4096, 2, 0.9d, 1, 1, 4, false);
      hk.expelled().offer(new Item("dummy", 1L));
      hk.addDirect("k0", 1L);
      int evictions = 0;
      long delta = 2L;
      for (int i = 1; evictions < 1025; i++) {
        if (hk.addDirect("k" + i, delta).expelledKey() != null) {
          evictions++;
          delta++;
        }
      }

      List<String> warnings = appender.list
        .stream()
        .filter(event -> event.getThreadName().equals(thread) && event.getLevel() == Level.WARN)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
      assertThat(warnings).hasSize(2);
      assertThat(warnings.get(0)).contains("Failed to offer").doesNotContain("suppressed");
      assertThat(warnings.get(1)).contains("1023 suppressed since last log");
    } finally {
      logger.detachAppender(appender);
    }
  }

  @Test
  void raiseCountAppliesDeadbandAboveFloorAndUpdatesEagerlyNearFloor() {
    HeavyKeeper hk = new HeavyKeeper(2, 1024, 4, 0.9d, 10, 8, 4, false);
    hk.addDirect("low", 500L);
    hk.addDirect("high", 1_000L);

    hk.addDirect("high", 30L);
    assertThat(memberCount(hk, "high")).isEqualTo(1_000L);
    hk.addDirect("high", 1L);
    assertThat(memberCount(hk, "high")).isEqualTo(1_031L);

    HeavyKeeper nearFloor = new HeavyKeeper(2, 1024, 4, 0.9d, 10, 8, 4, false);
    nearFloor.addDirect("low", 50L);
    nearFloor.addDirect("near", 66L);
    nearFloor.addDirect("near", 1L);
    assertThat(memberCount(nearFloor, "near")).isEqualTo(67L);
  }

  @Test
  void evictionTieBreakRunnerUpFloorAndDecayFloorRefreshAreDeterministic() {
    HeavyKeeper tieReverse = new HeavyKeeper(2, 1024, 4, 0.9d, 1, 8, 4, false);
    tieReverse.addDirect("b", 50L);
    tieReverse.addDirect("a", 50L);
    assertThat(tieReverse.addDirect("c", 50L).isHotKey()).isFalse();
    assertThat(tieReverse.addDirect("c", 51L).expelledKey()).isEqualTo("a");

    HeavyKeeper runnerUp = new HeavyKeeper(3, 1024, 4, 0.9d, 1, 8, 4, false);
    runnerUp.addDirect("k1", 10L);
    runnerUp.addDirect("k2", 30L);
    runnerUp.addDirect("k3", 20L);
    assertThat(runnerUp.addDirect("k4", 25L).expelledKey()).isEqualTo("k1");
    assertThat(runnerUp.addDirect("k5", 20L).isHotKey()).isFalse();
    assertThat(runnerUp.addDirect("k6", 21L).expelledKey()).isEqualTo("k3");

    HeavyKeeper fullFade = new HeavyKeeper(2, 1024, 4, 0.9d, 1, 8, 4, false);
    fullFade.addDirect("x", 100L);
    fullFade.addDirect("y", 200L);
    fullFade.fading();
    assertThat(fullFade.addDirect("z", 100L).isHotKey()).isFalse();
    assertThat(fullFade.addDirect("w", 101L).expelledKey()).isEqualTo("x");
  }

  @Test
  void staleMemberReadmitsAndExpelBelowCountRaiseSurvivesDecay() {
    HeavyKeeper hk = new HeavyKeeper(4, 1024, 4, 1.0d, 10, 8, 4, false);
    hk.addDirect("edge", 5L);
    hk.fading();
    hk.addDirect("edge", 7L);
    assertThat(hk.contains("edge")).isTrue();

    hk.fading();
    hk.fading();
    hk.fading();
    assertThat(hk.contains("edge")).isFalse();

    assertThat(hk.addDirect("edge", 5L).isHotKey()).isTrue();
    assertThat(memberCount(hk, "edge")).isEqualTo(12L);
  }

  @Test
  void raisedWeakestMemberSurvivesEvictionAndCorrelatedRowCollisionDivergesCleanly() {
    HeavyKeeper victim = new HeavyKeeper(2, 1024, 4, 1.0d, 1, 8, 4, false);
    victim.addDirect("a", 10L);
    victim.addDirect("b", 15L);
    victim.addDirect("a", 20L);
    assertThat(victim.addDirect("c", 20L).expelledKey()).isEqualTo("b");
    assertThat(victim.contains("a")).isTrue();
    assertThat(victim.contains("c")).isTrue();

    String anchor = "corr-anchor";
    String colliding = findKeyWithRowRelation(anchor, 4, true, false);
    HeavyKeeper correlated = new HeavyKeeper(2, 4, 2, 1.0d, 1, 8, 4, false);
    correlated.addDirect(anchor, 50L);
    assertThat(correlated.addDirect(colliding, 20L).isHotKey()).isTrue();
    assertThat(memberCount(correlated, colliding)).isEqualTo(20L);
    assertThat(memberCount(correlated, anchor)).isEqualTo(50L);
  }

  private static String findKeyWithRowRelation(String target, int width, boolean matchRow0, boolean matchRow1) {
    long targetHash = Hashes.mix64(target);
    int targetR0 = (int) targetHash & (width - 1);
    int targetR1 = (int) Hashes.mix64(targetHash + 0x9e3779b97f4a7c15L) & (width - 1);
    for (int i = 0; i < 10_000; i++) {
      String candidate = "cand-" + i;
      long h = Hashes.mix64(candidate);
      boolean r0 = ((int) h & (width - 1)) == targetR0;
      boolean r1 = ((int) Hashes.mix64(h + 0x9e3779b97f4a7c15L) & (width - 1)) == targetR1;
      if (r0 == matchRow0 && r1 == matchRow1) {
        return candidate;
      }
    }
    throw new AssertionError("No candidate key matched requested row relation");
  }
}
