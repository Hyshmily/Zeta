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
import static io.github.hyshmily.zeta.counter.WaveCounters.countKeys;
import static io.github.hyshmily.zeta.counter.WaveCounters.flatSnapshot;
import static io.github.hyshmily.zeta.counter.WaveCounters.isBeaconMember;
import static io.github.hyshmily.zeta.counter.WaveCounters.newCounter;
import static io.github.hyshmily.zeta.counter.WaveCounters.runPass;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.counter.WaveCounter.PromotionPass;
import io.github.hyshmily.zeta.testkit.junit.WithSeededRandom;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link WaveCounter} exact kth-shortcut selection, scan-array shrinking, and boundary promotion. */
@ZetaContractTest
@WithSeededRandom
class WaveCounterKthAndScanTest {

  private static final int HOT_LIMIT = 1_024;
  private static final int INITIAL = 1_024;
  private static final int FLOOR = 10;
  private static final long WINDOW_MS = 500L;

  private WaveCounter counter;

  @BeforeEach
  void setUp(VirtualClock clock) {
    counter = newCounter(ignored -> {}, clock.nanos());
  }

  @AfterEach
  void tearDown() {
    counter.destroy();
  }

  private void assertAllAtInitial() {
    assertThat(counter.candidateIdx).hasSize(INITIAL);
    assertThat(counter.aboveKthIdx).hasSize(INITIAL);
    assertThat(counter.splitIdx).hasSize(INITIAL);
    assertThat(counter.splitHashes).hasSize(INITIAL);
    assertThat(counter.selectValues).hasSize(INITIAL);
  }

  private static void assertSamePassOutputs(long[] ref, PromotionPass actual, String label) {
    assertThat(actual.boundary)
      .as(label + ": boundary")
      .isEqualTo(ref[0]);
    assertThat(actual.threshold)
      .as(label + ": threshold")
      .isEqualTo(ref[1]);
    assertThat(actual.overflow ? 1L : 0L)
      .as(label + ": overflow")
      .isEqualTo(ref[2]);
    assertThat(actual.blockedKeys)
      .as(label + ": blockedKeys")
      .isEqualTo((int) ref[3]);
    assertThat(actual.above)
      .as(label + ": above")
      .isEqualTo(ref[4]);
    assertThat(actual.boundaryBucket)
      .as(label + ": boundaryBucket")
      .isEqualTo((int) ref[5]);
  }

  private static long[] capture(PromotionPass pass) {
    return new long[] {
      pass.boundary,
      pass.threshold,
      pass.overflow ? 1L : 0L,
      pass.blockedKeys,
      pass.above,
      pass.boundaryBucket,
    };
  }

  private boolean allMembers(String prefix, int n) {
    for (int i = 0; i < n; i++) {
      if (!isBeaconMember(counter, prefix + i)) {
        return false;
      }
    }
    return true;
  }

  private int memberCount(String prefix, int n) {
    int count = 0;
    for (int i = 0; i < n; i++) {
      if (isBeaconMember(counter, prefix + i)) {
        count++;
      }
    }
    return count;
  }

  // ---------------- kth-shortcut parity ----------------

  @Test
  void shortcutMatchesReferenceOnRandomSnapshots(RandomGenerator rng) {
    long seed = -1L;
    int fired = 0;
    for (int t = 0; t < 200; t++) {
      Map<String, Long> snapshot = randomSnapshot(rng);
      counter.lastKth = seed;
      PromotionPass shortcut = runPass(counter, snapshot, FLOOR, WINDOW_MS);
      long[] shortcutOut = capture(shortcut);
      if (shortcut.aboveKthSize >= HOT_LIMIT) {
        fired++;
      }
      counter.lastKth = -1L;
      PromotionPass reference = runPass(counter, snapshot, FLOOR, WINDOW_MS);
      assertSamePassOutputs(shortcutOut, reference, "tide " + t);
      assertThat(reference.boundary).isEqualTo(trueKth(snapshot, HOT_LIMIT));
      seed = reference.boundary;
    }
    assertThat(fired).isPositive();
  }

  @Test
  void flatFitsMultiBucketTieBandAndFloorDominanceMatchReference() {
    Map<String, Long> flat = flatSnapshot(3_000, 25);
    counter.lastKth = -1L;
    PromotionPass first = runPass(counter, flat, FLOOR, WINDOW_MS);
    assertThat(first.aboveKthSize).isZero();
    assertThat(first.boundary).isEqualTo(25L);
    assertThat(counter.lastKth).isEqualTo(25L);
    long[] flatRef = capture(first);

    PromotionPass second = runPass(counter, flat, FLOOR, WINDOW_MS);
    assertThat(second.aboveKthSize).isEqualTo(3_000);
    assertThat(second.overflow).isTrue();
    assertSamePassOutputs(flatRef, second, "flat 3000@25");

    // Fits corner.
    Map<String, Long> fits = new HashMap<>();
    for (int i = 0; i < 900; i++) {
      fits.put("a" + i, 1_000L);
    }
    for (int i = 0; i < 124; i++) {
      fits.put("b" + i, 16L);
    }
    for (int i = 0; i < 5_000; i++) {
      fits.put("c" + i, 8L);
    }
    counter.lastKth = 16L;
    PromotionPass fitsSc = runPass(counter, fits, FLOOR, WINDOW_MS);
    long[] fitsScOut = capture(fitsSc);
    assertThat(fitsSc.aboveKthSize).isEqualTo(1_024);
    counter.lastKth = -1L;
    assertSamePassOutputs(fitsScOut, runPass(counter, fits, FLOOR, WINDOW_MS), "fits corner");

    // Multi-bucket overflow.
    Map<String, Long> multi = new HashMap<>();
    for (int i = 0; i < 900; i++) {
      multi.put("hi" + i, 1_000L);
    }
    for (int i = 0; i < 200; i++) {
      multi.put("mid" + i, 50L);
    }
    for (int i = 0; i < 5_000; i++) {
      multi.put("lo" + i, 25L);
    }
    counter.lastKth = 50L;
    PromotionPass multiSc = runPass(counter, multi, FLOOR, WINDOW_MS);
    long[] multiOut = capture(multiSc);
    assertThat(multiSc.aboveKthSize).isGreaterThanOrEqualTo(HOT_LIMIT);
    assertThat(multiSc.boundary).isEqualTo(50L);
    counter.lastKth = -1L;
    assertSamePassOutputs(multiOut, runPass(counter, multi, FLOOR, WINDOW_MS), "multi-bucket");

    // Tie band + floor dominance.
    Map<String, Long> tie = new HashMap<>();
    for (int i = 0; i < 500; i++) {
      tie.put("a" + i, 32L);
    }
    for (int i = 0; i < 600; i++) {
      tie.put("b" + i, 16L);
    }
    counter.lastKth = 16L;
    PromotionPass tieSc = runPass(counter, tie, 20, WINDOW_MS);
    long[] tieOut = capture(tieSc);
    assertThat(tieSc.threshold).isEqualTo(20L);
    assertThat(tieSc.blockedKeys).isEqualTo(600);
    counter.lastKth = -1L;
    assertSamePassOutputs(tieOut, runPass(counter, tie, 20, WINDOW_MS), "floor dominance");
  }

  @Test
  void staleSeedsStayExactOrFallBack() {
    Map<String, Long> snapshot = flatSnapshot(3_000, 100);
    counter.lastKth = 2L;
    PromotionPass wide = runPass(counter, snapshot, FLOOR, WINDOW_MS);
    long[] wideOut = capture(wide);
    assertThat(wide.aboveKthSize).isEqualTo(3_000);
    assertThat(wide.boundary).isEqualTo(100L);

    counter.lastKth = 1L;
    PromotionPass trivial = runPass(counter, snapshot, FLOOR, WINDOW_MS);
    long[] trivialOut = capture(trivial);
    assertThat(trivial.aboveKthSize).isZero();

    counter.lastKth = 1_000L;
    PromotionPass narrow = runPass(counter, snapshot, FLOOR, WINDOW_MS);
    long[] narrowOut = capture(narrow);
    assertThat(narrow.aboveKthSize).isZero();

    counter.lastKth = -1L;
    PromotionPass ref = runPass(counter, snapshot, FLOOR, WINDOW_MS);
    assertSamePassOutputs(wideOut, ref, "wide seed");
    assertSamePassOutputs(trivialOut, ref, "trivial seed");
    assertSamePassOutputs(narrowOut, ref, "narrow seed");
  }

  // ---------------- scan array shrink ----------------

  @Test
  void scanArraysGrowShrinkAfterSpikeRespectHysteresisAndHoldFloor() {
    Map<String, Long> spike = flatSnapshot(20_000, 25);
    counter.lastKth = -1L;
    assertThat(runPass(counter, spike, FLOOR, WINDOW_MS).boundary).isEqualTo(25L);
    assertThat(counter.candidateIdx).hasSize(32_768);
    assertThat(counter.selectValues).hasSize(20_000);
    assertThat(counter.splitIdx).hasSize(20_000);
    assertThat(counter.splitHashes).hasSize(20_000);

    counter.lastKth = 25L;
    assertThat(runPass(counter, spike, FLOOR, WINDOW_MS).overflow).isTrue();
    assertThat(counter.aboveKthIdx).hasSize(32_768);

    assertThat(runPass(counter, flatSnapshot(100, 25), FLOOR, WINDOW_MS).boundary).isEqualTo(25L);
    assertAllAtInitial();

    counter.lastKth = -1L;
    assertThat(runPass(counter, flatSnapshot(8_192, 25), FLOOR, WINDOW_MS).boundary).isEqualTo(25L);
    assertThat(counter.candidateIdx).hasSize(8_192);
    counter.lastKth = -1L;
    assertThat(runPass(counter, flatSnapshot(4_096, 25), FLOOR, WINDOW_MS).boundary).isEqualTo(25L);
    assertThat(counter.candidateIdx).hasSize(8_192);
    assertThat(counter.aboveKthIdx).hasSize(INITIAL);
    assertThat(counter.splitIdx).hasSize(8_192);
    assertThat(counter.splitHashes).hasSize(8_192);
    assertThat(counter.selectValues).hasSize(8_192);
  }

  @Test
  void smallSteadyStateNeverResizesScanArrays() {
    counter.lastKth = -1L;
    assertThat(runPass(counter, flatSnapshot(500, 25), FLOOR, WINDOW_MS).boundary).isEqualTo(25L);
    assertAllAtInitial();
    counter.lastKth = 25L;
    assertThat(runPass(counter, flatSnapshot(500, 25), FLOOR, WINDOW_MS).boundary).isEqualTo(25L);
    assertAllAtInitial();
  }

  // ---------------- density boundary promotion ----------------

  @Test
  void refinementExcludesKeysBelowBoundaryAndPreservesIncumbentStability() {
    countKeys(counter, "hi-", 500, 30);
    countKeys(counter, "mid-", 524, 25);
    countKeys(counter, "lo-", 1_000, 20);
    counter.tide();

    assertThat(allMembers("hi-", 500)).isTrue();
    assertThat(allMembers("mid-", 524)).isTrue();
    assertThat(memberCount("lo-", 1_000)).isLessThanOrEqualTo(20);
    assertThat(activeBeaconSize(counter)).isLessThanOrEqualTo(HOT_LIMIT);

    // Flat distribution stability across scan tides.
    WaveCounter flat = newCounter(ignored -> {}, 2_000_000L);
    try {
      countKeys(flat, "k-", 3_000, 25);
      flat.tide();
      Set<String> afterTide1 = new HashSet<>();
      for (int i = 0; i < 3_000; i++) {
        String key = "k-" + i;
        if (isBeaconMember(flat, key)) {
          afterTide1.add(key);
        }
      }
      for (int t = 2; t <= 5; t++) {
        countKeys(flat, "k-", 3_000, 25);
        flat.tide();
        Set<String> after = new HashSet<>();
        for (int i = 0; i < 3_000; i++) {
          String key = "k-" + i;
          if (isBeaconMember(flat, key)) {
            after.add(key);
          }
        }
        assertThat(after).isEqualTo(afterTide1);
      }
    } finally {
      flat.destroy();
    }
  }

  @Test
  void fallenIncumbentsYieldSlotsAndNonOverflowHonorsCapacity() {
    countKeys(counter, "old-", 500, 30);
    countKeys(counter, "old2-", 524, 25);
    counter.tide();
    for (int t = 2; t <= 5; t++) {
      countKeys(counter, "old-", 500, 20);
      countKeys(counter, "old2-", 524, 20);
      countKeys(counter, "new-", 500, 30);
      countKeys(counter, "new2-", 600, 25);
      counter.tide();
    }
    assertThat(memberCount("old-", 500)).isLessThanOrEqualTo(10);
    assertThat(memberCount("old2-", 524)).isLessThanOrEqualTo(12);
    assertThat(allMembers("new-", 500)).isTrue();
    assertThat(memberCount("new2-", 600)).isBetween(524, 600);
    assertThat(activeBeaconSize(counter)).isLessThanOrEqualTo(HOT_LIMIT);

    WaveCounter cap = newCounter(ignored -> {}, 3_000_000L);
    try {
      countKeys(cap, "inc-", 900, 30);
      cap.tide();
      countKeys(cap, "new-", 1_024, 40);
      countKeys(cap, "inc-", 900, 1);
      cap.tide();
      assertThat(activeBeaconSize(cap)).isLessThanOrEqualTo(HOT_LIMIT);
    } finally {
      cap.destroy();
    }
  }

  @Test
  void nonOverflowSkewedAndFloorDominanceStayBounded() {
    countKeys(counter, "a-", 300, 1_000);
    countKeys(counter, "b-", 724, 600);
    countKeys(counter, "noise-", 2_000, 10);
    counter.tide();
    assertThat(allMembers("a-", 300)).isTrue();
    assertThat(allMembers("b-", 724)).isTrue();
    assertThat(memberCount("noise-", 2_000)).isLessThanOrEqualTo(40);
    assertThat(activeBeaconSize(counter)).isLessThanOrEqualTo(HOT_LIMIT);

    WaveCounter dom = newCounter(ignored -> {}, 4_000_000L);
    try {
      countKeys(dom, "f-", 1_100, 12);
      dom.tide();
      assertThat(activeBeaconSize(dom)).isPositive().isLessThanOrEqualTo(HOT_LIMIT);
    } finally {
      dom.destroy();
    }
  }

  private static Map<String, Long> randomSnapshot(RandomGenerator rng) {
    int keys = 512 + rng.nextInt(3_000);
    Map<String, Long> map = new HashMap<>(keys * 2);
    for (int i = 0; i < keys; i++) {
      long value = switch (rng.nextInt(4)) {
        case 0 -> 1 + rng.nextInt(9);
        case 1 -> 16 + rng.nextInt(48);
        case 2 -> 1L << rng.nextInt(14);
        default -> 1 + rng.nextInt(2_000);
      };
      map.put("r" + i, value);
    }
    return map;
  }

  private static long trueKth(Map<String, Long> snapshot, int k) {
    long[] values = snapshot
      .values()
      .stream()
      .filter(v -> v > 0L)
      .mapToLong(Long::longValue)
      .sorted()
      .toArray();
    return values.length == 0 ? 0L : values[Math.max(0, values.length - k)];
  }
}
