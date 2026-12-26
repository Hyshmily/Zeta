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
package io.github.hyshmily.zeta.hotkeydetector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.AddResult;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.testkit.contract.TopKContract;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Counting, ordering, collision, saturation, and fading invariants for {@link HeavyKeeper}. */
@ZetaUnitTest
class HeavyKeeperCountingAndDecayTest implements TopKContract {

  private static final int TOP_K = 3;
  private static final int WIDTH = 1_000;
  private static final int DEPTH = 4;
  private static final int MIN_COUNT = 5;
  private static final double DECAY = 0.9;

  private HeavyKeeper keeper;

  @BeforeEach
  void setUp() {
    keeper = new HeavyKeeper(TOP_K, WIDTH, DEPTH, DECAY, MIN_COUNT, 10_000, 3, false);
  }

  @Override
  public TopK createTopK(int k, int minCount) {
    return new HeavyKeeper(k, WIDTH, DEPTH, DECAY, minCount, 10_000, 3, false);
  }

  private static long memberCount(HeavyKeeper hk, String key) {
    return hk
      .list()
      .stream()
      .filter(i -> i.key().equals(key))
      .mapToLong(Item::count)
      .findFirst()
      .orElse(0L);
  }

  @Test
  void addDirectTracksSingleAccumulatedEmptyLongAndSpecialKeys() {
    AddResult single = keeper.addDirect("key1", 10);
    assertThat(single.isHotKey()).isTrue();
    assertThat(single.currentKey()).isEqualTo("key1");
    assertThat(single.expelledKey()).isNull();

    AddResult empty = keeper.addDirect("", 10);
    assertThat(empty.isHotKey()).isTrue();
    assertThat(empty.currentKey()).isEmpty();

    String longKey = "a".repeat(10_000);
    assertThat(keeper.addDirect(longKey, 50).isHotKey()).isTrue();
    assertThat(keeper.contains(longKey)).isTrue();

    HeavyKeeper unicode = new HeavyKeeper(TOP_K, WIDTH, DEPTH, DECAY, MIN_COUNT, 10_000, 3, false);
    unicode.addDirect("\uD83D\uDD25", 50);
    unicode.addDirect("\u952E", 50);
    unicode.addDirect("\u043A\u043B\u044E\u0447", 50);
    assertThat(unicode.contains("\uD83D\uDD25")).isTrue();
    assertThat(unicode.contains("\u952E")).isTrue();
    assertThat(unicode.contains("\u043A\u043B\u044E\u0447")).isTrue();
  }

  @Test
  void addDirectRespectsMinCountAndIgnoresNonPositiveIncrements() {
    HeavyKeeper strict = new HeavyKeeper(TOP_K, WIDTH, DEPTH, DECAY, 100, 10_000, 3, false);
    assertThat(strict.addDirect("lowFreqKey", 1).isHotKey()).isFalse();
    assertThat(strict.contains("lowFreqKey")).isFalse();

    assertThat(keeper.addDirect("key1", 0).isHotKey()).isFalse();
    assertThat(keeper.total()).isZero();

    keeper.addDirect("key1", 10);
    long totalBefore = keeper.total();
    long countBefore = memberCount(keeper, "key1");
    assertThat(keeper.addDirect("key1", 0).isHotKey()).isFalse();
    assertThat(keeper.total()).isEqualTo(totalBefore);
    assertThat(memberCount(keeper, "key1")).isEqualTo(countBefore);

    assertThat(keeper.addDirect("cold", -5).isHotKey()).isFalse();
    assertThat(keeper.contains("cold")).isFalse();
    assertThat(keeper.total()).isEqualTo(totalBefore);
  }

  @Test
  void listAndListTopNOrderAndBoundResults() {
    assertThat(keeper.listTopN(5)).isEmpty();
    assertThat(keeper.contains("")).isFalse();
    assertThat(keeper.contains("unknown")).isFalse();

    keeper.addDirect("a", 50);
    keeper.addDirect("b", 50);
    keeper.addDirect("c", 500);
    List<Item> items = keeper.list();
    assertThat(items).hasSize(3);
    for (int i = 1; i < items.size(); i++) {
      assertThat(items.get(i - 1).count()).isGreaterThanOrEqualTo(items.get(i).count());
    }
    assertThat(keeper.listTopN(0)).isEmpty();
    assertThat(keeper.listTopN(2)).hasSize(2);
    assertThat(keeper.listTopN(100)).hasSize(3);
    assertThatThrownBy(() -> keeper.listTopN(-1)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void totalAndIngestBatchAccumulatePositiveDeltasAndSaturateAtIntMax() {
    keeper.addDirect("k1", 10);
    keeper.addDirect("k2", 20);
    keeper.addDirect("k1", 30);
    assertThat(keeper.total()).isEqualTo(60L);

    HeavyKeeper batchKeeper = new HeavyKeeper(3, 100, 4, 0.9, 5, 100, 3, false);
    Map<String, Long> map = new HashMap<>();
    map.put("a", 3L);
    map.put("b", 7L);
    map.put("c", 0L);
    map.put("d", -4L);
    map.put("e", null);
    batchKeeper.ingestBatch(map);
    assertThat(batchKeeper.total()).isEqualTo(10L);

    HeavyKeeper clamped = new HeavyKeeper(3, WIDTH, DEPTH, DECAY, MIN_COUNT, 10_000, 3, false);
    clamped.addDirect("big", Long.MAX_VALUE);
    assertThat(clamped.listTopN(1).get(0).count()).isEqualTo(Integer.MAX_VALUE);

    clamped.addDirect("big", 1_000_000);
    for (int i = 0; i < 50; i++) {
      clamped.addDirect("big", 100_000_000);
    }
    assertThat(clamped.listTopN(1).get(0).count()).isPositive().isLessThanOrEqualTo(Integer.MAX_VALUE);

    HeavyKeeper batchClamped = new HeavyKeeper(3, WIDTH, DEPTH, DECAY, MIN_COUNT, 10_000, 3, false);
    batchClamped.ingestBatch(Map.of("k", Long.MAX_VALUE));
    assertThat(batchClamped.listTopN(1).get(0).count()).isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void fadingReducesTotalAndExpiresAfterFullWindowRotation() {
    keeper.fading();
    assertThat(keeper.list()).isEmpty();
    assertThat(keeper.total()).isZero();

    keeper.addDirect("k1", 100);
    long before = keeper.total();
    for (int i = 0; i < 5; i++) {
      keeper.fading();
    }
    assertThat(keeper.total()).isPositive().isLessThan(before);

    HeavyKeeper low = new HeavyKeeper(TOP_K, WIDTH, DEPTH, DECAY, 1, 10_000, 3, false);
    low.addDirect("k1", 1);
    low.addDirect("k2", 1);
    low.addDirect("k3", 1);
    low.fading();
    low.fading();
    low.fading();
    assertThat(low.list()).hasSize(3);
    low.fading();
    assertThat(low.list()).isEmpty();
    assertThat(low.total()).isZero();
  }

  @Test
  void fadingExpelsBelowMinCountReportsActualCountAndAllowsReAdmission() {
    HeavyKeeper hk = new HeavyKeeper(3, 1, 1, 0.9, 50, 100, 3, false);
    hk.addDirect("fading", 200);
    hk.fading();
    hk.fading();
    hk.fading();
    assertThat(hk.contains("fading")).isTrue();
    hk.fading();
    assertThat(hk.contains("fading")).isFalse();
    assertThat(hk.expelled()).hasSize(1);
    hk.expelled().poll();

    hk.addDirect("fading", 200);
    assertThat(hk.contains("fading")).isTrue();
    assertThat(hk.expelled()).isEmpty();

    HeavyKeeper fallback = new HeavyKeeper(3, 1, 1, 1.0, 50, 100, 3, false);
    fallback.addDirect("fading", 200);
    fallback.addDirect("usurper", 100_000);
    fallback.fading();
    fallback.fading();
    fallback.fading();
    Item expelled = fallback.expelled().poll();
    assertThat(expelled).isNotNull();
    assertThat(expelled.key()).isEqualTo("fading");
    assertThat(expelled.count()).isEqualTo(25L);
  }

  @Test
  void collisionsPreserveOccupantOnPartialDecayAndChargeDisplacedCountOnFullDecay() {
    HeavyKeeper partial = new HeavyKeeper(3, 1, 1, 0.9, 1, 100, 3, false);
    partial.addDirect("occupant", 200);
    assertThat(partial.addDirect("stranger", 5).isHotKey()).isFalse();
    assertThat(partial.contains("stranger")).isFalse();
    assertThat(partial.contains("occupant")).isTrue();

    HeavyKeeper deep = new HeavyKeeper(3, 1, 1, 0.5, 1, 100, 3, false);
    for (int i = 0; i < 300; i++) {
      deep.addDirect("occupant", 1);
    }
    assertThat(deep.addDirect("stranger", 10).isHotKey()).isFalse();
    assertThat(memberCount(deep, "stranger")).isZero();

    HeavyKeeper full = new HeavyKeeper(3, 1, 1, 1.0, 1, 100, 3, false);
    full.addDirect("occupant", 4);
    assertThat(full.addDirect("stranger", 4).isHotKey()).isTrue();
    assertThat(memberCount(full, "stranger")).isEqualTo(1L);

    HeavyKeeper hotSlot = new HeavyKeeper(3, 1, 1, 0.92, 1, 100, 3, false);
    for (int i = 0; i < 1_000; i++) {
      hotSlot.addDirect("hot", 1);
    }
    long before = memberCount(hotSlot, "hot");
    for (int i = 0; i < 10_000; i++) {
      hotSlot.addDirect("cold-" + i, 1);
    }
    assertThat(memberCount(hotSlot, "hot")).isEqualTo(before);
  }

  @Test
  void binomialCollisionBranchesHandleZeroMediumAndLargeIncrements() {
    HeavyKeeper zero = new HeavyKeeper(3, 1, 1, 0.5, 1, 100, 3, false);
    zero.addDirect("key1", 10);
    assertThat(zero.addDirect("key2", 0)).isNotNull();
    assertThat(zero.total()).isEqualTo(10L);

    HeavyKeeper large = new HeavyKeeper(3, 1, 1, 0.9, 1, 100, 3, false);
    large.addDirect("key1", 1);
    assertThat(large.addDirect("key2", 200).isHotKey()).isTrue();
    assertThat(large.total()).isEqualTo(201L);

    HeavyKeeper medium = new HeavyKeeper(3, 1, 1, 0.5, 1, 100, 3, false);
    medium.addDirect("key1", 1);
    assertThat(medium.addDirect("key2", 20).isHotKey()).isTrue();
  }

  @Test
  void multipleRowsIsolateKeysAcrossHashCollisions() {
    HeavyKeeper multiRow = new HeavyKeeper(20, 16, 4, 0.92, 1, 100, 3, false);
    for (int i = 0; i < 20; i++) {
      multiRow.addDirect("heavy-" + i, 500);
    }
    for (int i = 0; i < 200; i++) {
      multiRow.addDirect("cold-" + i, 1);
    }
    assertThat(
      multiRow
        .list()
        .stream()
        .filter(item -> item.key().startsWith("heavy-"))
        .count()
    ).isGreaterThanOrEqualTo(15L);
  }
}
