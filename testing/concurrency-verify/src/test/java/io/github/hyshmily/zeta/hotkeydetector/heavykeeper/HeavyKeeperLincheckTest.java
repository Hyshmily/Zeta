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

import io.github.hyshmily.zeta.testkit.junit.ZetaConcurrencyTest;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.jetbrains.lincheck.datastructures.IntGen;
import org.jetbrains.lincheck.datastructures.Operation;
import org.jetbrains.lincheck.datastructures.Param;
import org.jetbrains.lincheck.datastructures.StressOptions;
import org.jetbrains.lincheck.datastructures.Validate;
import org.junit.jupiter.api.Test;

/**
 * Verifies non-tearing and count-monotonicity invariants of {@link HeavyKeeper} under contention
 * without asserting strict linearizability.
 */
@ZetaConcurrencyTest
public class HeavyKeeperLincheckTest {

  private static final int CAPACITY_K = 4;
  private static final int MIN_COUNT = 1;
  private static final String[] KEYS = { "k0", "k1", "k2", "k3", "k4" };

  @Test
  void nonTearingAndMonotonicTotalWithoutFading() {
    new StressOptions()
      .actorsBefore(1)
      .threads(3)
      .actorsPerThread(3)
      .actorsAfter(1)
      .iterations(30)
      .invocationsPerIteration(300)
      .check(SteadyScenario.class);
  }

  @Test
  void nonTearingSnapshotsWithConcurrentFading() {
    new StressOptions()
      .actorsBefore(1)
      .threads(3)
      .actorsPerThread(3)
      .actorsAfter(1)
      .iterations(30)
      .invocationsPerIteration(300)
      .check(FadingScenario.class);
  }

  private static void verifySnapshot(List<Item> items, int limit, long upperBoundTotal) {
    assertThat(items).hasSizeLessThanOrEqualTo(limit);
    Item previous = null;
    for (Item item : items) {
      assertThat(item).isNotNull();
      assertThat(item.key()).isNotNull();
      assertThat(item.count()).isBetween((long) MIN_COUNT, upperBoundTotal);
      if (previous != null) {
        int cmp = Long.compare(previous.count(), item.count());
        assertThat(cmp > 0 || (cmp == 0 && previous.key().compareTo(item.key()) < 0)).isTrue();
      }
      previous = item;
    }
  }

  /** No fading: total is strictly non-decreasing and converges exactly to the sum of adds. */
  public static class SteadyScenario {

    private final HeavyKeeper keeper = new HeavyKeeper(CAPACITY_K, 64, 4, 0.9, MIN_COUNT, 32, 2, true);
    private final AtomicLong expectedTotal = new AtomicLong();
    private final ThreadLocal<Long> lastTotal = ThreadLocal.withInitial(() -> 0L);

    @Operation
    public void add(
      @Param(gen = IntGen.class, conf = "0:4") int keyIndex,
      @Param(gen = IntGen.class, conf = "1:3") int delta
    ) {
      expectedTotal.addAndGet(delta);
      AddResult result = keeper.addDirect(KEYS[keyIndex], delta);
      assertThat(result).isNotNull();
      assertThat(result.currentKey()).isNotNull();
    }

    @Operation
    public void observeTotal() {
      long current = keeper.total();
      long previous = lastTotal.get();
      assertThat(current).isGreaterThanOrEqualTo(previous);
      lastTotal.set(current);
    }

    @Operation
    public void observeTopN(@Param(gen = IntGen.class, conf = "1:4") int limit) {
      List<Item> items = keeper.listTopN(limit);
      long totalAfter = expectedTotal.get();
      verifySnapshot(items, limit, totalAfter);
      assertThat(keeper.estimatedSize()).isLessThanOrEqualTo(CAPACITY_K);
    }

    @Validate
    public void validate() {
      long expected = expectedTotal.get();
      assertThat(keeper.total()).isEqualTo(expected);
      assertThat(keeper.estimatedSize()).isLessThanOrEqualTo(CAPACITY_K);
      verifySnapshot(keeper.list(), CAPACITY_K, expected);
    }
  }

  /** Concurrent fading: snapshots stay sorted and never expose detached or negative counts. */
  public static class FadingScenario {

    private final HeavyKeeper keeper = new HeavyKeeper(CAPACITY_K, 64, 4, 0.9, MIN_COUNT, 32, 2, true);
    private final AtomicLong addedTotal = new AtomicLong();

    @Operation
    public void add(
      @Param(gen = IntGen.class, conf = "0:4") int keyIndex,
      @Param(gen = IntGen.class, conf = "1:3") int delta
    ) {
      addedTotal.addAndGet(delta);
      AddResult result = keeper.addDirect(KEYS[keyIndex], delta);
      assertThat(result).isNotNull();
      assertThat(result.currentKey()).isNotNull();
    }

    @Operation
    public void fade() {
      keeper.fading();
    }

    @Operation
    public void observeList() {
      long total = keeper.total();
      assertThat(total).isGreaterThanOrEqualTo(0L);
      assertThat(keeper.estimatedSize()).isLessThanOrEqualTo(CAPACITY_K);
      verifySnapshot(keeper.list(), CAPACITY_K, addedTotal.get());
    }

    @Validate
    public void validate() {
      long total = keeper.total();
      assertThat(total).isBetween(0L, addedTotal.get());
      assertThat(keeper.estimatedSize()).isLessThanOrEqualTo(CAPACITY_K);
      verifySnapshot(keeper.list(), CAPACITY_K, addedTotal.get());
    }
  }
}
