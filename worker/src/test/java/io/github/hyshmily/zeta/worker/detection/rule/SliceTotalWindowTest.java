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

import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link SliceTotalWindow} span, saturation, late-write drop, and striped updates. */
@ZetaUnitTest
class SliceTotalWindowTest {

  @Test
  void accumulatesSingleSliceAndSlidesAcrossExactInclusiveSpan() {
    WindowGeometry window = WindowGeometry.of(1_024L, 16);
    SliceTotalWindow total = new SliceTotalWindow(window);

    total.record(10L, 4L);
    total.record(10L, 6L);
    assertThat(total.sum(10L)).isEqualTo(10L);

    total.record(26L, 5L);
    assertThat(total.sum(26L)).as("[26 - 16, 26] includes slice 10").isEqualTo(15L);
    assertThat(total.sum(27L)).as("[27 - 16, 27] excludes slice 10").isEqualTo(5L);
    assertThat(total.sumAt(26L * 64L)).isEqualTo(15L);
    assertThat(total.sumAt(27L * 64L)).isEqualTo(5L);
  }

  @Test
  void supportsNegativeSlicesAndNonPowerOfTwoSliceLength() {
    WindowGeometry window = WindowGeometry.of(1_000L, 16);
    SliceTotalWindow total = new SliceTotalWindow(window);

    total.record(-5L, 7L);
    assertThat(total.sum(-5L)).isEqualTo(7L);
    assertThat(total.sum(11L)).isEqualTo(7L);
    assertThat(total.sum(12L)).isZero();
    assertThat(total.sumAt(-5L * window.sliceMs())).isEqualTo(7L);
  }

  @Test
  void dropsLateWritesAndSaturatesPerStripeWithoutOverflow() {
    WindowGeometry window = WindowGeometry.of(1_024L, 16);
    SliceTotalWindow total = new SliceTotalWindow(window);

    total.record(5L, 100L);
    total.record(37L, 12L);
    total.record(5L, 999L);
    assertThat(total.sum(37L)).as("late write for older rotation is dropped").isEqualTo(12L);

    total.record(40L, Integer.MAX_VALUE);
    total.record(40L, 500L);
    assertThat(total.sum(40L))
      .as("slice 37 stays in window alongside saturated slice 40")
      .isEqualTo(Integer.MAX_VALUE + 12L);
    assertThat(total.sum(56L)).as("slice 40 alone saturates at Integer.MAX_VALUE").isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void sumsConcurrentStripedUpdatesWithoutLoss() throws Exception {
    WindowGeometry window = WindowGeometry.of(1_024L, 16);
    SliceTotalWindow total = new SliceTotalWindow(window);
    int threads = 8;
    int perThread = 2_000;
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Future<?>> futures = new ArrayList<>(threads);
      for (int t = 0; t < threads; t++) {
        futures.add(
          pool.submit(() -> {
            try {
              start.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw new IllegalStateException(e);
            }
            for (int i = 0; i < perThread; i++) {
              total.record(100L + (i & 3), 1L);
            }
          })
        );
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(5, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(5, TimeUnit.SECONDS);
    }

    assertThat(total.sum(103L)).isEqualTo((long) threads * perThread);
  }
}
