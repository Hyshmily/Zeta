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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * The detector accumulator's capacity gate.
 *
 * <p>The gate judges the merged map's size. A stable hot set overlaps almost completely, so a
 * pre-merge sum would flush at roughly half the cap and split one key's counts across two batches;
 * the post-merge check lets one merge overshoot by at most the snapshot's own size.
 *
 * <p>A fresh counter anchors {@code lastDetectorFlushMs} at construction, so its first tide
 * accumulates like every other one instead of flushing a partial batch immediately.
 *
 * <p>The accumulator exists with or without a reporter: a boundary tide is ingested directly
 * (zero copy), while a burst compressed toward 50 ms is merged into it and flushed once per
 * detector interval.
 */
@ZetaContractTest
class AccessCounterTideTest {

  /** Below the cap on its own, and exactly the overlap whose pre-merge sum would exceed it. */
  private static final int HOT_SET = 9_000;

  private static Map<String, Long> hotSet(String prefix, int size) {
    Map<String, Long> snapshot = new HashMap<>(size * 2);
    for (int i = 0; i < size; i++) {
      snapshot.put(prefix + i, 1L);
    }
    return snapshot;
  }

  /** Builds the counter's flat tide snapshot from a boxed map (test convenience). */
  private static TideSnapshot snap(Map<String, Long> counts, long windowMs) {
    String[] keys = new String[counts.size()];
    long[] values = new long[counts.size()];
    int size = 0;
    long sum = 0L;
    for (Map.Entry<String, Long> entry : counts.entrySet()) {
      keys[size] = entry.getKey();
      values[size] = entry.getValue();
      if (values[size] > 0L) {
        sum += values[size];
      }
      size++;
    }
    return new TideSnapshot(keys, values, size, sum, windowMs);
  }

  /**
   * Records every sketch ingest, whichever shape the counter hands over: the deferred accumulator
   * flushes as a map, a direct tide (no reporter, or a cap-sized snapshot) as flat arrays.
   */
  private static List<Map<String, Long>> captureIngest(HotKeyDetector detector) {
    List<Map<String, Long>> ingested = new java.util.ArrayList<>();
    org.mockito.Mockito.doAnswer(invocation -> {
      ingested.add(new HashMap<>(invocation.getArgument(0)));
      return null;
    })
      .when(detector)
      .ingest(any());
    org.mockito.Mockito.doAnswer(invocation -> {
      String[] keys = invocation.getArgument(0);
      long[] counts = invocation.getArgument(1);
      int size = invocation.getArgument(2);
      Map<String, Long> batch = new HashMap<>(Math.max(16, size * 2));
      for (int i = 0; i < size; i++) {
        batch.put(keys[i], counts[i]);
      }
      ingested.add(batch);
      return null;
    })
      .when(detector)
      .ingest(any(String[].class), any(long[].class), anyInt());
    return ingested;
  }

  private static AccessCounter counterFor(HotKeyDetector detector) {
    // The reporter is what makes the tide cadence shorter than the detector cadence, so the
    // accumulator under test only exists in this shape.
    return new AccessCounter(detector, mock(KeyReporter.class), mock(ScheduledExecutorService.class), 50L, 500L);
  }

  /**
   * Without a reporter a boundary tide still goes straight to the sketch in its flat form: no
   * accumulator copy and no deferred 1 ms flush. The clock slack keeps this true when the
   * scheduler lands the tide a millisecond or two early.
   */
  @Test
  void withoutReporter_aBoundaryTideIsIngestedDirectly(VirtualClock clock) {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    AccessCounter counter = new AccessCounter(detector, null, mock(ScheduledExecutorService.class), 50L, 500L);

    clock.advanceMono(Duration.ofMillis(600L));
    counter.onTide(snap(Map.of("k", 1L), 500L));

    ArgumentCaptor<String[]> keys = ArgumentCaptor.forClass(String[].class);
    ArgumentCaptor<long[]> counts = ArgumentCaptor.forClass(long[].class);
    verify(detector, times(1)).ingest(keys.capture(), counts.capture(), eq(1));
    assertThat(keys.getValue()[0]).isEqualTo("k");
    assertThat(counts.getValue()[0]).isEqualTo(1L);
  }

  /**
   * A scan compresses the tide pacer toward 50 ms. Without the accumulator that handed the sketch
   * ten times the configured ingest rate exactly during the burst it exists to batch.
   */
  @Test
  void withoutReporter_aBurstOfEarlyTidesIsBatchedIntoOneIngest(VirtualClock clock) {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    AccessCounter counter = new AccessCounter(detector, null, mock(ScheduledExecutorService.class), 50L, 500L);

    for (int tide = 1; tide <= 10; tide++) {
      clock.advanceMono(Duration.ofMillis(50L));
      counter.onTide(snap(Map.of("k", 1L), 50L));
    }

    ArgumentCaptor<long[]> counts = ArgumentCaptor.forClass(long[].class);
    verify(detector, times(1)).ingest(any(String[].class), counts.capture(), eq(1));
    assertThat(counts.getValue()[0]).as("ten tides merged into one sketch update").isEqualTo(10L);
  }

  /**
   * A repeated hot-set snapshot must accumulate, not flush: the merged size stays under the cap, so
   * the sketch ingest waits for the detector interval.
   */
  @Test
  void repeatedHotSnapshots_doNotFlushAgain() {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    AccessCounter counter = counterFor(detector);
    Map<String, Long> hot = hotSet("k", HOT_SET);

    counter.onTide(snap(hot, 50L));
    counter.onTide(snap(hot, 50L));
    counter.onTide(snap(hot, 50L));

    verify(detector, times(0)).ingest(any());
  }

  /**
   * Crossing the cap with genuinely new keys flushes ONE merged batch whose counts are summed, not
   * two batches split across the residual and the snapshot.
   */
  @Test
  void crossingTheCap_flushesOneMergedBatch() {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    // The accumulator is reused and cleared after ingest, so capture a copy at
    // call time instead of holding the live map reference.
    List<Map<String, Long>> ingested = captureIngest(detector);

    AccessCounter counter = counterFor(detector);
    Map<String, Long> hot = hotSet("k", HOT_SET);

    counter.onTide(snap(hot, 50L));
    counter.onTide(snap(hot, 50L));
    counter.onTide(snap(hot, 50L));
    counter.onTide(snap(hotSet("n", AccessCounter.DEFAULT_MAX_ACCUMULATED_KEYS - HOT_SET + 1), 50L));

    assertThat(ingested).hasSize(1);
    assertThat(ingested.get(0))
      .as("one merged batch, not a residual plus a snapshot")
      .hasSize(AccessCounter.DEFAULT_MAX_ACCUMULATED_KEYS + 1)
      .containsEntry("k0", 3L);
  }

  /**
   * A tide that alone fills the cap is never merged into the accumulator: the
   * scan's 100k-key ceiling must not drive the reused map's table capacity.
   */
  @Test
  void snapshotAtCap_isIngestedSeparatelyFromResidual() {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    List<Map<String, Long>> ingested = captureIngest(detector);

    AccessCounter counter = counterFor(detector);
    counter.onTide(snap(hotSet("k", 100), 50L));
    counter.onTide(snap(hotSet("n", AccessCounter.DEFAULT_MAX_ACCUMULATED_KEYS), 50L));

    assertThat(ingested).hasSize(2);
    assertThat(ingested.get(0)).as("the residual batch first").hasSize(100).containsEntry("k0", 1L);
    assertThat(ingested.get(1))
      .as("the cap-sized snapshot follows without being merged")
      .hasSize(AccessCounter.DEFAULT_MAX_ACCUMULATED_KEYS)
      .doesNotContainKey("k0");
  }

  /**
   * A due tide merges into the residual and hands the sketch one combined batch:
   * the overlapping hot set is updated once, not once per source map.
   */
  @Test
  void dueTide_mergesIntoTheResidualBeforeIngest(VirtualClock clock) {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    List<Map<String, Long>> ingested = captureIngest(detector);

    AccessCounter counter = counterFor(detector);
    Map<String, Long> hot = hotSet("k", 10);
    counter.onTide(snap(hot, 50L));
    clock.advanceMono(Duration.ofMillis(600L));
    counter.onTide(snap(hot, 50L));

    assertThat(ingested).hasSize(1);
    assertThat(ingested.get(0)).hasSize(10).containsEntry("k0", 2L);
  }

  /**
   * An empty tide is a reporter signal, not a detector ingest. It must not advance
   * {@code lastDetectorFlushMs}, or the first real traffic after an idle period waits
   * out a full detector interval instead of being ingested immediately.
   */
  @Test
  void emptyTideAtCadenceBoundary_doesNotAdvanceTheDetectorAnchor(VirtualClock clock) {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    List<Map<String, Long>> ingested = captureIngest(detector);

    AccessCounter counter = counterFor(detector);
    clock.advanceMono(Duration.ofMillis(600L));
    counter.onTide(snap(Map.of(), 50L));

    clock.advanceMono(Duration.ofMillis(50L));
    counter.onTide(snap(Map.of("k", 1L), 50L));

    assertThat(ingested).hasSize(1);
    assertThat(ingested.get(0)).containsEntry("k", 1L);
  }

  /**
   * An empty tide at the boundary still drains a non-empty residual: the early
   * return only suppresses the anchor advance, not the pending batch.
   */
  @Test
  void emptyTideAtCadenceBoundary_drainsTheResidual(VirtualClock clock) {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    List<Map<String, Long>> ingested = captureIngest(detector);

    AccessCounter counter = counterFor(detector);
    counter.onTide(snap(Map.of("k", 1L), 50L));
    clock.advanceMono(Duration.ofMillis(600L));
    counter.onTide(snap(Map.of(), 50L));

    assertThat(ingested).hasSize(1);
    assertThat(ingested.get(0)).containsEntry("k", 1L);
  }

  /** A task scheduled before a boundary flush must not drain the replacement schedule. */
  @Test
  void staleDetectorFlush_doesNotDrainTheReplacementSchedule(VirtualClock clock) {
    HotKeyDetector detector = mock(HotKeyDetector.class);
    List<Map<String, Long>> ingested = captureIngest(detector);
    List<Runnable> scheduled = new ArrayList<>();
    ScheduledExecutorService scheduler = capturingScheduler(scheduled);
    AccessCounter counter = new AccessCounter(detector, mock(KeyReporter.class), scheduler, 50L, 500L);

    counter.onTide(snap(Map.of("first", 1L), 50L));
    assertThat(scheduled).hasSize(1);
    Runnable staleFlush = scheduled.get(0);

    clock.advanceMono(Duration.ofMillis(600L));
    counter.onTide(snap(Map.of(), 50L));
    assertThat(ingested).hasSize(1);

    counter.onTide(snap(Map.of("second", 1L), 50L));
    assertThat(scheduled).hasSize(2);
    Runnable currentFlush = scheduled.get(1);

    staleFlush.run();
    assertThat(ingested).as("the stale task must not consume the new accumulation").hasSize(1);

    currentFlush.run();
    assertThat(ingested).hasSize(2);
    assertThat(ingested.get(1)).containsEntry("second", 1L);
  }

  private static ScheduledExecutorService capturingScheduler(List<Runnable> scheduled) {
    ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
    doAnswer(invocation -> {
      scheduled.add(invocation.getArgument(0));
      @SuppressWarnings("unchecked")
      ScheduledFuture<Object> future = mock(ScheduledFuture.class);
      when(future.isDone()).thenReturn(false);
      return future;
    })
      .when(scheduler)
      .schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
    return scheduler;
  }
}
