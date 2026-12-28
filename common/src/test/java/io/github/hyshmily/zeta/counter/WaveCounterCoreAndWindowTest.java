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

import static io.github.hyshmily.zeta.counter.WaveCounters.advancingNanos;
import static io.github.hyshmily.zeta.counter.WaveCounters.assertSweptOnce;
import static io.github.hyshmily.zeta.counter.WaveCounters.markHot;
import static io.github.hyshmily.zeta.counter.WaveCounters.mergedMap;
import static io.github.hyshmily.zeta.counter.WaveCounters.mergedTotal;
import static io.github.hyshmily.zeta.counter.WaveCounters.newCounter;
import static io.github.hyshmily.zeta.counter.WaveCounters.wasPromoted;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Core counting, capacity, quiescence-flag, and concurrent-window invariants for {@link WaveCounter}. */
@ZetaContractTest
@SuppressWarnings({ "FutureReturnValueIgnored", "ThreadPriorityCheck" })
class WaveCounterCoreAndWindowTest {

  private static final int COLD_WRITE_SEEN_BIT = 1 << 30;

  private List<Map<String, Long>> batches;
  private WaveCounter.BatchConsumer consumer;
  private WaveCounter counter;

  @BeforeEach
  void setUp(VirtualClock clock) {
    batches = Collections.synchronizedList(new ArrayList<>());
    consumer = batch -> batches.add(batch.toMap());
    counter = newCounter(consumer, clock.nanos());
  }

  @AfterEach
  void tearDown() {
    counter.destroy();
  }

  private static boolean coldWriteSeen(WaveCounter c) {
    return (c.reservoir.state & COLD_WRITE_SEEN_BIT) != 0;
  }

  @Test
  void coldCapacityGuardReportsDroppedKeys() {
    ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    WaveCounter capped = new WaveCounter(consumer, 1, scheduler, 500L, advancingNanos(1_000_000L));
    try {
      capped.count("first", 1);
      capped.count("second", 1);
      assertThat(capped.coldCapacityDrops()).isEqualTo(1);
    } finally {
      capped.destroy();
      scheduler.shutdownNow();
    }
  }

  @Test
  void countRecordsSingleMultipleAndAccumulatedDeltas() {
    counter.count("k1", 3);
    counter.count("k1", 4);
    counter.count("k2", 2);
    counter.destroy();

    assertThat(mergedMap(batches)).containsEntry("k1", 7L).containsEntry("k2", 2L);
    assertThat(mergedTotal(batches)).isEqualTo(9L);
  }

  @Test
  void countSilentlyIgnoresInvalidInputs() {
    counter.count(null, 1);
    counter.count("", 1);
    counter.count("x", 0);
    counter.count("x", -1);
    counter.destroy();

    assertThat(mergedTotal(batches)).isZero();
  }

  @Test
  void hotKeyRecordsExactlyAndEstimatedSizeTracksColdKeys() {
    markHot(counter, "hot-key");
    for (int i = 0; i < 5_000; i++) {
      counter.count("hot-key", 1);
    }
    for (int i = 0; i < 300; i++) {
      counter.count("cold-" + i, 1);
    }
    assertThat(counter.estimatedSizeOfKeysCount()).isGreaterThanOrEqualTo(300L);
    counter.destroy();

    assertThat(mergedMap(batches)).containsEntry("hot-key", 5_000L);
  }

  @Test
  void sixPhaseDriftRotationDeliversEveryActiveFamilyWithoutCarryOver() {
    for (int phase = 0; phase < 6; phase++) {
      String active = "drift-phase-" + phase;
      counter.count(active, (phase + 1) * 10L);
      WaveCounters.tide(counter);
      assertThat(batches).hasSize(phase + 1);
      assertThat(batches.get(phase)).containsExactly(Map.entry(active, (phase + 1) * 10L));
    }
    WaveCounters.tide(counter);
    assertThat(mergedTotal(batches)).isEqualTo(210L);
  }

  @Test
  void destroyIsIdempotentAndUpdatesFlag() {
    assertThat(counter.isDestroyed()).isFalse();
    counter.destroy();
    counter.destroy();
    assertThat(counter.isDestroyed()).isTrue();
  }

  @Test
  void computeNextTideDelayScalesMonotonicallyWithBacklog() {
    assertThat(counter.computeNextTideDelayMs(0)).isEqualTo(500L);
    assertThat(counter.computeNextTideDelayMs(10_000)).isEqualTo(275L);
    assertThat(counter.computeNextTideDelayMs(20_000)).isEqualTo(50L);
    assertThat(counter.computeNextTideDelayMs(100_000)).isEqualTo(50L);
    assertThat(counter.computeNextTideDelayMs(Integer.MAX_VALUE)).isEqualTo(50L);

    long prev = Long.MAX_VALUE;
    for (int i = 0; i <= 25_000; i += 1_000) {
      long delay = counter.computeNextTideDelayMs(i);
      assertThat(delay).isLessThanOrEqualTo(prev).isBetween(50L, 500L);
      prev = delay;
    }
  }

  @Test
  void retiredReservoirRefusesColdWriteMark() {
    WaveCounter.Reservoir reservoir = new WaveCounter.Reservoir();
    assertThat(reservoir.markColdWriteIfActive()).isTrue();
    reservoir.retire();
    assertThat(reservoir.markColdWriteIfActive()).isFalse();
  }

  @Test
  void coldWriteMarkTracksSharedTableInsertsAndClearsOnTide() {
    assertThat(coldWriteSeen(counter)).isFalse();
    markHot(counter, "hot-key");
    counter.count("hot-key", 1);
    counter.count("hot-key", 1);
    assertThat(coldWriteSeen(counter)).isFalse();

    counter.count("cold-0", 1);
    assertThat(coldWriteSeen(counter)).isTrue();
    counter.tide();
    assertThat(coldWriteSeen(counter)).isFalse();

    counter.tide();
    assertThat(coldWriteSeen(counter)).isFalse();
  }

  @Test
  void hotFullMapBypassesWithoutSettingColdWriteFlag() {
    for (int i = 0; i < 256; i++) {
      markHot(counter, "hot-" + i);
    }
    for (int i = 0; i < 256; i++) {
      counter.count("hot-" + i, 1);
    }
    assertThat(coldWriteSeen(counter)).isFalse();
    counter.tide();
    assertThat(coldWriteSeen(counter)).isFalse();
  }

  @Test
  void capacityDropLeavesColdWriteFlagAndDropsOnlyNewKeys(VirtualClock clock) {
    WaveCounter capped = new WaveCounter(
      consumer,
      3,
      new WaveCounters.RecordingScheduler(),
      500L,
      advancingNanos(clock.nanos())
    );
    try {
      for (int i = 0; i < 5; i++) {
        capped.count("cold-" + i, 1);
      }
      assertThat(coldWriteSeen(capped)).isTrue();
      capped.count("cold-0", 10);
      capped.tide();

      Map<String, Long> merged = mergedMap(batches);
      assertThat(merged).containsEntry("cold-0", 11L).containsKeys("cold-1", "cold-2");
      assertThat(merged).doesNotContainKeys("cold-3", "cold-4");
    } finally {
      capped.destroy();
    }
  }

  @Test
  void afterPropertiesSetDeliversPeriodically() {
    WaveCounter live = new WaveCounter(consumer);
    try {
      live.afterPropertiesSet();
      live.count("key1", 1);
      Await.until(() -> mergedTotal(batches) == 1L);
    } finally {
      live.destroy();
    }
  }

  @Test
  void deadWriterResidualIsMergedOnNextTide() throws Exception {
    markHot(counter, "dead-key");
    ExecutorService writer = Executors.newSingleThreadExecutor();
    try {
      writer.submit(() -> {
        for (int i = 0; i < 5; i++) {
          counter.count("dead-key", 1);
        }
      });
    } finally {
      writer.shutdown();
      assertThat(writer.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    Await.until(() -> counter.hotRegistry.keySet().stream().noneMatch(Thread::isAlive));
    counter.tide();
    counter.destroy();

    assertThat(mergedTotal(batches)).isEqualTo(5L);
  }

  @Test
  void idleTideKeepsLiveReservoirWithoutRotating() {
    WaveCounter.Reservoir initial = counter.reservoir;
    counter.tide();
    assertThat(counter.reservoir).isSameAs(initial);
    assertThat(batches).hasSize(1);
    assertThat(batches.get(0).isEmpty()).isTrue();

    counter.count("after-idle", 3L);
    counter.tide();
    assertThat(counter.reservoir).isNotSameAs(initial);
    assertThat(batches).hasSize(2);
    assertThat(batches.get(1)).containsEntry("after-idle", 3L);
  }

  @Test
  void concurrentCountAndBurstPreserveCounts() throws Exception {
    int writers = 8;
    int perWriter = 10_000;
    markHot(counter, "hot-key");
    String[] keys = coldKeys(2_000);
    ExecutorService pool = Executors.newFixedThreadPool(writers);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(writers);
    try {
      for (int i = 0; i < writers; i++) {
        SplittableRandom rng = new SplittableRandom(100L + i);
        pool.submit(() -> {
          try {
            start.await();
            for (int j = 0; j < perWriter; j++) {
              counter.count(rng.nextInt(100) < 30 ? "hot-key" : keys[rng.nextInt(keys.length)], 1);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            done.countDown();
          }
        });
      }
      start.countDown();
      assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    counter.destroy();

    assertSweptOnce((long) writers * perWriter, mergedTotal(batches));
  }

  @Test
  void concurrentDeliverAndHotRacingStayWithinBounds() throws Exception {
    List<Map<String, Long>> captured = Collections.synchronizedList(new ArrayList<>());
    WaveCounter live = new WaveCounter(batch -> captured.add(batch.toMap()));
    markHot(live, "hot-key");
    runConcurrentRace(live, 8, 8_000, 30, coldKeys(2_000), "hot-key", null, false);
    double lossPct = (100.0 * (64_000L - mergedTotal(captured))) / 64_000L;
    assertThat(lossPct).isLessThan(0.05);
  }

  @Test
  void hotOnlyRacingIsExactUnderSkippedWindow() throws Exception {
    List<Map<String, Long>> captured = Collections.synchronizedList(new ArrayList<>());
    WaveCounter live = new WaveCounter(batch -> captured.add(batch.toMap()));
    for (int i = 0; i < 32; i++) {
      markHot(live, "hot-" + i);
    }
    int writers = 8;
    int perWriter = 10_000;
    AtomicBoolean stop = new AtomicBoolean();
    ExecutorService deliverer = Executors.newSingleThreadExecutor();
    ExecutorService pool = Executors.newFixedThreadPool(writers);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(writers);
    try {
      deliverer.submit(() -> {
        while (!stop.get()) {
          live.tide();
          Thread.yield();
        }
      });
      for (int t = 0; t < writers; t++) {
        int off = t;
        pool.submit(() -> {
          try {
            start.await();
            for (int j = 0; j < perWriter; j++) {
              live.count("hot-" + ((off + j) & 31), 1);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            done.countDown();
          }
        });
      }
      start.countDown();
      assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
      stop.set(true);
      deliverer.shutdownNow();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      assertThat(deliverer.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      live.tide();
      live.tide();
      live.destroy();
    }
    assertSweptOnce((long) writers * perWriter, mergedTotal(captured));
    assertThat(coldWriteSeen(live)).isFalse();
  }

  @Test
  void promotionPreservesCountsAndSlowConsumerDoesNotLoseBulkCounts() throws Exception {
    AtomicBoolean promotedSeen = new AtomicBoolean();
    List<Map<String, Long>> promoCaptured = Collections.synchronizedList(new ArrayList<>());
    WaveCounter promo = new WaveCounter(batch -> promoCaptured.add(batch.toMap()));
    runConcurrentRace(
      promo,
      8,
      10_000,
      60,
      coldKeys(100),
      "cand",
      () -> {
        if (!promotedSeen.get()) {
          promotedSeen.set(wasPromoted(promo, "cand"));
        }
      },
      true
    );
    promotedSeen.compareAndSet(false, wasPromoted(promo, "cand"));
    long promoTotal = mergedTotal(promoCaptured);
    double promoLossPct = (100.0 * (80_000L - promoTotal)) / 80_000L;
    assertThat(promoTotal).isLessThanOrEqualTo(80_000L);
    assertThat(promoLossPct).isLessThan(0.05);
    assertThat(promotedSeen.get()).isTrue();

    // Warm up "cand" past promotion before starting writers so every burst count takes the exact hot path.
    List<Map<String, Long>> postCaptured = Collections.synchronizedList(new ArrayList<>());
    WaveCounter postPromo = new WaveCounter(batch -> postCaptured.add(batch.toMap()));
    String[] warmupKeys = coldKeys(20);
    long warmupTotal;
    try {
      postPromo.count("cand", 100L);
      for (String warmupKey : warmupKeys) {
        postPromo.count(warmupKey, 10L);
      }
      postPromo.tide();
      assertThat(wasPromoted(postPromo, "cand")).isTrue();
      warmupTotal = mergedTotal(postCaptured);
      runConcurrentRace(postPromo, 8, 10_000, 100, warmupKeys, "cand", null, false);
    } finally {
      postPromo.destroy();
    }
    assertThat(mergedTotal(postCaptured) - warmupTotal).isEqualTo(80_000L);

    AtomicLong consumed = new AtomicLong();
    WaveCounter slow = new WaveCounter(batch -> {
      for (int i = 0; i < 64; i++) {
        Thread.yield();
      }
      consumed.addAndGet(batch.toMap().values().stream().mapToLong(Long::longValue).sum());
    });
    runConcurrentRace(slow, 8, 8_000, 0, coldKeys(2_000), "unused", null, false);
    double lossPct = (100.0 * (64_000L - consumed.get())) / 64_000L;
    assertThat(lossPct).isLessThan(0.05);
  }

  @Test
  void coldRacingWithIdleGapsStaysWithinApproximateWindow() throws Exception {
    List<Map<String, Long>> captured = Collections.synchronizedList(new ArrayList<>());
    WaveCounter live = new WaveCounter(batch -> captured.add(batch.toMap()));
    int writers = 8;
    int perBurst = 8_000;
    long expected = 2L * writers * perBurst;
    AtomicBoolean stop = new AtomicBoolean();
    ExecutorService deliverer = Executors.newSingleThreadExecutor();
    ExecutorService pool = Executors.newFixedThreadPool(writers);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(writers);
    try {
      deliverer.submit(() -> {
        while (!stop.get()) {
          live.tide();
          Thread.yield();
        }
      });
      for (int t = 0; t < writers; t++) {
        int off = t;
        pool.submit(() -> {
          try {
            start.await();
            for (int j = 0; j < perBurst; j++) {
              live.count("cold-" + ((off + j) & 2047), 1);
            }
            for (int j = 0; j < 16; j++) {
              Thread.yield();
            }
            for (int j = 0; j < perBurst; j++) {
              live.count("cold-" + ((off + j) & 2047), 1);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            done.countDown();
          }
        });
      }
      start.countDown();
      assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
      stop.set(true);
      deliverer.shutdownNow();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      assertThat(deliverer.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      live.tide();
      live.tide();
      live.destroy();
    }
    double lossPct = (100.0 * (expected - mergedTotal(captured))) / expected;
    assertThat(lossPct).isLessThan(0.05);
  }

  private static String[] coldKeys(int count) {
    String[] keys = new String[count];
    for (int i = 0; i < count; i++) {
      keys[i] = "k-" + (i * 131_071);
    }
    return keys;
  }

  private static void runConcurrentRace(
    WaveCounter target,
    int writers,
    int perWriter,
    int hotPct,
    String[] coldKeys,
    String hotKey,
    Runnable afterTide,
    boolean finalObserve
  ) throws Exception {
    AtomicBoolean stop = new AtomicBoolean();
    ExecutorService deliverer = Executors.newSingleThreadExecutor();
    ExecutorService pool = Executors.newFixedThreadPool(writers);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(writers);
    try {
      deliverer.submit(() -> {
        while (!stop.get()) {
          target.tide();
          if (afterTide != null) {
            afterTide.run();
          }
          Thread.yield();
        }
      });
      for (int i = 0; i < writers; i++) {
        SplittableRandom rng = new SplittableRandom(700L + i);
        pool.submit(() -> {
          try {
            start.await();
            for (int j = 0; j < perWriter; j++) {
              if (hotPct > 0 && rng.nextInt(100) < hotPct) {
                target.count(hotKey, 1);
              } else {
                target.count(coldKeys[rng.nextInt(coldKeys.length)], 1);
              }
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            done.countDown();
          }
        });
      }
      start.countDown();
      assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
      stop.set(true);
      deliverer.shutdownNow();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      assertThat(deliverer.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      target.tide();
      if (finalObserve && afterTide != null) {
        afterTide.run();
      }
      target.tide();
      target.destroy();
    }
  }
}
