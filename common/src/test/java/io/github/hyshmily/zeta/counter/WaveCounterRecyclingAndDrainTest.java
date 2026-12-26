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
import static io.github.hyshmily.zeta.counter.WaveCounters.assertSweptOnce;
import static io.github.hyshmily.zeta.counter.WaveCounters.beaconRooms;
import static io.github.hyshmily.zeta.counter.WaveCounters.countKeys;
import static io.github.hyshmily.zeta.counter.WaveCounters.getRole;
import static io.github.hyshmily.zeta.counter.WaveCounters.isBeaconMember;
import static io.github.hyshmily.zeta.counter.WaveCounters.markHot;
import static io.github.hyshmily.zeta.counter.WaveCounters.mergedTotal;
import static io.github.hyshmily.zeta.counter.WaveCounters.newCounter;
import static io.github.hyshmily.zeta.counter.WaveCounters.setRole;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link WaveCounter} recycling, beacon decay period, drain races, and writer lifecycle. */
@ZetaContractTest
@SuppressWarnings({ "FutureReturnValueIgnored", "ThreadPriorityCheck" })
class WaveCounterRecyclingAndDrainTest {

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

  private void quietTide() {
    countKeys(counter, "k", 20, 1);
    counter.tide();
  }

  private void runInNewSingleThread(Runnable task) throws InterruptedException {
    AtomicReference<Thread> worker = new AtomicReference<>();
    ExecutorService exec = Executors.newSingleThreadExecutor();
    try {
      exec.submit(() -> {
        worker.set(Thread.currentThread());
        task.run();
      });
    } finally {
      exec.shutdown();
      assertThat(exec.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    Await.until(() -> worker.get() != null && !worker.get().isAlive());
  }

  @Test
  void emptyTideDeliversZeroRateWindowAndSnapshotsDoNotContaminate() {
    counter.tide();
    assertThat(batches).hasSize(1);
    assertThat(batches.get(0)).isEmpty();

    counter.count("k", 5);
    counter.tide();
    counter.count("k", 3);
    counter.tide();
    assertThat(mergedTotal(batches)).isEqualTo(8L);
    assertThat(batches.get(batches.size() - 1)).containsEntry("k", 3L);
  }

  @Test
  void quietKeySurvivesThreeTidesLeavesByFifthAndStableKeyRenews() {
    counter.count("top", 80);
    countKeys(counter, "k", 1_000, 5);
    counter.tide();
    assertThat(isBeaconMember(counter, "top")).isTrue();
    for (int t = 2; t <= 4; t++) {
      quietTide();
      assertThat(isBeaconMember(counter, "top")).isTrue();
    }
    quietTide();
    assertThat(isBeaconMember(counter, "top")).isFalse();

    for (int cycle = 0; cycle < 3; cycle++) {
      counter.count("top", 80);
      countKeys(counter, "k", 1_000, 5);
      counter.tide();
      assertThat(isBeaconMember(counter, "top")).isTrue();
      quietTide();
      quietTide();
      assertThat(isBeaconMember(counter, "top")).isTrue();
    }
  }

  @Test
  void countActiveAndSwarDecayMatchRoomLadder() {
    markHot(counter, "aa");
    markHot(counter, "bb");
    markHot(counter, "cc");
    assertThat(counter.countActive()).isEqualTo(activeBeaconSize(counter));
    counter.decayCounts(new WaveCounter.PromotionPass());
    assertThat(counter.countActive()).isEqualTo(activeBeaconSize(counter));
    counter.decayCounts(new WaveCounter.PromotionPass());
    assertThat(counter.countActive()).isZero();

    long word = (3L << 0) | (1L << 2) | (2L << 4) | (1L << 8) | (2L << 10);
    counter.beacon[0] = word;
    int active = counter.decayCounts(new WaveCounter.PromotionPass());
    assertThat(active).isEqualTo(2);
    assertThat(counter.beacon[0]).isEqualTo((1L << 0) | (1L << 4) | (1L << 10));
  }

  @Test
  void promotionGuardsMinSignalSaturationAndSmallWorkload() {
    countKeys(counter, "tiny", 5, 20);
    counter.tide();
    assertThat(activeBeaconSize(counter)).isZero();

    int[] rooms = beaconRooms(counter, "hotA");
    setRole(counter, rooms[0], 0, 0);
    setRole(counter, rooms[1], 2, 3);
    assertThat(counter.promoteToBeacon(WaveCounter.mixHash("hotA".hashCode()))).isTrue();
    assertThat(isBeaconMember(counter, "hotA")).isTrue();

    int[] satRooms = beaconRooms(counter, "hotB");
    setRole(counter, satRooms[0], 0, 3);
    setRole(counter, satRooms[1], 2, 1);
    assertThat(counter.promoteToBeacon(WaveCounter.mixHash("hotB".hashCode()))).isFalse();
    assertThat(getRole(counter, satRooms[1], 2)).isEqualTo(2);

    markHot(counter, "sticky");
    for (int t = 0; t < 3; t++) {
      counter.count("sticky", 80);
      countKeys(counter, "s", 4, 5);
      counter.tide();
      assertThat(isBeaconMember(counter, "sticky")).isTrue();
    }
  }

  @Test
  void ceilsIsStaticTryFastAddUsesReferenceEqualityAndDestroyReleasesState() {
    assertThat(Modifier.isStatic(WaveCounter.Ceils.class.getModifiers())).isTrue();
    markHot(counter, "hot");
    counter.count("hot", 1);
    WaveCounter.Ceils ceils = counter.hotRegistry.get(Thread.currentThread());
    assertThat(ceils).isNotNull();
    assertThat(ceils.tryFastAdd(new String("hot"), 1L)).isFalse();
    assertThat(ceils.tryFastAdd("hot", 1L)).isTrue();

    counter.destroy();
    assertThat(counter.hotRegistry).isEmpty();
    assertThat(counter.ceilPool).isEmpty();
  }

  @Test
  void drainFinalTryDrainIntoAndStaleSetReclaimWork() throws Exception {
    markHot(counter, "k");
    counter.count("k", 3);
    WaveCounter.Ceils local = counter.hotRegistry.get(Thread.currentThread());
    assertThat(local).isNotNull();
    int claimed = local.size;
    assertThat(local.tryDrainInto(counter, counter.reservoir)).isTrue();
    assertThat(counter.reservoir.map.get("k").sum()).isEqualTo(3L);
    assertThat(local.size).isEqualTo(claimed);
    assertThat(local.isResetRequested()).isFalse();
    assertThat(local.tryDrainInto(counter, counter.reservoir)).isTrue();
    assertThat(counter.reservoir.map.get("k").sum()).isEqualTo(3L);

    counter.tide();
    counter.tide();
    assertThat(local.isResetRequested()).isTrue();
    markHot(counter, "k2");
    counter.count("k2", 1);
    assertThat(local.isResetRequested()).isFalse();
    assertThat(local.size).isEqualTo(1);

    markHot(counter, "dead");
    AtomicReference<WaveCounter.Ceils> deadRef = new AtomicReference<>();
    runInNewSingleThread(() -> {
      counter.count("dead", 1);
      deadRef.set(counter.hotRegistry.get(Thread.currentThread()));
    });
    WaveCounter.Ceils dead = deadRef.get();
    assertThat(dead).isNotNull();
    dead.drainFinal(counter, counter.reservoir);
    assertThat(counter.reservoir.map.get("dead").sum()).isEqualTo(1L);
    dead.drainFinal(counter, counter.reservoir);
    assertThat(counter.reservoir.map.get("dead").sum()).isEqualTo(1L);
  }

  @Test
  void deadWriterPoolsAndReusesCeilsWithoutGrowingPool() throws Exception {
    markHot(counter, "dead-key");
    runInNewSingleThread(() -> counter.count("dead-key", 1));
    counter.tide();
    assertThat(counter.ceilPool).hasSize(1);
    WaveCounter.Ceils pooled = counter.ceilPool.peek();

    markHot(counter, "hot-key");
    AtomicReference<WaveCounter.Ceils> reused = new AtomicReference<>();
    runInNewSingleThread(() -> {
      counter.count("hot-key", 1);
      reused.set(counter.hotRegistry.get(Thread.currentThread()));
    });
    assertThat(reused.get()).isSameAs(pooled);
    assertThat(counter.ceilPool).isEmpty();
    counter.tide();

    for (int i = 0; i < 3; i++) {
      runInNewSingleThread(() -> counter.count("dead-key", 1));
      counter.tide();
    }
    assertThat(counter.ceilPool).hasSizeLessThanOrEqualTo(1);
    assertThat(mergedTotal(batches)).isEqualTo(5L);
  }

  @Test
  void capacityOvershootAdmitsWithinHeadroomAndSaturatedRenewalCountsOnlyMembers(VirtualClock clock) {
    List<Map<String, Long>> capBatches = new ArrayList<>();
    WaveCounter c = new WaveCounter(b -> capBatches.add(b.toMap()), 100, null, 500L, advancingNanos(clock.nanos()));
    countKeys(c, "k", 111, 1);
    c.destroy();
    assertThat(capBatches.get(capBatches.size() - 1)).hasSize(110);

    for (int i = 0; i < 1_200; i++) {
      markHot(counter, "m" + i);
    }
    countKeys(counter, "new", 600, 100);
    counter.tide();
    assertThat(counter.moonsTidalForce.rates.smoothedRenewal).isLessThan(0.1);
  }

  @Test
  void concurrentDrainAndAddNeitherThrowNorLoseCounts() throws Exception {
    int writers = 4;
    int keysPerWriter = 8;
    int loops = 25_000;
    for (int w = 0; w < writers; w++) {
      for (int k = 0; k < keysPerWriter; k++) {
        markHot(counter, "w-" + w + "-" + k);
      }
    }
    AtomicReference<Throwable> failure = new AtomicReference<>();
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(writers);
    AtomicBoolean stop = new AtomicBoolean();
    ExecutorService pool = Executors.newFixedThreadPool(writers);
    ExecutorService drainer = Executors.newSingleThreadExecutor();
    try {
      for (int w = 0; w < writers; w++) {
        int id = w;
        pool.submit(() -> {
          try {
            start.await();
            for (int i = 0; i < loops; i++) {
              counter.count("w-" + id + "-" + (i % keysPerWriter), 1);
            }
          } catch (Throwable t) {
            failure.compareAndSet(null, t);
          } finally {
            done.countDown();
          }
        });
      }
      drainer.submit(() -> {
        try {
          start.await();
          while (!stop.get()) {
            for (WaveCounter.Ceils ceils : counter.hotRegistry.values()) {
              ceils.tryDrainInto(counter, counter.reservoir);
            }
            Thread.yield();
          }
        } catch (Throwable t) {
          failure.compareAndSet(null, t);
        }
      });
      start.countDown();
      assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
    } finally {
      stop.set(true);
      pool.shutdownNow();
      drainer.shutdownNow();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      assertThat(drainer.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    assertThat(failure.get()).isNull();
    counter.destroy();
    assertSweptOnce((long) writers * loops, mergedTotal(batches));
  }

  @Test
  void tryLockSkipNeverLosesHotCounts() throws Exception {
    List<Map<String, Long>> captured = Collections.synchronizedList(new ArrayList<>());
    WaveCounter live = new WaveCounter(b -> captured.add(b.toMap()));
    markHot(live, "hot-key");
    int writers = 8;
    int perWriter = 5_000;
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
      for (int i = 0; i < writers; i++) {
        pool.submit(() -> {
          try {
            start.await();
            for (int j = 0; j < perWriter; j++) {
              live.count("hot-key", 1);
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
      stop.set(true);
      pool.shutdownNow();
      deliverer.shutdownNow();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      assertThat(deliverer.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
      live.destroy();
    }
    assertSweptOnce((long) writers * perWriter, mergedTotal(captured));
  }

  @Test
  void platformThreadGetsLocalMapAndVirtualThreadGetsNone() throws Exception {
    assertThat(counter.acquireLocal()).isNotNull();
    assertThat(counter.hotWriterCount.get()).isEqualTo(1);

    Method startVirtual = virtualStartMethod();
    assumeTrue(startVirtual != null, "runtime has no Thread.startVirtualThread (Java 21+)");
    WaveCounter vtCounter = newCounter(consumer, 1_000_000L);
    try {
      AtomicReference<WaveCounter.Ceils> acquired = new AtomicReference<>();
      AtomicReference<Throwable> failure = new AtomicReference<>();
      Thread writer = (Thread) startVirtual.invoke(
        null,
        (Runnable) () -> {
          try {
            acquired.set(vtCounter.acquireLocal());
          } catch (Throwable t) {
            failure.set(t);
          }
        }
      );
      writer.join();
      assertThat(failure.get()).isNull();
      assertThat(acquired.get()).isNull();
      assertThat(vtCounter.hotWriterCount.get()).isZero();
    } finally {
      vtCounter.destroy();
    }
  }

  private static Method virtualStartMethod() {
    try {
      return Thread.class.getMethod("startVirtualThread", Runnable.class);
    } catch (NoSuchMethodException absentBeforeJava21) {
      return null;
    }
  }
}
