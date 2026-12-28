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

import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.AddResult;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.Item;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** Eviction, in-place refresh, and concurrency invariants for {@link HeavyKeeper}. */
@ZetaContractTest
@SuppressWarnings({ "FutureReturnValueIgnored", "ThreadPriorityCheck" })
class HeavyKeeperEvictionAndConcurrencyTest {

  private static final int TOP_K = 3;
  private static final int WIDTH = 1_000;
  private static final int DEPTH = 4;
  private static final int MIN_COUNT = 5;
  private static final double DECAY = 0.9;

  private static TopK createTopK(int k, int minCount) {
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
  void evictionReplacesWeakestPopulatesExpelledQueueAndHandlesFullQueue() {
    HeavyKeeper hk = new HeavyKeeper(TOP_K, WIDTH, DEPTH, DECAY, MIN_COUNT, 10_000, 3, false);
    for (int i = 0; i < TOP_K; i++) {
      AddResult result = hk.addDirect("key" + i, 50);
      assertThat(result.isHotKey()).isTrue();
      assertThat(result.expelledKey()).isNull();
    }
    AddResult evicted = hk.addDirect("newKey", 100);
    assertThat(evicted.isHotKey()).isTrue();
    assertThat(evicted.expelledKey()).isEqualTo("key0");
    assertThat(hk.contains("key0")).isFalse();
    assertThat(hk.expelled()).isNotEmpty();

    HeavyKeeper smallQueue = new HeavyKeeper(3, 1_000, 4, 0.9, 1, 1, 3, false);
    for (int i = 0; i < 5; i++) {
      smallQueue.addDirect("key" + i, 50 + i);
    }
    assertThat(smallQueue.list()).hasSize(3);
  }

  @Test
  void fullSetRefreshesExistingMembersInPlaceAndEvictsForStrongerNewcomer() {
    HeavyKeeper hk = new HeavyKeeper(3, 1_024, 4, 0.9, 1, 100, 3, false);
    hk.addDirect("min", 100);
    hk.addDirect("mid", 200);
    hk.addDirect("max", 300);
    assertThat(hk.expelled()).isEmpty();

    hk.ingestBatch(Map.of("min", 500L));
    assertThat(memberCount(hk, "min")).isEqualTo(600L);
    assertThat(hk.list()).extracting(Item::key).containsExactly("min", "max", "mid");
    assertThat(hk.expelled()).isEmpty();

    hk.ingestBatch(Map.of("max", 700L));
    assertThat(memberCount(hk, "max")).isEqualTo(1_000L);
    assertThat(hk.estimatedSize()).isEqualTo(3);
    assertThat(hk.list()).extracting(Item::key).containsExactly("max", "min", "mid");
    assertThat(hk.expelled()).isEmpty();

    HeavyKeeper two = new HeavyKeeper(2, 1_024, 4, 0.9, 1, 100, 3, false);
    two.addDirect("weak", 10);
    two.addDirect("strong", 50);
    two.ingestBatch(Map.of("newcomer", 100L));
    assertThat(two.list()).extracting(Item::key).containsExactly("newcomer", "strong");
    assertThat(two.contains("weak")).isFalse();
    Item departure = two.expelled().poll();
    assertThat(departure).isNotNull();
    assertThat(departure.key()).isEqualTo("weak");
    assertThat(departure.count()).isEqualTo(10L);
    assertThat(two.expelled()).isEmpty();
  }

  @Test
  void concurrentAddDistinctAndSameKeyTrackExactTotals() throws Exception {
    HeavyKeeper distinct = new HeavyKeeper(TOP_K, WIDTH, DEPTH, DECAY, MIN_COUNT, 10_000, 3, false);
    HeavyKeeper same = new HeavyKeeper(TOP_K, WIDTH, DEPTH, DECAY, MIN_COUNT, 10_000, 3, false);
    int threads = 10;
    int iterations = 100;
    AtomicInteger errors = new AtomicInteger();
    CountDownLatch latch = new CountDownLatch(threads);
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      for (int t = 0; t < threads; t++) {
        int id = t;
        pool.submit(() -> {
          try {
            for (int i = 0; i < iterations; i++) {
              distinct.addDirect("key" + id, 1);
              same.addDirect("sameKey", 1);
            }
          } catch (RuntimeException e) {
            errors.incrementAndGet();
          } finally {
            latch.countDown();
          }
        });
      }
      assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
    } finally {
      pool.shutdownNow();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    }
    assertThat(errors.get()).isZero();
    assertThat(distinct.total()).isEqualTo((long) threads * iterations);
    assertThat(same.total()).isEqualTo((long) threads * iterations);
    assertThat(same.contains("sameKey")).isTrue();
  }

  @Test
  void fadingWithConcurrentAddDirectDoesNotDeadlockAndPreservesAccumulates() throws Exception {
    HeavyKeeper hk = new HeavyKeeper(10, WIDTH, DEPTH, DECAY, 1, 50_000, 3, false);
    for (int i = 0; i < 10; i++) {
      hk.addDirect("key" + i, 100);
    }
    hk.addDirect("hotkey", 10_000);

    CountDownLatch start = new CountDownLatch(1);
    AtomicBoolean stopped = new AtomicBoolean();
    AtomicInteger rounds = new AtomicInteger();
    ExecutorService pool = Executors.newFixedThreadPool(2);
    try {
      pool.submit(() -> {
        try {
          start.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
        while (!stopped.get()) {
          hk.addDirect("hotkey", 50);
          rounds.incrementAndGet();
        }
      });
      pool.submit(() -> {
        try {
          start.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return;
        }
        for (int i = 0; i < 10; i++) {
          int target = rounds.get() + 50;
          while (rounds.get() < target && !Thread.currentThread().isInterrupted()) {
            Thread.yield();
          }
          hk.fading();
        }
        stopped.set(true);
      });
      start.countDown();
      pool.shutdown();
      assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    } finally {
      stopped.set(true);
      pool.shutdownNow();
    }
    assertThat(hk.contains("hotkey")).isTrue();
    List<Item> top = hk.listTopN(10);
    assertThat(
      top
        .stream()
        .filter(i -> i.key().equals("hotkey"))
        .mapToLong(Item::count)
        .findFirst()
        .orElse(-1L)
    ).isPositive();
  }
}
