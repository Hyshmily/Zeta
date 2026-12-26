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
package io.github.hyshmily.zeta.cache.cachesupport.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Joint {@code ClearWatermarks} invariants: independent swept and write-floor stamps, prefix
 * trimming on {@code tableSwept}, expired-prefix pruning, exact-instance {@code discardIfCleared},
 * and monotonic consistency under concurrent writers across a saturation fold.
 */
@ZetaContractTest
class EntryLifecycleWatermarksTest {

  private Cache<String, CacheEntry> table;
  private EntryLifecycle lifecycle;
  private ZetaCacheProperties props;

  @BeforeEach
  void setUp() {
    props = new ZetaCacheProperties();
    table = Caffeine.newBuilder().maximumSize(128).build();
    lifecycle = new EntryLifecycle(table, props);
  }

  private static CacheEntry entry(String value, long version) {
    return CacheEntry.create(value, version, 300_000L, Long.MAX_VALUE, 30_000L, Long.MAX_VALUE);
  }

  @Test
  @DisplayName("a saturated prefix table raises the write floor without advancing the swept stamp")
  void prefixFoldDoesNotClaimATableSweep() {
    for (int i = 1; i <= 70; i++) {
      lifecycle.recordPrefixClear("family" + i + ":", i * 10L);
    }

    assertThat(lifecycle.clearStamp()).isZero();
    assertThat(lifecycle.isPrefixClearCovered("orders:", 300L)).isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 300L)).isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 900L)).isFalse();
  }

  @Test
  @DisplayName("a real table clear below the folded floor still sweeps and never regresses the floor")
  void realClearBelowFoldStillSweepsAndPreservesFloor() {
    for (int i = 1; i <= 70; i++) {
      lifecycle.recordPrefixClear("family" + i + ":", i * 10L);
    }

    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 650L)).isTrue();
    assertThat(lifecycle.recordClear(50L)).isTrue();
    assertThat(lifecycle.clearStamp()).isEqualTo(50L);
    assertThat(lifecycle.recordClear(40L)).isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 650L)).isTrue();
  }

  @Test
  @DisplayName("a prefix clear below the folded floor is still recorded and swept")
  void prefixClearBelowFoldIsNotCovered() {
    for (int i = 1; i <= 70; i++) {
      lifecycle.recordPrefixClear("family" + i + ":", i * 10L);
    }

    assertThat(lifecycle.recordPrefixClear("orders:", 50L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("orders:", 50L)).isTrue();
    assertThat(lifecycle.recordPrefixClear("orders:", 45L)).isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("orders:1", 60L)).isTrue();
  }

  @Test
  @DisplayName("tableSwept trims prefixes at or below clearStamp and keeps strictly newer prefixes")
  void tableSweptTrimsOnlyCoveredPrefixes() {
    assertThat(lifecycle.recordPrefixClear("low:", 40L)).isTrue();
    assertThat(lifecycle.recordPrefixClear("equal:", 100L)).isTrue();
    assertThat(lifecycle.recordPrefixClear("high:", 150L)).isTrue();

    assertThat(lifecycle.recordClear(100L)).isTrue();
    assertThat(lifecycle.clearStamp()).isEqualTo(100L);
    assertThat(lifecycle.recordClear(100L)).isFalse();
    assertThat(lifecycle.recordPrefixClear("orders:", 90L)).isFalse();

    assertThat(lifecycle.isPrefixClearCovered("low:", 40L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("equal:", 100L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("high:", 150L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("high:", 151L)).isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("high:1", 150L)).isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("other:1", 150L)).isFalse();
    assertThat(lifecycle.recordPrefixClear("high:", 120L)).isFalse();
    assertThat(lifecycle.recordPrefixClear("high:", 160L)).isTrue();
    assertThat(lifecycle.clearStamp()).isEqualTo(100L);
  }

  @Test
  @DisplayName("wider prefixes subsume narrower ones and block duplicate narrower sweeps")
  void widerPrefixesSubsumeNarrowerOnes() {
    assertThat(lifecycle.recordPrefixClear("users:vip:", 50L)).isTrue();
    assertThat(lifecycle.recordPrefixClear("users:", 80L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("users:vip:", 80L)).isTrue();
    assertThat(lifecycle.recordPrefixClear("users:vip:", 70L)).isFalse();
    assertThat(lifecycle.recordPrefixClear("users:vip:", 90L)).isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("users:vip:1", 90L)).isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("users:std:1", 80L)).isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("users:std:1", 81L)).isFalse();
  }

  @Test
  @DisplayName("expired prefix watermarks are pruned before folding so stale families do not trigger a fold")
  void expiredPrefixesPruneBeforeFolding(VirtualClock clock) {
    for (int i = 1; i <= 64; i++) {
      assertThat(lifecycle.recordPrefixClear("old" + i + ":", i * 10L)).isTrue();
    }
    clock.advanceMono(Duration.ofMinutes(11));

    assertThat(lifecycle.recordPrefixClear("fresh:", 5L)).isTrue();

    assertThat(lifecycle.clearStamp()).isZero();
    assertThat(lifecycle.staleAgainstInvalidation("old1:k", 10L)).isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("fresh:k", 5L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("fresh:", 5L)).isTrue();
    assertThat(lifecycle.isPrefixClearCovered("old64:", 640L)).isFalse();
  }

  @Test
  @DisplayName("discardIfCleared removes only the exact covered instance and skips version-less writes")
  void discardIfClearedRemovesOnlyExactCoveredInstance() {
    CacheEntry unstamped = entry("u", 0L);
    table.put("k0", unstamped);
    lifecycle.recordClear(100L);
    assertThat(lifecycle.discardIfCleared("k0", unstamped)).isFalse();
    assertThat(table.getIfPresent("k0")).isSameAs(unstamped);

    CacheEntry stale = entry("stale", 50L);
    CacheEntry replacement = entry("newer", 200L);
    table.put("k1", replacement);
    assertThat(lifecycle.discardIfCleared("k1", stale)).isTrue();
    assertThat(table.getIfPresent("k1")).isSameAs(replacement);

    table.put("k2", stale);
    assertThat(lifecycle.discardIfCleared("k2", stale)).isTrue();
    assertThat(table.getIfPresent("k2")).isNull();

    CacheEntry fresh = entry("fresh", 101L);
    table.put("k3", fresh);
    assertThat(lifecycle.discardIfCleared("k3", fresh)).isFalse();
    assertThat(table.getIfPresent("k3")).isSameAs(fresh);
  }

  @Test
  @DisplayName("concurrent prefix clears, folds, and table clears keep snapshots monotonically consistent")
  void concurrentWritesAcrossPrefixFoldKeepJointInvariants() throws Exception {
    int threads = 4;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch go = new CountDownLatch(1);
    AtomicReference<Throwable> failure = new AtomicReference<>();
    List<Future<?>> futures = new ArrayList<>(threads);
    try {
      for (int t = 0; t < threads; t++) {
        int worker = t;
        futures.add(
          pool.submit(() -> {
            try {
              go.await();
              if (worker < 2) {
                for (int i = 1; i <= 120; i++) {
                  lifecycle.recordPrefixClear("w" + worker + "p" + i + ":", i * 10L);
                }
              } else if (worker == 2) {
                long prevSwept = 0L;
                for (int i = 1; i <= 40; i++) {
                  lifecycle.recordClear(i * 15L);
                  long swept = lifecycle.clearStamp();
                  assertThat(swept).isGreaterThanOrEqualTo(prevSwept);
                  if (swept > 0L) {
                    assertThat(lifecycle.staleAgainstInvalidation("probe:1", swept)).isTrue();
                  }
                  prevSwept = swept;
                }
              } else {
                long observedFloor = 0L;
                for (int i = 1; i <= 200; i++) {
                  long swept = lifecycle.clearStamp();
                  if (swept > 0L) {
                    assertThat(lifecycle.staleAgainstInvalidation("probe:1", swept)).isTrue();
                  }
                  long candidate = i * 5L;
                  if (lifecycle.staleAgainstInvalidation("probe:1", candidate) && candidate > observedFloor) {
                    observedFloor = candidate;
                  }
                  if (observedFloor > 0L) {
                    assertThat(lifecycle.staleAgainstInvalidation("probe:1", observedFloor)).isTrue();
                  }
                }
              }
            } catch (Throwable ex) {
              failure.compareAndSet(null, ex);
            }
          })
        );
      }
      go.countDown();
      for (Future<?> future : futures) {
        future.get(10, TimeUnit.SECONDS);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(5, TimeUnit.SECONDS);
    }

    assertThat(failure.get()).isNull();
    assertThat(lifecycle.clearStamp()).isEqualTo(600L);
    assertThat(lifecycle.staleAgainstInvalidation("any:key", 600L)).isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("any:key", 1_201L)).isFalse();
    assertThat(lifecycle.staleAgainstInvalidation("w0p120:k", 1_200L)).isTrue();
    assertThat(lifecycle.staleAgainstInvalidation("w0p120:k", 1_201L)).isFalse();
  }
}
