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

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Half-open probe quota, episode reset, concurrency cap, and probe-credit tests for {@link CircuitBreaker}. */
@ZetaContractTest
class CircuitBreakerHalfOpenProbeTest {

  private ZetaCircuitBreakerProperties config;
  private CircuitBreaker breaker;

  @BeforeEach
  void setUp() {
    config = new ZetaCircuitBreakerProperties();
    config.setEnabled(true);
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    config.setWindow(Duration.ofMillis(10_000));
    config.setOpenDuration(Duration.ofMillis(100));
    breaker = new CircuitBreaker(config);
  }

  @Test
  void halfOpenProbeQuota_enforcesFixedCapOfThreeAndReleasesOnSuccess(VirtualClock clock) {
    triggerOpen();
    clock.advanceMono(Duration.ofMillis(150));

    long p1 = breaker.tryAcquireStamp();
    long p2 = breaker.tryAcquireStamp();
    long p3 = breaker.tryAcquireStamp();
    assertProbe(p1);
    assertProbe(p2);
    assertProbe(p3);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);

    breaker.onSuccess(p1);
    assertThat(breaker.isDegraded()).isTrue();
    breaker.onSuccess(p2);
    assertThat(breaker.isDegraded()).isTrue();
    breaker.onSuccess(p3);
    assertThat(breaker.isDegraded()).isFalse();
    assertThat(breaker.isOpen()).isFalse();
  }

  @Test
  void halfOpenStamps_staleGeneration_isIgnored(VirtualClock clock) {
    triggerOpen();
    clock.advanceMono(Duration.ofMillis(150));

    long stale = breaker.tryAcquireStamp();
    assertProbe(stale);
    breaker.onFailure(new RuntimeException("probe failed"), stale);
    assertThat(breaker.isOpen()).isTrue();

    clock.advanceMono(Duration.ofMillis(150));
    long live1 = breaker.tryAcquireStamp();
    long live2 = breaker.tryAcquireStamp();
    assertProbe(live1);
    assertProbe(live2);
    assertThat(live1).isNotEqualTo(stale);

    breaker.onSuccess(stale);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
    breaker.onSuccess(live1);
    breaker.onSuccess(live2);
  }

  @Test
  void onSuccess_staleProbeStampInClosed_shouldNotPolluteWindow(VirtualClock clock) {
    triggerOpen();
    clock.advanceMono(Duration.ofMillis(150));
    long p1 = breaker.tryAcquireStamp();
    long p2 = breaker.tryAcquireStamp();
    long p3 = breaker.tryAcquireStamp();
    breaker.onSuccess(p1);
    breaker.onSuccess(p2);
    breaker.onSuccess(p3);
    assertThat(breaker.isOpen()).isFalse();

    breaker.onSuccess(p1);
    breaker.onFailure(new RuntimeException("trip"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void wedgedHalfOpenEpisode_isRetiredAfterProbeTimeout(VirtualClock clock) {
    config.setOpenDuration(Duration.ofMillis(80));
    triggerOpen();

    clock.advanceMono(Duration.ofMillis(150));
    long wedged = breaker.tryAcquireStamp();
    assertProbe(wedged);
    assertProbe(breaker.tryAcquireStamp());
    assertProbe(breaker.tryAcquireStamp());

    clock.advanceMono(Duration.ofMillis(150));
    long revived = breaker.tryAcquireStamp();
    assertProbe(revived);
    assertThat(revived).isNotEqualTo(wedged);
  }

  @Test
  void halfOpenProbeCap_enforcesConcurrentLimit(VirtualClock clock) throws Exception {
    int cap = ZetaCircuitBreakerProperties.HALF_OPEN_MAX_PROBES;
    int callers = 6;
    triggerOpen();
    clock.advanceMono(Duration.ofMillis(150));

    ExecutorService pool = Executors.newFixedThreadPool(callers);
    List<Long> admitted = new CopyOnWriteArrayList<>();
    AtomicInteger rejected = new AtomicInteger();
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(callers);
    try (RaceGate gate = new RaceGate()) {
      for (int i = 0; i < callers; i++) {
        pool.execute(() -> {
          try {
            start.await();
            long stamp = breaker.tryAcquireStamp();
            if (stamp == CircuitBreaker.STAMP_REJECTED) {
              rejected.incrementAndGet();
            } else {
              admitted.add(stamp);
              gate.arriveAndWait("hold-probes");
              breaker.onSuccess(stamp);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          } finally {
            done.countDown();
          }
        });
      }
      start.countDown();
      gate.awaitArrivals("hold-probes", cap);
      Await.until(() -> rejected.get() == callers - cap);

      assertThat(admitted).hasSize(cap).allMatch(CircuitBreakerHalfOpenProbeTest::isProbe);
      assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);

      gate.release("hold-probes");
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(rejected).hasValue(callers - cap);
    } finally {
      shutdownAndAwait(pool);
    }
  }

  @Test
  void probeCredit_failedEpisodesTightenQuotaAndCleanRecoveryRestoresIt(VirtualClock clock) {
    triggerOpen();

    // First failed episode shrinks quota from 3 -> 2 (floor(3 * 0.8) = 2).
    clock.advanceMono(Duration.ofMillis(150));
    long p1 = breaker.tryAcquireStamp();
    long p2 = breaker.tryAcquireStamp();
    long p3 = breaker.tryAcquireStamp();
    breaker.onFailure(new RuntimeException("probe failed"), p1);
    breaker.onFailure(new RuntimeException("probe failed"), p2);
    breaker.onFailure(new RuntimeException("probe failed"), p3);
    assertThat(breaker.isOpen()).isTrue();

    // Penalized once: exactly 2 probes allowed now.
    clock.advanceMono(Duration.ofMillis(150));
    long ep2a = breaker.tryAcquireStamp();
    long ep2b = breaker.tryAcquireStamp();
    assertProbe(ep2a);
    assertProbe(ep2b);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
    breaker.onFailure(new RuntimeException("probe failed"), ep2a);
    assertThat(breaker.isOpen()).isTrue();

    // Second failed episode tightens quota from 2 -> 1 (floor(2 * 0.8) = 1).
    clock.advanceMono(Duration.ofMillis(150));
    long single = breaker.tryAcquireStamp();
    assertProbe(single);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);

    // Three clean episodes recover credit back toward baseline.
    for (int i = 0; i < 3; i++) {
      long s1 = breaker.tryAcquireStamp();
      assertProbe(s1);
      breaker.onSuccess(s1);
      long s2 = breaker.tryAcquireStamp();
      assertProbe(s2);
      breaker.onSuccess(s2);
      long s3 = breaker.tryAcquireStamp();
      assertProbe(s3);
      breaker.onSuccess(s3);
      assertThat(breaker.isOpen()).isFalse();
      breaker.onFailure(new RuntimeException("reopen"), breaker.tryAcquireStamp());
      clock.advanceMono(Duration.ofMillis(150));
    }
    assertProbe(breaker.tryAcquireStamp());
    assertProbe(breaker.tryAcquireStamp());
  }

  @Test
  void wedgedEpisodeStorm_neverStrandsTheBreaker(VirtualClock clock) throws Exception {
    config.setOpenDuration(Duration.ofMillis(1));
    triggerOpen();

    int threads = 4;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    CountDownLatch start = new CountDownLatch(1);
    CountDownLatch done = new CountDownLatch(threads);
    try {
      for (int t = 0; t < threads; t++) {
        int id = t;
        pool.execute(() -> {
          try {
            start.await();
            for (int i = 0; i < 20_000; i++) {
              long stamp = breaker.tryAcquireStamp();
              if (stamp <= CircuitBreaker.STAMP_DISABLED) {
                continue;
              }
              if (id % 2 == 0 && i % 3 != 0) {
                continue;
              }
              if ((i & 1) == 0) {
                breaker.onSuccess(stamp);
              } else {
                breaker.onFailure(new RuntimeException("probe failed"), stamp);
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
      for (int tick = 0; tick < 6_000 && !done.await(5, TimeUnit.MILLISECONDS); tick++) {
        clock.advanceMono(Duration.ofMillis(2));
      }
      assertThat(done.getCount()).isZero();

      boolean recovered = false;
      for (int step = 0; step < 100; step++) {
        long stamp = breaker.tryAcquireStamp();
        if (stamp <= CircuitBreaker.STAMP_DISABLED) {
          clock.advanceMono(Duration.ofMillis(2));
          continue;
        }
        if (!isProbe(stamp)) {
          recovered = true;
          break;
        }
        breaker.onSuccess(stamp);
      }
      assertThat(recovered).isTrue();
    } finally {
      shutdownAndAwait(pool);
    }
  }

  private static boolean isProbe(long stamp) {
    return (stamp & CircuitBreaker.STAMP_PROBE_BIT) != 0L;
  }

  private static void assertProbe(long stamp) {
    assertThat(stamp & CircuitBreaker.STAMP_PROBE_BIT)
      .as("expected a HALF_OPEN probe stamp")
      .isNotZero();
  }

  private void triggerOpen() {
    breaker = new CircuitBreaker(config);
    breaker.onFailure(new RuntimeException("trip"), breaker.tryAcquireStamp());
  }

  private static void shutdownAndAwait(ExecutorService pool) {
    pool.shutdownNow();
    try {
      pool.awaitTermination(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
