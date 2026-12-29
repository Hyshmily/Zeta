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
package io.github.hyshmily.zeta.sync;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

@ZetaContractTest
@SuppressWarnings({ "FutureReturnValueIgnored" })
class ClusterHealthViewTest {

  /** Advance applied by {@link #expire()}; larger than the 5 s window the view is built with. */
  private static final Duration EXPIRE_STEP = Duration.ofMillis(6_000L);

  private VirtualClock clock;
  private HealthView view;

  @BeforeEach
  void setUp(VirtualClock clock) {
    this.clock = clock;
    view = new ClusterHealth(5000);
  }

  private static WorkerHeartbeatMessage hb(String workerId, long epoch) {
    return new WorkerHeartbeatMessage(0L, workerId, epoch, null);
  }

  private void expire() {
    clock.advanceMono(EXPIRE_STEP);
  }

  // ── onHeartbeat ──

  @Test
  void shouldCreateRecordForNewWorker() {
    view.onHeartbeat(hb("w1", 1));
    assertThat(view.getAllWorkerIds()).containsExactly("w1");
  }

  @Test
  void shouldRejectHeartbeatWithLowerEpoch() {
    view.onHeartbeat(hb("w1", 2));
    view.onHeartbeat(hb("w1", 1));
    assertThat(view.getAliveWorkerIds()).contains("w1");
  }

  /** A same-epoch heartbeat is fresh evidence: it keeps a Worker alive that had gone stale. */
  @Test
  void shouldAcceptHeartbeatWithSameEpoch() {
    view.onHeartbeat(hb("w1", 1));
    expire();
    assertThat(view.getAliveWorkerIds()).doesNotContain("w1");

    view.onHeartbeat(hb("w1", 1));
    assertThat(view.getAliveWorkerIds()).contains("w1");
  }

  @Test
  void shouldReplaceRecordOnHigherEpoch() {
    view.onHeartbeat(hb("w1", 1));
    expire();
    view.onHeartbeat(hb("w1", 3));

    assertThat(view.getAliveWorkerIds()).contains("w1");
    assertThat(view.epochOf("w1")).isEqualTo(3);
  }

  @Test
  void shouldUpdateLastAnyHeartbeatTime() {
    assertThat(view.getLastAnyHeartbeatTime()).isZero();
    view.onHeartbeat(hb("w1", 1));
    long t1 = view.getLastAnyHeartbeatTime();
    assertThat(t1).isPositive();
    view.onHeartbeat(hb("w2", 1));
    assertThat(view.getLastAnyHeartbeatTime()).isGreaterThanOrEqualTo(t1);
  }

  // ── isClusterHealthy ──

  @Test
  void shouldReturnFalseWhenNoWorkersObserved() {
    assertThat(view.isClusterHealthy()).isFalse();
  }

  @Test
  void shouldReturnTrueWhenObservedWorkersAreAlive() {
    view.onHeartbeat(hb("w1", 1));
    view.onHeartbeat(hb("w2", 1));
    assertThat(view.isClusterHealthy()).isTrue();
  }

  /**
   * Verifies the core design decisions: heartbeat and health semantics: with 3 observed Workers, a single
   * surviving Worker is considered a healthy cluster (one third, minimum 1).
   */
  @Test
  void shouldReturnTrueWhenSingleWorkerOfThreeIsAlive() {
    view.onHeartbeat(hb("w1", 1));
    expire();
    view.onHeartbeat(hb("w2", 1));
    expire();
    view.onHeartbeat(hb("w3", 1));

    assertThat(view.getAliveWorkerIds()).containsExactly("w3");
    assertThat(view.isClusterHealthy()).isTrue();
  }

  @Test
  void shouldReturnFalseWhenNoObservedWorkerIsAlive() {
    view.onHeartbeat(hb("w1", 1));
    expire();
    assertThat(view.isClusterHealthy()).isFalse();
  }

  /** Every record still counts as observed; none of them is alive. */
  @Test
  void shouldExcludeStaleWorkersFromHealthCheck() {
    view.onHeartbeat(hb("w1", 1));
    view.onHeartbeat(hb("w2", 1));
    view.onHeartbeat(hb("w3", 1));
    assertThat(view.isClusterHealthy()).isTrue();

    expire();
    assertThat(view.getAllWorkerIds()).hasSize(3);
    assertThat(view.getAliveWorkerIds()).isEmpty();
    assertThat(view.isClusterHealthy()).isFalse();
  }

  /**
   * Verifies the one-third threshold is rounded up: with 7 observed Workers the
   * threshold is ceil(7/3) = 3, so 3 alive is healthy and 2 alive is not.
   */
  @Test
  void isClusterHealthy_oneThirdThresholdRoundedUp() {
    for (int i = 1; i <= 7; i++) {
      view.onHeartbeat(hb("w" + i, 1));
    }
    expire();
    for (int i = 1; i <= 3; i++) {
      view.onHeartbeat(hb("w" + i, 1));
    }
    assertThat(view.getAliveWorkerIds()).hasSize(3);
    assertThat(view.isClusterHealthy()).isTrue();

    expire();
    view.onHeartbeat(hb("w1", 1));
    view.onHeartbeat(hb("w2", 1));
    assertThat(view.getAliveWorkerIds()).hasSize(2);
    assertThat(view.isClusterHealthy()).isFalse();
  }

  /**
   * Verifies that minAliveWorkers overrides the derived one-third threshold.
   */
  @Test
  void minAliveWorkers_shouldOverrideDerivedThreshold() {
    view.setMinAliveWorkers(3);
    view.onHeartbeat(hb("w1", 1));
    view.onHeartbeat(hb("w2", 1));
    assertThat(view.isClusterHealthy()).isFalse();
    view.onHeartbeat(hb("w3", 1));
    assertThat(view.isClusterHealthy()).isTrue();
  }

  /**
   * Verifies that with observed alive Workers the cluster is healthy
   * (records-derived threshold).
   */
  @Test
  void isClusterHealthy_withAliveWorkersObserved_shouldReturnTrue() {
    HealthView empty = new ClusterHealth(5000);
    empty.onHeartbeat(hb("w1", 1));
    empty.onHeartbeat(hb("w2", 1));
    assertThat(empty.isClusterHealthy()).isTrue();
  }

  /**
   * Verifies that with NO observed alive Workers the cluster is unhealthy.
   */
  @Test
  void isClusterHealthy_withNoObservedAliveWorkers_shouldReturnFalse() {
    HealthView empty = new ClusterHealth(5000);
    assertThat(empty.isClusterHealthy()).isFalse();
  }

  /**
   * Verifies the TTL safety net: a state change that does not go through a
   * mutation hook (heartbeat timeout is time-driven) is reflected once the
   * cached judgment's TTL elapses. Uses a small heartbeat timeout and cache
   * TTL to keep the test fast.
   */
  @Test
  void isClusterHealthy_shouldRefreshCacheAfterTtl() throws InterruptedException {
    HealthView fast = new ClusterHealth(300, 100, false, 0);
    fast.onHeartbeat(hb("w1", 1));
    assertThat(fast.isClusterHealthy()).isTrue();

    // w1's heartbeat expires (300ms); the TTL safety net (100ms) forces a
    // recomputation that sees the timeout.
    clock.advanceMono(Duration.ofMillis(500L));
    assertThat(fast.isClusterHealthy()).isFalse();
  }

  /**
   * Verifies that mutation hooks invalidate the cached judgment immediately:
   * a state change is reflected without waiting for the cache TTL.
   */
  @Test
  void isClusterHealthy_mutationHook_shouldReflectChangeImmediately() {
    HealthView fast = new ClusterHealth(300_000, 100_000, false, 0);
    fast.onHeartbeat(hb("w1", 1));
    assertThat(fast.isClusterHealthy()).isTrue();
    // Same TTL window, but the removal hook invalidates the cache.
    fast.removeRecord("w1");
    assertThat(fast.isClusterHealthy()).isFalse();
  }

  // ── getAliveWorkerIds ──

  @Test
  void shouldReturnOnlyAliveWorkers() {
    view.onHeartbeat(hb("w2", 1));
    view.onHeartbeat(hb("w3", 1));
    expire();
    view.onHeartbeat(hb("w1", 1));

    assertThat(view.getAliveWorkerIds()).containsExactly("w1");
  }

  // ── matchesAliveWorkers (allocation-free equality probe used by the ring rebuild) ──

  @Test
  void matchesAliveWorkers_shouldAgreeWithTheAliveSet() {
    view.onHeartbeat(hb("w1", 1));
    view.onHeartbeat(hb("w2", 1));
    expire();
    view.onHeartbeat(hb("w3", 1));
    assertThat(view.matchesAliveWorkers(Set.of("w3"))).isTrue();

    // A missing alive Worker, an extra expected ID and a stale Worker are all inequality.
    assertThat(view.matchesAliveWorkers(Set.of("w3", "w1"))).isFalse();
    assertThat(view.matchesAliveWorkers(Set.of("w1", "w2", "w3"))).isFalse();
    assertThat(view.matchesAliveWorkers(Set.of("w3", "w9"))).isFalse();
  }

  /** The probe must track liveness, not the record set: a stale Worker drops out. */
  @Test
  void matchesAliveWorkers_shouldFollowTheLivenessVerdict() {
    view.onHeartbeat(hb("w1", 1));
    assertThat(view.matchesAliveWorkers(Set.of("w1"))).isTrue();

    expire();
    assertThat(view.matchesAliveWorkers(Set.of("w1"))).isFalse();
    assertThat(view.matchesAliveWorkers(Set.of())).isTrue();
  }

  // ── getAllWorkerIds ──

  @Test
  void shouldReturnAllKnownWorkers() {
    view.onHeartbeat(hb("w1", 1));
    view.onHeartbeat(hb("w2", 1));
    assertThat(view.getAllWorkerIds()).containsExactlyInAnyOrder("w1", "w2");
  }

  @Test
  void shouldReturnEmptyWhenNoWorkers() {
    assertThat(view.getAllWorkerIds()).isEmpty();
  }

  // ── isAlive / epochOf (Decision-Validity accessors, design decisions: hot state) ──

  @Test
  void isAliveShouldReflectAliveSet() {
    view.onHeartbeat(hb("w1", 1));
    assertThat(view.isAlive("w1")).isTrue();
    assertThat(view.isAlive("w2")).isFalse();
  }

  @Test
  void isAliveShouldReturnFalseForDeadWorker() {
    view.onHeartbeat(hb("w1", 1));
    expire();
    assertThat(view.isAlive("w1")).isFalse();
  }

  @Test
  void epochOfShouldReturnStoredEpoch() {
    view.onHeartbeat(hb("w1", 7));
    assertThat(view.epochOf("w1")).isEqualTo(7);
  }

  @Test
  void epochOfShouldReturnUnknownForUnseenWorker() {
    assertThat(view.epochOf("w1")).isEqualTo(HealthView.UNKNOWN_EPOCH);
  }

  @Test
  void epochOfShouldReturnUnknownForRemovedWorker() {
    view.onHeartbeat(hb("w1", 7));
    view.removeRecord("w1");
    assertThat(view.epochOf("w1")).isEqualTo(HealthView.UNKNOWN_EPOCH);
  }

  @Test
  void epochOfShouldReturnNewEpochAfterRestart() {
    view.onHeartbeat(hb("w1", 1));
    view.onHeartbeat(hb("w1", 2));
    assertThat(view.epochOf("w1")).isEqualTo(2);
  }

  // ── WorkerHealthRecord.isAlive ──

  @Test
  void isAliveShouldReturnTrueWithinTimeout() {
    ClusterHealth.WorkerHealthRecord r = new ClusterHealth.WorkerHealthRecord("w1", 1L, TimeSource.monotonicMillis());
    assertThat(r.isAlive(TimeSource.monotonicMillis(), 5000, 0L)).isTrue();
  }

  @Test
  void isAliveShouldReturnFalseWhenTimedOut() {
    ClusterHealth.WorkerHealthRecord r = new ClusterHealth.WorkerHealthRecord(
      "w1",
      1L,
      TimeSource.monotonicMillis() - 100
    );
    assertThat(r.isAlive(TimeSource.monotonicMillis(), 50, 0L)).isFalse();
  }

  // ── Concurrent ──

  @Test
  void shouldHandleConcurrentHeartbeats() throws Exception {
    int threadCount = 5;
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    CountDownLatch latch = new CountDownLatch(threadCount);
    for (int i = 0; i < threadCount; i++) {
      String wid = "w" + i;
      executor.submit(() -> {
        view.onHeartbeat(hb(wid, 1));
        latch.countDown();
      });
    }
    assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(view.getAllWorkerIds()).hasSize(threadCount);
    executor.shutdown();
  }

  @Test
  void shouldHandleConcurrentHeartbeatsToSameWorker() throws Exception {
    int threadCount = 5;
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    CountDownLatch latch = new CountDownLatch(threadCount);
    for (int i = 0; i < threadCount; i++) {
      executor.submit(() -> {
        view.onHeartbeat(hb("w1", 1));
        latch.countDown();
      });
    }
    assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
    assertThat(view.getAllWorkerIds()).containsExactly("w1");
    executor.shutdown();
  }

  /**
   * Verifies that an epoch change replaces the per-Worker record entirely and restarts its liveness
   * window.
   */
  @Test
  void onHeartbeat_higherEpoch_shouldReplaceRecord() {
    view.onHeartbeat(hb("w1", 1));
    expire();
    view.onHeartbeat(hb("w1", 2));
    assertThat(view.getAliveWorkerIds()).contains("w1");
    assertThat(view.epochOf("w1")).isEqualTo(2);
  }

  /**
   * Verifies that isAlive returns false when exactly at the timeout boundary (elapsed == timeoutMs).
   */
  @Test
  void isAlive_exactTimeoutBoundary_shouldReturnFalse() {
    ClusterHealth.WorkerHealthRecord r = new ClusterHealth.WorkerHealthRecord(
      "w1",
      1L,
      TimeSource.monotonicMillis() - 5000
    );
    assertThat(r.isAlive(TimeSource.monotonicMillis(), 5000, 0L)).isFalse();
  }

  @Test
  void shouldHandleHeartbeatForSingleWorker() {
    view.onHeartbeat(hb("w1", 1));
    assertThat(view.getAliveWorkerIds()).containsExactly("w1");
    assertThat(view.getAllWorkerIds()).containsExactly("w1");
  }

  // ── Integration ──

  @Test
  void shouldChainHeartbeatLivenessAndHealthCheck() {
    view.onHeartbeat(hb("w1", 1));
    view.onHeartbeat(hb("w2", 1));
    view.onHeartbeat(hb("w3", 1));
    assertThat(view.isClusterHealthy()).isTrue();

    expire();
    assertThat(view.isClusterHealthy()).isFalse();

    // 1 of 3 alive = one third (floor 1) → healthy again.
    view.onHeartbeat(hb("w1", 1));
    assertThat(view.getAliveWorkerIds()).contains("w1");
    assertThat(view.isClusterHealthy()).isTrue();
  }

  // ── draining ──

  @Test
  void drainingWorkerRemainsAliveAndCurrentIncarnationButLeavesRoutableSet() {
    view.onHeartbeat(hb("w1", 2));
    view.onHeartbeat(hb("w2", 2));
    long now = TimeSource.monotonicMillis();
    assertThat(view.getRoutableWorkerIds()).containsExactlyInAnyOrder("w1", "w2");
    assertThat(view.isDraining("w1")).isFalse();

    view.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 2L, null, WorkerState.DRAINING));
    assertThat(view.isDraining("w1")).isTrue();
    assertThat(view.isAlive("w1")).isTrue();
    assertThat(view.isCurrentIncarnation("w1", 2L, now)).isTrue();
    assertThat(view.isRoutable("w1", now)).isFalse();
    assertThat(view.isRoutable("w2", now)).isTrue();
    assertThat(view.getAliveWorkerIds()).containsExactlyInAnyOrder("w1", "w2");
    assertThat(view.getRoutableWorkerIds()).containsExactly("w2");
    assertThat(view.matchesRoutableWorkers(Set.of("w2"))).isTrue();
    assertThat(view.matchesRoutableWorkers(Set.of("w1", "w2"))).isFalse();
    assertThat(view.isClusterHealthy()).isTrue();

    // A restarted incarnation clears draining state.
    view.onHeartbeat(new WorkerHeartbeatMessage(2L, "w1", 3L, null, WorkerState.ACTIVE));
    assertThat(view.isDraining("w1")).isFalse();
    assertThat(view.isRoutable("w1", now)).isTrue();
    assertThat(view.getRoutableWorkerIds()).containsExactlyInAnyOrder("w1", "w2");
  }

  @Test
  void supersededDrainingHeartbeatIsIgnored() {
    view.onHeartbeat(hb("w1", 3));
    view.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 2L, null, WorkerState.DRAINING));

    assertThat(view.isDraining("w1")).isFalse();
    assertThat(view.epochOf("w1")).isEqualTo(3L);
  }
}
