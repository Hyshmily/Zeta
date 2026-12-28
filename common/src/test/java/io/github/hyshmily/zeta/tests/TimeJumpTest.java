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
package io.github.hyshmily.zeta.tests;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.AllowRealSleep;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Regression tests ensuring NTP wall-clock jumps never distort monotonic deadlines or liveness. */
@ZetaContractTest
class TimeJumpTest {

  private static WorkerHeartbeatMessage heartbeat(String workerId, long epoch) {
    return new WorkerHeartbeatMessage(0L, workerId, epoch, null);
  }

  @Test
  @AllowRealSleep(reason = "Verifies live monotonic axis ignores a wall-clock jump while real time elapses")
  void monotonicMillis_shouldIgnoreWallJump(VirtualClock clock) throws InterruptedException {
    clock.close();
    long before = TimeSource.monotonicMillis();
    Thread.sleep(20L);
    long after = TimeSource.monotonicMillis();

    assertThat(after).isGreaterThanOrEqualTo(before);
    assertThat(Math.abs(after - before)).isLessThan(1_000L);
  }

  @Test
  void currentTimeMillis_shouldReflectWallJump(VirtualClock clock) {
    long before = TimeSource.currentTimeMillis();
    clock.skewWall(Duration.ofSeconds(60));
    assertThat(TimeSource.currentTimeMillis() - before).isEqualTo(60_000L);
  }

  @Test
  void ttlDeadline_shouldBeMintedOnTheMonotonicAxis(VirtualClock clock) {
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    clock.skewWall(Duration.ofSeconds(60));
    long mono = TimeSource.monotonicMillis();

    CacheEntry entry = CacheEntry.create("v", 1L, 30_000L, ttlPolicy.hardExpireAt(30_000L), 0L, Long.MAX_VALUE);

    assertThat(entry.getHardExpireAtMs()).isBetween(mono, mono + 30_000L);
    assertThat(entry.getHardExpireAtMs()).isLessThan(TimeSource.currentTimeMillis());
  }

  @Test
  void wallJumpAfterTheBuild_shouldNotExpireAStoredEntry(VirtualClock clock) {
    TtlPolicy ttlPolicy = new TtlPolicy(new ZetaCacheProperties());
    CacheEntry entry = CacheEntry.create("v", 1L, 30_000L, ttlPolicy.hardExpireAt(30_000L), 0L, Long.MAX_VALUE);

    clock.skewWall(Duration.ofSeconds(60));

    assertThat(entry.getHardExpireAtMs()).isLessThan(TimeSource.currentTimeMillis());
    assertThat(ttlPolicy.isLogicallyExpired(entry)).isFalse();
    assertThat(ttlPolicy.isLive(entry)).isTrue();
  }

  @Test
  void forwardWallJump_shouldNotKillAliveWorkers(VirtualClock clock) {
    HealthView view = new ClusterHealth(5_000L);
    view.onHeartbeat(heartbeat("w1", 1L));

    clock.skewWall(Duration.ofSeconds(60));

    assertThat(view.getAliveWorkerIds()).contains("w1");
    assertThat(view.isClusterHealthy()).isTrue();
  }

  @Test
  void backwardWallJump_shouldNotReviveDeadWorkers(VirtualClock clock) {
    HealthView view = new ClusterHealth(5_000L);
    view.onHeartbeat(heartbeat("w1", 1L));

    clock.advanceMono(Duration.ofSeconds(10));
    assertThat(view.getAliveWorkerIds()).doesNotContain("w1");

    clock.skewWall(Duration.ofSeconds(-60));
    assertThat(view.getAliveWorkerIds()).doesNotContain("w1");
  }

  @Test
  void negativeMonotonicAxis_shouldKeepLivenessAndTheHealthCacheHonest() {
    TimeSource.freeze(VirtualClock.DEFAULT_WALL_MS, -1_000L);
    try {
      HealthView view = new ClusterHealth(5_000L);
      view.onHeartbeat(heartbeat("w1", 1L));

      assertThat(view.getAliveWorkerIds()).containsExactly("w1");
      assertThat(view.isClusterHealthy()).isTrue();

      TimeSource.freeze(VirtualClock.DEFAULT_WALL_MS, 6_000L);

      assertThat(view.getAliveWorkerIds()).doesNotContain("w1");
      assertThat(view.isClusterHealthy()).isFalse();
    } finally {
      TimeSource.unfreeze();
    }
  }
}
