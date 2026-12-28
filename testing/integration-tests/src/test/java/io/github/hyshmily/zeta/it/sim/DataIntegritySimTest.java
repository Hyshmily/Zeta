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
package io.github.hyshmily.zeta.it.sim;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.testkit.InMemoryMesh;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.WithSeededRandom;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.junit.ZetaMatrix;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * DST data-integrity scenarios: prefix-clear watermark race, transactional commit/rollback sync
 * deferral, and cluster-wide {@code clearAll} chaos suppression.
 */
@ZetaContractTest
@ZetaMatrix
class DataIntegritySimTest {

  @Test
  void blocksInFlightLoaderBehindPrefixClearWatermarkWithoutBlockingSiblings(VirtualClock clock) throws Exception {
    ExecutorService loaderPool = Executors.newSingleThreadExecutor(new ZetaThreadFactory("zeta-sim-prefix-load"));
    try (InMemoryMesh mesh = InMemoryMesh.builder().nodeCount(2).clock(clock).build(); RaceGate gate = new RaceGate()) {
      ZetaFixture local = mesh.node(0);
      ZetaFixture peer = mesh.node(1);
      GetPolicy opts = GetPolicy.defaults().noReport();

      Future<String> inFlight = loaderPool.submit(() ->
        local
          .zeta()
          .get(
            "users:1",
            key -> {
              gate.arriveAndWait("loaded-before-clear");
              return "stale-user";
            },
            opts
          )
      );
      gate.awaitArrivals("loaded-before-clear", 1);

      clock.advance(Duration.ofMillis(1));
      peer.zeta().invalidatePrefix("users:");
      peer.drainTasks();
      mesh.deliverAll();

      gate.release("loaded-before-clear");
      assertThat(inFlight.get(5, TimeUnit.SECONDS)).isEqualTo("stale-user");
      assertThat(local.rawCache().getIfPresent("users:1")).isNull();

      assertThat(local.zeta().get("orders:1", () -> "order-v1", opts)).isEqualTo("order-v1");
      assertThat(local.rawCache().getIfPresent("orders:1")).isNotNull();

      clock.advance(Duration.ofMillis(1));
      assertThat(local.zeta().get("users:1", () -> "fresh-user", opts)).isEqualTo("fresh-user");
      assertThat((Object) local.zeta().peek("users:1")).isEqualTo("fresh-user");
    } finally {
      loaderPool.shutdownNow();
      loaderPool.awaitTermination(2, TimeUnit.SECONDS);
    }
  }

  @Test
  void defersSyncedMutationsUntilCommitDropsOnRollbackAndHonorsImmediate(VirtualClock clock) {
    try (InMemoryMesh mesh = InMemoryMesh.builder().nodeCount(2).clock(clock).build()) {
      ZetaFixture writer = mesh.node(0);
      ZetaFixture peer = mesh.node(1);
      peer.zeta().put("tx:k", "old");
      peer.zeta().put("tx:imm", "old");

      TransactionSynchronizationManager.initSynchronization();
      TransactionSynchronizationManager.setActualTransactionActive(true);
      try {
        writer.zeta().put("tx:k", "rolled-back", PutPolicy.defaults());
        writer.zeta().invalidatePrefix("tx:");
        assertThat(writer.syncSink().count()).isZero();
        assertThat((Object) writer.zeta().peek("tx:k")).isNull();

        TransactionSynchronizationManager.getSynchronizations().forEach(sync ->
          sync.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK)
        );
      } finally {
        TransactionSynchronizationManager.clear();
      }
      writer.drainTasks();
      assertThat(writer.syncSink().count()).isZero();
      assertThat((Object) peer.zeta().peek("tx:k")).isEqualTo("old");

      TransactionSynchronizationManager.initSynchronization();
      TransactionSynchronizationManager.setActualTransactionActive(true);
      try {
        clock.advance(Duration.ofMillis(1));
        writer.zeta().invalidate("tx:imm", InvalidatePolicy.immediate());
        writer.drainTasks();
        assertThat(writer.syncSink().count()).isEqualTo(1);
        mesh.deliverAll();
        assertThat((Object) peer.zeta().peek("tx:imm")).isNull();

        clock.advance(Duration.ofMillis(1));
        writer.zeta().put("tx:k", "committed", PutPolicy.defaults());
        assertThat(writer.syncSink().count()).isEqualTo(1);
        TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
      } finally {
        TransactionSynchronizationManager.clear();
      }
      writer.drainTasks();
      assertThat(writer.syncSink().count()).isEqualTo(2);
      mesh.deliverAll();
      assertThat((Object) writer.zeta().peek("tx:k")).isEqualTo("committed");
      assertThat((Object) peer.zeta().peek("tx:k")).isNull();
    }
  }

  @Test
  @WithSeededRandom
  void propagatesClearAllUnderReorderAndDuplicatesAndSuppressesPreClearLoads(VirtualClock clock, RandomGenerator random)
    throws Exception {
    ExecutorService loaderPool = Executors.newSingleThreadExecutor(new ZetaThreadFactory("zeta-sim-clear-load"));
    try (
      InMemoryMesh mesh = InMemoryMesh.builder()
        .nodeCount(3)
        .clock(clock)
        .random(random)
        .reorder(true)
        .duplicateProbability(0.75d)
        .build();
      RaceGate gate = new RaceGate()
    ) {
      ZetaFixture origin = mesh.node(0);
      ZetaFixture peer1 = mesh.node(1);
      ZetaFixture peer2 = mesh.node(2);
      GetPolicy opts = GetPolicy.defaults().noReport();

      peer1.zeta().put("a:1", "old-1");
      peer2.zeta().put("a:2", "old-2");

      Future<String> staleLoad = loaderPool.submit(() ->
        peer1
          .zeta()
          .get(
            "a:inflight",
            key -> {
              gate.arriveAndWait("peer1-loading");
              return "pre-clear";
            },
            opts
          )
      );
      gate.awaitArrivals("peer1-loading", 1);

      clock.advance(Duration.ofMillis(1));
      origin.zeta().clearAll();
      origin.drainTasks();
      mesh.deliverAll();

      gate.release("peer1-loading");
      assertThat(staleLoad.get(5, TimeUnit.SECONDS)).isEqualTo("pre-clear");
      assertThat(peer1.rawCache().getIfPresent("a:1")).isNull();
      assertThat(peer1.rawCache().getIfPresent("a:inflight")).isNull();
      assertThat(peer2.rawCache().getIfPresent("a:2")).isNull();

      clock.advance(Duration.ofMillis(1));
      peer1.zeta().put("a:after", "survives", PutPolicy.localOnly());
      peer2.zeta().put("a:after", "survives", PutPolicy.localOnly());
      mesh.deliverAll();
      assertThat((Object) peer1.zeta().peek("a:after")).isEqualTo("survives");
      assertThat((Object) peer2.zeta().peek("a:after")).isEqualTo("survives");
    } finally {
      loaderPool.shutdownNow();
      loaderPool.awaitTermination(2, TimeUnit.SECONDS);
    }
  }
}
