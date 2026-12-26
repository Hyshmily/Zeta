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

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.InMemoryMesh;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.WithSeededRandom;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.junit.ZetaMatrix;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.stub.ServerCallStreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.random.RandomGenerator;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/**
 * DST resilience scenarios: Worker quorum loss and self-heal, slow consumer backpressure isolation,
 * and consistent-hash ring rebalance convergence.
 */
@ZetaContractTest
@ZetaMatrix
class ClusterResilienceSimTest {

  @Test
  void revokesClusterAuthorityBelowOneThirdQuorumAndSelfHealsOnHeartbeat(VirtualClock clock) {
    try (InMemoryMesh mesh = InMemoryMesh.builder().nodeCount(2).workerId("w0").clock(clock).build()) {
      ZetaFixture node = mesh.node(0);
      ClusterHealth health = node.clusterHealth();

      health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w0", 1L, "test-app"));
      health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, "test-app"));
      health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w2", 1L, "test-app"));
      health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w3", 1L, "test-app"));
      node.ring().rebuildIfPossible(health);
      assertThat(health.isClusterHealthy()).isTrue();

      node.heavyKeeper().addDirect("res:k1", 20L);
      mesh.routeDecision(0, WireCodec.encodeDecision("res:k1", DecisionKind.HOT, 10L, 1L, 1L, "w1", "test-app"));
      mesh.deliverAll();
      assertThat(node.heatView().isClusterHot("res:k1")).isTrue();
      assertThat(node.heatView().isLocalHot("res:k1")).isTrue();

      clock.advance(Duration.ofSeconds(3));
      health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w0", 1L, "test-app"));
      clock.advance(Duration.ofSeconds(3));

      // 1 of 4 observed Workers alive (< ceil(4/3) = 2): cluster degrades, dead Worker's lease ends, local heat survives.
      assertThat(health.isClusterHealthy()).isFalse();
      assertThat(node.heatView().isClusterHot("res:k1")).isFalse();
      assertThat(node.heatView().isLocalHot("res:k1")).isTrue();

      health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w0", 1L, "test-app"));
      health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w1", 1L, "test-app"));
      node.ring().rebuildIfPossible(health);
      assertThat(health.isClusterHealthy()).isTrue();

      mesh.routeDecision(0, WireCodec.encodeDecision("res:k1", DecisionKind.HOT, 11L, 1L, 2L, "w1", "test-app"));
      mesh.deliverAll();
      assertThat(node.heatView().isClusterHot("res:k1")).isTrue();
    }
  }

  @Test
  void isolatesSlowConsumerDropsExcessSyncAndPrioritizesControlOnDrain() {
    SessionRegistry registry = new SessionRegistry();
    FakeObserver slow = new FakeObserver(false);
    FakeObserver fast = new FakeObserver(true);
    try (RecordingExecutor drain = RecordingExecutor.direct()) {
      registry.open("slow-app", slow, null, 4, 128, drain);
      registry.open("fast-app", fast, null, 16, 16 * 1024, drain);

      WireFrame bigSync = WireCodec.encodeSync("app", "origin", 1L, SyncType.INVALIDATE, 1L, 10L, "x".repeat(80));
      WireFrame hotControl = WireCodec.encodeDecision("hot:prio", DecisionKind.HOT, 1L, 1L, 1L, "w0", "app");

      for (int i = 0; i < 6; i++) {
        registry.broadcast(bigSync);
      }
      registry.broadcast(hotControl);

      assertThat(fast.received).hasSize(7);
      assertThat(slow.received).isEmpty();
      assertThat(registry.dropped()).isGreaterThan(0L);

      slow.ready = true;
      if (slow.onReady != null) {
        slow.onReady.run();
      }
      drain.runAll();

      assertThat(slow.received).isNotEmpty();
      assertThat(slow.received.get(0).tag()).isEqualTo(WireFrame.TAG_DECISION);
      assertThat(fast.received).hasSize(7);
    } finally {
      registry.closeAll();
    }
  }

  @Test
  @WithSeededRandom
  void convergesRingMappingsIndependentOfOrderAndLimitsRemappingOnShrink(RandomGenerator random) {
    List<String> workers = new ArrayList<>(List.of("w-alpha", "w-beta", "w-gamma", "w-delta", "w-epsilon"));
    List<String> keys = new ArrayList<>(200);
    for (int i = 0; i < 200; i++) {
      keys.add("key:" + i + ":" + random.nextInt(10_000));
    }

    ConsistentHashRing ringA = new ConsistentHashRing(128);
    ConsistentHashRing ringB = new ConsistentHashRing(128);
    ClusterHealth healthA = new ClusterHealth(10_000L, 0L, false, 0L, 0);
    ClusterHealth healthB = new ClusterHealth(10_000L, 0L, false, 0L, 0);

    for (String worker : workers) {
      healthA.onHeartbeat(new WorkerHeartbeatMessage(1L, worker, 1L, "app"));
    }
    List<String> shuffled = new ArrayList<>(workers);
    for (int i = shuffled.size() - 1; i > 0; i--) {
      Collections.swap(shuffled, i, random.nextInt(i + 1));
    }
    for (String worker : shuffled) {
      healthB.onHeartbeat(new WorkerHeartbeatMessage(1L, worker, 1L, "app"));
    }

    ringA.rebuildIfPossible(healthA);
    ringB.rebuildIfPossible(healthB);

    Map<String, String> before = new HashMap<>();
    for (String key : keys) {
      String ownerA = ringA.locateNode(key);
      String ownerB = ringB.locateNode(key);
      assertThat(ownerA).isNotNull().isEqualTo(ownerB);
      before.put(key, ownerA);
    }

    String removed = workers.get(random.nextInt(workers.size()));
    Set<String> remaining = new HashSet<>(workers);
    remaining.remove(removed);
    ringA.rebuild(remaining);

    for (String key : keys) {
      String previousOwner = before.get(key);
      String nextOwner = ringA.locateNode(key);
      assertThat(nextOwner).isNotNull().isNotEqualTo(removed);
      if (!removed.equals(previousOwner)) {
        assertThat(nextOwner).isEqualTo(previousOwner);
      }
    }
  }

  private static final class FakeObserver extends ServerCallStreamObserver<WireFrame> {

    final List<WireFrame> received = new ArrayList<>();

    @Nullable
    Runnable onReady;

    volatile boolean ready;

    FakeObserver(boolean ready) {
      this.ready = ready;
    }

    @Override
    public void onNext(WireFrame value) {
      received.add(value);
    }

    @Override
    public void onError(Throwable t) {}

    @Override
    public void onCompleted() {}

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public void setOnCancelHandler(Runnable onCancelHandler) {}

    @Override
    public void setCompression(String compression) {}

    @Override
    public boolean isReady() {
      return ready;
    }

    @Override
    public void setOnReadyHandler(Runnable onReadyHandler) {
      this.onReady = onReadyHandler;
    }

    @Override
    public void request(int count) {}

    @Override
    public void setMessageCompression(boolean enable) {}

    @Override
    public void disableAutoInboundFlowControl() {}
  }
}
