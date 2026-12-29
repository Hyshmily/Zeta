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
package io.github.hyshmily.zeta.sharding;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Pins monotonic intra-epoch {@link WorkerState} tracking and unified single-ring topology semantics. */
@ZetaContractTest
class ClusterHealthWarmupTest {

  @Test
  void intraEpochStateAdvancesMonotonicallyAndEpochBumpResetsState(VirtualClock clock) {
    ClusterHealth health = new ClusterHealth(5_000L);
    long t0 = clock.monoMillis();

    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 10L, null, WorkerState.WARMING));
    assertThat(health.stateOf("w1")).isEqualTo(WorkerState.WARMING);
    assertThat(health.warmingWorkerCount()).isEqualTo(1);
    assertThat(health.drainingWorkerCount()).isZero();
    assertThat(health.getActiveWorkerIds()).isEmpty();
    assertThat(health.getWarmingWorkerIds()).containsExactly("w1");
    assertThat(health.getRoutableWorkerIds()).containsExactly("w1");
    assertThat(health.routableStateOf("w1", t0)).isEqualTo(WorkerState.WARMING);
    assertThat(health.routableEpochOf("w1", t0)).isEqualTo(10L);
    assertThat(health.matchesRoutableTopology(Set.of(), Set.of("w1"))).isTrue();
    assertThat(health.matchesRoutableTopology(Set.of("w1"), Set.of())).isFalse();

    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w1", 10L, null, WorkerState.ACTIVE));
    assertThat(health.stateOf("w1")).isEqualTo(WorkerState.ACTIVE);
    assertThat(health.warmingWorkerCount()).isZero();
    assertThat(health.getActiveWorkerIds()).containsExactly("w1");
    assertThat(health.matchesRoutableTopology(Set.of("w1"), Set.of())).isTrue();

    // Delayed WARMING heartbeat in the same epoch must not regress ACTIVE.
    health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w1", 10L, null, WorkerState.WARMING));
    assertThat(health.stateOf("w1")).isEqualTo(WorkerState.ACTIVE);

    health.onHeartbeat(new WorkerHeartbeatMessage(4L, "w1", 10L, null, WorkerState.DRAINING));
    assertThat(health.stateOf("w1")).isEqualTo(WorkerState.DRAINING);
    assertThat(health.drainingWorkerCount()).isEqualTo(1);
    assertThat(health.isDraining("w1")).isTrue();
    assertThat(health.isRoutable("w1", clock.monoMillis())).isFalse();
    assertThat(health.routableStateOf("w1", clock.monoMillis())).isNull();
    assertThat(health.routableEpochOf("w1", clock.monoMillis())).isEqualTo(HealthView.UNKNOWN_EPOCH);
    assertThat(health.isCurrentIncarnation("w1", 10L, clock.monoMillis())).isTrue();

    // Delayed ACTIVE or WARMING heartbeat in the same epoch must not regress DRAINING.
    clock.advanceMono(Duration.ofSeconds(1));
    health.onHeartbeat(new WorkerHeartbeatMessage(5L, "w1", 10L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(6L, "w1", 10L, null, WorkerState.WARMING));
    assertThat(health.stateOf("w1")).isEqualTo(WorkerState.DRAINING);
    assertThat(health.isAlive("w1")).isTrue();

    // Higher epoch replaces record fresh in WARMING.
    health.onHeartbeat(new WorkerHeartbeatMessage(7L, "w1", 11L, null, WorkerState.WARMING));
    assertThat(health.stateOf("w1")).isEqualTo(WorkerState.WARMING);
    assertThat(health.epochOf("w1")).isEqualTo(11L);
    assertThat(health.drainingWorkerCount()).isZero();
    assertThat(health.warmingWorkerCount()).isEqualTo(1);

    // Expired Worker leaves state counts while stateOf remains readable.
    clock.advanceMono(Duration.ofSeconds(6));
    assertThat(health.warmingWorkerCount()).isZero();
    assertThat(health.getWarmingWorkerIds()).isEmpty();
  }

  @Test
  void unifiedRingCoversAllFiveTopologiesAndReusesArraysOnStateFlip() {
    ClusterHealth health = new ClusterHealth(30_000L);
    ConsistentHashRing ring = new ConsistentHashRing(100);

    // (d) Cold bootstrap: 0 ACTIVE + 2 WARMING routes single-target to WARMING primary.
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.WARMING));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w2", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot cold = ring.reconcile(health);
    assertThat(cold.hasActive()).isFalse();
    assertThat(cold.hasWarming()).isTrue();
    for (int i = 0; i < 200; i++) {
      String key = "cold:" + i;
      String primary = ring.locateNode(key);
      assertThat(primary).isIn("w1", "w2");
      assertThat(ring.locateNode(key, health)).isEqualTo(primary);
      assertThat(ring.locateWarmingOwner(key)).isNull();
      ring.locateTargets(key, (p, w) -> {
        assertThat(p).isEqualTo(primary);
        assertThat(w).isNull();
      });
    }

    // State-only flip to ACTIVE keeps exact same owners for cold-bootstrap keys.
    String[] coldOwners = new String[200];
    for (int i = 0; i < coldOwners.length; i++) {
      coldOwners[i] = ring.locateNode("cold:" + i);
    }
    health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w1", 1L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(4L, "w2", 1L, null, WorkerState.ACTIVE));
    ConsistentHashRing.RingSnapshot active = ring.reconcile(health);
    assertThat(active.hasActive()).isTrue();
    assertThat(active.hasWarming()).isFalse();
    for (int i = 0; i < coldOwners.length; i++) {
      assertThat(ring.locateNode("cold:" + i)).isEqualTo(coldOwners[i]);
    }

    // (a) N -> N+1: locateNode stays ACTIVE primary while locateTargets adds WARMING shadow only for migrating keys.
    health.onHeartbeat(new WorkerHeartbeatMessage(5L, "w3", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot scaleOut = ring.reconcile(health);
    assertThat(scaleOut.nodes()).containsExactlyInAnyOrder("w1", "w2", "w3");
    assertThat(scaleOut.activeNodes()).containsExactlyInAnyOrder("w1", "w2");
    assertThat(scaleOut.warmingNodes()).containsExactly("w3");
    int dualCount = 0;
    for (int i = 0; i < 600; i++) {
      String key = "scale:" + i;
      String primary = ring.locateNode(key);
      assertThat(primary).isIn("w1", "w2");
      assertThat(ring.locateNode(key, health)).isEqualTo(primary);
      String warming = ring.locateWarmingOwner(key);
      if (warming != null) {
        assertThat(warming).isEqualTo("w3");
        dualCount++;
      }
      ring.locateTargets(key, (p, w) -> {
        assertThat(p).isEqualTo(primary);
        assertThat(w).isEqualTo(warming);
      });
    }
    assertThat(dualCount).isBetween(80, 320);

    // (b) N -> N+k simultaneous scale-out caps per-key fan-out at <= 2 targets.
    for (int w = 4; w <= 10; w++) {
      health.onHeartbeat(new WorkerHeartbeatMessage(w, "w" + w, 1L, null, WorkerState.WARMING));
    }
    ConsistentHashRing.RingSnapshot burst = ring.reconcile(health);
    for (int i = 0; i < 300; i++) {
      String key = "burst:" + i;
      Set<String> targets = new HashSet<>();
      burst.locateTargets(key, (p, w) -> {
        targets.add(p);
        if (w != null) {
          targets.add(w);
        }
      });
      assertThat(targets.size()).isBetween(1, 2);
      assertThat(targets).anyMatch(n -> n.equals("w1") || n.equals("w2"));
    }

    // (c) Rolling upgrade: DRAINING excluded from ring while remaining current incarnation;
    //     1-replica 0 ACTIVE + 1 DRAINING + 1 WARMING degrades to single-target WARMING primary.
    ClusterHealth rolling = new ClusterHealth(30_000L);
    ConsistentHashRing rollingRing = new ConsistentHashRing(50);
    rolling.onHeartbeat(new WorkerHeartbeatMessage(1L, "old", 1L, null, WorkerState.DRAINING));
    rolling.onHeartbeat(new WorkerHeartbeatMessage(2L, "new", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot rollingSnap = rollingRing.reconcile(rolling);
    assertThat(rolling.isCurrentIncarnation("old", 1L)).isTrue();
    assertThat(rollingSnap.nodes()).containsExactly("new");
    assertThat(rollingSnap.hasActive()).isFalse();
    assertThat(rollingRing.locateNode("roll:1", rolling)).isEqualTo("new");
    assertThat(rollingRing.locateWarmingOwner("roll:1")).isNull();
  }

  @Test
  void isOwnerMatchesEveryWarmingNodeBeforeFirstActiveNode() {
    ClusterHealth health = new ClusterHealth(30_000L);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w2", 1L, null, WorkerState.WARMING));
    health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w3", 1L, null, WorkerState.WARMING));
    health.onHeartbeat(new WorkerHeartbeatMessage(4L, "w4", 1L, null, WorkerState.ACTIVE));
    ConsistentHashRing ring = new ConsistentHashRing(50);
    ConsistentHashRing.RingSnapshot snap = ring.reconcile(health);

    String multiWarmKey = findKeyWithTwoWarmingBeforeActive(snap);
    assertThat(multiWarmKey).isNotNull();
    String firstWarm = snap.locateWarming(multiWarmKey);
    String primaryActive = snap.locatePrimary(multiWarmKey);
    String otherWarm = "w2".equals(firstWarm) ? "w3" : "w2";
    String otherActive = "w1".equals(primaryActive) ? "w4" : "w1";

    assertThat(ring.isOwner(multiWarmKey, firstWarm, health)).isTrue();
    assertThat(ring.isOwner(multiWarmKey, otherWarm, health)).isTrue();
    assertThat(ring.isOwner(multiWarmKey, primaryActive, health)).isTrue();
    assertThat(ring.isOwner(multiWarmKey, otherActive, health)).isFalse();
  }

  private static String findKeyWithTwoWarmingBeforeActive(ConsistentHashRing.RingSnapshot snap) {
    ConsistentHashRing onlyW1W2W4 = new ConsistentHashRing(50);
    onlyW1W2W4.rebuild(Set.of("w1", "w2", "w4"));
    ConsistentHashRing onlyW1W3W4 = new ConsistentHashRing(50);
    onlyW1W3W4.rebuild(Set.of("w1", "w3", "w4"));
    for (int i = 0; i < 20_000; i++) {
      String key = "mw:" + i;
      String firstWarm = snap.locateWarming(key);
      if (firstWarm == null) {
        continue;
      }
      // After skipping firstWarm, the next node must be the other WARMING node (not ACTIVE).
      String secondNode = "w2".equals(firstWarm) ? onlyW1W3W4.locateNode(key) : onlyW1W2W4.locateNode(key);
      if ("w2".equals(secondNode) || "w3".equals(secondNode)) {
        return key;
      }
    }
    throw new AssertionError("Expected a key with two consecutive warming nodes ahead of active");
  }
}
