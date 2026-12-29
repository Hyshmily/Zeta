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
package io.github.hyshmily.zeta.heat;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Pins all four lease-handoff arrival orders in {@link HeatDirectory} during join warm-up. */
@ZetaContractTest
class HeatDirectoryHandoffTest {

  @Test
  void handoffProtectsNewOwnerAfterStateFlipEvenWithoutRingMembershipChange() {
    ClusterHealth health = new ClusterHealth(30_000L);
    ConsistentHashRing ring = new ConsistentHashRing(100);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w3", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot snap = ring.reconcile(health);
    String key = findMigratingKey(snap);

    HeatDirectory heat = new HeatDirectory(128, 60_000L, Runnable::run, health, ring);
    assertThat(heat.grant(hot(key, 1L, "w1", 1L)).newlyHot()).isTrue();

    // w3 flips to ACTIVE while ring still holds [w1, w3] with w3 marked WARMING.
    health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w3", 1L, null, WorkerState.ACTIVE));
    HeatDirectory.LeaseOutcome transfer = heat.grant(hot(key, 1L, "w3", 1L));
    assertThat(transfer.applied()).isTrue();
    assertThat(transfer.newlyHot()).isFalse();

    // Late COOL from w1 reconciles ring unconditionally and is rejected as GHOST_COOL.
    HeatDirectory.LeaseOutcome ghost = heat.revoke(cool(key, 2L, "w1", 1L));
    assertThat(ghost.applied()).isFalse();
    assertThat(ghost.skipReason()).isEqualTo(HeatListener.SkipReason.GHOST_COOL);
    assertThat(heat.leaseOf(key).stamp().nodeId()).isEqualTo("w3");
  }

  @Test
  void handoffProtectsNewOwnerWhenActiveHeartbeatIsDelayedAndDuringMultiWarming() {
    ClusterHealth health = new ClusterHealth(30_000L);
    ConsistentHashRing ring = new ConsistentHashRing(50);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w2", 1L, null, WorkerState.WARMING));
    health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w3", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot snap = ring.reconcile(health);
    String key = findAnyWarmingKey(snap);

    HeatDirectory heat = new HeatDirectory(128, 60_000L, Runnable::run, health, ring);
    heat.grant(hot(key, 1L, "w1", 1L));

    // w3 already activated and emitted HOT while this App still views both w2 and w3 as WARMING.
    assertThat(heat.grant(hot(key, 1L, "w3", 1L)).newlyHot()).isFalse();
    HeatDirectory.LeaseOutcome ghost = heat.revoke(cool(key, 2L, "w1", 1L));
    assertThat(ghost.skipReason()).isEqualTo(HeatListener.SkipReason.GHOST_COOL);
    assertThat(heat.leaseOf(key).stamp().nodeId()).isEqualTo("w3");
  }

  @Test
  void oldOwnerCoolBeforeNewOwnerHotDoesNotBlockTakeoverOrLeaveZombieLease() {
    ClusterHealth health = new ClusterHealth(30_000L);
    ConsistentHashRing ring = new ConsistentHashRing(100);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w3", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot snap = ring.reconcile(health);
    String key = findMigratingKey(snap);

    HeatDirectory heat = new HeatDirectory(128, 60_000L, Runnable::run, health, ring);
    heat.grant(hot(key, 1L, "w1", 1L));

    // Same-owner COOL revokes cleanly so genuinely cold keys never leak zombie leases.
    HeatDirectory.LeaseOutcome revoked = heat.revoke(cool(key, 2L, "w1", 1L));
    assertThat(revoked.applied()).isTrue();
    assertThat(revoked.endReason()).isEqualTo(HeatLease.EndReason.COOL);
    assertThat(heat.isClusterHot(key)).isFalse();

    // New owner's HOT immediately overwrites w1's COOL tombstone.
    health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w3", 1L, null, WorkerState.ACTIVE));
    HeatDirectory.LeaseOutcome takeover = heat.grant(hot(key, 1L, "w3", 1L));
    assertThat(takeover.applied()).isTrue();
    assertThat(takeover.newlyHot()).isTrue();
    assertThat(heat.leaseOf(key).stamp().nodeId()).isEqualTo("w3");
  }

  @Test
  void newOwnerCoolRevokesStaleOldOwnerLeaseAfterActivation() {
    ClusterHealth health = new ClusterHealth(30_000L);
    ConsistentHashRing ring = new ConsistentHashRing(100);
    health.onHeartbeat(new WorkerHeartbeatMessage(1L, "w1", 1L, null, WorkerState.ACTIVE));
    health.onHeartbeat(new WorkerHeartbeatMessage(2L, "w3", 1L, null, WorkerState.WARMING));
    ConsistentHashRing.RingSnapshot snap = ring.reconcile(health);
    String key = findMigratingKey(snap);

    HeatDirectory heat = new HeatDirectory(128, 60_000L, Runnable::run, health, ring);
    heat.grant(hot(key, 1L, "w1", 1L));

    // w3 flips ACTIVE and sends COOL before this App ever saw HOT(w3).
    health.onHeartbeat(new WorkerHeartbeatMessage(3L, "w3", 1L, null, WorkerState.ACTIVE));
    HeatDirectory.LeaseOutcome revoked = heat.revoke(cool(key, 2L, "w3", 1L));
    assertThat(revoked.applied()).isTrue();
    assertThat(revoked.endReason()).isEqualTo(HeatLease.EndReason.COOL);
    assertThat(heat.isClusterHot(key)).isFalse();
    assertThat(ring.getActiveNodes()).isEqualTo(Set.of("w1", "w3"));
  }

  private static WorkerDecision hot(String key, long version, String nodeId, long epoch) {
    return new WorkerDecision(key, DecisionStamp.hot(version, nodeId, epoch), version);
  }

  private static WorkerDecision cool(String key, long version, String nodeId, long epoch) {
    return new WorkerDecision(key, DecisionStamp.cool(version, nodeId, epoch), version);
  }

  private static String findMigratingKey(ConsistentHashRing.RingSnapshot snap) {
    for (int i = 0; i < 10_000; i++) {
      String key = "handoff:" + i;
      if ("w3".equals(snap.locateWarming(key)) && "w1".equals(snap.locatePrimary(key))) {
        return key;
      }
    }
    throw new AssertionError("No migrating key found");
  }

  private static String findAnyWarmingKey(ConsistentHashRing.RingSnapshot snap) {
    for (int i = 0; i < 10_000; i++) {
      String key = "mwhandoff:" + i;
      if (snap.locateWarming(key) != null) {
        return key;
      }
    }
    throw new AssertionError("No warming key found");
  }
}
