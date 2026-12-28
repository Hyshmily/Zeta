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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import org.junit.jupiter.api.Test;

/**
 * Pins the cluster lease contract: version and incarnation ordering on grant, the COOL tombstone
 * that keeps a late HOT from resurrecting a revoked lease, and the business signal that must fire
 * only for a lease that was actually hot.
 */
@ZetaContractTest
class HeatDirectoryTest {

  private static final String KEY = "quotes:q-1";
  private static final String NODE = "worker-1";

  private static HeatDirectory directory(Executor executor) {
    return new HeatDirectory(1_000, 60_000L, executor, null, null);
  }

  private static WorkerDecision hot(long version, long epoch) {
    return new WorkerDecision(KEY, DecisionStamp.hot(version, NODE, epoch), version);
  }

  private static WorkerDecision cool(long version, long epoch) {
    return new WorkerDecision(KEY, DecisionStamp.cool(version, NODE, epoch), version);
  }

  @Test
  void grant_shouldReportNewlyHotOnlyForTheFirstLease() {
    HeatDirectory heat = directory(Runnable::run);

    assertThat(heat.grant(hot(1L, 1L)).newlyHot()).isTrue();
    assertThat(heat.grant(hot(2L, 1L)).newlyHot()).isFalse();
    assertThat(heat.isClusterHot(KEY)).isTrue();
    assertThat(heat.liveStampOf(KEY).version()).isEqualTo(2L);
  }

  @Test
  void grant_shouldRejectAnOlderDecisionFromTheSameIncarnation() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(2L, 1L));

    HeatDirectory.LeaseOutcome result = heat.grant(hot(1L, 1L));

    assertThat(result.applied()).isFalse();
    assertThat(result.skipReason()).isEqualTo(HeatListener.SkipReason.VERSION_STALE);
    assertThat(heat.liveStampOf(KEY).version()).isEqualTo(2L);
  }

  @Test
  void grant_shouldReturnTheDeadLeaseItReplaces() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(9L, 1L));

    HeatDirectory.LeaseOutcome result = heat.grant(hot(1L, 2L));

    assertThat(result.applied()).isTrue();
    assertThat(result.newlyHot()).isTrue();
    assertThat(heat.liveStampOf(KEY).epoch()).isEqualTo(2L);
    // The restarted Worker's lease is gone, and the replacement is the only record that could
    // report its end: the caller pairs the business onHot for incarnation 1 before the new grant.
    assertThat(result.endedLease()).isNotNull();
    assertThat(result.endedLease().stamp().epoch()).isEqualTo(1L);
  }

  @Test
  void grant_shouldSkipADecisionWhoseOwnIncarnationIsGone() {
    HeatDirectory heat = new HeatDirectory(1_000, 60_000L, Runnable::run, new ClusterHealth(300_000L), null);

    HeatDirectory.LeaseOutcome result = heat.grant(hot(1L, 1L));

    assertThat(result.applied()).isFalse();
    assertThat(result.skipReason()).isEqualTo(HeatListener.SkipReason.INCARNATION_DEAD);
    assertThat(heat.liveStampOf(KEY)).isNull();
  }

  @Test
  void revoke_shouldReportTheEndedLeaseAndStopReportingTheKeyHot() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(1L, 1L));

    HeatDirectory.LeaseOutcome result = heat.revoke(cool(2L, 1L));

    assertThat(result.applied()).isTrue();
    assertThat(result.endReason()).isEqualTo(HeatLease.EndReason.COOL);
    assertThat(result.endedLease()).isNotNull();
    assertThat(result.endedLease().stamp().isHot()).isTrue();
    assertThat(heat.isClusterHot(KEY)).isFalse();
    assertThat(heat.liveStampOf(KEY).isCool()).as("a COOL tombstone is the table's own record").isTrue();
  }

  @Test
  void revoke_shouldWriteATombstoneForAColdKeyWithoutTheBusinessSignal() {
    HeatDirectory heat = directory(Runnable::run);

    HeatDirectory.LeaseOutcome result = heat.revoke(cool(1L, 1L));

    assertThat(result.applied()).isTrue();
    assertThat(result.endedLease()).isNull();
    assertThat(result.endReason()).isNull();
    assertThat(heat.liveStampOf(KEY).isCool()).isTrue();
  }

  @Test
  void grant_shouldRejectALateHotBelowTheCoolTombstone() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(5L, 1L));
    heat.revoke(cool(6L, 1L));

    HeatDirectory.LeaseOutcome late = heat.grant(hot(6L, 1L));
    HeatDirectory.LeaseOutcome newer = heat.grant(hot(7L, 1L));

    assertThat(late.applied()).isFalse();
    assertThat(late.skipReason()).isEqualTo(HeatListener.SkipReason.VERSION_STALE);
    assertThat(newer.applied()).isTrue();
    assertThat(heat.isClusterHot(KEY)).isTrue();
  }

  @Test
  void revoke_shouldEndAHotLeaseWhoseIncarnationIsGone() {
    HealthView health = mock(HealthView.class);
    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(true);
    HeatDirectory heat = new HeatDirectory(1_000, 60_000L, Runnable::run, health, null);
    heat.grant(hot(1L, 1L));
    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(false);

    HeatDirectory.LeaseOutcome result = heat.revoke(cool(2L, 1L));

    assertThat(result.applied()).isTrue();
    assertThat(result.endReason()).isEqualTo(HeatLease.EndReason.INCARNATION_DEAD);
    assertThat(result.endedLease()).isNotNull();
    assertThat(result.endedLease().key()).isEqualTo(KEY);
  }

  @Test
  void revoke_shouldTreatASameNodeNewerEpochAsADeadIncarnation() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(1L, 1L));

    HeatDirectory.LeaseOutcome result = heat.revoke(cool(2L, 2L));

    assertThat(result.applied()).isTrue();
    assertThat(result.endReason()).isEqualTo(HeatLease.EndReason.INCARNATION_DEAD);
    assertThat(result.endedLease()).isNotNull();
    assertThat(result.endedLease().stamp().epoch()).isEqualTo(1L);
  }

  @Test
  void setPassiveEndSink_shouldAcceptNullToDetachTheCallback() {
    List<String> ended = new ArrayList<>();
    HeatDirectory heat = new HeatDirectory(1_000, 60_000L, Runnable::run, new ClusterHealth(300_000L), null);
    heat.setPassiveEndSink((lease, reason) -> ended.add(reason + ":" + lease.key()));
    heat.setPassiveEndSink(null);
    heat.grant(hot(1L, 1L));

    assertThat(heat.isClusterHot(KEY)).isFalse();
    assertThat(ended).isEmpty();
  }

  @Test
  void isClusterHot_shouldEndALeaseWhoseIncarnationIsGone() {
    List<String> ended = new ArrayList<>();
    HealthView health = mock(HealthView.class);
    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(true);
    HeatDirectory heat = new HeatDirectory(1_000, 60_000L, Runnable::run, health, null);
    heat.setPassiveEndSink((lease, reason) -> ended.add(reason + ":" + lease.key()));
    heat.grant(hot(1L, 1L));
    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(false);

    assertThat(heat.isClusterHot(KEY)).isFalse();
    assertThat(ended).containsExactly("INCARNATION_DEAD:" + KEY);
  }

  // ── connect-time snapshot difference ──

  /**
   * A COOL sent while this instance was disconnected was never received, and a HOT lease has no
   * finite lifetime: the snapshot's difference check is the only thing that can end it.
   */
  @Test
  void absentLeases_shouldListALeaseTheSnapshotDidNotList() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(4L, 1L));

    List<HeatLease> absent = heat.absentLeases(NODE, 1L, 9L, java.util.Set.of("other-key"));

    assertThat(absent).extracting(HeatLease::key).containsExactly(KEY);
    assertThat(heat.revokeAbsent(KEY, NODE, 1L, 9L)).isNotNull();
    assertThat(heat.isClusterHot(KEY)).isFalse();
  }

  /** A lease above the fence was granted after the walk passed its bin: the snapshot cannot judge it. */
  @Test
  void absentLeases_shouldLeaveALeaseAboveTheFence() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(10L, 1L));

    assertThat(heat.absentLeases(NODE, 1L, 9L, java.util.Set.of())).isEmpty();
    assertThat(heat.revokeAbsent(KEY, NODE, 1L, 9L)).isNull();
    assertThat(heat.isClusterHot(KEY)).isTrue();
  }

  /** A listed key is live heat whether or not its grant has been applied yet. */
  @Test
  void absentLeases_shouldLeaveAListedKey() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(4L, 1L));

    assertThat(heat.absentLeases(NODE, 1L, 9L, java.util.Set.of(KEY))).isEmpty();
    assertThat(heat.isClusterHot(KEY)).isTrue();
  }

  /** Another incarnation's lease is not this snapshot's to revoke. */
  @Test
  void absentLeases_shouldIgnoreAnotherIncarnation() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(4L, 2L));

    assertThat(heat.absentLeases(NODE, 1L, 9L, java.util.Set.of())).isEmpty();
    assertThat(heat.revokeAbsent(KEY, NODE, 1L, 9L)).isNull();
    assertThat(heat.isClusterHot(KEY)).isTrue();
  }

  /**
   * A snapshot names an incarnation, and a Worker that restarted before the revocation was applied
   * leaves leases whose owner is gone. Their end is the passive incarnation-death path, never a
   * COOL tombstone owned by an incarnation no later decision can outrank.
   */
  @Test
  void revokeAbsent_shouldRefuseWhenTheSnapshotIncarnationIsGone() {
    HealthView health = mock(HealthView.class);
    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(true);
    HeatDirectory heat = new HeatDirectory(1_000, 60_000L, Runnable::run, health, null);
    heat.grant(hot(4L, 1L));
    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(false);

    assertThat(heat.revokeAbsent(KEY, NODE, 1L, 9L)).isNull();
    assertThat(heat.isClusterHot(KEY)).as("the passive path owns the end, not this revocation").isFalse();
  }

  /**
   * The tombstone is written at the lease's own version, which is the only one provably at or below
   * every decision the Worker has yet to send: a duplicate of the revoked HOT must not resurrect the
   * lease, and a genuine re-promotion above it must still land.
   */
  @Test
  void revokeAbsent_shouldBlockADuplicateHotAndAcceptANewerOne() {
    HeatDirectory heat = directory(Runnable::run);
    heat.grant(hot(4L, 1L));
    heat.revokeAbsent(KEY, NODE, 1L, 9L);

    assertThat(heat.grant(hot(4L, 1L)).applied())
      .as("the duplicated HOT is the lease just revoked")
      .isFalse();
    assertThat(heat.isClusterHot(KEY)).isFalse();

    assertThat(heat.grant(hot(5L, 1L)).newlyHot()).isTrue();
    assertThat(heat.isClusterHot(KEY)).isTrue();
  }

  @Test
  void cleanUp_shouldReclaimDeadIncarnationLeases() {
    List<String> ended = new ArrayList<>();
    HealthView health = mock(HealthView.class);
    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(true);
    when(health.isCurrentIncarnation(eq(NODE), eq(1L), anyLong())).thenReturn(true);
    HeatDirectory heat = new HeatDirectory(1_000, 60_000L, Runnable::run, health, null);
    heat.setPassiveEndSink((lease, reason) -> ended.add(reason + ":" + lease.key()));
    heat.grant(hot(1L, 1L));

    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(false);
    when(health.isCurrentIncarnation(eq(NODE), eq(1L), anyLong())).thenReturn(false);
    heat.cleanUp();

    assertThat(ended).containsExactly("INCARNATION_DEAD:" + KEY);
    assertThat(heat.leaseOf(KEY)).isNull();
  }

  /**
   * A newer-epoch grant arriving while cleanUp() is sweeping the old epoch must keep the Worker
   * tracked, so if the newer incarnation also dies later a subsequent cleanUp() still reclaims it.
   */
  @Test
  void cleanUp_shouldKeepWorkerTrackedWhenNewerEpochGrantRacesSweep() {
    List<Long> endedEpochs = new ArrayList<>();
    HealthView health = mock(HealthView.class);
    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(true);
    when(health.isCurrentIncarnation(eq(NODE), eq(1L), anyLong())).thenReturn(true);
    HeatDirectory heat = new HeatDirectory(1_000, 60_000L, Runnable::run, health, null);
    heat.setPassiveEndSink((lease, reason) -> {
      endedEpochs.add(lease.stamp().epoch());
      if (lease.stamp().epoch() == 1L) {
        // Re-grant the same key under epoch 2 after the sweep iterator already passed this entry.
        heat.grant(hot(1L, 2L));
      }
    });
    heat.grant(hot(1L, 1L));

    when(health.isCurrentIncarnation(NODE, 1L)).thenReturn(false);
    when(health.isCurrentIncarnation(eq(NODE), eq(1L), anyLong())).thenReturn(false);
    when(health.isCurrentIncarnation(NODE, 2L)).thenReturn(true);
    when(health.isCurrentIncarnation(eq(NODE), eq(2L), anyLong())).thenReturn(true);
    heat.cleanUp();

    assertThat(heat.isClusterHot(KEY)).isTrue();
    assertThat(endedEpochs).containsExactly(1L);

    when(health.isCurrentIncarnation(NODE, 2L)).thenReturn(false);
    when(health.isCurrentIncarnation(eq(NODE), eq(2L), anyLong())).thenReturn(false);
    heat.cleanUp();

    assertThat(endedEpochs).containsExactly(1L, 2L);
    assertThat(heat.leaseOf(KEY)).isNull();
  }

  @Test
  void stripPrefix_shouldReturnSuffixOnMatchAndNullOtherwise() {
    HeatDirectory heat = directory(Runnable::run);
    HeatLease lease = heat.grant(hot(1L, 1L)).grantedLease();
    assertThat(lease).isNotNull();

    assertThat(lease.stripPrefix("quotes:")).isEqualTo("q-1");
    assertThat(lease.stripPrefix("orders:")).isNull();
    assertThat(lease.stripPrefix("quotes_audit:")).isNull();
    assertThatThrownBy(() -> lease.stripPrefix("   ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> lease.stripPrefix(null)).isInstanceOf(IllegalArgumentException.class);
  }
}
