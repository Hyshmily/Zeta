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

import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * Cluster-wide view of Worker health, maintained by consuming periodic
 * {@link WorkerHeartbeatMessage} broadcasts from all Worker nodes.
 */
@Internal
public interface HealthView {
  /** Sentinel returned by {@link #epochOf} for Workers with no health record. */
  long UNKNOWN_EPOCH = -1L;

  /**
   * Get the {@link io.github.hyshmily.zeta.util.TimeSource#monotonicMillis()
   * monotonic} timestamp (milliseconds since boot, not wall-clock) of the last
   * heartbeat received from any Worker; {@code 0} when none has arrived yet.
   */
  long getLastAnyHeartbeatTime();

  /** Record a heartbeat from a Worker. */
  void onHeartbeat(WorkerHeartbeatMessage hb);

  /** Remove all records for a Worker. */
  void removeRecord(String workerId);

  /**
   * Set the minimum number of alive workers for cluster health.
   * When {@code <= 0}, the threshold is one third of the observed Worker count
   * (rounded up, minimum 1) — see {@link #isClusterHealthy()}.
   */
  void setMinAliveWorkers(int minAliveWorkers);

  /**
   * Whether the cluster is considered healthy (at least the minimum alive threshold;
   * by default one third of observed Workers, minimum 1).
   */
  boolean isClusterHealthy();

  /** Get the IDs of Workers currently considered alive. */
  Set<String> getAliveWorkerIds();

  /**
   * Get the IDs of Workers eligible to receive new routed traffic (alive and not draining).
   * Implementations without draining support treat every alive Worker as routable.
   */
  default Set<String> getRoutableWorkerIds() {
    return getAliveWorkerIds();
  }

  /**
   * Returns the number of Workers currently considered alive without materializing a set when the
   * implementation can count its records directly.
   */
  default int aliveWorkerCount() {
    return getAliveWorkerIds().size();
  }

  /**
   * Whether the alive set is exactly {@code expected} — the comparison-only form of
   * {@code getAliveWorkerIds().equals(expected)}, for callers that reconcile against a set they
   * already hold and would otherwise allocate a fresh set per probe.
   *
   * <p>Implementations with direct access to their records answer without materialising
   * anything; the result must equal {@code getAliveWorkerIds().equals(expected)}.
   *
   * @param expected the Worker-ID set to compare the alive set against; never {@code null}
   * @return {@code true} if the alive set equals {@code expected}
   */
  default boolean matchesAliveWorkers(Set<String> expected) {
    return getAliveWorkerIds().equals(expected);
  }

  /**
   * Whether the routable set (alive and not draining) equals {@code expected}.
   *
   * @param expected the Worker-ID set to compare the routable set against; never {@code null}
   * @return {@code true} if the routable set equals {@code expected}
   */
  default boolean matchesRoutableWorkers(Set<String> expected) {
    return matchesAliveWorkers(expected);
  }

  /** Get the IDs of all known Workers. */
  Set<String> getAllWorkerIds();

  /**
   * Whether the given Worker is currently considered alive (ready and inside its
   * effective liveness window) — the same liveness judgment the ring
   * and report path use. Unknown Workers are never alive.
   *
   * @param workerId the Worker node ID
   * @return {@code true} if the Worker is alive
   */
  boolean isAlive(String workerId);

  /**
   * Timestamp-threading form of {@link #isAlive(String)}: judges the Worker against a
   * caller-supplied {@link io.github.hyshmily.zeta.util.TimeSource#monotonicMillis()
   * monotonic} instant. A walk over several Workers samples the clock once instead of
   * once per probe. Implementations without a cheaper form delegate to
   * {@link #isAlive(String)}.
   *
   * @param workerId the Worker node ID
   * @param now      the monotonic instant to judge against
   * @return {@code true} if the Worker's heartbeat is fresh as of {@code now}
   */
  default boolean isAlive(String workerId, long now) {
    return isAlive(workerId);
  }

  /**
   * Get the IDs of Workers currently in {@link WorkerState#ACTIVE} and inside their liveness window.
   * Implementations without lifecycle states treat every routable Worker as active.
   */
  default Set<String> getActiveWorkerIds() {
    return getRoutableWorkerIds();
  }

  /**
   * Get the IDs of Workers currently in {@link WorkerState#WARMING} and inside their liveness
   * window. Implementations without warm-up support return an empty set.
   */
  default Set<String> getWarmingWorkerIds() {
    return Set.of();
  }

  /**
   * Returns the number of alive Workers currently in {@link WorkerState#WARMING}.
   */
  default int warmingWorkerCount() {
    return getWarmingWorkerIds().size();
  }

  /**
   * Returns the number of alive Workers currently in {@link WorkerState#DRAINING}.
   */
  default int drainingWorkerCount() {
    return 0;
  }

  /**
   * Whether the alive {@code (ACTIVE, WARMING)} topology exactly equals {@code (active, warming)}.
   *
   * @param active  expected {@link WorkerState#ACTIVE} Worker-ID set; never {@code null}
   * @param warming expected {@link WorkerState#WARMING} Worker-ID set; never {@code null}
   * @return {@code true} if both partitions match exactly
   */
  default boolean matchesRoutableTopology(Set<String> active, Set<String> warming) {
    return warming.isEmpty()
      ? matchesRoutableWorkers(active)
      : getActiveWorkerIds().equals(active) && getWarmingWorkerIds().equals(warming);
  }

  /**
   * Returns the last recorded {@link WorkerState} for {@code workerId}, or {@code null} if unknown.
   */
  default @Nullable WorkerState stateOf(String workerId) {
    return isDraining(workerId) ? WorkerState.DRAINING : isAlive(workerId) ? WorkerState.ACTIVE : null;
  }

  /**
   * Returns {@link WorkerState#ACTIVE} or {@link WorkerState#WARMING} when {@code workerId} is
   * alive and routable as of {@code now}, or {@code null} otherwise.
   */
  default @Nullable WorkerState routableStateOf(String workerId, long now) {
    return isRoutable(workerId, now) ? WorkerState.ACTIVE : null;
  }

  /**
   * Returns the Worker's current epoch if it is alive and routable as of {@code now}, or
   * {@link #UNKNOWN_EPOCH} otherwise.
   */
  default long routableEpochOf(String workerId, long now) {
    return isRoutable(workerId, now) ? aliveEpochOf(workerId, now) : UNKNOWN_EPOCH;
  }

  /**
   * Whether the given Worker is eligible for new routed traffic as of {@code now} (alive and not
   * draining).
   *
   * @param workerId the Worker node ID
   * @param now      the monotonic instant to judge against
   * @return {@code true} if the Worker is routable as of {@code now}
   */
  default boolean isRoutable(String workerId, long now) {
    return isAlive(workerId, now);
  }

  /**
   * Whether the given Worker has reported itself as draining in its current incarnation.
   *
   * @param workerId the Worker node ID
   * @return {@code true} if the Worker is known and draining
   */
  default boolean isDraining(String workerId) {
    return false;
  }

  /**
   * The current epoch (restart incarnation) of the given Worker, or
   * {@link #UNKNOWN_EPOCH} when the Worker has never been seen (or its record
   * was removed after confirmation of death).
   *
   * @param workerId the Worker node ID
   * @return the Worker's current epoch, or {@link #UNKNOWN_EPOCH}
   */
  long epochOf(String workerId);

  /**
   * Whether the given Worker is <b>the current incarnation</b> and alive:
   * a health record exists, its epoch equals {@code epoch} (no restart since
   * the stamp was issued), and the Worker passes the same liveness judgment
   * as {@link #isAlive(String)}.
   *
   * <p>This is the fused Decision-Validity probe (design decisions: hot state) for the
   * Worker-HOT read path: one map lookup answers "alive AND same
   * incarnation" instead of the two lookups {@code isAlive(id) &&
   * epochOf(id) == epoch} needs. Implementations must keep the two forms
   * observationally equivalent.
   *
   * @param workerId the Worker node ID that issued the stamp (never {@code null})
   * @param epoch    the epoch captured in the stamp
   * @return {@code true} if the Worker is alive and has not restarted since
   */
  default boolean isCurrentIncarnation(String workerId, long epoch) {
    return isAlive(workerId) && epochOf(workerId) == epoch;
  }

  /**
   * Timestamp-threading form of {@link #isCurrentIncarnation(String, long)}: the same judgment
   * against a caller-supplied {@link io.github.hyshmily.zeta.util.TimeSource#monotonicMillis()
   * monotonic} instant, so a walk over several Workers or leases samples the clock once instead of
   * once per probe. Implementations without a cheaper form delegate to the two-argument overload.
   *
   * @param workerId the Worker node ID that issued the stamp (never {@code null})
   * @param epoch    the epoch captured in the stamp
   * @param now      the monotonic instant to judge against
   * @return {@code true} if the Worker is alive as of {@code now} and has not restarted since
   */
  default boolean isCurrentIncarnation(String workerId, long epoch, long now) {
    return isCurrentIncarnation(workerId, epoch);
  }

  /**
   * Returns the Worker's current epoch if it is alive as of {@code now}, or
   * {@link #UNKNOWN_EPOCH} otherwise.
   *
   * <p>Fused form of {@code epochOf(id)} + {@code isCurrentIncarnation(id, epoch, now)} so callers
   * that collect routable Worker epochs pay one map lookup per node without a TOCTOU window between
   * the two reads.
   *
   * @param workerId the Worker node ID
   * @param now      the monotonic instant to judge against
   * @return the alive Worker's current epoch, or {@link #UNKNOWN_EPOCH}
   */
  default long aliveEpochOf(String workerId, long now) {
    long epoch = epochOf(workerId);
    return epoch != UNKNOWN_EPOCH && isCurrentIncarnation(workerId, epoch, now) ? epoch : UNKNOWN_EPOCH;
  }
}
