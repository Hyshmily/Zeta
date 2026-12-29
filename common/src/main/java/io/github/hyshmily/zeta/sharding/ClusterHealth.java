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
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Cluster-wide view of Worker health, maintained by consuming periodic
 * {@link WorkerHeartbeatMessage} broadcasts from all Worker nodes.
 *
 * <p>This is the central health authority for the local app instance. It tracks
 * every known Worker by ID with its epoch (restart counter) and last heartbeat
 * timestamp.
 *
 * <p><b>Health judgment:</b> The cluster is considered healthy when at least one
 * third of the Workers observed via heartbeats (rounded up, minimum 1) are alive
 * (within their effective liveness window). When the cluster
 * becomes unhealthy, the system may enter graceful degradation mode
 * (see design decisions: hot state and design decisions: heartbeat and health).
 *
 * <p><b>Restart detection:</b> When a Worker's epoch in a new heartbeat exceeds the
 * stored epoch, its record is replaced — all state from the previous incarnation is
 * discarded. This prevents stale health state from surviving a Worker restart.
 *
 * <p><b>Thread safety:</b> Records are read without a lock. Every mutation —
 * heartbeat, removal and record replacement — runs under {@link #recordLock}, so
 * a per-Worker update is atomic without a {@code ConcurrentHashMap.compute} bin
 * lock and without a second table. The cached health judgment is one packed
 * {@code long} republished by CAS against the generation it was computed from.
 *
 * @see WorkerHeartbeatMessage
 */
@Internal
@Slf4j
public class ClusterHealth implements HealthView {

  private static final int HEALTH_TS_BITS = 42;
  private static final int HEALTH_GEN_SHIFT = HEALTH_TS_BITS + 1;
  private static final long HEALTH_TS_MASK = (1L << HEALTH_TS_BITS) - 1L;
  private static final long HEALTH_LOW_MASK = (1L << HEALTH_GEN_SHIFT) - 1L;

  /** Default cluster-health cache TTL: heartbeat cadence is seconds-level, 1s is ample. */
  public static final long DEFAULT_HEALTH_CACHE_TTL_MS = 1_000;

  private final long heartbeatTimeoutMs;
  private final long healthCacheTtlMs;
  /**
   * Per-Worker adaptive liveness timeouts (design decisions: heartbeat and health): a non-zero
   * value enables the mode and is the lower clamp; the record's Jacobson/Karels inter-arrival
   * estimate replaces the flat {@link #heartbeatTimeoutMs}, which stays as the warm-up window
   * and the ceiling. {@code 0} means adaptive timeouts are off.
   */
  private final long adaptiveFloorMs;

  /** Per-Worker health records. Read lock-free; every mutation runs under {@link #recordLock}. */
  private final ConcurrentMap<String, WorkerHealthRecord> records = new ConcurrentHashMap<>();

  /**
   * One packed cluster-health judgment: bit 0 is the verdict, bits 1..42 the biased computation
   * instant as an offset from {@link #baseMonoMs} (zero means invalid), bits 43..63 the
   * invalidation generation. Cached for at most {@link #healthCacheTtlMs}; a mutation that can
   * change the verdict invalidates it (design decisions: heartbeat and health).
   */
  private final AtomicLong healthCache = new AtomicLong(0L);

  /**
   * The monotonic instant this view was created at. The cached judgment stores the offset from it
   * rather than the sample itself, so the packed timestamp stays a small non-negative number on any
   * clock anchor — a wall-clock-anchored axis, a zero base or a negative one — instead of spending
   * the field's range on the epoch and wrapping when the sample is negative.
   */
  private final long baseMonoMs = TimeSource.monotonicMillis();

  /**
   * Serializes every record mutation: creation, epoch replacement, heartbeat updates and
   * removal. The write rate is the heartbeat cadence (seconds-level), and no callback, I/O,
   * logging or repeated clock read runs while it is held; reads never take it.
   */
  private final Object recordLock = new Object();

  @Getter
  private volatile long lastAnyHeartbeatTime;

  private volatile int minAliveWorkers;

  public ClusterHealth(long heartbeatTimeoutMs) {
    this(heartbeatTimeoutMs, DEFAULT_HEALTH_CACHE_TTL_MS, false, 0L);
  }

  /**
   * Creates a ClusterHealth with adaptive per-Worker liveness timeouts and the configured
   * minimum alive Worker threshold.
   *
   * @param heartbeatTimeoutMs heartbeat timeout window (ms, positive); with adaptive
   *                           timeouts this is the warm-up window and the ceiling
   * @param healthCacheTtlMs   cluster-health judgment cache TTL (ms, non-negative)
   * @param adaptiveTimeout    whether liveness windows adapt per Worker
   * @param adaptiveFloorMs    lower clamp for the adaptive window; ignored when
   *                           {@code adaptiveTimeout} is off ({@code 0})
   * @param minAliveWorkers    minimum alive Workers for a healthy cluster; {@code <= 0}
   *                           restores the records-derived one-third threshold
   */
  public ClusterHealth(
    long heartbeatTimeoutMs,
    long healthCacheTtlMs,
    boolean adaptiveTimeout,
    long adaptiveFloorMs,
    int minAliveWorkers
  ) {
    this.healthCacheTtlMs = healthCacheTtlMs;
    this.heartbeatTimeoutMs = heartbeatTimeoutMs;
    this.adaptiveFloorMs = adaptiveTimeout ? Math.max(1L, adaptiveFloorMs) : 0L;
    this.minAliveWorkers = minAliveWorkers;
  }

  /**
   * Creates a ClusterHealth with adaptive timeouts and the records-derived minimum (one third of
   * the observed Workers).
   *
   * @param heartbeatTimeoutMs heartbeat timeout window (ms, positive)
   * @param healthCacheTtlMs   cluster-health judgment cache TTL (ms, non-negative)
   * @param adaptiveTimeout    whether liveness windows adapt per Worker
   * @param adaptiveFloorMs    lower clamp for the adaptive window; ignored when adaptive is off
   */
  public ClusterHealth(long heartbeatTimeoutMs, long healthCacheTtlMs, boolean adaptiveTimeout, long adaptiveFloorMs) {
    this(heartbeatTimeoutMs, healthCacheTtlMs, adaptiveTimeout, adaptiveFloorMs, 0);
  }

  /**
   * Override the minimum alive Worker threshold. Any change invalidates the
   * cached health judgment.
   *
   * @param minAliveWorkers minimum alive Workers for a healthy cluster; {@code <= 0}
   *                        restores the records-derived one-third threshold
   */
  @Override
  public void setMinAliveWorkers(int minAliveWorkers) {
    this.minAliveWorkers = minAliveWorkers;
    invalidateHealthCache();
  }

  /**
   * Processes an incoming {@link WorkerHeartbeatMessage} from a Worker node and
   * updates the cluster health state accordingly.
   *
   * <p><b>New or restarted Worker:</b> If this is the first heartbeat from a Worker,
   * or if the heartbeat epoch exceeds the stored epoch (indicating a Worker restart),
   * its record is replaced with fresh timestamps and all state from the previous
   * incarnation is discarded.
   *
   * <p><b>Known Worker:</b> Updates the last alive evidence timestamp. The
   * inter-arrival sample that feeds the adaptive window is taken here, from
   * heartbeat arrivals only.
   *
   * <p><b>Replayed heartbeat:</b> An epoch below the stored one is a heartbeat from a
   * superseded incarnation. It is not evidence of anything and is dropped without a record
   * write, a last-heartbeat refresh or a cache invalidation.
   *
   * <p>The steady-state path (same epoch, the overwhelming majority of heartbeats) allocates
   * nothing, logs nothing and reads the clock once: the record is mutated in place, and the
   * cached cluster-health judgment is invalidated only when the Worker's liveness verdict
   * actually flips.
   *
   * @param hb the incoming heartbeat message; must not be null
   */
  @Override
  public void onHeartbeat(WorkerHeartbeatMessage hb) {
    boolean joined;
    boolean rejoined;
    boolean activated;
    boolean invalidate;
    long previousEpoch;
    boolean startedDraining;
    synchronized (recordLock) {
      // Sampled under the lock: two heartbeats arriving out of scheduler order must not let the
      // older sample win the record and move lastAnyHeartbeatTime backwards.
      long now = TimeSource.monotonicMillis();
      WorkerHealthRecord record = records.get(hb.workerId());
      if (record != null && hb.epoch() < record.epoch) {
        return; // superseded incarnation: not evidence of anything
      }

      if (record == null || hb.epoch() > record.epoch) {
        records.put(hb.workerId(), new WorkerHealthRecord(hb.workerId(), hb.epoch(), now, hb.state()));
        previousEpoch = record == null ? UNKNOWN_EPOCH : record.epoch;
        startedDraining = hb.state() == WorkerState.DRAINING;
        joined = record == null;
        rejoined = !joined;
        activated = false;
        invalidate = true;
      } else {
        boolean wasAlive = aliveAt(record, now);
        WorkerState previousState = record.state;
        WorkerState nextState = hb.state().ordinal() > previousState.ordinal() ? hb.state() : previousState;
        startedDraining = previousState != WorkerState.DRAINING && nextState == WorkerState.DRAINING;
        activated = previousState == WorkerState.WARMING && nextState == WorkerState.ACTIVE;
        record.state = nextState;
        record.onHeartbeatSample(now, heartbeatTimeoutMs);
        invalidate = wasAlive != aliveAt(record, now);
        previousEpoch = UNKNOWN_EPOCH;
        rejoined = false;
        joined = false;
      }
      // Written under the lock so concurrent heartbeats cannot move the marker backwards.
      lastAnyHeartbeatTime = now;
    }

    // Publish the verdict before logging: a slow appender must not delay a health flip that the
    // next COOL-key check will read.
    if (invalidate) {
      invalidateHealthCache();
    }
    // Logged after the lock so a slow appender cannot delay heartbeats. The decision was
    // made under the lock, which keeps lifecycle transition logs exactly-once under races.
    if (joined) {
      log.info("Worker joined cluster: {} (epoch={}, state={})", hb.workerId(), hb.epoch(), hb.state());
    } else if (rejoined) {
      log.info(
        "Worker re-joined with new epoch: {} (epoch {} -> {}, state={})",
        hb.workerId(),
        previousEpoch,
        hb.epoch(),
        hb.state()
      );
    } else if (activated) {
      log.info("Worker activated after warm-up: {} (epoch={})", hb.workerId(), hb.epoch());
    }
    if (startedDraining) {
      log.info("Worker entering draining state: {} (epoch={})", hb.workerId(), hb.epoch());
    }
  }

  /**
   * Removes the health record for a Worker that has been confirmed dead.
   *
   * <p>Unknown (or already removed) Worker IDs are a no-op and leave the
   * cluster-health cache untouched.
   *
   * @param workerId the Worker to remove; must not be null
   */
  @Override
  public void removeRecord(String workerId) {
    synchronized (recordLock) {
      if (records.remove(workerId) == null) {
        return;
      }
    }
    invalidateHealthCache();
  }

  /**
   * Returns whether the cluster is currently considered healthy.
   *
   * <p>A Worker is considered alive while the time since its last heartbeat is below the effective
   * window — the static heartbeat timeout, or the adaptive per-Worker estimate when an adaptive floor
   * is configured. A heartbeat is liveness evidence for any lifecycle state ({@code WARMING},
   * {@code ACTIVE}, or {@code DRAINING}).
   *
   * <p>The cluster is healthy when the count of alive Workers is at least the
   * minimum threshold. When {@code minAliveWorkers} is not configured ({@code <= 0}),
   * the threshold is one third of the observed Worker count (rounded up, minimum 1),
   * where the observed count is the number of Workers ever seen via heartbeats and not
   * yet confirmed dead. This intentionally accepts a single surviving Worker as a
   * healthy cluster (see design decisions: heartbeat and health): degradation is triggered only when fewer than
   * one third of the observed Workers remain alive.
   *
   * @return {@code true} if the minimum alive Worker threshold is met;
   *         {@code false} otherwise
   */
  @Override
  public boolean isClusterHealthy() {
    // Cached judgment: a single volatile read on the hot path (COOL-key
    // promotion check). Recomputed when invalidated by a record mutation or
    // when the cache TTL elapsed — health is a seconds-level signal, so a
    // stale judgment inside the TTL window is never observable in practice.
    long now = TimeSource.monotonicMillis();
    if (healthCacheTtlMs == 0L) {
      return computeClusterHealthy(now);
    }
    long rel = now - baseMonoMs;
    long cached = healthCache.get();
    long computedRel = ((cached >>> 1) & HEALTH_TS_MASK) - 1L;
    long elapsed = rel - computedRel;
    // Both sides are offsets from the same anchor, so a clock anchored at zero or below it cannot
    // turn a fresh entry into a permanent hit: the age is a plain subtraction of non-negative
    // numbers, and a sample that fell behind the anchor simply misses.
    if (computedRel >= 0L && elapsed >= 0L && elapsed < healthCacheTtlMs) {
      return (cached & 1L) != 0L;
    }

    boolean healthy = computeClusterHealthy(now);
    // Publish only against the generation this computation started from: an
    // invalidation advances the generation, so this CAS fails rather than overwriting
    // it. A failed publish still returns the freshly computed verdict.
    if (rel >= 0L && rel < HEALTH_TS_MASK) {
      long next = (cached & ~HEALTH_LOW_MASK) | ((rel + 1L) << 1) | (healthy ? 1L : 0L);
      healthCache.compareAndSet(cached, next);
    }
    return healthy;
  }

  /**
   * Full cluster-health computation: count alive Workers against the minimum
   * threshold (see {@link #isClusterHealthy()} for the semantics).
   *
   * @param now the monotonic instant to judge every record against
   * @return {@code true} if the minimum alive Worker threshold is met
   */
  private boolean computeClusterHealthy(long now) {
    int observed = 0;
    int aliveCount = 0;
    int minAlive = minAliveWorkers;
    for (WorkerHealthRecord record : records.values()) {
      observed++;
      if (aliveAt(record, now)) {
        aliveCount++;
      }
    }
    if (minAlive <= 0) {
      minAlive = Math.max(1, (observed + 2) / 3);
    }
    return aliveCount >= minAlive;
  }

  /**
   * Mark the cached health judgment stale so the next {@link #isClusterHealthy()}
   * call recomputes. Called when a change can move the verdict; advancing the
   * generation and clearing the low bits allocates nothing.
   */
  private void invalidateHealthCache() {
    healthCache.updateAndGet(word -> ((word >>> HEALTH_GEN_SHIFT) + 1L) << HEALTH_GEN_SHIFT);
  }

  /**
   * Returns the set of Worker IDs that are currently alive: heartbeats arriving inside their
   * effective window. The judgment is exactly
   * {@link WorkerHealthRecord#isAlive(long, long, long)}, shared with
   * {@link #isAlive(String)} and the cluster-health computation — one liveness predicate
   * for every consumer.
   *
   * @return a set of alive Worker IDs, never {@code null}
   */
  @Override
  public Set<String> getAliveWorkerIds() {
    // One clock sample for the walk (see computeClusterHealthy): every Worker is judged
    // against the same instant, and the hot liveness path pays no per-record clock read.
    long now = TimeSource.monotonicMillis();
    Set<String> alive = new HashSet<>(CollectionSizing.capacity(records.size()));
    for (WorkerHealthRecord record : records.values()) {
      if (aliveAt(record, now)) {
        alive.add(record.workerId);
      }
    }
    return alive;
  }

  /**
   * Returns the set of Worker IDs that are currently alive and not draining.
   *
   * @return a set of routable Worker IDs, never {@code null}
   */
  @Override
  public Set<String> getRoutableWorkerIds() {
    long now = TimeSource.monotonicMillis();
    Set<String> routable = new HashSet<>(CollectionSizing.capacity(records.size()));
    for (WorkerHealthRecord record : records.values()) {
      if (routableAt(record, now)) {
        routable.add(record.workerId);
      }
    }
    return routable;
  }

  @Override
  public int aliveWorkerCount() {
    long now = TimeSource.monotonicMillis();
    int aliveCount = 0;
    for (WorkerHealthRecord record : records.values()) {
      if (aliveAt(record, now)) {
        aliveCount++;
      }
    }
    return aliveCount;
  }

  /**
   * Comparison-only form of {@link #getAliveWorkerIds()} (see
   * {@link HealthView#matchesAliveWorkers}): one clock sample and one walk over the records, with
   * no set allocation on the steady-state path where the answer is {@code true}. A record cannot
   * appear twice in the map, so {@code alive ⊆ expected} plus equal cardinality is set equality.
   *
   * @param expected the Worker-ID set to compare the alive set against; never {@code null}
   * @return {@code true} if the alive set equals {@code expected}
   */
  @Override
  public boolean matchesAliveWorkers(Set<String> expected) {
    long now = TimeSource.monotonicMillis();
    int aliveCount = 0;
    for (WorkerHealthRecord record : records.values()) {
      if (aliveAt(record, now)) {
        if (!expected.contains(record.workerId)) {
          return false;
        }
        aliveCount++;
      }
    }
    return aliveCount == expected.size();
  }

  /**
   * Comparison-only form of {@link #getRoutableWorkerIds()} (see
   * {@link HealthView#matchesRoutableWorkers}): allocation-free on the steady-state path.
   *
   * @param expected the Worker-ID set to compare the routable set against; never {@code null}
   * @return {@code true} if the routable set equals {@code expected}
   */
  @Override
  public boolean matchesRoutableWorkers(Set<String> expected) {
    long now = TimeSource.monotonicMillis();
    int routableCount = 0;
    for (WorkerHealthRecord record : records.values()) {
      if (routableAt(record, now)) {
        if (!expected.contains(record.workerId)) {
          return false;
        }
        routableCount++;
      }
    }
    return routableCount == expected.size();
  }

  /**
   * Returns the set of all Worker IDs that have ever been seen by this health view
   * and not yet confirmed dead.
   *
   * @return an unmodifiable set of all known Worker IDs, never {@code null}
   */
  @Override
  public Set<String> getAllWorkerIds() {
    return Set.copyOf(records.keySet());
  }

  /**
   * Whether the given Worker is currently considered alive — the same
   * freshness-based judgment as {@link #getAliveWorkerIds()} and the ring /
   * report path: inside its effective liveness window.
   * Unknown Workers are never alive. O(1) per-record lookup — safe on the
   * read path.
   *
   * @param workerId the Worker node ID
   * @return {@code true} if the Worker is alive
   */
  @Override
  public boolean isAlive(String workerId) {
    return isAlive(workerId, TimeSource.monotonicMillis());
  }

  /**
   * Timestamp-threading form of {@link #isAlive(String)}: one map lookup and a
   * caller-supplied instant, so a multi-node walk samples the clock once.
   */
  @Override
  public boolean isAlive(String workerId, long now) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null && aliveAt(record, now);
  }

  @Override
  public boolean isRoutable(String workerId, long now) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null && routableAt(record, now);
  }

  /**
   * Returns the set of Worker IDs that are currently alive and {@link WorkerState#ACTIVE}.
   *
   * @return a set of active Worker IDs, never {@code null}
   */
  @Override
  public Set<String> getActiveWorkerIds() {
    return workerIdsInState(WorkerState.ACTIVE);
  }

  /**
   * Returns the set of Worker IDs that are currently alive and {@link WorkerState#WARMING}.
   *
   * @return a set of warming Worker IDs, never {@code null}
   */
  @Override
  public Set<String> getWarmingWorkerIds() {
    return workerIdsInState(WorkerState.WARMING);
  }

  private Set<String> workerIdsInState(WorkerState target) {
    long now = TimeSource.monotonicMillis();
    Set<String> matched = new HashSet<>(CollectionSizing.capacity(records.size()));
    for (WorkerHealthRecord record : records.values()) {
      if (aliveAt(record, now) && record.state == target) {
        matched.add(record.workerId);
      }
    }
    return matched;
  }

  @Override
  public int warmingWorkerCount() {
    return countAliveInState(WorkerState.WARMING);
  }

  @Override
  public int drainingWorkerCount() {
    return countAliveInState(WorkerState.DRAINING);
  }

  private int countAliveInState(WorkerState target) {
    long now = TimeSource.monotonicMillis();
    int count = 0;
    for (WorkerHealthRecord record : records.values()) {
      if (aliveAt(record, now) && record.state == target) {
        count++;
      }
    }
    return count;
  }

  @Override
  public boolean matchesRoutableTopology(Set<String> active, Set<String> warming) {
    long now = TimeSource.monotonicMillis();
    int activeCount = 0;
    int warmingCount = 0;
    for (WorkerHealthRecord record : records.values()) {
      if (!aliveAt(record, now)) {
        continue;
      }
      WorkerState state = record.state;
      if (state == WorkerState.ACTIVE) {
        if (!active.contains(record.workerId)) {
          return false;
        }
        activeCount++;
      } else if (state == WorkerState.WARMING) {
        if (!warming.contains(record.workerId)) {
          return false;
        }
        warmingCount++;
      }
    }
    return activeCount == active.size() && warmingCount == warming.size();
  }

  @Override
  public @Nullable WorkerState stateOf(String workerId) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null ? record.state : null;
  }

  @Override
  public @Nullable WorkerState routableStateOf(String workerId, long now) {
    WorkerHealthRecord record = records.get(workerId);
    if (record == null || !aliveAt(record, now)) {
      return null;
    }
    WorkerState state = record.state;
    return state == WorkerState.DRAINING ? null : state;
  }

  @Override
  public long routableEpochOf(String workerId, long now) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null && routableAt(record, now) ? record.epoch : UNKNOWN_EPOCH;
  }

  @Override
  public boolean isDraining(String workerId) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null && record.state == WorkerState.DRAINING;
  }

  /**
   * The current epoch (restart incarnation) of the given Worker, or
   * {@link #UNKNOWN_EPOCH} when the Worker has never been seen or its record
   * was removed after confirmation of death.
   *
   * @param workerId the Worker node ID
   * @return the Worker's current epoch, or {@link #UNKNOWN_EPOCH}
   */
  @Override
  public long epochOf(String workerId) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null ? record.epoch : UNKNOWN_EPOCH;
  }

  /**
   * Fused "alive AND same incarnation" probe (see {@link HealthView#isCurrentIncarnation}):
   * one map lookup answers both the liveness judgment and the epoch equality.
   *
   * @param workerId the Worker node ID that issued the stamp; must not be {@code null}
   * @param epoch    the epoch captured in the stamp
   * @return {@code true} if the Worker is alive and its epoch is unchanged
   */
  @Override
  public boolean isCurrentIncarnation(String workerId, long epoch) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null && record.epoch == epoch && aliveAt(record, TimeSource.monotonicMillis());
  }

  /**
   * Timestamp-threading form of {@link #isCurrentIncarnation(String, long)}: one map lookup judged
   * against the caller's instant, so a sweep over many leases samples the clock once.
   *
   * @param workerId the Worker node ID that issued the stamp; must not be {@code null}
   * @param epoch    the epoch captured in the stamp
   * @param now      the monotonic instant to judge against
   * @return {@code true} if the Worker is alive as of {@code now} and its epoch is unchanged
   */
  @Override
  public boolean isCurrentIncarnation(String workerId, long epoch, long now) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null && record.epoch == epoch && aliveAt(record, now);
  }

  /**
   * Fused "alive AND return epoch" probe (see {@link HealthView#aliveEpochOf}):
   * one map lookup answers both liveness and epoch without a race between two reads.
   *
   * @param workerId the Worker node ID
   * @param now      the monotonic instant to judge against
   * @return the alive Worker's current epoch, or {@link #UNKNOWN_EPOCH}
   */
  @Override
  public long aliveEpochOf(String workerId, long now) {
    WorkerHealthRecord record = records.get(workerId);
    return record != null && aliveAt(record, now) ? record.epoch : UNKNOWN_EPOCH;
  }

  /** The one liveness judgment, bound to this view's static and adaptive windows. */
  private boolean aliveAt(WorkerHealthRecord record, long now) {
    return record.isAlive(now, heartbeatTimeoutMs, adaptiveFloorMs);
  }

  /** Routing eligibility: alive inside the liveness window and not draining. */
  private boolean routableAt(WorkerHealthRecord record, long now) {
    return aliveAt(record, now) && record.state != WorkerState.DRAINING;
  }

  /**
   * Per-Worker health state tracked within the cluster health view.
   *
   * <p>Each record captures the Worker's current epoch and liveness timing. Records are created on
   * first heartbeat, mutated in place while the epoch is unchanged, and replaced on epoch change
   * under the health view's record lock.
   *
   * <p>A Worker transitions through these states:
   * <ul>
   *   <li><b>Joined:</b> a heartbeat arrived; the record is alive until its window elapses</li>
   *   <li><b>Healthy:</b> heartbeats arriving within the window</li>
   *   <li><b>Restarted:</b> New epoch detected; old record replaced entirely</li>
   * </ul>
   */
  public static class WorkerHealthRecord {

    /** RTTVAR floor — the {@code TCP_RTO_MIN} position in the kernel formula. */
    private static final long MDEV_FLOOR_MS = 200L;

    /** Samples before the adaptive estimate is trusted; the static window applies until then. */
    static final int WARMUP_SAMPLES = 8;

    public final String workerId;
    public final long epoch;

    /** Monotonic lifecycle state of this Worker incarnation. */
    volatile WorkerState state;

    /**
     * The last alive-evidence instant on the monotonic axis. One volatile write publishes a new
     * heartbeat, so a reader never pairs a fresh sample with a stale estimator state.
     */
    private volatile long aliveState;

    /** Raw estimator state, stored 4x like Linux's {@code mdev_us}; written under the record lock. */
    private long rttVar4xMs = 4L * MDEV_FLOOR_MS;
    private long srttMs = -1L;

    /**
     * Dual-lifecycle word read by the hot path. Negative: the remaining warm-up
     * samples ({@code -WARMUP_SAMPLES .. -1}); non-negative: the published
     * {@code srtt + rttVar4xMs} estimate, where the variance term is already
     * stored 4x. One volatile read answers both "is the
     * estimate trusted" and "what is it".
     */
    private volatile long estimateOrWarmup = -WARMUP_SAMPLES;

    /**
     * @param workerId the Worker node ID; immutable for the life of the record
     * @param epoch    the Worker's restart counter; immutable for the life of the record
     * @param now      the monotonic instant of the heartbeat that created the record
     */
    public WorkerHealthRecord(String workerId, long epoch, long now) {
      this(workerId, epoch, now, WorkerState.ACTIVE);
    }

    /**
     * @param workerId the Worker node ID; immutable for the life of the record
     * @param epoch    the Worker's restart counter; immutable for the life of the record
     * @param now      the monotonic instant of the heartbeat that created the record
     * @param state    lifecycle state reported for this incarnation
     */
    public WorkerHealthRecord(String workerId, long epoch, long now, WorkerState state) {
      this.epoch = epoch;
      this.workerId = workerId;
      this.aliveState = now;
      this.state = state;
    }

    /** The last heartbeat arrival instant. */
    public long getLastAliveEvidenceTime() {
      return aliveState;
    }

    /**
     * Feeds one heartbeat arrival: the inter-arrival delta updates the estimator and
     * the same volatile write publishes the new evidence instant.
     * Runs under the owning health view's record lock.
     *
     * @param now           the heartbeat's monotonic arrival instant
     * @param maxIntervalMs the static liveness window; an interval at or beyond it is an outage
     *                      sample and does not feed the estimator
     */
    void onHeartbeatSample(long now, long maxIntervalMs) {
      long intervalMs = now - getLastAliveEvidenceTime();
      // An interval at or beyond the static ceiling means the Worker was already considered dead;
      // feeding that outage-length gap to the estimator would pin the adaptive window at the
      // ceiling and keep a healthy recovery marked dead. RFC 6298 isolates exactly these samples.
      if (intervalMs > 0L && intervalMs < maxIntervalMs) {
        if (srttMs < 0L) {
          srttMs = intervalMs;
          // RTTVAR = interval / 2, stored 4x: 4 * (interval / 2) = 2 * interval.
          rttVar4xMs = Math.max(intervalMs * 2L, 4L * MDEV_FLOOR_MS);
        } else {
          long err = intervalMs - srttMs;
          srttMs += err / 8L;
          // RFC 6298 beta = 1/4 on the unscaled variance; the stored value is 4x, so
          // the same step is (|err| - rttVar4x / 4) and the estimate adds rttVar4x once.
          long delta = Math.abs(err) - (rttVar4xMs >> 2);
          if (err < 0L && delta > 0L) {
            delta >>= 3;
          }
          rttVar4xMs = Math.max(4L * MDEV_FLOOR_MS, rttVar4xMs + delta);
        }
        long state = estimateOrWarmup;
        estimateOrWarmup = state < -1L ? state + 1L : srttMs + rttVar4xMs;
      }
      aliveState = now;
    }

    /**
     * Returns whether this Worker is currently considered alive — the one judgment
     * shared by the alive set, the cluster-health count, the routing predicate and the
     * Decision-Validity probe.
     *
     * <p>The elapsed monotonic time since the last heartbeat must be less than the
     * effective liveness window; the monotonic clock means NTP wall-clock jumps cannot
     * kill workers.
     *
     * @param timeoutMs       the static heartbeat timeout window in milliseconds (the
     *                        warm-up window and the adaptive ceiling); must be positive
     * @param floorMs         lower clamp for the adaptive window; {@code 0} disables
     *                        adaptive timeouts (see {@link #effectiveTimeoutMs})
     * @return {@code true} if this Worker has provided liveness evidence within the
     *         effective timeout window
     */
    public boolean isAlive(long now, long timeoutMs, long floorMs) {
      return now - aliveState < effectiveTimeoutMs(timeoutMs, floorMs);
    }

    /**
     * The effective liveness window: the clamped Jacobson/Karels estimate once the
     * estimator is warmed up, the configured static window until then (and always when
     * {@code floorMs} is {@code 0}). One volatile read per call — this runs for every
     * record of every liveness walk.
     */
    public long effectiveTimeoutMs(long configuredTimeoutMs, long floorMs) {
      if (floorMs == 0L) {
        return configuredTimeoutMs;
      }
      long estimate = estimateOrWarmup;
      return estimate < 0L ? configuredTimeoutMs : Math.max(floorMs, Math.min(configuredTimeoutMs, estimate));
    }
  }
}
