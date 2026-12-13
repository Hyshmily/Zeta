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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.RemovalCause;
import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.DecisionStamp;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.DecisionSkipReason;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.version.VersionGuard;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * The cluster heat lease table. It owns the Worker decision order — version, epoch, incarnation
 * liveness and the ghost-COOL ownership check — but no data, no TTL and no cache entry.
 *
 * <p>A COOL decision leaves a short tombstone instead of deleting the record: a late HOT below
 * the COOL's version must be rejected, and an absent record cannot compare versions. The tombstone
 * expires after the Worker's in-flight decision window; a HOT lease remains until a COOL or an
 * incarnation change ends it.
 *
 * <p>Removal callbacks driven by Caffeine run on the dedicated notification executor, never on a
 * cache write lock. A lease found dead by {@link #isClusterHot} is ended through that same
 * executor, so a listener never runs on the L1 thread that observed the dead incarnation.
 */
@Internal
public final class HeatDirectory {

  /**
   * A HOT lease never expires on its own: only a COOL or an incarnation change ends it. Caffeine
   * clamps any duration to its own horizon ({@code Long.MAX_VALUE >> 1}), so the value is the
   * documented "no expiration" form rather than a hundred-year guess that the clamp then rewrites.
   */
  private static final long HOT_RETENTION_NANOS = Long.MAX_VALUE;

  private static final BiConsumer<HeatLease, HeatLease.EndReason> NOOP_SINK = (lease, reason) -> {};

  private final long coolTombstoneNanos;
  private final Executor notifyExecutor;
  private final @Nullable HealthView healthView;
  private final @Nullable ConsistentHashRing ring;
  private final Cache<String, HeatLease> clusterLeases;
  /**
   * Per-Worker epoch tracking for {@link #cleanUp}: one entry per Worker that ever became hot here
   * (a handful), never per lease. {@link #cleanUp} probes {@link TrackedWorker#minEpoch} instead of
   * walking the lease table, so the maintenance tick stays O(#Workers) while every Worker is
   * healthy; {@link TrackedWorker#grants} prevents a concurrent grant from being lost when a sweep
   * re-anchors or drops a Worker.
   */
  private final ConcurrentHashMap<String, TrackedWorker> trackedEpochs = new ConcurrentHashMap<>();
  private volatile BiConsumer<HeatLease, HeatLease.EndReason> passiveEndSink = NOOP_SINK;

  /**
   * @param maxLeases        maximum live lease/tombstone records
   * @param coolTombstoneMs how long a COOL tombstone stays for version ordering
   * @param notifyExecutor  executor for passive removal callbacks
   * @param healthView      Worker liveness/epoch view, or {@code null}
   * @param ring            consistent-hash ring for the ghost-COOL guard, or {@code null}
   */
  public HeatDirectory(
    int maxLeases,
    long coolTombstoneMs,
    Executor notifyExecutor,
    @Nullable HealthView healthView,
    @Nullable ConsistentHashRing ring
  ) {
    this.ring = ring;
    this.healthView = healthView;
    this.notifyExecutor = notifyExecutor;
    this.coolTombstoneNanos = TimeUnit.MILLISECONDS.toNanos(Math.max(1_000L, coolTombstoneMs));
    this.clusterLeases = Caffeine.newBuilder()
      .maximumSize(maxLeases)
      // The Expiry derives a tombstone's remaining lifetime from TimeSource and the lease's own
      // grant stamp: the table must advance on that clock, not on System.nanoTime().
      .ticker(() -> TimeUnit.MILLISECONDS.toNanos(TimeSource.monotonicMillis()))
      .executor(notifyExecutor)
      .expireAfter(
        new Expiry<String, HeatLease>() {
          @Override
          public long expireAfterCreate(@NonNull String key, @NonNull HeatLease value, long currentTime) {
            return value.hot() ? HOT_RETENTION_NANOS : coolTombstoneNanos;
          }

          @Override
          public long expireAfterUpdate(
            @NonNull String key,
            @NonNull HeatLease value,
            long currentTime,
            long currentDuration
          ) {
            if (value.hot()) {
              return HOT_RETENTION_NANOS;
            }
            // A compute that returns the resident instance is still an update to Caffeine; keep
            // the tombstone's original deadline instead of re-arming the full window on every
            // duplicate COOL. Caffeine hands the same ticker's nanosecond instant in, so the
            // elapsed time is one subtraction: sampling the millisecond clock again here would read
            // a different axis and pay a clock call the map lock does not need.
            long elapsedNanos = Math.max(0L, currentTime - TimeUnit.MILLISECONDS.toNanos(value.grantedAtMonoMs()));
            return Math.max(0L, coolTombstoneNanos - elapsedNanos);
          }

          @Override
          public long expireAfterRead(
            @NonNull String key,
            @NonNull HeatLease value,
            long currentTime,
            long currentDuration
          ) {
            return currentDuration;
          }
        }
      )
      .removalListener((@Nullable String key, @Nullable HeatLease lease, RemovalCause cause) -> {
        // A HOT lease has no finite lifetime: the only passive end Caffeine can cause is a
        // size eviction. An explicit remove (isClusterHot's prune) reports through notifyPassiveEnd.
        if (lease != null && lease.hot() && cause == RemovalCause.SIZE) {
          passiveEndSink.accept(lease, HeatLease.EndReason.EVICTED);
        }
      })
      .build();
  }

  /**
   * Installs the sink for leases ended without a Worker COOL.
   *
   * @param sink the sink, or {@code null} to detach it
   */
  public void setPassiveEndSink(@Nullable BiConsumer<HeatLease, HeatLease.EndReason> sink) {
    this.passiveEndSink = sink != null ? sink : NOOP_SINK;
  }

  /**
   * Applies one HOT decision.
   *
   * <p>The compute is the single arbiter: an incoming decision below the resident stamp (same
   * Worker incarnation) is skipped; a new incarnation or a different Worker accepts on arrival,
   * because both version spaces are node-local. The lease is stored only; no cache value or TTL
   * moves. A decision whose own incarnation is already dead never installs a lease: accepting it
   * would report {@code onHot} for a lease that {@link #isClusterHot} immediately ends.
   *
   * <p>A HOT that replaces a lease whose incarnation is gone reports that lease in the result.
   * Caffeine sees the replacement as {@code REPLACED} and never fires its removal listener, so
   * the caller must emit the old lease's end before the new {@code onHot}; returning it keeps
   * that pairing on the per-key dispatcher thread instead of handing it to another executor.
   * The key was not hot while its owner was gone — {@link #isClusterHot} reports it cold — so the
   * takeover is a new grant, and a grant over a live lease (including another live Worker's,
   * after a shard moved) is not.
   *
   * @param decision the Worker decision
   * @return whether the lease was granted, whether the key was not hot before, and the lease the
   *         grant replaced
   */
  public LeaseOutcome grant(WorkerDecision decision) {
    DecisionStamp incoming = decision.stamp();
    LeaseOutcome[] result = new LeaseOutcome[1];
    clusterLeases
      .asMap()
      .compute(decision.cacheKey(), (key, existing) -> {
        // Liveness is judged inside the bin lock at the same instant as the resident, so an
        // incoming decision from a dead incarnation never installs a lease or strips a same-node
        // resident's version stamp.
        if (!isIncarnationAlive(incoming)) {
          result[0] = LeaseOutcome.SKIPPED_DEAD;
          return existing;
        }
        boolean staysHot = false;
        HeatLease dead = null;
        if (existing != null) {
          // A same-incarnation resident shares the incoming liveness verdict above, keeping the
          // resident's stamp intact across heartbeat-boundary transitions (matching revoke()).
          boolean sameOwner = sameIncarnation(existing.stamp(), incoming);
          boolean aliveHot = existing.hot() && (sameOwner || isIncarnationAlive(existing.stamp()));
          DecisionStamp resident = existing.cool() || aliveHot ? existing.stamp() : null;
          if (VersionGuard.shouldSkipForWorker(resident, incoming)) {
            result[0] = LeaseOutcome.SKIPPED_STALE;
            return existing;
          }
          // A same-node newer epoch means the lease's owner restarted even before the health view
          // observes it. A different live Worker keeps the key continuously hot.
          staysHot = aliveHot && !isSameNodeNewerEpoch(existing, incoming);
          if (existing.hot() && !staysHot) {
            dead = existing;
          }
        }
        // A different Worker or a restarted incarnation is a new grant even when its version is
        // below the resident one: those counters are node-local and incomparable.
        HeatLease granted = new HeatLease(key, incoming, TimeSource.monotonicMillis());
        result[0] = LeaseOutcome.granted(!staysHot, dead, granted);
        return granted;
      });
    LeaseOutcome outcome = result[0];
    HeatLease grantedLease = outcome.grantedLease();
    if (grantedLease != null) {
      trackEpoch(grantedLease.stamp());
    }
    return outcome;
  }

  /**
   * Applies one COOL decision, writing a short version tombstone.
   *
   * <p>A tombstone is required rather than a delete: a late HOT below the COOL's version must be
   * rejected, and an absent record cannot compare versions. The tombstone expires after the
   * Worker's in-flight decision window. The ghost-COOL guard rejects a cross-Worker kill while a
   * different live incarnation still owns the ring slot — including a COOL tombstone, so a delayed
   * cross-node COOL cannot overwrite another owner's tombstone and let an older HOT resurrect. The
   * ring rebuild runs outside the compute, and the liveness probe inside it is a lock-free
   * health-view read.
   *
   * <p>A COOL from an incarnation that is already gone never revokes a lease owned by a live or
   * newer incarnation. The one exception is a same-node, same-epoch HOT lease: the COOL is its last
   * chance to pair the business {@code onHot} with an {@code onCool}, so it ends that lease with
   * {@link HeatLease.EndReason#INCARNATION_DEAD}. A COOL that revokes a dead grant is the same
   * pairing; the replacement itself is invisible to Caffeine's removal listener.
   *
   * @param decision the Worker decision
   * @return whether the lease was revoked, the ended lease and why, and the skip reason when not
   */
  public LeaseOutcome revoke(WorkerDecision decision) {
    String key = decision.cacheKey();
    DecisionStamp incoming = decision.stamp();
    reconcileRingForCrossNodeCool(key, incoming);

    LeaseOutcome[] result = new LeaseOutcome[1];
    clusterLeases
      .asMap()
      .compute(key, (k, existing) -> {
        boolean incomingAlive = isIncarnationAlive(incoming);
        boolean sameOwner = existing != null && sameIncarnation(existing.stamp(), incoming);
        // A resident of the same incarnation shares the probe above: asking twice could split the
        // verdict (alive for the COOL, dead for the lease) and pick INCARNATION_DEAD for a pair
        // that is in fact one live incarnation cooling its own grant.
        boolean aliveResident = existing != null && (sameOwner ? incomingAlive : isIncarnationAlive(existing.stamp()));

        // Liveness first: a COOL that arrives after its own Worker restarted carries a lower epoch
        // than the resident's. The version guard reports that ordering as an epoch regression and
        // the operator sees "Worker epoch file lost" for a healthy rolling restart; the real cause
        // is that the sender's incarnation is gone. Judging the sender first keeps the two alarms
        // apart (matching grant()).
        if (!incomingAlive) {
          // A delayed COOL from a dead incarnation may still pair-close the HOT it issued in the
          // same incarnation; it must never revoke a lease owned by a live or newer incarnation.
          if (existing != null && existing.hot() && sameOwner) {
            if (VersionGuard.shouldSkipForWorker(existing.stamp(), incoming)) {
              result[0] = LeaseOutcome.SKIPPED_STALE;
              return existing;
            }
            result[0] = LeaseOutcome.revoked(existing, HeatLease.EndReason.INCARNATION_DEAD);
            // Leave the COOL tombstone behind instead of deleting the record: a heartbeat gap inside
            // one epoch is not a restart, so the incarnation may come back, and a network-delayed
            // HOT the Worker sent before the gap must not resurrect a key this COOL ended. The
            // tombstone is safe across eras — a new epoch and a different Worker both outrank it,
            // and a cross-node COOL over it is refused by the ghost-COOL guard because the
            // tombstone's own owner is no longer alive.
            return new HeatLease(k, incoming, TimeSource.monotonicMillis());
          }

          result[0] = LeaseOutcome.SKIPPED_DEAD;
          return existing;
        }

        if (existing != null && VersionGuard.shouldSkipForWorker(existing.stamp(), incoming)) {
          result[0] = LeaseOutcome.SKIPPED_STALE;
          return existing;
        }

        if (existing != null && aliveResident && isStaleCrossNodeCool(existing, key, incoming)) {
          result[0] = LeaseOutcome.SKIPPED_GHOST;
          return existing;
        }

        if (existing != null && existing.hot()) {
          boolean liveOwner = aliveResident && !isSameNodeNewerEpoch(existing, incoming);
          result[0] = LeaseOutcome.revoked(
            existing,
            liveOwner ? HeatLease.EndReason.COOL : HeatLease.EndReason.INCARNATION_DEAD
          );
        } else {
          result[0] = LeaseOutcome.APPLIED_UNCHANGED;
        }

        return new HeatLease(k, incoming, TimeSource.monotonicMillis());
      });
    return result[0];
  }

  /**
   * Lists the live HOT leases of one Worker incarnation that a connect-time snapshot did not list.
   *
   * <p>A decision is broadcast once, so a COOL the Worker sent while this instance was disconnected
   * was never received, and a HOT lease has no finite lifetime: without this pass the key stays
   * cluster-hot on this instance until the Worker restarts. The snapshot's difference check is the
   * only signal that can revoke it.
   *
   * <p>The walk reads only, and returns leases rather than ending them: the caller owns the
   * per-key ordering that turns a candidate into a revocation (see
   * {@link #revokeAbsent(String, String, long, long)}), and this method runs on the transport
   * thread that must not run user callbacks or take a bin lock.
   *
   * <p>A lease at or below the fence whose key the snapshot listed is left alone even when the
   * grant has not been applied yet: it is live heat either way.
   *
   * @param workerId     the Worker whose set the snapshot describes
   * @param epoch        that Worker's incarnation
   * @param fenceVersion the snapshot's version fence; leases above it were granted after the walk
   * @param present      the keys the snapshot listed
   * @return the candidate leases, in no particular order
   */
  public List<HeatLease> absentLeases(String workerId, long epoch, long fenceVersion, Set<String> present) {
    List<HeatLease> absent = new ArrayList<>();
    for (HeatLease lease : clusterLeases.asMap().values()) {
      if (matchesFence(lease, workerId, epoch, fenceVersion) && !present.contains(lease.key())) {
        absent.add(lease);
      }
    }
    return absent;
  }

  /**
   * Tombstones one lease that a snapshot proved gone, but only while the snapshot's incarnation is
   * still current and the lease is still the one the snapshot spoke for.
   *
   * <p>The match is (owner, epoch, version at or below the fence). Version is what makes the check
   * exact: a re-promotion that landed between the walk and this call owns a higher version and is
   * left alone, and a grant that replaced the lease for any other reason fails the owner/epoch part
   * and is left alone too — so the tombstone can never end heat granted after the snapshot.
   *
   * <p>The tombstone is written at the lease's <b>own</b> version rather than at the fence: it is the
   * only version provably at or below every decision the Worker has yet to send for that key, so it
   * blocks a duplicate of the HOT being revoked without masking a re-promotion that already happened
   * at the fence.
   *
   * <p><b>A dead incarnation revokes nothing.</b> The snapshot names an incarnation, and a Worker
   * that restarted between the walk and this call (or a stale endpoint behind a DNS record) leaves
   * leases whose owner is already gone. Tombstoning them here would report them as {@code COOL}
   * — a business clean-up for a lease that ended by incarnation death — and write a COOL tombstone
   * owned by an incarnation no later decision can ever outrank on its own node. Their passive end
   * belongs to {@link #isClusterHot} and the health view, which report
   * {@link HeatLease.EndReason#INCARNATION_DEAD}.
   *
   * @param key          the key the snapshot did not list
   * @param workerId     the Worker that granted the lease
   * @param epoch        that Worker's incarnation
   * @param fenceVersion the snapshot's version fence
   * @return the ended lease, or {@code null} when no lease matched or the incarnation is gone
   */
  public @Nullable HeatLease revokeAbsent(String key, String workerId, long epoch, long fenceVersion) {
    HeatLease[] ended = new HeatLease[1];
    clusterLeases
      .asMap()
      .computeIfPresent(key, (k, existing) -> {
        // Liveness is re-judged at the same instant as the resident: a Worker that restarted
        // between the caller's walk and this bin lock would otherwise leave a COOL tombstone owned
        // by an incarnation no later decision can outrank.
        if (!isIncarnationAlive(workerId, epoch) || !matchesFence(existing, workerId, epoch, fenceVersion)) {
          return existing;
        }
        ended[0] = existing;
        DecisionStamp tombstone = new DecisionStamp(
          existing.stamp().decisionVersion(),
          workerId,
          epoch,
          DecisionKind.COOL
        );
        return new HeatLease(k, tombstone, TimeSource.monotonicMillis());
      });
    return ended[0];
  }

  /**
   * Answers the cluster-heat query and lazily prunes a lease whose incarnation is gone.
   *
   * <p>The prune is identity-guarded: a newer lease installed between the read and the removal is
   * never removed. A successful prune ends the lease with
   * {@link HeatLease.EndReason#INCARNATION_DEAD} on the notification executor, so business hot
   * state does not leak when a Worker dies and a listener never runs on the observing thread.
   *
   * @param key the business key
   * @return whether a live HOT lease currently governs the key
   */
  public boolean isClusterHot(String key) {
    HeatLease lease = clusterLeases.policy().getIfPresentQuietly(key);
    if (lease == null || !lease.hot()) {
      return false;
    }
    if (isIncarnationAlive(lease.stamp())) {
      return true;
    }
    if (clusterLeases.asMap().remove(key, lease)) {
      notifyPassiveEnd(lease);
    }
    return false;
  }

  /**
   * Reads the resident lease stamp the dispatcher's batch reducer may compare against, using the
   * same liveness rule as {@link #grant}: a lease whose incarnation is gone contributes no stamp,
   * because its version space ended with that incarnation.
   *
   * @param key the business key
   * @return the live lease stamp, or {@code null} when the key is cold
   */
  public @Nullable DecisionStamp liveStampOf(String key) {
    HeatLease lease = clusterLeases.policy().getIfPresentQuietly(key);
    return lease != null && (lease.cool() || isIncarnationAlive(lease.stamp())) ? lease.stamp() : null;
  }

  /**
   * The live HOT lease governing {@code key}, or {@code null} when the key is cold or its owner is
   * gone. A read-only administrative query: it never prunes, records no access and allocates no
   * stamp.
   *
   * @param key the business key
   * @return the live HOT lease, or {@code null}
   */
  public @Nullable HeatLease leaseOf(String key) {
    HeatLease lease = clusterLeases.policy().getIfPresentQuietly(key);
    return lease != null && lease.hot() && isIncarnationAlive(lease.stamp()) ? lease : null;
  }

  /**
   * Reclaims state no query will revisit: expired COOL tombstones, and the HOT leases of an
   * incarnation that died or restarted.
   *
   * <p><b>Steady state is O(#Workers), not O(#leases).</b> A HOT lease never expires on its own, so
   * without this pass the leases of a dead or restarted Worker keep occupying
   * {@code maxClusterLeases} until some key happens to be queried again — and a restarted Worker's
   * snapshot only matches its own epoch, so the previous incarnation's leases are invisible to it.
   * The table then evicts a healthy Worker's live lease to make room, and every evicted lease leaks
   * its {@code onCool} and its renewal. {@link #trackedEpochs} holds one entry per Worker that was
   * ever granted a lease (a handful), so a healthy cluster answers here after a few lock-free health
   * reads; only a death or an epoch change pays one walk over the lease table.
   */
  public void cleanUp() {
    clusterLeases.cleanUp();
    if (trackedEpochs.isEmpty()) {
      return;
    }
    long now = TimeSource.monotonicMillis();
    boolean allCurrent = true;
    for (Map.Entry<String, TrackedWorker> tracked : trackedEpochs.entrySet()) {
      if (!isCurrentIncarnation(tracked.getKey(), tracked.getValue().minEpoch, now)) {
        allCurrent = false;
        break;
      }
    }
    if (allCurrent) {
      return;
    }
    Map<String, TrackedSnapshot> beforeSweep = new HashMap<>(CollectionSizing.capacity(trackedEpochs.size()));
    for (Map.Entry<String, TrackedWorker> tracked : trackedEpochs.entrySet()) {
      TrackedWorker worker = tracked.getValue();
      beforeSweep.put(tracked.getKey(), new TrackedSnapshot(worker, worker.grants));
    }
    Map<String, Long> survivingMinEpochs = new HashMap<>(CollectionSizing.capacity(beforeSweep.size()));
    for (Map.Entry<String, HeatLease> entry : clusterLeases.asMap().entrySet()) {
      HeatLease lease = entry.getValue();
      DecisionStamp stamp = lease.stamp();
      String nodeId = stamp.decisionNodeId();
      if (!lease.hot() || nodeId == null || nodeId.isBlank()) {
        continue;
      }
      if (!isCurrentIncarnation(nodeId, stamp.decisionEpoch(), now)) {
        if (clusterLeases.asMap().remove(entry.getKey(), lease)) {
          notifyPassiveEnd(lease);
        }
      } else {
        survivingMinEpochs.merge(nodeId, stamp.decisionEpoch(), Math::min);
      }
    }
    // Re-anchor every tracked Worker from what this sweep actually saw, never from a fresh health
    // probe. A Worker with no surviving lease is dropped, so a dead or scaled-down Worker costs no
    // steady-state probe and cannot keep failing the all-current short-circuit when its health
    // record stays present without returning UNKNOWN (for example, a static topology entry). A
    // Worker that received a grant after beforeSweep (grants changed or record replaced) is left
    // untouched so a new lease inserted in a bin this walk already passed is never dropped.
    for (Map.Entry<String, TrackedSnapshot> entry : beforeSweep.entrySet()) {
      String workerId = entry.getKey();
      TrackedSnapshot snap = entry.getValue();
      Long surviving = survivingMinEpochs.get(workerId);
      trackedEpochs.computeIfPresent(workerId, (id, current) -> {
        if (current != snap.worker() || current.grants != snap.grants()) {
          return current;
        }
        if (surviving == null) {
          return null;
        }
        if (surviving > current.minEpoch) {
          current.minEpoch = surviving;
        }
        return current;
      });
    }
  }

  /**
   * Records the incarnation that owns a granted lease, keeping the lowest epoch seen for that Worker
   * so a restart is visible even before the newer epoch's own grants arrive, and bumping the grant
   * counter so a concurrent {@link #cleanUp} sweep cannot drop a freshly granted Worker.
   */
  private void trackEpoch(DecisionStamp stamp) {
    String nodeId = stamp.decisionNodeId();
    if (nodeId == null || nodeId.isBlank() || healthView == null) {
      return;
    }
    long epoch = stamp.decisionEpoch();
    trackedEpochs.compute(nodeId, (workerId, existing) -> {
      if (existing == null) {
        return new TrackedWorker(epoch);
      }
      if (epoch < existing.minEpoch) {
        existing.minEpoch = epoch;
      }
      existing.grants++;
      return existing;
    });
  }

  /**
   * Whether the named incarnation is still the Worker's current one as of {@code now}. Without a
   * health view nothing can refute an incarnation, so every lease is current.
   */
  private boolean isCurrentIncarnation(String workerId, long epoch, long now) {
    HealthView view = healthView;
    return view == null || view.isCurrentIncarnation(workerId, epoch, now);
  }

  /**
   * Ends one lease without a Worker COOL. Runs on the notification executor rather than the thread
   * that observed the end, so a listener never executes under an L1 bin lock.
   */
  private void notifyPassiveEnd(HeatLease lease) {
    try {
      notifyExecutor.execute(() -> passiveEndSink.accept(lease, HeatLease.EndReason.INCARNATION_DEAD));
    } catch (RejectedExecutionException ignored) {
      // A rejected notification during shutdown has no receiver left.
    }
  }

  private boolean isIncarnationAlive(DecisionStamp stamp) {
    return isIncarnationAlive(stamp.decisionNodeId(), stamp.decisionEpoch());
  }

  /**
   * Whether the named incarnation is still the Worker's current one, judged without allocating a
   * stamp for a caller that only has the identity (a snapshot header, a lease's owner).
   *
   * @param nodeId the Worker node id, or {@code null}/blank for an anonymous decision
   * @param epoch  the incarnation
   * @return {@code true} when the health view cannot refute the incarnation
   */
  private boolean isIncarnationAlive(@Nullable String nodeId, long epoch) {
    HealthView view = healthView;
    if (view == null) {
      return true;
    }

    // An anonymous decision names no incarnation to check: its liveness cannot be refuted, so it is
    // treated as alive. Treating blank as dead would invert the anonymous-decision rule applied by
    // VersionGuard and let a ghost-COOL guard reject every unlabelled grant.
    return nodeId == null || nodeId.isBlank() || view.isCurrentIncarnation(nodeId, epoch);
  }

  /** Whether a lease is an active HOT grant owned by {@code (workerId, epoch)} at or below {@code fenceVersion}. */
  private static boolean matchesFence(HeatLease lease, String workerId, long epoch, long fenceVersion) {
    if (!lease.hot()) {
      return false;
    }
    DecisionStamp stamp = lease.stamp();
    return (
      stamp.decisionEpoch() == epoch &&
      stamp.decisionVersion() <= fenceVersion &&
      workerId.equals(stamp.decisionNodeId())
    );
  }

  /** Whether two stamps name the same Worker incarnation. */
  private static boolean sameIncarnation(DecisionStamp first, DecisionStamp second) {
    return first.sameNodeAs(second) && first.decisionEpoch() == second.decisionEpoch();
  }

  /**
   * Whether {@code incoming} comes from a newer incarnation of the lease's own node. A higher
   * epoch means that Worker restarted, so the lease is gone even when the health view has not
   * observed the restart yet.
   */
  private static boolean isSameNodeNewerEpoch(HeatLease lease, DecisionStamp incoming) {
    return lease.stamp().sameNodeAs(incoming) && incoming.decisionEpoch() > lease.stamp().decisionEpoch();
  }

  /**
   * Rebuild the ring when a cross-node COOL names a Worker the local view does not know. A new
   * Worker may take a shard before this node observes the membership change; checking only the
   * resident owner would reject that legitimate COOL as a ghost.
   */
  private void reconcileRingForCrossNodeCool(String key, DecisionStamp incoming) {
    if (ring == null || healthView == null) {
      return;
    }

    HeatLease snapshot = clusterLeases.policy().getIfPresentQuietly(key);
    String owner = snapshot == null ? null : snapshot.stamp().decisionNodeId();
    String sender = incoming.decisionNodeId();
    if (owner == null || owner.isBlank() || sender == null || sender.isBlank()) {
      return;
    }

    if (!owner.equals(sender)) {
      Set<String> nodes = ring.getNodes();
      if (!nodes.contains(owner) || !nodes.contains(sender)) {
        ring.rebuildIfPossible(healthView);
      }
    }
  }

  /** A cross-node COOL is a ghost while the resident owner is alive and still owns the ring slot. */
  private boolean isStaleCrossNodeCool(HeatLease lease, String key, DecisionStamp incoming) {
    if (ring == null || healthView == null) {
      return false;
    }

    DecisionStamp owner = lease.stamp();
    String ownerNode = owner.decisionNodeId();
    if (ownerNode == null || ownerNode.isBlank() || !incoming.hasNodeId() || owner.sameNodeAs(incoming)) {
      return false;
    }

    return ownerNode.equals(ring.locateNode(key, healthView));
  }

  /**
   * Per-Worker epoch tracking state. All mutations happen inside {@code trackedEpochs.compute*}
   * under the key's map bin lock; {@code volatile} publishes them to lock-free {@link #cleanUp}
   * probes.
   */
  private static final class TrackedWorker {

    volatile long minEpoch;
    volatile long grants;

    TrackedWorker(long epoch) {
      this.minEpoch = epoch;
      this.grants = 1L;
    }
  }

  /** Pre-sweep snapshot of one tracked Worker's identity and grant count. */
  private record TrackedSnapshot(TrackedWorker worker, long grants) {}

  /**
   * One HOT or COOL apply outcome.
   *
   * @param newlyHot   whether this grant changed the key from cold to hot
   * @param grantedLease the lease this grant installed, or {@code null} when the outcome granted none
   * @param endedLease the lease this apply ended, or {@code null}
   * @param endReason  why the ended lease stopped being hot, or {@code null}
   * @param skipReason the skip reason, or {@code null} when applied
   */
  public record LeaseOutcome(
    boolean newlyHot,
    @Nullable HeatLease grantedLease,
    @Nullable HeatLease endedLease,
    HeatLease.@Nullable EndReason endReason,
    @Nullable DecisionSkipReason skipReason
  ) {
    static final LeaseOutcome SKIPPED_DEAD = new LeaseOutcome(
      false,
      null,
      null,
      null,
      DecisionSkipReason.INCARNATION_DEAD
    );
    static final LeaseOutcome SKIPPED_STALE = new LeaseOutcome(
      false,
      null,
      null,
      null,
      DecisionSkipReason.VERSION_STALE
    );
    static final LeaseOutcome SKIPPED_GHOST = new LeaseOutcome(false, null, null, null, DecisionSkipReason.GHOST_COOL);
    static final LeaseOutcome APPLIED_UNCHANGED = new LeaseOutcome(false, null, null, null, null);

    public boolean applied() {
      return skipReason == null;
    }

    static LeaseOutcome granted(boolean newlyHot, @Nullable HeatLease deadLease, HeatLease grantedLease) {
      return deadLease != null
        ? new LeaseOutcome(newlyHot, grantedLease, deadLease, HeatLease.EndReason.INCARNATION_DEAD, null)
        : new LeaseOutcome(newlyHot, grantedLease, null, null, null);
    }

    static LeaseOutcome revoked(HeatLease endedLease, HeatLease.EndReason endReason) {
      return new LeaseOutcome(false, null, endedLease, endReason, null);
    }
  }
}
