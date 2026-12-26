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
package io.github.hyshmily.zeta.sync.worker;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.heat.*;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.sync.DecisionPlaneSupport;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.sync.dispatcher.KeyDispatcher;
import io.github.hyshmily.zeta.transport.AppIsolationFilter;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.version.VersionGuard;
import jakarta.annotation.PreDestroy;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Predicate;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Inbound listener for Worker HOT/COOL heat decisions, applying them to {@link HeatDirectory}
 * through a per-key ordered {@link KeyDispatcher}.
 *
 * <p>Decisions are applied once submitted; {@link HeatDirectory} owns
 * version, epoch, incarnation, and ghost-COOL guards, {@link HeatPolicy} runs optional business
 * actions, and {@link HeatListener}s observe settled transitions. Nothing on this plane alters
 * an entry's TTL.
 *
 * <p><b>Every heat transition runs on the per-key dispatcher.</b> That is the only thread that
 * runs {@link HeatPolicy} and {@link HeatListener} callbacks, so the order in which a key's
 * decisions are submitted is the order in which its business callbacks run. The receiving
 * transport thread only decodes and submits: a callback there would race the dispatcher's
 * {@code onHot} for the same key (letting {@code onCool} precede the grant it ends) and would run
 * user code on the stream that carries every other key's traffic.
 *
 * <p><b>Best-effort delivery.</b> Workers broadcast each decision once. When the ordered dispatcher
 * refuses a COOL decision, its lease is still revoked inline on the receiving thread (without user
 * callbacks to keep that thread non-blocking); a refused HOT decision is dropped.
 *
 * <p><b>Connect-time truth.</b> A once-only broadcast leaves two moments uncovered: an instance that
 * joins the cluster after a key became hot never hears about it, and one that was disconnected when
 * the COOL was sent keeps the lease for the life of the process. {@link #onSnapshot(WireFrame)}
 * closes both — the Worker pushes its live HOT set on every downlink open, and a complete snapshot
 * revokes the leases it did not list.
 */
@Slf4j
@Internal
public class WorkerListener {

  /** Upper bound on snapshot sequences being reassembled at the same time. */
  private static final int MAX_PENDING_SNAPSHOTS = 32;

  /** How long a chunk sequence may stay incomplete before its assembly is dropped. */
  private static final long SNAPSHOT_ASSEMBLY_TTL_MS = 60_000L;

  private final HeatPolicy policy;
  private final HeatDirectory heatDirectory;
  private final AppIsolationFilter isolation;
  private final HeatContextFactory contexts;
  private final List<HeatListener> listeners;
  private final @Nullable WarmScheduler warmScheduler;
  private final KeyDispatcher<DispatchTask> dispatcher;
  private final Predicate<@Nullable String> decisionTenant;
  private final Predicate<@Nullable String> snapshotTenant;

  private final LongAdder coolDispatchRejections = new LongAdder();
  private volatile boolean closed;

  /**
   * Snapshot sequences being reassembled, keyed by the Worker <b>and</b> the sequence: two downlinks
   * of one Worker overlap while a DNS record switches Pods, and a shared per-Worker slot would let
   * the older session's chunks land in the newer sequence (or replace it mid-walk) and corrupt the
   * key set the difference check is computed from.
   */
  private final ConcurrentHashMap<SnapshotKey, SnapshotAssembly> snapshots = new ConcurrentHashMap<>();

  /**
   * Highest epoch this node has seen from each Worker — one entry per Worker that ever sent a
   * decision or a snapshot — advanced monotonically and never lowered.
   *
   * <p>The difference check is only meaningful inside one incarnation: a lease or a queued decision
   * of a previous epoch can never match the new snapshot's fence, so every candidate it produced on
   * a cold start or a Worker restart would be a no-op revocation submitted into some other key's
   * queue. Recording the epoch here turns those two cases into one map read. It is monotonic because
   * the opposite direction is a real race, not a hypothesis: two downlinks of one Worker overlap
   * while a DNS record switches Pods, and an older epoch's frame arriving late would otherwise make
   * the current epoch's snapshot look like a first contact and skip its reconciliation.
   */
  private final ConcurrentHashMap<String, Long> seenEpochs = new ConcurrentHashMap<>();

  /**
   * Creates a Worker decision listener and wires the passive lease-end callback on
   * {@code heatDirectory}.
   *
   * @param properties    listener configuration supplying dispatcher bounds and start jitter
   * @param scheduler     scheduler driving ordered per-key dispatch cycles
   * @param heatDirectory cluster lease table owning ordering and incarnation guards
   * @param policy        replaceable HOT/COOL business policy
   * @param listeners     best-effort lifecycle observers
   * @param contexts      factory creating guarded {@link HotContext}/{@link CoolContext} instances
   * @param warmScheduler the local renewal scheduler, or {@code null} when warming is unavailable
   * @param appName       application name for tenant isolation, or {@code null}/blank to disable
   */
  public WorkerListener(
    DecisionProperties properties,
    ScheduledExecutorService scheduler,
    HeatDirectory heatDirectory,
    HeatPolicy policy,
    List<HeatListener> listeners,
    HeatContextFactory contexts,
    @Nullable WarmScheduler warmScheduler,
    @Nullable String appName
  ) {
    this(properties, scheduler, heatDirectory, policy, listeners, contexts, warmScheduler, appName, null);
  }

  /**
   * Creates a Worker decision listener with an optional error listener receiving background
   * dispatcher task failures.
   *
   * @param properties    listener configuration supplying dispatcher bounds and start jitter
   * @param scheduler     scheduler driving ordered per-key dispatch cycles
   * @param heatDirectory cluster lease table owning ordering and incarnation guards
   * @param policy        replaceable HOT/COOL business policy
   * @param listeners     best-effort lifecycle observers
   * @param contexts      factory creating guarded {@link HotContext}/{@link CoolContext} instances
   * @param warmScheduler the local renewal scheduler, or {@code null} when warming is unavailable
   * @param appName       application name for tenant isolation, or {@code null}/blank to disable
   * @param errorListener optional listener receiving dispatcher task failures, or {@code null} to log
   */
  public WorkerListener(
    DecisionProperties properties,
    ScheduledExecutorService scheduler,
    HeatDirectory heatDirectory,
    HeatPolicy policy,
    List<HeatListener> listeners,
    HeatContextFactory contexts,
    @Nullable WarmScheduler warmScheduler,
    @Nullable String appName,
    @Nullable ZetaErrorListener errorListener
  ) {
    this.heatDirectory = heatDirectory;
    this.policy = policy;
    this.listeners = List.copyOf(listeners);
    this.contexts = contexts;
    this.warmScheduler = warmScheduler;
    this.isolation = new AppIsolationFilter(appName);
    this.decisionTenant = isolation.acceptor(log, "worker decision");
    this.snapshotTenant = isolation.acceptor(log, "hot snapshot");
    this.dispatcher = new KeyDispatcher<>(
      scheduler,
      "worker-listener",
      this::dispatchBatch,
      DecisionProperties.MAX_PENDING_UNITS,
      properties.jitterMillis(),
      errorListener
    );
    heatDirectory.setPassiveEndSink((lease, reason) -> {
      if (!closed) {
        cancelColdRenewal(lease.key());
        // A passive end (an eviction, a dead incarnation) is never a snapshot reconciliation: it is
        // this node observing the lease stop, so it reports as a live end.
        notifyCool(lease, reason, false);
      }
    });
  }

  /**
   * Closes the ordered dispatcher, detaches the lease table's passive-end callback, and drops any
   * snapshot assembly still waiting for its remaining chunks.
   */
  @PreDestroy
  public void destroy() {
    closed = true;
    heatDirectory.setPassiveEndSink(null);
    dispatcher.close();
    snapshots.clear();
    seenEpochs.clear();
  }

  /**
   * Entry point for one inbound Worker heat decision: decodes through the tenant gate and submits it
   * to {@link #dispatcher}, falling back to {@link #onDispatchRejected} if refused.
   *
   * <p>The transport owns acknowledgement; this method must not throw for a malformed frame, so a
   * poison message cannot close a stream that also carries every other key's traffic.
   *
   * @param frame the received frame, never {@code null}
   */
  public void onFrame(WireFrame frame) {
    if (closed) {
      return;
    }
    WorkerDecision decision;
    try {
      decision = WireCodec.decodeDecision(frame, decisionTenant);
    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
      log.debug("Dropping malformed decision frame: {}", e.toString());
      return;
    }
    if (decision == null) {
      return;
    }
    DecisionStamp stamp = decision.stamp();
    if (stamp.hasNodeId()) {
      recordEpoch(Objects.requireNonNull(stamp.nodeId()), stamp.epoch());
    }
    DispatchTask task = new LiveDecision(decision, false);
    boolean accepted = decision.isCool()
      ? dispatcher.submitControl(decision.key(), task)
      : dispatcher.submit(decision.key(), task, 1, true);
    if (!accepted) {
      onDispatchRejected(decision);
    }
  }

  /** Returns the cumulative count of foreign-application Worker decisions dropped since startup. */
  public long foreignAppDrops() {
    return isolation.drops();
  }

  /**
   * Entry point for one chunk of the Worker's live HOT set, pushed when a downlink opens.
   *
   * <p>Every listed key is granted through the same ordered dispatcher a live HOT uses, so the
   * version guard, the policy and the listeners behave identically — a snapshot grant is a HOT
   * decision that simply arrives out of band. The difference check runs only on the last chunk of a
   * complete sequence: it revokes this incarnation's live leases that the snapshot did not list,
   * which is what clears a COOL this instance missed while it was disconnected.
   *
   * <p><b>The difference check is submitted, not performed.</b> Its candidates are this Worker's
   * leases that the snapshot did not list <em>plus</em> the keys that still hold queued work: a
   * HOT of this incarnation that was submitted before the snapshot but has not been applied yet
   * (a start-jitter park, a busy key) is invisible in the lease table, and revoking only what the
   * table already holds would let that older HOT land afterwards and resurrect a key the snapshot
   * proved cold — permanently, because a HOT lease never expires. Both come back as one ordered
   * {@link SnapshotRevoke} per key, so the queued HOT applies first and the revoke then ends it at
   * its own version.
   *
   * <p><b>The difference check runs only inside a known incarnation.</b> {@code seenEpochs} is
   * advanced before anything is queued, and the value it held before that write decides: a snapshot
   * whose epoch this node already served may have leases or queued decisions here, while the first
   * snapshot of an incarnation it never heard from has nothing to reconcile. That gate is also what
   * keeps a cluster-wide cold start from walking the lease table once per connecting Worker on the
   * transport thread.
   *
   * <p>A chunk that arrives out of order breaks its sequence: the missing chunk's keys would be
   * revoked as absent, so a broken assembly grants what it received and reconciles nothing.
   *
   * @param frame the received frame, never {@code null}
   */
  public void onSnapshot(WireFrame frame) {
    if (closed) {
      return;
    }
    HotSnapshot chunk;
    try {
      chunk = WireCodec.decodeHotSnapshot(frame, snapshotTenant);
    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
      log.debug("Dropping malformed hot snapshot frame: {}", e.toString());
      return;
    }
    if (chunk == null) {
      return;
    }

    // Advance the epoch before anything is queued: a chunk parked on the dispatcher is state this
    // node holds for the incarnation even though the lease table cannot show it yet, and a late
    // frame of an older epoch must never move the record backwards.
    long previousEpoch = recordEpoch(chunk.workerId(), chunk.epoch());
    SnapshotKey sequence = new SnapshotKey(chunk.workerId(), chunk.snapshotId());
    applySnapshotEntries(chunk);
    if (chunk.chunkIndex() == 0) {
      if (previousEpoch != chunk.epoch()) {
        snapshots.remove(sequence);
        return;
      }
      if (chunk.lastChunk()) {
        snapshots.remove(sequence);
        reconcileAbsent(chunk.workerId(), chunk.epoch(), chunk.fenceVersion(), keysOf(chunk));
        return;
      }
      snapshots.put(sequence, new SnapshotAssembly(chunk));
      // Only a new assembly can push the table over its cap, so the sweep runs here; maintain()
      // covers abandoned sequences.
      pruneSnapshotAssemblies();
      return;
    }

    SnapshotAssembly assembly = snapshots.get(sequence);
    if (assembly == null) {
      return;
    }
    if (assembly.append(chunk)) {
      snapshots.remove(sequence, assembly);
      reconcileAbsent(chunk.workerId(), chunk.epoch(), assembly.fenceVersion(), assembly.takeSeenKeys());
    } else if (assembly.broken()) {
      snapshots.remove(sequence, assembly);
    }
  }

  /** Returns the most recently dropped foreign sender app name, or {@code null} if none. */
  public @Nullable String lastForeignApp() {
    return isolation.lastForeignApp();
  }

  /** Returns the cumulative count of COOL decisions refused by the dispatcher and revoked inline. */
  public long coolDispatchRejections() {
    return coolDispatchRejections.sum();
  }

  /**
   * Applies one granted per-key batch in submission order: every live decision run is folded, and a
   * snapshot revoke is applied exactly where it was submitted.
   *
   * <p>The revoke is deliberately not folded into the run around it. Folding compares versions of
   * one incarnation to drop superseded decisions; a revoke is a decision <em>about the absence</em>
   * of a key, so the only meaningful order is the one the transport produced.
   *
   * @param batch non-empty list of tasks for one key in arrival order
   */
  private void dispatchBatch(List<DispatchTask> batch) {
    if (batch.size() == 1) {
      applyTask(batch.get(0));
      return;
    }
    List<LiveDecision> run = new ArrayList<>(batch.size());
    for (DispatchTask task : batch) {
      if (task instanceof SnapshotRevoke revoke) {
        applyDecisions(run);
        run.clear();
        applySnapshotRevoke(revoke);
      } else {
        run.add((LiveDecision) task);
      }
    }
    applyDecisions(run);
  }

  /**
   * Applies one run of live decisions for a key, folding same-node runs down to at most one COOL
   * followed by one HOT so redundant prewarms and duplicate cool callbacks are avoided.
   *
   * <p>Cross-node or anonymous batches are non-comparable and execute verbatim in arrival order.
   * Stale candidates report {@link HeatListener.SkipReason#VERSION_STALE}; superseded kept candidates
   * report {@link HeatListener.SkipReason#SUPERSEDED}.
   *
   * @param batch live decisions for one key in arrival order; may be empty
   */
  private void applyDecisions(List<LiveDecision> batch) {
    if (batch.isEmpty()) {
      return;
    }
    if (batch.size() == 1) {
      LiveDecision only = batch.get(0);
      applyDecision(only.decision(), only.fromSnapshot());
      return;
    }
    if (!isSameIncarnationBatch(batch)) {
      applyDecisionsVerbatim(batch);
      return;
    }

    // Fold against the same liveness rule grant() applies so a dead incarnation's stamp cannot
    // suppress decisions from the replacement incarnation.
    DecisionStamp effective = heatDirectory.liveStampOf(batch.get(0).decision().key());
    if (effective != null && !effective.sameIncarnationAs(batch.get(0).decision().stamp())) {
      // A cross-node takeover. The resident lease still belongs to the prior owner, and the ring
      // may still route the key there, so folding `[HOT(newOwner), COOL(newOwner)]` into the COOL
      // alone would have that COOL rejected as a ghost — the prior owner's lease would survive, and
      // the key would stay hot on a node that is not the current owner. Applied in order, the HOT
      // moves ownership first and the COOL then revokes it as an ordinary same-node cool.
      applyDecisionsVerbatim(batch);
      return;
    }
    LiveDecision hot = null;
    LiveDecision cool = null;
    for (LiveDecision candidate : batch) {
      if (VersionGuard.shouldSkipForWorker(effective, candidate.decision().stamp())) {
        notifySkipped(candidate.decision(), HeatListener.SkipReason.VERSION_STALE);
        continue;
      }
      if (candidate.decision().isHot()) {
        if (hot != null) {
          notifySkipped(hot.decision(), HeatListener.SkipReason.SUPERSEDED);
        }
        hot = candidate;
      } else {
        // A newer COOL supersedes both any preceding HOT and any earlier COOL in this batch.
        if (hot != null) {
          notifySkipped(hot.decision(), HeatListener.SkipReason.SUPERSEDED);
          hot = null;
        }
        if (cool != null) {
          notifySkipped(cool.decision(), HeatListener.SkipReason.SUPERSEDED);
        }
        cool = candidate;
      }
      effective = candidate.decision().stamp();
    }
    if (cool != null) {
      applyDecision(cool.decision(), cool.fromSnapshot());
    }
    if (hot != null) {
      applyDecision(hot.decision(), hot.fromSnapshot());
    }
  }

  /** Applies every live decision in {@code batch} verbatim in arrival order without folding. */
  private void applyDecisionsVerbatim(List<LiveDecision> batch) {
    for (LiveDecision decision : batch) {
      applyDecision(decision.decision(), decision.fromSnapshot());
    }
  }

  /**
   * Applies one dispatched task.
   *
   * @param task the live decision or snapshot revocation
   */
  private void applyTask(DispatchTask task) {
    if (task instanceof LiveDecision live) {
      applyDecision(live.decision(), live.fromSnapshot());
    } else {
      applySnapshotRevoke((SnapshotRevoke) task);
    }
  }

  /**
   * Applies one HOT or COOL decision to {@link #heatDirectory}, invokes {@link #policy}, and
   * notifies listeners in strict causal order so a replaced dead lease's {@code onCool} always
   * precedes the new lease's {@code onHot}.
   *
   * @param decision the decision to apply
   */
  private void applyDecision(WorkerDecision decision, boolean fromSnapshot) {
    HeatDirectory.LeaseOutcome result = decision.isHot()
      ? heatDirectory.grant(decision)
      : heatDirectory.revoke(decision);
    if (!result.applied()) {
      notifySkipped(decision, result.skipReason());
      return;
    }

    HeatLease endedLease = result.endedLease();
    HeatLease.EndReason endReason = result.endReason();
    if (decision.isHot()) {
      // End any replaced dead lease first so its onCool never wipes state created by onHot.
      if (endedLease != null && endReason != null) {
        notifyCool(endedLease, endReason, fromSnapshot);
      }

      HeatLease grantedLease = result.grantedLease();
      if (grantedLease != null) {
        invokeHotPolicy(decision, result.newlyHot(), grantedLease, endedLease, fromSnapshot);
      }
      if (!listeners.isEmpty() && grantedLease != null) {
        // An applied HOT always carries its lease; the guard is what proves that to the compiler
        // instead of a dereference that would only fail on a broken invariant.
        fireListeners("onHot", decision.key(), listener ->
          listener.onHot(new HeatListener.HotEvent(grantedLease, result.newlyHot(), fromSnapshot))
        );
      }
    } else {
      invokeCoolPolicy(decision, endedLease, endReason, fromSnapshot);
      if (endedLease != null && endReason != null) {
        notifyCool(endedLease, endReason, fromSnapshot);
      }
    }
  }

  /**
   * Ends one lease a complete snapshot proved absent, reporting it exactly like a COOL that arrived
   * on the wire: the policy's clean-up runs and listeners observe the end.
   *
   * <p>The lease is matched again here, at apply time, because the candidate list is a snapshot of
   * the table taken on the transport thread: a re-promotion, a shard takeover or a newer COOL that
   * landed in between must win over a revocation derived from older state.
   *
   * @param revoke the queued revocation
   */
  private void applySnapshotRevoke(SnapshotRevoke revoke) {
    HeatLease lease = heatDirectory.revokeAbsent(
      revoke.cacheKey(),
      revoke.workerId(),
      revoke.epoch(),
      revoke.fenceVersion()
    );
    if (lease == null) {
      return;
    }
    WorkerDecision cool = new WorkerDecision(
      lease.key(),
      DecisionStamp.cool(lease.stamp().version(), revoke.workerId(), revoke.epoch()),
      0L
    );
    // A snapshot reconciliation is exactly the "this did not happen just now" case: the lease was
    // granted while this instance was disconnected, so a policy must not treat the revoke as a
    // live transition.
    invokeCoolPolicy(cool, lease, HeatLease.EndReason.COOL, true);
    notifyCool(lease, HeatLease.EndReason.COOL, true);
  }

  /**
   * Receiving-thread fallback when {@link #dispatcher} refuses a decision: revokes a COOL lease
   * inline and cancels keep-warm without running user hooks; drops refused HOT decisions so
   * prewarm work never runs on the receiving thread.
   */
  private void onDispatchRejected(WorkerDecision decision) {
    if (closed || decision.isHot()) {
      return;
    }
    coolDispatchRejections.increment();
    if (heatDirectory.revoke(decision).endedLease() != null) {
      // A COOL leaves the value resident but stops justifying background warming; cancelling keeps
      // a scheduled task from reloading a key the control plane just classified as cold.
      cancelColdRenewal(decision.key());
    }
  }

  /** Cancels the key's renewal when the key policy does not accept any live heat signal for it. */
  private void cancelColdRenewal(String key) {
    if (warmScheduler != null) {
      warmScheduler.cancelIfCold(key);
    }
  }

  /**
   * Returns {@code true} if every decision in {@code batch} originates from one Worker incarnation.
   *
   * <p>The epoch is part of the identity: after a restart the version counter restarts too, so a
   * batch mixing both incarnations of one node carries two incomparable version spaces. Such a batch
   * runs verbatim, leaving each decision to the lease table's incarnation and version guards.
   */
  private static boolean isSameIncarnationBatch(List<LiveDecision> batch) {
    DecisionStamp first = batch.get(0).decision().stamp();
    if (!first.hasNodeId()) {
      return false;
    }
    for (int i = 1; i < batch.size(); i++) {
      if (!first.sameIncarnationAs(batch.get(i).decision().stamp())) {
        return false;
      }
    }
    return true;
  }

  /**
   * Invokes {@link #policy} after the lease transition, containing failures so registered
   * listeners still run. The context is built from the post-transition lease, so a policy always
   * observes the HOT or COOL state that the decision just established; a throwing policy is
   * logged and swallowed rather than aborting notification of the other listeners.
   */
  private void invokeHotPolicy(
    WorkerDecision decision,
    boolean newlyHot,
    HeatLease grantedLease,
    @Nullable HeatLease replacedLease,
    boolean fromSnapshot
  ) {
    try {
      policy.onHot(contexts.hot(decision, newlyHot, grantedLease, replacedLease, fromSnapshot));
    } catch (Exception e) {
      log.warn("HeatPolicy.onHot failed: {}", decision, e);
    }
  }

  private void invokeCoolPolicy(
    WorkerDecision decision,
    @Nullable HeatLease endedLease,
    HeatLease.@Nullable EndReason endReason,
    boolean fromSnapshot
  ) {
    try {
      policy.onCool(contexts.cool(decision, endedLease, endReason, fromSnapshot));
    } catch (Exception e) {
      log.warn("HeatPolicy.onCool failed: {}", decision, e);
    }
  }

  /** Reports a skipped or folded-away decision to registered listeners. */
  private void notifySkipped(WorkerDecision decision, HeatListener.@Nullable SkipReason reason) {
    if (reason == null || listeners.isEmpty()) {
      return;
    }
    fireListeners("onSkipped", decision.key(), listener -> listener.onSkipped(decision, reason));
  }

  /** Notifies registered listeners that a heat lease ended. */
  private void notifyCool(HeatLease lease, HeatLease.EndReason reason, boolean fromSnapshot) {
    if (listeners.isEmpty()) {
      return;
    }
    fireListeners("onCool", lease.key(), listener ->
      listener.onCool(new HeatListener.CoolEvent(lease, reason, fromSnapshot))
    );
  }

  /** Dispatches a listener callback safely through {@link DecisionPlaneSupport#fireHooks}. */
  private void fireListeners(String hookName, String key, Consumer<HeatListener> callback) {
    DecisionPlaneSupport.fireHooks(listeners, "HeatListener", hookName, key, callback, log);
  }

  /**
   * Submits every key of one snapshot chunk as a grant through the ordered dispatcher.
   *
   * <p>A refusal is dropped, never applied here. Applying a grant on the receiving thread would
   * race the worker already applying that key — the two would interleave the version guard, the
   * policy and the listeners — and after {@link #destroy()} it would run a prewarm against a
   * closed listener. The key stays cold until the next live HOT or the next reconnect, which is
   * the correct trade for keeping every heat transition on one ordered thread.
   *
   * @param chunk one chunk of a snapshot sequence
   */
  private void applySnapshotEntries(HotSnapshot chunk) {
    for (HotSnapshot.Entry entry : chunk.entries()) {
      WorkerDecision decision = new WorkerDecision(
        entry.key(),
        DecisionStamp.hot(entry.version(), chunk.workerId(), chunk.epoch()),
        0L
      );
      if (!dispatcher.submitControl(entry.key(), new LiveDecision(decision, true), true)) {
        log.debug(
          "Snapshot grant refused by the dispatcher, leaving key cold until the next decision: key={}, worker={}",
          entry.key(),
          chunk.workerId()
        );
      }
    }
  }

  /** Extracts the distinct keys listed in one single-chunk snapshot. */
  private static Set<String> keysOf(HotSnapshot chunk) {
    List<HotSnapshot.Entry> entries = chunk.entries();
    if (entries.isEmpty()) {
      return Set.of();
    }
    Set<String> keys = new HashSet<>(CollectionSizing.capacity(entries.size()));
    for (HotSnapshot.Entry entry : entries) {
      keys.add(entry.key());
    }
    return keys;
  }

  /**
   * Monotonically records the highest epoch this node has seen from one Worker and returns the
   * epoch it knew before this call ({@code -1} when it knew none).
   *
   * <p>It is the "already submitted work for it" half of the difference check's precondition: a
   * queued HOT or snapshot chunk is not yet a lease, so the lease table cannot answer for it, but a
   * snapshot that arrives afterwards must still be allowed to end it. Both callers advance the
   * record before they queue anything, so the returned value is the gate a complete snapshot reads
   * — and it can only grow: a late decision or chunk of an older epoch, which two overlapping
   * downlinks during a Pod switch make possible, never moves the record back and never makes the
   * current epoch's snapshot look like a first contact.
   *
   * @param workerId the sending Worker
   * @param epoch    the incarnation the frame named
   * @return the highest epoch known before this call, or {@code -1} when this node knew none
   */
  private long recordEpoch(String workerId, long epoch) {
    Long current = seenEpochs.get(workerId);
    if (current != null && current >= epoch) {
      return current;
    }
    long[] previous = { -1L };
    seenEpochs.compute(workerId, (id, existing) -> {
      if (existing == null) {
        previous[0] = -1L;
        return epoch;
      }
      previous[0] = existing;
      return Math.max(existing, epoch);
    });
    return previous[0];
  }

  /**
   * Queues one ordered revocation for every key of this incarnation that a complete snapshot did
   * not list. The caller has already proved that this node may hold state of the incarnation.
   *
   * <p>Candidates come from two places because a lease and its decision are not the same thing: the
   * lease table holds what was already applied, and the dispatcher's active keys hold what may not
   * have been applied yet (design decisions: decision delivery).
   *
   * @param workerId     the Worker whose set the snapshot describes
   * @param epoch        that Worker's incarnation
   * @param fenceVersion the snapshot's version fence
   * @param present      the keys the snapshot listed
   */
  private void reconcileAbsent(String workerId, long epoch, long fenceVersion, Set<String> present) {
    if (closed) {
      return;
    }
    List<HeatLease> absentLeases = heatDirectory.absentLeases(workerId, epoch, fenceVersion, present);
    Set<String> candidates = new HashSet<>(CollectionSizing.capacity(absentLeases.size()));
    for (HeatLease lease : absentLeases) {
      candidates.add(lease.key());
    }
    dispatcher.forEachActiveKey(key -> {
      if (key instanceof String cacheKey && !present.contains(cacheKey)) {
        candidates.add(cacheKey);
      }
    });
    for (String cacheKey : candidates) {
      if (closed) {
        return;
      }
      if (dispatcher.submitControl(cacheKey, new SnapshotRevoke(cacheKey, workerId, epoch, fenceVersion))) {
        continue;
      }
      if (closed) {
        return;
      }
      // A refused revocation still ends the lease — an unrefused ghost HOT would outlive the
      // Worker — but runs no user hook, exactly like a refused COOL.
      if (heatDirectory.revokeAbsent(cacheKey, workerId, epoch, fenceVersion) != null) {
        cancelColdRenewal(cacheKey);
      }
    }
  }

  /**
   * Drops chunk sequences that will never complete: a downlink that died mid-walk leaves an
   * assembly behind, and nothing else would ever remove it.
   *
   * <p>Runs on the engine's periodic maintenance tick ({@link #maintain()}), not only when the next
   * chunk happens to arrive: a Worker that sent half a sequence and then went away sends no further
   * chunk, so a pass gated on arrivals would pin that key set for the life of the process — exactly
   * what the age bound exists to prevent.
   *
   * <p>The age bound and the cap are independent. An abandoned assembly is one map entry however
   * many keys it holds, so a sweep gated on the entry count would never revisit it: one half-sent
   * sequence of a large HOT set would pin its keys for the life of the process. The empty check
   * keeps the steady state free — no clock read, no traversal — and a snapshot in flight pays one
   * pass over the few assemblies it holds.
   */
  private void pruneSnapshotAssemblies() {
    if (snapshots.isEmpty()) {
      return;
    }
    long now = TimeSource.monotonicMillis();
    snapshots.entrySet().removeIf(entry -> now - entry.getValue().lastActivityMonoMs() >= SNAPSHOT_ASSEMBLY_TTL_MS);
    while (snapshots.size() > MAX_PENDING_SNAPSHOTS) {
      SnapshotKey oldest = null;
      long oldestActivity = Long.MAX_VALUE;
      for (Map.Entry<SnapshotKey, SnapshotAssembly> entry : snapshots.entrySet()) {
        long activity = entry.getValue().lastActivityMonoMs();
        if (activity < oldestActivity) {
          oldestActivity = activity;
          oldest = entry.getKey();
        }
      }
      if (oldest == null) {
        return;
      }
      snapshots.remove(oldest);
    }
  }

  /**
   * Periodic maintenance owned by the engine's shared tick: drops snapshot assemblies whose
   * sequence will never complete.
   *
   * <p>Hanging this on the tick that already runs {@link HeatDirectory#cleanUp()} costs no thread
   * and no second schedule — the same pass that reclaims a dead Worker's leases also reclaims the
   * half-received snapshot that Worker left behind.
   */
  public void maintain() {
    if (!closed) {
      pruneSnapshotAssemblies();
    }
  }

  /**
   * One task the per-key dispatcher can order: a live Worker decision, or a revocation derived from
   * a completed snapshot. Both compete for the same key's queue, which is what keeps a grant and
   * the end of that grant in transport order.
   */
  private sealed interface DispatchTask permits LiveDecision, SnapshotRevoke {}

  /**
   * A decision as it arrived on the wire.
   *
   * @param decision the decoded decision
   */
  private record LiveDecision(WorkerDecision decision, boolean fromSnapshot) implements DispatchTask {}

  /**
   * A key a complete snapshot did not list, to be ended if it is still the lease that snapshot
   * spoke for.
   *
   * @param cacheKey     the missing key
   * @param workerId     the Worker whose set the snapshot described
   * @param epoch        that Worker's incarnation
   * @param fenceVersion the snapshot's version fence
   */
  private record SnapshotRevoke(
    String cacheKey,
    String workerId,
    long epoch,
    long fenceVersion
  ) implements DispatchTask {}

  /**
   * Identity of one snapshot sequence: a Worker may hold two downlinks at once while a DNS record
   * switches Pods, and each session numbers its own sequences.
   *
   * @param workerId   the sending Worker
   * @param snapshotId the sequence id it assigned
   */
  private record SnapshotKey(String workerId, long snapshotId) {}

  /**
   * One snapshot sequence being reassembled from its chunks.
   *
   * <p>Chunks of one sequence arrive in order on one downlink stream, so an unexpected index means a
   * chunk was lost. The keys of a lost chunk are absent from {@link #takeSeenKeys()}, and revoking
   * them on that basis would end live leases — the sequence is marked broken and never reconciles.
   */
  private static final class SnapshotAssembly {

    private final long epoch;
    private final long fenceVersion;

    @GuardedBy("this")
    private final Set<String> seenKeys;

    @GuardedBy("this")
    private int nextChunk = 1;

    @GuardedBy("this")
    private boolean broken;

    /** Set once the last chunk was appended; no later chunk may mutate the seen-key set. */
    @GuardedBy("this")
    private boolean completed;

    private volatile long lastActivityMonoMs;

    /** Seeds the assembly with non-terminal chunk {@code 0}. */
    SnapshotAssembly(HotSnapshot first) {
      this.epoch = first.epoch();
      this.fenceVersion = first.fenceVersion();
      this.seenKeys = new HashSet<>(CollectionSizing.capacity(first.entries().size()));
      for (HotSnapshot.Entry entry : first.entries()) {
        seenKeys.add(entry.key());
      }
      this.lastActivityMonoMs = TimeSource.monotonicMillis();
    }

    /**
     * @param chunk the next chunk of this sequence
     * @return {@code true} when the chunk completed an unbroken sequence
     */
    synchronized boolean append(HotSnapshot chunk) {
      lastActivityMonoMs = TimeSource.monotonicMillis();
      if (
        broken ||
        completed ||
        chunk.epoch() != epoch ||
        chunk.fenceVersion() != fenceVersion ||
        chunk.chunkIndex() != nextChunk
      ) {
        broken = true;
        return false;
      }
      boolean last = chunk.lastChunk();
      nextChunk++;
      for (HotSnapshot.Entry entry : chunk.entries()) {
        seenKeys.add(entry.key());
      }
      completed = last;
      return last;
    }

    long fenceVersion() {
      return fenceVersion;
    }

    /**
     * Hands the assembled key set to the caller that completed the sequence.
     *
     * <p>Ownership, not a copy: the caller drops the assembly from {@link #snapshots} in the same
     * step, so no other thread can append to or read this set again — and the whole snapshot's keys
     * are not duplicated at the one moment the peak heap already holds them.
     *
     * @return the sequence's keys, owned by the caller
     */
    synchronized Set<String> takeSeenKeys() {
      return seenKeys;
    }

    synchronized boolean broken() {
      return broken;
    }

    long lastActivityMonoMs() {
      return lastActivityMonoMs;
    }
  }
}
