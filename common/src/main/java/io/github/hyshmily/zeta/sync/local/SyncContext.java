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
package io.github.hyshmily.zeta.sync.local;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.cache.EntryView;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryMutations;
import io.github.hyshmily.zeta.exception.ZetaExceptionHandler;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.policy.ResolvedKeyPolicy;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.sync.DecisionPlaneSupport;
import io.github.hyshmily.zeta.sync.local.SyncHook.DegradeEffect;
import io.github.hyshmily.zeta.sync.local.SyncHook.DegradeReason;
import io.github.hyshmily.zeta.sync.local.SyncHook.SkipReason;
import io.github.hyshmily.zeta.sync.local.SyncPolicy.Admission;
import io.github.hyshmily.zeta.sync.local.SyncPolicy.ValueAction;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.version.VersionGuard;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Applies granted sync batches through {@link SyncPolicy} decisions and framework-owned version,
 * tombstone, and clear-watermark guards.
 *
 * <p>{@link SyncPolicy} only observes {@link SyncPolicy.Context}; all L1 writes,
 * tombstones, watermarks, and terminal {@link SyncHook} callbacks remain confined to this class.
 * INVALIDATE and clear sweeps run on the ordered dispatcher, whereas blocking peer REFRESH loads
 * are offloaded to {@link #refreshExecutor} and coalesced per key so slow sources never stall O(1)
 * invalidations. The load itself runs through {@link #reloader}, the same bounded, interruptible and
 * breaker-gated path the local refresh uses (design decisions: load protection).
 */
@Slf4j
@Internal
public class SyncContext {

  private final TtlPolicy ttlPolicy;
  private final List<SyncHook> hooks;
  private final Executor sweepExecutor;
  /** Runs the REFRESH task bodies: guards, policy, L1 write. Never a source call. */
  private final Executor refreshExecutor;
  private final BackgroundReloader reloader;
  private final KeyPolicyRegistry policies;
  private final EntryLifecycle entryLifecycle;
  private final Cache<String, CacheEntry> cache;

  private final @Nullable HeatView heatView;
  private final @Nullable StampClock stampClock;
  private final @Nullable SingleFlight singleFlight;
  private final @Nullable WarmScheduler warmScheduler;
  private final @Nullable BackgroundRefresher refresher;

  /** Per-key async REFRESH coalescing: at most one active load plus one newest pending task. */
  private final ConcurrentHashMap<String, RefreshSlot> inFlightRefreshes = new ConcurrentHashMap<>();

  /**
   * Serializes the refused-clear fallback: one thread owns the drain and every concurrent refusal
   * only merges its watermarks into the pending set.
   */
  private final Object fallbackSweepLock = new Object();

  /**
   * Whether a thread is draining the fallback watermarks. Guarded by {@link #fallbackSweepLock}: a
   * refused clear that finds it set merges instead of submitting a second O(N) walk.
   */
  @GuardedBy("fallbackSweepLock")
  private boolean fallbackSweepRunning;

  /** Table-wide clear stamp waiting for the fallback drain, or {@code 0}. */
  @GuardedBy("fallbackSweepLock")
  private long pendingFallbackFullStamp;

  /** Prefix clear stamps waiting for the fallback drain, or {@code null} when none. */
  @GuardedBy("fallbackSweepLock")
  private @Nullable Map<String, Long> pendingFallbackPrefixes;

  /**
   * Stable local re-stamp for a peer version the anti-drift guard refused. The same peer version
   * forwarded by every Worker maps to the same local stamp, so a duplicate cannot outrank a local
   * write that landed after the first copy. Aged on the same monotonic axis every other stamp
   * structure uses, so a clock step of the system time cannot expire it early or keep it forever.
   */
  private final Cache<Long, Long> driftRestamps = Caffeine.newBuilder()
    .expireAfterWrite(5, TimeUnit.SECONDS)
    .maximumSize(1024)
    .ticker(() -> TimeUnit.MILLISECONDS.toNanos(TimeSource.monotonicMillis()))
    .build();

  /**
   * Creates a sync application context wired with the L1 table, lifecycle guards, executors, and
   * optional peer-sync collaborators.
   *
   * @param cache           the L1 Caffeine table
   * @param entryLifecycle  entry draft factory and invalidation watermark owner
   * @param hooks           optional terminal sync hooks ({@code null} means none)
   * @param singleFlight    optional deduplication layer to invalidate on writes/clears
   * @param sweepExecutor   executor running refused-clear sweeps (runs inline on rejection)
   * @param refreshExecutor dedicated executor for the peer REFRESH task bodies
   * @param reloader        the guarded background-load path every peer REFRESH runs through
   * @param refresher       optional background refresher, marked superseded by every peer write
   * @param stampClock      node-local data-stamp clock, or {@code null} to persist peer stamps as-is
   * @param heatView        optional heat query deciding whether a cold key may be loaded here
   * @param warmScheduler   optional renewal scheduler to re-arm or cancel on mutations
   * @param policies        the key policy registry (never {@code null}: every key resolves)
   */
  public SyncContext(
    Cache<String, CacheEntry> cache,
    EntryLifecycle entryLifecycle,
    @Nullable List<SyncHook> hooks,
    @Nullable SingleFlight singleFlight,
    Executor sweepExecutor,
    Executor refreshExecutor,
    BackgroundReloader reloader,
    @Nullable BackgroundRefresher refresher,
    @Nullable StampClock stampClock,
    @Nullable HeatView heatView,
    @Nullable WarmScheduler warmScheduler,
    KeyPolicyRegistry policies
  ) {
    this.cache = cache;
    this.entryLifecycle = entryLifecycle;
    this.ttlPolicy = entryLifecycle.ttlPolicy();
    this.sweepExecutor = sweepExecutor;
    this.refreshExecutor = refreshExecutor;
    this.reloader = reloader;
    this.hooks = hooks != null ? List.copyOf(hooks) : List.of();
    this.singleFlight = singleFlight;
    this.refresher = refresher;
    this.stampClock = stampClock;
    this.heatView = heatView;
    this.warmScheduler = warmScheduler;
    this.policies = policies;
  }

  /**
   * Applies one reduced sync batch through {@link SyncPolicy} and framework guards, reporting all
   * covered messages via terminal skip hooks.
   *
   * @param batch  the reduced batch to apply
   * @param policy the sync decision policy
   */
  public void apply(Batch batch, SyncPolicy policy) {
    if (batch instanceof Batch.Value value) {
      applyValueBatch(value, policy);
    } else {
      // Batch is sealed to Value and Clear, so the remaining case needs no runtime check.
      applyClearBatch((Batch.Clear) batch, policy);
    }
  }

  /**
   * Consumer-thread fallback for a message the dispatcher refused. The refusal was already reported
   * as a skip, so this path only heals local state: it re-stamps the peer version and applies the
   * removal under that stamp without invoking user hooks. A tombstone recorded during eviction
   * prevents a late fill from reintroducing the invalidated value; a clear records its watermarks
   * first and offloads the table sweep to {@link #sweepExecutor} (running inline on rejection).
   *
   * @param event the refused event
   */
  public void fallbackEvict(SyncEvent event) {
    long version = resolveEffectiveVersion(event.version());
    if (event.isClear()) {
      dispatchClearFallback(event.prefix(), version);
    } else {
      evict(keyOf(event), version, false);
    }
  }

  /**
   * Applies a single-key value/invalidation batch: reports every covered event as superseded, then
   * routes the effective winner to the INVALIDATE or REFRESH path.
   *
   * @param batch  the reduced value batch
   * @param policy the sync policy
   */
  private void applyValueBatch(Batch.Value batch, SyncPolicy policy) {
    for (SyncEvent covered : batch.covered()) {
      fireOnSkipped(covered, SkipReason.COVERED_BY_NEWER_EVENT);
    }
    SyncEvent winner = batch.winner();
    if (winner.type() == SyncType.INVALIDATE) {
      applyInvalidate(winner.withVersion(resolveEffectiveVersion(winner.version())), policy);
      return;
    }
    // Batch reduction ran on peer versions; resolve the covered INVALIDATE first, in ascending
    // version order, so a clock-ahead peer's fallback stamp cannot outrank a later write.
    SyncEvent covered = batch.coveredInvalidate();
    long coveredVersion = covered == null ? 0L : resolveEffectiveVersion(covered.version());
    applyValue(winner.withVersion(resolveEffectiveVersion(winner.version())), policy, coveredVersion);
  }

  /**
   * Applies a winning INVALIDATE through version guard, policy admission, and local eviction.
   *
   * @param event  the winning invalidation event
   * @param policy the sync policy
   */
  private void applyInvalidate(SyncEvent event, SyncPolicy policy) {
    String key = keyOf(event);
    EntryView current = view(key);
    long version = event.version();
    // The tombstone only decides the no-resident case: with a live resident the version guard
    // already orders the event against it, and a tombstone at or above the resident cannot exist.
    SkipReason stale = staleReason(key, current, version, false);
    if (stale != null) {
      fireOnSkipped(event, stale);
      return;
    }
    if (!admitNonValue(event, current, policy)) {
      return;
    }
    if (!reportIfEvictSkipped(event, evict(key, version, false))) {
      fireAfterInvalidate(event);
    }
  }

  /**
   * Applies a winning REFRESH through admission, the cold-entry prewarmability check, and async
   * reload scheduling.
   *
   * @param event          the winning value event
   * @param policy         the sync policy
   * @param coveredVersion the effective version of the batch's covered INVALIDATE, or {@code 0}
   */
  private void applyValue(SyncEvent event, SyncPolicy policy, long coveredVersion) {
    String key = keyOf(event);
    long version = event.version();
    if (coveredVersion >= version) {
      // The batch's own removal outranks the value it arrived with, and at an equal stamp the
      // removal wins: re-stamping a clock-ahead covered event can land on the winner's stamp, so
      // the comparison is inclusive. A strictly newer in-flight refresh inherits the removal instead.
      long foldVersion = coveredVersion < Long.MAX_VALUE ? coveredVersion + 1L : 0L;
      rejectOrFoldValue(event, key, SkipReason.COVERED_BY_NEWER_EVENT, foldVersion, coveredVersion);
      return;
    }
    EntryView current = view(key);
    SkipReason stale = staleReason(key, current, version, true);
    if (stale != null) {
      // A tombstone refuses the value, not the removal the batch carries: apply the covered removal
      // unless a strictly newer in-flight refresh owns it.
      if (stale == SkipReason.INVALIDATION_TOMBSTONE && coveredVersion > 0L) {
        rejectOrFoldValue(event, key, stale, version, coveredVersion);
      } else {
        fireOnSkipped(event, stale);
      }
      return;
    }
    if (tryFoldSuperseded(key, version, coveredVersion)) {
      // A newer cycle already owns this key's load. Admitting this event would run the policy, the
      // policy resolution and the task allocation for a value the newer task is about to
      // replace — and an INVALIDATE_LOCAL verdict would delete the live resident that replacement
      // is renewing.
      fireOnSkipped(event, SkipReason.COVERED_BY_NEWER_EVENT);
      return;
    }

    Admission admission = callPolicy(
      event,
      "admit",
      () -> policy.admit(context(event, current)),
      coveredVersion > 0L ? () -> applyCoveredInvalidateFallback(key, coveredVersion) : null
    );
    if (admission == null) {
      return;
    }
    switch (admission) {
      case SKIP -> {
        rejectValue(event, key, SkipReason.POLICY_REJECTED, coveredVersion);
        return;
      }
      case INVALIDATE_LOCAL -> {
        degradeToInvalidate(event, key, version, DegradeReason.DEGRADED_TO_INVALIDATE, coveredVersion == 0L);
        return;
      }
      case PROCEED -> {
        // Proceed to key policy and value resolution.
      }
    }

    ResolvedKeyPolicy resolvedPolicy = policies.resolve(key);
    if (!EntryView.isLive(current) && !canColdRefresh(resolvedPolicy, key)) {
      degradeToInvalidate(event, key, version, DegradeReason.ABSENT_NOT_PREWARMABLE, coveredVersion == 0L);
      return;
    }

    CacheLoader<String, Object> loader = resolvedPolicy.loader();
    if (loader == null) {
      degradeToInvalidate(event, key, version, DegradeReason.NO_LOADER, coveredVersion == 0L);
      return;
    }
    scheduleAsyncRefresh(new RefreshTask(key, event, policy, coveredVersion, resolvedPolicy, loader));
  }

  /**
   * Folds a REFRESH that a newer cycle already supersedes into that cycle, without running the
   * policy. A task at or below the slot's active version is reported as covered and its batch's
   * removal is merged into the slot; a task at or below the parked replacement is merged the same
   * way. The newer task then settles the removal it inherited.
   *
   * @param key            the refreshed key
   * @param version        this event's effective stamp
   * @param coveredVersion the effective stamp of the removal the batch carried
   * @return {@code true} when a newer cycle owns the key and the event was folded into it
   */
  private boolean tryFoldSuperseded(String key, long version, long coveredVersion) {
    RefreshSlot slot = inFlightRefreshes.get(key);
    if (slot == null) {
      return false;
    }
    // Read next before activeVersion: pollNextRefresh publishes the new activeVersion before it
    // clears next, so this order never misses a promotion.
    RefreshTask parked = slot.next;
    if (version > slot.activeVersion && (parked == null || version > parked.version())) {
      return false;
    }
    boolean[] folded = { false };
    inFlightRefreshes.computeIfPresent(key, (k, existing) -> {
      folded[0] = false;
      if (version <= existing.activeVersion) {
        existing.activeCovered = Math.max(existing.activeCovered, coveredVersion);
        folded[0] = true;
      } else {
        RefreshTask currentNext = existing.next;
        if (currentNext != null && version <= currentNext.version()) {
          existing.nextCovered = Math.max(existing.nextCovered, coveredVersion);
          folded[0] = true;
        }
      }
      return existing;
    });
    return folded[0];
  }

  /**
   * Settles a loaded REFRESH value through {@link SyncPolicy#settle}, the cold gate, loader
   * admission, a guarded L1 write, and terminal hook dispatch. Staleness and prewarmability are
   * re-checked after the loader work, so a value read during a long REFRESH can neither overwrite a
   * newer resident nor cold-create an entry the key's policy forbids.
   *
   * @param task           the running refresh task
   * @param value          the non-null value loaded from the source
   * @param coveredVersion effective stamp of a covered INVALIDATE, or {@code 0}
   * @param slot           the key's coalescing slot
   * @return the highest covered stamp this settle satisfied: the write version when the value
   *         landed or lost to a newer resident, the covered stamp after a hard removal the settle
   *         performed for the batch, and {@code 0} when a replacement task owns the outcome and the
   *         obligation must travel with the slot
   */
  private long finishValue(RefreshTask task, Object value, long coveredVersion, RefreshSlot slot) {
    String key = task.key();
    long version = task.version();
    SyncEvent event = task.event();
    EntryView resolvedView = view(key);
    SkipReason staleAfterResolution = staleReason(key, resolvedView, version, true);
    if (staleAfterResolution != null) {
      return settleStaleValue(event, key, version, staleAfterResolution, coveredVersion, slot);
    }
    if (!EntryView.isLive(resolvedView) && !canColdRefresh(task.resolvedPolicy(), key)) {
      // The resident expired or was evicted while the loader ran. The gate that admitted this task
      // at enqueue time must hold again at the moment of the write, or a warm-disabled family
      // receives the cold entry a peer REFRESH must never create.
      return degradeOrYieldIfSuperseded(task, DegradeReason.ABSENT_NOT_PREWARMABLE, coveredVersion, slot);
    }

    long[] rejectedCovered = { 0L };
    ValueAction action = callPolicy(
      event,
      "settle",
      () -> task.policy().settle(context(event, resolvedView), value),
      () -> {
        if (!isSuperseded(slot, version)) {
          long covered = effectiveCovered(coveredVersion, slot);
          applyCoveredInvalidateFallback(key, covered);
          rejectedCovered[0] = covered;
        }
      }
    );
    if (action == null) {
      return rejectedCovered[0];
    }
    if (action instanceof ValueAction.Skip) {
      return rejectOrYieldIfSuperseded(event, key, version, SkipReason.POLICY_REJECTED, coveredVersion, slot);
    }
    if (action instanceof ValueAction.Invalidate) {
      return degradeOrYieldIfSuperseded(task, DegradeReason.DEGRADED_TO_INVALIDATE, coveredVersion, slot);
    }

    // ValueAction is sealed to Skip, Invalidate and Apply, so this is the apply case.
    Object resolved = ((ValueAction.Apply) action).value();
    // Skip redundant loader admission on an unchanged REFRESH value (already admitted by the
    // refresh task before it resolved the value).
    if (resolved != value && !admitsValue(task.loader(), key, resolved)) {
      return degradeOrYieldIfSuperseded(task, DegradeReason.VALUE_DECLINED_BY_LOADER, coveredVersion, slot);
    }

    WriteResult write = writePeerValue(key, version, resolved, task.resolvedPolicy());
    if (!write.applied()) {
      DegradeReason degradation = write.degradation();
      if (degradation != null) {
        // The resident expired mid-load and the key's policy forbids a cold entry: settle identically
        // to cold-path degradation instead of writing it.
        return degradeOrYieldIfSuperseded(task, degradation, coveredVersion, slot);
      }
      // A write that did not apply carries exactly one refusal: the degradation was handled above,
      // so what is left is the skip a guard produced.
      SkipReason refusal = Objects.requireNonNull(write.refusal(), "a refused write names its skip reason");
      return settleStaleValue(event, key, version, refusal, coveredVersion, slot);
    }
    fireAfterValueApplied(event, write.current());
    return version;
  }

  /**
   * Settles a value that lost a guard after its loader work. A version-stale value needs nothing
   * further (the resident already outranks it, and every covered stamp is below it), while a
   * tombstone refuses the value but not the removal the same batch carried: the covered INVALIDATE
   * is hard-removed here, exactly as a standalone INVALIDATE would have been. A covered stamp above
   * the value is the same obligation expressed numerically — the batch's removal outranks the value
   * it arrived with, so the removal still lands.
   *
   * @return the highest covered stamp this settle satisfied
   */
  private long settleStaleValue(
    SyncEvent event,
    String key,
    long version,
    SkipReason reason,
    long coveredVersion,
    RefreshSlot slot
  ) {
    long covered = effectiveCovered(coveredVersion, slot);
    if (reason != SkipReason.INVALIDATION_TOMBSTONE && covered <= version) {
      fireOnSkipped(event, reason);
      return version;
    }
    return rejectOrYieldIfSuperseded(event, key, version, reason, covered, slot);
  }

  /**
   * Settles a rejected or stale value event without evicting if a newer replacement is already
   * parked in {@code slot}, leaving any covered removal to travel with the slot.
   *
   * @return the covered stamp applied by the rejection, or {@code 0} when a replacement inherits it
   */
  private long rejectOrYieldIfSuperseded(
    SyncEvent event,
    String key,
    long version,
    SkipReason reason,
    long coveredVersion,
    RefreshSlot slot
  ) {
    if (isSuperseded(slot, version)) {
      // The replacement task owns the key's outcome; the covered removal travels with the slot.
      fireOnSkipped(event, reason);
      return 0L;
    }
    long covered = effectiveCovered(coveredVersion, slot);
    rejectValue(event, key, reason, covered);
    return covered;
  }

  /**
   * Degrades a refused or failed refresh task to a versioned eviction unless a strictly newer task
   * is parked in {@code slot}. Evicting on behalf of a superseded task would remove the live
   * resident its replacement is about to renew, turning that replacement into a refused cold load
   * (design decisions: sync messages).
   *
   * @param task           the running task
   * @param reason         why it degraded
   * @param coveredVersion the covered stamp this settle had accumulated
   * @param slot           the key's refresh slot
   * @return the stamp the eviction satisfied, or {@code 0} when a replacement inherits the duty
   */
  private long degradeOrYieldIfSuperseded(
    RefreshTask task,
    DegradeReason reason,
    long coveredVersion,
    RefreshSlot slot
  ) {
    if (isSuperseded(slot, task.version())) {
      fireOnSkipped(task.event(), SkipReason.COVERED_BY_NEWER_EVENT);
      return 0L;
    }
    long covered = effectiveCovered(coveredVersion, slot);
    return degradeToInvalidate(task.event(), task.key(), task.version(), reason, covered == 0L);
  }

  /**
   * Schedules a peer REFRESH onto {@link #refreshExecutor} with per-key coalescing (one active
   * load plus one newest pending replacement). Lower or equal versions are skipped immediately.
   *
   * <p>A superseded task never evicts on the spot: its covered INVALIDATE is merged into the slot
   * and honoured by whichever task settles last. Evicting when the task is replaced would remove a
   * live resident before its replacement has loaded, turning a successful refresh into a refused
   * cold load for a key whose policy forbids one.
   *
   * @param task the refresh task to execute
   */
  @SuppressWarnings("NullAway") // compute() passes nullable existing; array element captures nullable superseded task
  private void scheduleAsyncRefresh(RefreshTask task) {
    boolean[] shouldSubmit = { false };
    RefreshTask[] superseded = new RefreshTask[1];
    RefreshSlot slot = inFlightRefreshes.compute(task.key(), (key, existing) -> {
      superseded[0] = null;
      shouldSubmit[0] = false;
      if (existing == null) {
        shouldSubmit[0] = true;
        return new RefreshSlot(task.version(), task.coveredVersion());
      }
      RefreshTask parked = existing.next;
      if (task.version() <= existing.activeVersion) {
        // Same or older version: its removal still has to land, so merge it into the slot.
        superseded[0] = task;
        existing.activeCovered = Math.max(existing.activeCovered, task.coveredVersion());
      } else if (parked == null) {
        existing.next = task;
        existing.nextCovered = task.coveredVersion();
      } else if (task.version() > parked.version()) {
        superseded[0] = parked;
        existing.nextCovered = Math.max(existing.nextCovered, task.coveredVersion());
        existing.next = task;
      } else {
        superseded[0] = task;
        existing.nextCovered = Math.max(existing.nextCovered, task.coveredVersion());
      }
      return existing;
    });

    if (superseded[0] != null) {
      onRefreshSuperseded(superseded[0]);
    }
    if (!shouldSubmit[0]) {
      return;
    }

    try {
      refreshExecutor.execute(() -> drainAsyncRefresh(task, slot));
    } catch (RuntimeException | Error failure) {
      boolean rejected = failure instanceof RejectedExecutionException;
      degradeSlot(task.key(), slot, task, 0L, rejected ? DegradeReason.REFRESH_REJECTED : DegradeReason.REFRESH_FAILED);
      if (!rejected) {
        throw failure;
      }
    }
  }

  /**
   * Releases a slot that cannot be drained further and settles every task it still owed: the task
   * that failed, plus a parked replacement. One implementation for the executor rejection and for
   * the drain loop's abnormal exit, so a slot is never released without settling its tasks.
   *
   * <p>A parked replacement owns the key's outcome, so the task behind it is reported as covered
   * and only the replacement evicts: one bin lock, one tombstone, and no window in which the
   * resident the replacement is about to renew has been removed by the task it superseded.
   *
   * @param key           the refreshed key
   * @param slot          the slot to release
   * @param active        the task that did not settle, or {@code null}
   * @param activeCovered the highest covered stamp the active task already owed
   * @param reason        the reported degradation reason
   */
  private void degradeSlot(
    String key,
    RefreshSlot slot,
    @Nullable RefreshTask active,
    long activeCovered,
    DegradeReason reason
  ) {
    long satisfied = 0L;
    ReleasedSlot released = releaseSlotOnRejection(key, slot);
    boolean allowSoft = activeCovered == 0L && released.coveredVersion() == 0L;
    if (released.pending() != null) {
      if (active != null) {
        onRefreshSuperseded(active);
      }
      satisfied = degradeToInvalidate(released.pending(), reason, allowSoft);
    } else if (active != null) {
      satisfied = degradeToInvalidate(active, reason, allowSoft);
    }
    // A removal folded into the slot may sit above everything the eviction satisfied and has no task
    // left to carry it, so it is applied here or lost with the slot.
    long covered = Math.max(activeCovered, released.coveredVersion());
    if (covered > satisfied) {
      applyCoveredInvalidateFallback(key, covered);
    }
  }

  /**
   * Drains the active refresh task and, in the same executor turn, the newest replacement queued
   * behind it. Each settle reports the highest covered stamp it satisfied; whatever remains is
   * handed to the replacement, and applied in place when the slot closes with no replacement left,
   * so a removal covered by a task that lost its value is never lost. Failures are degraded
   * individually so one bad load cannot strand later tasks. The finally block covers abnormal exit
   * (an {@link Error} outside the per-task catch) by releasing the slot and degrading the task that
   * was still running; the slot is released here rather than in the caller because only this loop
   * knows whether a replacement became active.
   *
   * <p><b>An interrupted worker stops submitting.</b> The pool is shut down with
   * {@code shutdownNow()}, so this thread's interrupt flag means no further task can finish: the
   * reload path converts the interrupt into a {@code ReloadFailureException}, and submitting the
   * next task would check out a second breaker permit and hand the load pool a task that is
   * cancelled the moment it starts. The remaining tasks are degraded locally instead.
   */
  private void drainAsyncRefresh(RefreshTask first, RefreshSlot slot) {
    RefreshTask current = first;
    boolean completedNormally = false;
    long activeCovered = first.coveredVersion();
    try {
      while (current != null && !Thread.currentThread().isInterrupted()) {
        RefreshTask task = current;
        long satisfiedUpTo;
        try {
          satisfiedUpTo = executeRefreshTask(task, slot, activeCovered);
        } catch (RuntimeException e) {
          if (isSuperseded(slot, task.version())) {
            onRefreshSuperseded(task);
            satisfiedUpTo = 0L;
          } else {
            log.warn("Async refresh failed: key={}", task.key(), e);
            satisfiedUpTo = degradeToInvalidate(
              task,
              DegradeReason.REFRESH_FAILED,
              effectiveCovered(activeCovered, slot) == 0L
            );
          }
        }
        // The task above is settled either way: clearing the cursor before the poll keeps the
        // finally block from degrading it a second time if the poll itself throws.
        current = null;
        NextRefresh next = pollNextRefresh(first.key(), slot, satisfiedUpTo);
        current = next.task();
        activeCovered = next.activeCovered();
        if (current == null && activeCovered > 0L) {
          // No task is left to carry the removal the slot still owed; land it now.
          applyCoveredInvalidateFallback(first.key(), activeCovered);
        }
      }
      if (current == null) {
        completedNormally = true;
        return;
      }
      // The worker was interrupted with a task still in hand: settle it without another load.
      degradeSlot(first.key(), slot, current, activeCovered, DegradeReason.REFRESH_FAILED);
      current = null;
      completedNormally = true;
    } finally {
      if (!completedNormally) {
        degradeSlot(first.key(), slot, current, activeCovered, DegradeReason.REFRESH_FAILED);
      }
    }
  }

  /**
   * Executes one offloaded REFRESH task. Supersession and version/tombstone guards are checked both
   * before and after the blocking loader call: the task may have been parked behind a newer one, or a
   * peer write may have landed while the source was being read. The cold-load policy is re-checked as
   * well, since an entry that was live at enqueue time can expire before the task runs.
   *
   * @return the highest covered stamp this settle satisfied; {@code 0} when a replacement is parked
   *         and inherits the obligation
   */
  private long executeRefreshTask(RefreshTask task, RefreshSlot slot, long activeCovered) {
    if (isSuperseded(slot, task.version())) {
      onRefreshSuperseded(task);
      return 0L;
    }

    EntryView preLoad = view(task.key());
    SkipReason stale = staleReason(task.key(), preLoad, task.version(), true);
    if (stale != null) {
      return settleStaleValue(task.event(), task.key(), task.version(), stale, activeCovered, slot);
    }

    if (!EntryView.isLive(preLoad) && !canColdRefresh(task.resolvedPolicy(), task.key())) {
      // The entry may have expired or been evicted while this task waited in the refresh queue, so
      // the cold-load policy is re-checked here instead of only at apply time.
      return degradeOrYieldIfSuperseded(task, DegradeReason.ABSENT_NOT_PREWARMABLE, activeCovered, slot);
    }

    Object loaded;
    try {
      // A refresh always runs outside the caller's stack, resident or not, so it uses the
      // bounded, breaker-gated background entry point rather than foreground load
      // (design decisions: load protection).
      loaded = reloader.reloadNow(task.key(), () -> task.loader().reload(task.key()));
    } catch (RuntimeException e) {
      // A task superseded while its load was in flight is reported as covered, not as a failure:
      // the newer task owns the key's outcome.
      if (isSuperseded(slot, task.version())) {
        onRefreshSuperseded(task);
        return 0L;
      }
      DegradeReason reason = reloadFailureReason(e);
      if (
        reason == DegradeReason.REFRESH_REJECTED ||
        reason == DegradeReason.REFRESH_SUPPRESSED_BREAKER ||
        isInterruptFailure(e)
      ) {
        // Refusals, denied breakers, and shutdown interrupts are expected edges without a source error.
        log.debug("refresh: skipped for key={} ({})", task.key(), reason);
      } else {
        log.warn("refresh: load failed for key={}", task.key(), e);
      }
      return degradeOrYieldIfSuperseded(task, reason, activeCovered, slot);
    }

    if (isSuperseded(slot, task.version())) {
      onRefreshSuperseded(task);
      return 0L;
    }
    if (loaded == null) {
      return degradeOrYieldIfSuperseded(task, DegradeReason.VALUE_NOT_FOUND, activeCovered, slot);
    }
    if (!admitsValue(task.loader(), task.key(), loaded)) {
      return degradeOrYieldIfSuperseded(task, DegradeReason.VALUE_DECLINED_BY_LOADER, activeCovered, slot);
    }
    return finishValue(task, loaded, activeCovered, slot);
  }

  /**
   * Maps a failed background reload to the reason this path reports. A refused submission, a denied
   * breaker and a budget overrun are all "no value" to the caller, but they are different facts to an
   * operator and a hook: the first two never reached the source.
   *
   * @param failure the failure the reload path threw
   * @return the reason reported through the degradation hook
   */
  private static DegradeReason reloadFailureReason(RuntimeException failure) {
    if (failure instanceof RejectedExecutionException) {
      return DegradeReason.REFRESH_REJECTED;
    }
    if (failure instanceof BackgroundReloader.BreakerOpenException) {
      return DegradeReason.REFRESH_SUPPRESSED_BREAKER;
    }
    if (failure instanceof BackgroundReloader.ReloadTimeoutException) {
      return DegradeReason.REFRESH_TIMEOUT;
    }
    return DegradeReason.REFRESH_FAILED;
  }

  /**
   * Whether a load failure is the executor shutting down rather than the source failing: the reload
   * path restores the interrupt flag and wraps the {@link InterruptedException}, and a pool already
   * gone leaves the calling thread's flag set.
   */
  private static boolean isInterruptFailure(Throwable failure) {
    if (Thread.currentThread().isInterrupted()) {
      return true;
    }
    Throwable cause = failure;
    for (int depth = 0; cause != null && depth < 8; depth++, cause = cause.getCause()) {
      if (cause instanceof InterruptedException) {
        return true;
      }
    }
    return false;
  }

  /**
   * Writes a peer value into L1 under the tombstone guard and an idempotent equal-version guard,
   * preserving resident TTLs or using the resolved key policy for absent entries, then drops dedup,
   * marks any reloading ticket superseded, and best-effort re-arms {@link #warmScheduler}.
   *
   * <p><b>An absent resident re-runs the cold gate.</b> The admission check at apply time saw a live
   * entry, so it could not refuse; if that entry expired or was evicted while the loader ran, this
   * write would create a cold entry. A key whose prewarm trigger (or the global warm switch) does
   * not accept it must not be filled by a peer REFRESH — that is what keeps a cold REFRESH a
   * prewarm instead of a write mirror. The gate is sampled once before the bin lock, for the same
   * reason {@code evict} samples heat there; with prewarm off it is two boolean tests.
   *
   * @param key            the affected business key
   * @param version        the effective data version stamp
   * @param value          the resolved value to store
   * @param resolvedPolicy the key's resolved policy
   * @return the write's post-image or its refusal reason
   */
  @SuppressWarnings("NullAway") // EntryMutations.apply passes nullable existing; result[0] captures the write outcome
  private WriteResult writePeerValue(String key, long version, Object value, ResolvedKeyPolicy resolvedPolicy) {
    // Heat is sampled before the bin lock, exactly as evict() does: a cluster-heat probe prunes a
    // dead Worker's lease through clusterLeases and submits to notifyExecutor, so asking inside the
    // mapping function nests a second table's bin lock and a task submission under this one.
    boolean coldAllowed = canColdRefresh(resolvedPolicy, key);
    WriteResult[] result = new WriteResult[1];
    EntryMutations.Applied applied = EntryMutations.apply(cache, key, existing -> {
      if (entryLifecycle.staleAgainstInvalidation(key, version)) {
        result[0] = WriteResult.refused(SkipReason.INVALIDATION_TOMBSTONE);
        return existing;
      }
      CacheEntry resident = liveResident(existing);
      // A value event is idempotent at an equal stamp: the resident already carries that version,
      // so a redelivered REFRESH must not re-fetch the source or restart the entry's TTLs.
      if (resident != null && VersionGuard.shouldSkipValueWrite(resident, version)) {
        result[0] = WriteResult.refused(SkipReason.VERSION_STALE);
        return existing;
      }
      long hardTtl;
      long softTtl;
      if (resident != null) {
        hardTtl = resident.getHardTtlMs();
        softTtl = resident.getSoftTtlMs();
      } else {
        // Peer broadcasts carry no TTL; an absent entry is created under the key's static contract
        // only when the cold gate admits the key.
        if (!coldAllowed) {
          result[0] = WriteResult.degraded(DegradeReason.ABSENT_NOT_PREWARMABLE);
          return existing;
        }
        hardTtl = resolvedPolicy.ttl().hardTtlMs();
        softTtl = resolvedPolicy.ttl().softTtlMs();
      }
      CacheEntry written = entryLifecycle.writeValue(value, version, hardTtl, softTtl);
      result[0] = new WriteResult(written, null, null);
      return written;
    });

    if (applied.changed()) {
      CacheEntry current = applied.current();
      if (current != null && entryLifecycle.staleAgainstInvalidation(key, current.getDataVersion())) {
        // A clear or prefix clear published its watermark between this write's guard and its insert.
        // The sweep walks the table weakly and may already have passed this bin, so the entry has to
        // be withdrawn here — otherwise a peer value a clear already covered would be served as a
        // hit until its hard deadline. Conditional on the instance, so a newer write survives.
        cache.asMap().remove(key, current);
        return WriteResult.refused(SkipReason.INVALIDATION_TOMBSTONE);
      }
      // Kill the key's in-flight load: it started before this write and could otherwise commit an
      // older value afterwards.
      if (singleFlight != null) {
        singleFlight.invalidate(key);
      }
      // A ticket already reloading this key sampled the entry this write replaced; its settlement
      // must not rebuild that entry from its own snapshot.
      if (refresher != null) {
        refresher.markSuperseded(key);
      }
      // Re-arm renewal in case the new entry's lifetime is shorter than an earlier warm task.
      if (warmScheduler != null && current != null) {
        try {
          warmScheduler.scheduleIfEligible(key, current, WarmSignal.WRITE);
        } catch (RuntimeException e) {
          log.debug("Warm re-arm skipped after peer value write for key={}", key, e);
        }
      }
    }
    WriteResult written = result[0];
    return written != null ? written : WriteResult.refused(SkipReason.VERSION_STALE);
  }

  /** {@code evict} outcome: the resident outranked the stamp; nothing was removed. */
  private static final int EVICT_STALE = 0;

  /** {@code evict} outcome: the stamp was already covered and no resident was live. */
  private static final int EVICT_STALE_TOMBSTONE = 1;

  /** {@code evict} outcome: the soft window was closed and the entry still serves as stale. */
  private static final int EVICT_SOFT_EXPIRED = 2;

  /** {@code evict} outcome: the entry was hard-removed, or was already absent. */
  private static final int EVICT_HARD = 3;

  /**
   * Performs version-guarded local eviction inside the key's map bin: records the invalidation
   * tombstone, drops SingleFlight dedup, and either closes the soft window (when
   * {@code softExpireHot} applies to a live hot resident with soft TTL) or removes the entry and
   * cancels its warm task.
   *
   * <p>A stamp an earlier removal already covered cannot condemn anything: with no live resident
   * there is nothing to remove, and invalidating the key's flight unconditionally would kill a load
   * that started <em>after</em> that removal. Such a late message (a reordered peer INVALIDATE, or a
   * delayed degradation) settles as {@link #EVICT_STALE_TOMBSTONE} without touching the flight.
   * A live resident is exempt from that short-circuit: a resident that is merely soft-expired still
   * has to be hard-removed when the same stamp arrives again.
   *
   * @param key           the affected business key
   * @param version       the invalidation version stamp
   * @param softExpireHot {@code true} to soft-expire eligible hot entries instead of deleting them
   * @return one of {@link #EVICT_STALE}, {@link #EVICT_STALE_TOMBSTONE}, {@link #EVICT_SOFT_EXPIRED}
   *         or {@link #EVICT_HARD}
   */
  @SuppressWarnings("NullAway") // ConcurrentMap.compute passes nullable existing and returns null to remove
  private int evict(String key, long version, boolean softExpireHot) {
    int[] outcome = { EVICT_HARD };
    long now = TimeSource.monotonicMillis();
    // Heat is an asynchronous suggestion, never part of the eviction invariant, so it is sampled
    // before the bin lock. Asking inside the mapping function would nest a second Caffeine table's
    // bin lock (a cluster-heat probe prunes a dead Worker's lease) and a notify submission under
    // this one, on every synced eviction.
    boolean hot = softExpireHot && heatView != null && heatView.isHot(key);
    cache
      .asMap()
      .compute(key, (k, existing) -> {
        outcome[0] = EVICT_HARD;
        CacheEntry resident = liveResident(existing);
        if (resident != null && VersionGuard.shouldSkipRemoval(resident, version)) {
          outcome[0] = EVICT_STALE;
          return existing;
        }
        boolean alreadyCovered = entryLifecycle.staleAgainstInvalidation(key, version);
        if (resident == null && alreadyCovered) {
          outcome[0] = EVICT_STALE_TOMBSTONE;
          return null;
        }
        if (!alreadyCovered) {
          entryLifecycle.recordInvalidation(key, version);
          if (singleFlight != null) {
            singleFlight.invalidate(key);
          }
        }
        if (existing == null) {
          // Entry is already absent, but a scheduled warm task may still be armed.
          return null;
        }
        if (resident != null && hot && existing.getSoftTtlMs() > 0L) {
          outcome[0] = EVICT_SOFT_EXPIRED;
          if (ttlPolicy.isSoftExpired(existing, now)) {
            return existing;
          }
          // Set soft deadline 1ms in the past so reads in the same millisecond trigger soft refresh.
          return entryLifecycle.editEntry(existing).softExpiryAt(now - 1L).build();
        }
        return null;
      });
    // Only an actual hard removal retires the key's renewal; stale, tombstone-skipped, and soft-closed
    // outcomes leave existing scheduling untouched.
    if (outcome[0] == EVICT_HARD) {
      if (refresher != null) {
        // A refresh ticket that reserved this entry before the removal and starts after it would
        // allocate a stamp above the tombstone and rebuild the entry from its own snapshot: the
        // peer's invalidation would be undone by a load nobody asked for.
        refresher.markSuperseded(key);
      }
      if (warmScheduler != null) {
        warmScheduler.cancel(key, version);
      }
    }
    return outcome[0];
  }

  /**
   * Applies a granted clear batch. A batch of one — the shape of virtually every clear — takes the
   * single-event path and allocates nothing but the sweep's own holders; a larger batch resolves its
   * stamps, admits and prunes before one sweep.
   *
   * @param batch  the granted clear batch
   * @param policy the sync policy
   */
  private void applyClearBatch(Batch.Clear batch, SyncPolicy policy) {
    List<SyncEvent> events = batch.events();
    if (events.size() == 1) {
      applySingleClear(events.get(0), policy);
      return;
    }
    applyClearRun(events, policy);
  }

  /**
   * Applies one clear: covered-check, policy admission, then the watermark, the flights and the
   * sweep. The batch shape of one event — one clear forwarded by one Worker — is the common case, so
   * it builds no list, no map and no marks object.
   */
  private void applySingleClear(SyncEvent raw, SyncPolicy policy) {
    SyncEvent event = raw.withVersion(resolveEffectiveVersion(raw.version()));
    long version = event.version();
    if (isClearAlreadyCovered(event, version, 0L, null)) {
      fireOnSkipped(event, SkipReason.INVALIDATION_TOMBSTONE);
      return;
    }
    if (!admitNonValue(event, null, policy)) {
      return;
    }
    String prefix = event.prefix();
    if (!recordClear(prefix, version)) {
      // A concurrent clear advanced the same watermark first: it owns the sweep.
      fireOnSkipped(event, SkipReason.INVALIDATION_TOMBSTONE);
      return;
    }
    int removed = sweepSingle(prefix, version);
    fireAfterClear(List.of(event), removed);
  }

  /**
   * Applies a multi-event clear batch in one pass: resolves each clear's effective stamp in ascending
   * peer order, admits and prunes before recording, then records, kills flights, sweeps once and
   * fires {@code afterClear} with one shared event list.
   *
   * <p>The flights and the sweep run before the per-event skip hooks, because those hooks are user
   * code: running them first let a slow hook keep cleared entries resident and observable after the
   * batch had already been accepted.
   *
   * @param events the granted clear events
   * @param policy the sync policy
   */
  private void applyClearRun(List<SyncEvent> events, SyncPolicy policy) {
    long acceptedFull = 0L;
    Map<String, Long> acceptedPrefixes = null;
    ClearStamps stamps = resolveClearStamps(events);
    List<SyncEvent> accepted = new ArrayList<>(events.size());
    // Batch-local marks: the durable watermarks land after the loop, so two Workers forwarding the
    // same clear into one batch would otherwise both pass the check and both sweep.
    for (SyncEvent raw : events) {
      SyncEvent event = stamps == null ? raw : raw.withVersion(stamps.effectiveOf(raw.version()));
      long version = event.version();
      if (isClearAlreadyCovered(event, version, acceptedFull, acceptedPrefixes)) {
        // Every Worker forwards the same clear; only the first copy may sweep, kill flights and
        // call afterClear. The repeat still receives its terminal skip callback.
        fireOnSkipped(event, SkipReason.INVALIDATION_TOMBSTONE);
        continue;
      }
      if (!admitNonValue(event, null, policy)) {
        continue;
      }
      accepted.add(event);
      if (event.type() == SyncType.INVALIDATE_ALL) {
        acceptedFull = Math.max(acceptedFull, version);
      } else {
        acceptedPrefixes = mergePrefixStamp(acceptedPrefixes, keyOf(event), version);
      }
    }
    if (accepted.isEmpty()) {
      return;
    }
    Map<String, Long> prefixStamps = prunePrefixMarks(acceptedFull, acceptedPrefixes);
    // The watermark's own advance is the sweep's authority, exactly as on the single-clear path. A
    // concurrent local clearAll() may have advanced the table watermark past this batch between the
    // admission check and here; sweeping on the peer's stamp would then kill SingleFlight loads that
    // started after the local clear and report an afterClear the hook contract says never happened.
    boolean fullAdvanced = acceptedFull > 0L && entryLifecycle.recordClear(acceptedFull);
    Map<String, Long> advancedPrefixes = recordAdvancedPrefixes(prefixStamps);
    if (!fullAdvanced && advancedPrefixes.isEmpty()) {
      for (SyncEvent event : accepted) {
        fireOnSkipped(event, SkipReason.INVALIDATION_TOMBSTONE);
      }
      return;
    }
    long effectiveFull = fullAdvanced ? acceptedFull : 0L;
    // Clean up before the per-event callbacks: both depend only on the watermarks that already
    // landed, and a slow skip hook must not delay the sweep — nor observe entries this clear is
    // about to remove as still resident.
    killClearedFlights(effectiveFull, advancedPrefixes);
    int removed = sweep(effectiveFull, advancedPrefixes);
    List<SyncEvent> appliedEvents = new ArrayList<>(accepted.size());
    for (SyncEvent event : accepted) {
      long appliedStamp = appliedClearStamp(event, effectiveFull, advancedPrefixes);
      if (appliedStamp < event.version()) {
        fireOnSkipped(event, SkipReason.INVALIDATION_TOMBSTONE);
      } else {
        appliedEvents.add(event.withVersion(appliedStamp));
      }
    }
    fireAfterClear(appliedEvents, removed);
  }

  /**
   * Records one clear watermark and invalidates matching pre-clear SingleFlight loads.
   *
   * @param prefix  the cleared prefix, or {@code null} for a table-wide clear
   * @param version the effective clear stamp
   * @return {@code true} when the watermark advanced, {@code false} when already covered
   */
  private boolean recordClear(@Nullable String prefix, long version) {
    boolean advanced =
      prefix == null ? entryLifecycle.recordClear(version) : entryLifecycle.recordPrefixClear(prefix, version);
    if (!advanced) {
      return false;
    }
    if (singleFlight != null) {
      if (prefix == null) {
        singleFlight.invalidateAll();
      } else {
        singleFlight.invalidatePrefix(prefix);
      }
    }
    return true;
  }

  /** Per-key sweep result: the resident outranked the clear and was left in place. */
  private static final int SWEEP_KEPT = 0;

  /** Per-key sweep result: an already-expired resident was removed but no servable value was lost. */
  private static final int SWEEP_EXPIRED = 1;

  /** Per-key sweep result: a live resident was removed by this clear. */
  private static final int SWEEP_LIVE = 2;

  /** No prefix watermark: the shape of a table-wide clear or a single-prefix sweep. */
  private static final String[] NO_PREFIXES = new String[0];

  private static final long[] NO_STAMPS = new long[0];

  /**
   * Sweeps L1 entries targeted by {@code fullStamp} or {@code prefixStamps}, removing residents at
   * or below the applicable stamp and cancelling their warm tasks.
   *
   * <p>The watermark map is flattened into parallel arrays before the walk. A {@code prefixStamps}
   * from {@code Map.copyOf} allocates a set, iterator and entry holders on every {@code entrySet()}
   * traversal, which would turn a large table sweep into per-entry allocations and {@code Long}
   * unboxings; building the arrays once keeps the walk allocation-free.
   *
   * @return number of live entries removed by this sweep
   */
  private int sweep(long fullStamp, Map<String, Long> prefixStamps) {
    if (prefixStamps.isEmpty()) {
      return sweepSingle(null, fullStamp);
    }
    if (fullStamp <= 0L && prefixStamps.size() == 1) {
      Map.Entry<String, Long> only = prefixStamps.entrySet().iterator().next();
      return sweepSingle(only.getKey(), only.getValue());
    }
    int count = prefixStamps.size();
    long[] stamps = new long[count];
    String[] prefixes = new String[count];
    int index = 0;
    for (Map.Entry<String, Long> entry : prefixStamps.entrySet()) {
      prefixes[index] = entry.getKey();
      stamps[index] = entry.getValue();
      index++;
    }
    return sweepEntries(null, fullStamp, prefixes, stamps);
  }

  /**
   * Sweeps L1 entries of one prefix, or of the whole table when {@code prefix} is {@code null}.
   *
   * @param prefix the key prefix to match, or {@code null} for every key
   * @param stamp  the clear stamp
   * @return number of live entries removed
   */
  private int sweepSingle(@Nullable String prefix, long stamp) {
    return sweepEntries(prefix, stamp, NO_PREFIXES, NO_STAMPS);
  }

  /**
   * Walks the table once, removing every entry a clear covers.
   *
   * <p>One {@code outcome} holder is reused across the walk and reset before every mutation, so a
   * contended bin that re-runs the mapping function against a different image cannot carry the
   * previous key's result into this key's count.
   *
   * @param prefix   the key prefix every candidate must match, or {@code null} for no filter
   * @param fullStamp the table-wide clear stamp, or {@code 0}
   * @param prefixes the flattened prefix watermarks
   * @param stamps   the flattened prefix stamps, parallel to {@code prefixes}
   * @return number of live entries removed
   */
  @SuppressWarnings("NullAway") // ConcurrentMap.computeIfPresent returns null to remove
  private int sweepEntries(@Nullable String prefix, long fullStamp, String[] prefixes, long[] stamps) {
    int removed = 0;
    int[] outcome = new int[1];
    for (Map.Entry<String, CacheEntry> entry : cache.asMap().entrySet()) {
      String key = entry.getKey();
      if (prefix != null && !key.startsWith(prefix)) {
        continue;
      }
      long stamp = stampFor(key, fullStamp, prefixes, stamps);
      if (stamp <= 0L) {
        continue;
      }

      // Lock-free pre-filter: skip bin locks for live residents already newer than the clear.
      CacheEntry resident = liveResident(entry.getValue());
      if (resident != null && VersionGuard.shouldSkipRemoval(resident, stamp)) {
        continue;
      }
      outcome[0] = SWEEP_KEPT;
      // Pre-clear flights were already invalidated above; watermarks block stale fills.
      cache
        .asMap()
        .computeIfPresent(key, (k, existing) -> {
          // Reset on every attempt: a contended bin can re-run this function against a different image.
          outcome[0] = SWEEP_KEPT;
          boolean live = liveResident(existing) != null;
          if (live && VersionGuard.shouldSkipRemoval(existing, stamp)) {
            return existing;
          }
          // An entry past its hard deadline is already unservable: it still has to be removed (and
          // its warm task cancelled), but it was not an entry this clear took away.
          outcome[0] = live ? SWEEP_LIVE : SWEEP_EXPIRED;
          return null;
        });

      if (outcome[0] == SWEEP_LIVE) {
        removed++;
      }
      if (outcome[0] != SWEEP_KEPT) {
        // Same rule as a single eviction: a queued refresh must not rebuild an entry this clear
        // took away, and a prefix sweep runs before the ticket's own stamp would have been minted.
        if (refresher != null) {
          refresher.markSuperseded(key);
        }
        if (warmScheduler != null) {
          warmScheduler.cancel(key, stamp);
        }
      }
    }
    return removed;
  }

  /**
   * Admits an INVALIDATE or clear event through {@link SyncPolicy#admit}, reporting failures or
   * skips to hooks. {@link Admission#INVALIDATE_LOCAL} proceeds because these operations already
   * remove local entries.
   *
   * @return {@code true} when the event should proceed, {@code false} when skipped or failed
   */
  private boolean admitNonValue(SyncEvent event, @Nullable EntryView current, SyncPolicy policy) {
    Admission admission = callPolicy(event, "admit", () -> policy.admit(context(event, current)), null);
    if (admission == null) {
      return false;
    }
    if (admission == Admission.SKIP) {
      fireOnSkipped(event, SkipReason.POLICY_REJECTED);
      return false;
    }
    return true;
  }

  /**
   * Invokes a {@link SyncPolicy} decision step, converting a thrown exception or a null return into
   * {@link SkipReason#POLICY_FAILED} after running optional refusal cleanup. Cleanup runs before
   * the skip hook so a covered INVALIDATE still lands when the policy is broken.
   *
   * @param step      the decision name used in warnings
   * @param call      the policy decision
   * @param onFailure optional cleanup applied when the decision fails
   * @return the decision result, or {@code null} when the caller must stop
   */
  private <R> @Nullable R callPolicy(SyncEvent event, String step, Supplier<R> call, @Nullable Runnable onFailure) {
    try {
      R result = call.get();
      if (result != null) {
        return result;
      }
      log.warn(
        "SyncPolicy.{} returned null; settling as POLICY_FAILED: type={}, key={}",
        step,
        event.type(),
        eventKey(event)
      );
    } catch (Exception e) {
      log.warn("SyncPolicy.{} failed: type={}, key={}", step, event.type(), eventKey(event), e);
    }
    if (onFailure != null) {
      onFailure.run();
    }
    fireOnSkipped(event, SkipReason.POLICY_FAILED);
    return null;
  }

  /**
   * Checks the version guard and, on the paths that need it, the invalidation watermarks before
   * policy invocation or write-back. A live resident carrying the event's own stamp or a higher one
   * settles the event: a value event is idempotent at an equal stamp, while an INVALIDATE or a clear
   * sweep must still win at that stamp, so only a strictly newer resident outranks them. The
   * tombstone is consulted for value events always, and for removals only when no live resident
   * exists — a live (possibly soft-expired) resident is condemned by {@code evict} itself, whereas a
   * tombstone would otherwise settle the event without touching it. Returning a reason here avoids
   * running a loader for an event that cannot win.
   *
   * @param isValue whether the event writes a value ({@code REFRESH}) rather than
   *                removing one
   * @return the skip reason, or {@code null} when the event may proceed
   */
  private @Nullable SkipReason staleReason(String key, @Nullable EntryView current, long version, boolean isValue) {
    long currentVersion = current == null ? Long.MIN_VALUE : current.dataVersion();
    boolean live = EntryView.isLive(current);
    if (live && (isValue ? currentVersion >= version : currentVersion > version)) {
      return SkipReason.VERSION_STALE;
    }
    if ((isValue || !live) && entryLifecycle.staleAgainstInvalidation(key, version)) {
      return SkipReason.INVALIDATION_TOMBSTONE;
    }
    return null;
  }

  /**
   * Rejects a value event with {@code reason}, folding {@code coveredVersion} into a strictly newer
   * in-flight refresh if one exists at or above {@code foldVersion}, otherwise applying the covered
   * removal fallback.
   */
  private void rejectOrFoldValue(
    SyncEvent event,
    String key,
    SkipReason reason,
    long foldVersion,
    long coveredVersion
  ) {
    if (foldVersion > 0L && tryFoldSuperseded(key, foldVersion, coveredVersion)) {
      fireOnSkipped(event, reason);
    } else {
      rejectValue(event, key, reason, coveredVersion);
    }
  }

  /**
   * Settles a refused value event. The covered INVALIDATE is applied first so a same-batch removal
   * still takes effect when the winning value is rejected; only then is the skip reported. Reversing
   * the order would let a hook observe a value that the fallback is about to remove.
   */
  private void rejectValue(SyncEvent event, String key, SkipReason reason, long coveredVersion) {
    applyCoveredInvalidateFallback(key, coveredVersion);
    fireOnSkipped(event, reason);
  }

  /**
   * Degrades a value event to a versioned eviction, choosing between a hard removal and a
   * soft-expire close.
   *
   * @param allowSoftExpire whether the settle may leave a hot entry soft-expired instead of removing
   *                        it; {@code false} when the batch carried a covered INVALIDATE
   * @return the stamp the eviction satisfied: the event version after a hard removal, otherwise
   *         {@code 0}
   */
  private long degradeToInvalidate(
    SyncEvent event,
    String key,
    long version,
    DegradeReason reason,
    boolean allowSoftExpire
  ) {
    int outcome = evict(key, version, allowSoftExpire);
    if (reportIfEvictSkipped(event, outcome)) {
      return version;
    }
    fireAfterValueDegraded(
      event,
      reason,
      outcome == EVICT_SOFT_EXPIRED ? DegradeEffect.SOFT_EXPIRED : DegradeEffect.REMOVED
    );
    return outcome == EVICT_HARD ? version : 0L;
  }

  /** Reports a stale or tombstone-covered eviction through {@link SyncHook#onSkipped}. */
  private boolean reportIfEvictSkipped(SyncEvent event, int outcome) {
    if (outcome == EVICT_STALE) {
      fireOnSkipped(event, SkipReason.VERSION_STALE);
      return true;
    }
    if (outcome == EVICT_STALE_TOMBSTONE) {
      fireOnSkipped(event, SkipReason.INVALIDATION_TOMBSTONE);
      return true;
    }
    return false;
  }

  /**
   * Degrades a captured refresh task to a versioned local invalidation. Used by the executor
   * rejection path, the drain loop and its cleanup: in every case the load produced no value to
   * settle, and evicting at the task's version still removes the resident the refresh was meant to
   * renew instead of dropping the event silently.
   */
  private long degradeToInvalidate(RefreshTask task, DegradeReason reason, boolean allowSoftExpire) {
    return degradeToInvalidate(task.event(), task.key(), task.version(), reason, allowSoftExpire);
  }

  /**
   * Applies the batch's covered INVALIDATE when its winning value message did not write. A value can
   * be refused by policy, by a loader or by a guard; in every case the covered removal is still
   * granted and must land at its effective stamp. Without this fallback a batch carrying both a value
   * and a removal would leave the removed key resident.
   */
  private void applyCoveredInvalidateFallback(String key, long coveredVersion) {
    if (coveredVersion > 0L) {
      evict(key, coveredVersion, false);
    }
  }

  /**
   * Returns the peer stamp if {@link StampClock#observe} accepts it, otherwise a local stamp. A
   * refused stamp is ahead of this node's forward-drift allowance, so persisting it would pin every
   * later local write below it. The re-stamp is cached per peer version, so the same message
   * forwarded by every Worker receives one local stamp instead of a fresh, ever-higher one.
   */
  private long resolveEffectiveVersion(long peerVersion) {
    if (stampClock == null || stampClock.observe(peerVersion)) {
      return peerVersion;
    }
    return driftRestamps.get(peerVersion, ignored -> stampClock.nextStamp());
  }

  /**
   * Maps each clear's peer stamp to its effective local stamp, resolving in ascending peer order.
   * Later clears must still receive later local stamps when the stamp clock re-stamps a clock-ahead
   * peer, or a subsequent clear could look older than one already folded into a watermark and be
   * skipped.
   *
   * @return the mapping, or {@code null} when no stamp needed re-stamping (identity)
   */
  private @Nullable ClearStamps resolveClearStamps(List<SyncEvent> events) {
    if (stampClock == null) {
      return null;
    }
    long[] peers = new long[events.size()];
    for (int i = 0; i < peers.length; i++) {
      peers[i] = events.get(i).version();
    }
    Arrays.sort(peers);
    int distinct = 1;
    for (int i = 1; i < peers.length; i++) {
      if (peers[i] != peers[distinct - 1]) {
        peers[distinct++] = peers[i];
      }
    }
    long[] effective = new long[distinct];
    boolean restamped = false;
    for (int i = 0; i < distinct; i++) {
      effective[i] = resolveEffectiveVersion(peers[i]);
      restamped |= effective[i] != peers[i];
    }
    return restamped ? new ClearStamps(Arrays.copyOf(peers, distinct), effective) : null;
  }

  /**
   * Prunes accepted clear marks before they are recorded: a full clear drops every prefix it covers,
   * and a prefix drops every narrower prefix of the same batch it covers at an equal or higher stamp.
   * Keeping a subsumed prefix spends one of {@link EntryLifecycle}'s 64 prefix slots, runs a
   * redundant {@code SingleFlight.invalidatePrefix} and adds one {@code startsWith} to every key of
   * the sweep — all for a key set the wider clear already emptied.
   *
   * @param fullStamp the highest accepted table-wide stamp, or {@code 0}
   * @param accepted  the accepted prefix stamps, or {@code null} when none
   * @return the pruned marks, immutable
   */
  private static Map<String, Long> prunePrefixMarks(long fullStamp, @Nullable Map<String, Long> accepted) {
    if (accepted == null || accepted.isEmpty()) {
      return Map.of();
    }
    if (fullStamp > 0L) {
      accepted.values().removeIf(stamp -> stamp <= fullStamp);
    }
    if (!accepted.isEmpty()) {
      List<String> redundant = null;
      for (Map.Entry<String, Long> inner : accepted.entrySet()) {
        for (Map.Entry<String, Long> outer : accepted.entrySet()) {
          if (
            outer != inner &&
            outer.getKey().length() < inner.getKey().length() &&
            outer.getValue() >= inner.getValue() &&
            inner.getKey().startsWith(outer.getKey())
          ) {
            if (redundant == null) {
              redundant = new ArrayList<>(2);
            }
            redundant.add(inner.getKey());
            break;
          }
        }
      }
      if (redundant != null) {
        for (String prefix : redundant) {
          accepted.remove(prefix);
        }
      }
    }
    return accepted.isEmpty() ? Map.of() : Map.copyOf(accepted);
  }

  /**
   * Returns the highest watermark actually advanced by this clear run that covers {@code event},
   * or {@code 0} when none of this run's advanced watermarks covers it. Hooks therefore observe the
   * same watermark that guards subsequent fills, and a prefix clear subsumed by a wider prefix or
   * full clear reports that covering stamp rather than regressing to a lower one.
   */
  private static long appliedClearStamp(SyncEvent event, long effectiveFull, Map<String, Long> advancedPrefixes) {
    long stamp = effectiveFull;
    if (event.type() == SyncType.INVALIDATE_PREFIX) {
      String prefix = keyOf(event);
      for (Map.Entry<String, Long> advanced : advancedPrefixes.entrySet()) {
        if (advanced.getValue() > stamp && prefix.startsWith(advanced.getKey())) {
          stamp = advanced.getValue();
        }
      }
    }
    return stamp;
  }

  /**
   * Whether an applied clear already covers this one. A full clear covers every clear at or below
   * its stamp; a prefix clear is covered by an earlier prefix clear at or above its own stamp.
   * Comparison is on the effective local stamp, which is also the stamp recorded in the watermark.
   *
   * <p>The full-clear stamp is read from {@link EntryLifecycle}, the one watermark every removal
   * path records into: a local {@code clear()} that never passed through this receiver would leave
   * a private counter stale, and a delayed peer {@code INVALIDATE_ALL} at or below the local
   * watermark would then be admitted — sweeping again and killing SingleFlight loads started after
   * the local clear. The batch-local marks cover duplicates inside one batch, which are only
   * recorded after the loop.
   *
   * @param event         the clear being admitted
   * @param version       its effective local stamp
   * @param batchFull     the highest full clear already accepted in this batch
   * @param batchPrefixes the prefix stamps already accepted in this batch, or {@code null}
   * @return {@code true} when the clear is already covered and must not sweep
   */
  private boolean isClearAlreadyCovered(
    SyncEvent event,
    long version,
    long batchFull,
    @Nullable Map<String, Long> batchPrefixes
  ) {
    if (version <= Math.max(entryLifecycle.clearStamp(), batchFull)) {
      return true;
    }
    String prefix = event.prefix();
    if (prefix == null) {
      return false;
    }
    // Asked of the durable watermarks, not of a receiver-private hint table: a local clearPrefix
    // records only into EntryLifecycle, and a wider covering prefix matters as much as an exact
    // match — app: cleared at v10 already covers a delayed app:users: clear at v9. Checking only
    // exact prefixes would admit that late event, killing post-clear SingleFlight loads and
    // sweeping the table again.
    return entryLifecycle.isPrefixClearCovered(prefix, version) || batchCoversPrefix(batchPrefixes, prefix, version);
  }

  /**
   * Whether a prefix clear accepted earlier in this same batch already covers {@code prefix}.
   *
   * @param batchPrefixes the prefix stamps accepted in this batch, or {@code null}
   * @param prefix        the clear prefix, exactly as the publisher sent it
   * @param version       its effective local stamp
   * @return {@code true} when a wider or equal batch prefix covers it
   */
  private static boolean batchCoversPrefix(@Nullable Map<String, Long> batchPrefixes, String prefix, long version) {
    if (batchPrefixes == null) {
      return false;
    }
    for (Map.Entry<String, Long> accepted : batchPrefixes.entrySet()) {
      if (accepted.getValue() >= version && prefix.startsWith(accepted.getKey())) {
        return true;
      }
    }
    return false;
  }

  /**
   * Records each prefix watermark of a clear run and keeps only the ones that actually advanced.
   *
   * <p>Recording is the sweep's gate, not a side effect to discard: a prefix already covered by a
   * concurrent local clear must not sweep again, and reporting it through afterClear would claim a
   * clear that never happened. The batch form cannot answer per prefix, so this walks them; a clear
   * run carries a handful.
   *
   * @param prefixStamps the pruned prefix stamps of this run, never {@code null}
   * @return the prefix stamps this run advanced, in no particular order
   */
  private Map<String, Long> recordAdvancedPrefixes(Map<String, Long> prefixStamps) {
    if (prefixStamps.isEmpty()) {
      return Map.of();
    }
    Map<String, Long> advanced = new HashMap<>(CollectionSizing.capacity(prefixStamps.size()));
    for (Map.Entry<String, Long> prefixStamp : prefixStamps.entrySet()) {
      if (entryLifecycle.recordPrefixClear(prefixStamp.getKey(), prefixStamp.getValue())) {
        advanced.put(prefixStamp.getKey(), prefixStamp.getValue());
      }
    }
    return advanced;
  }

  /**
   * Invalidates SingleFlight entries that a clear covers so an in-flight load cannot commit after the
   * sweep. A full clear kills every flight; a prefix clear kills only matching keys. The flag is
   * monotonic on the flight, so a leader already past its guard discards the result.
   */
  private void killClearedFlights(long fullStamp, Map<String, Long> prefixStamps) {
    if (singleFlight == null) {
      return;
    }
    if (fullStamp > 0L) {
      singleFlight.invalidateAll();
    } else {
      for (String prefix : prefixStamps.keySet()) {
        singleFlight.invalidatePrefix(prefix);
      }
    }
  }

  /**
   * Applies a refused clear on the consumer thread: records the watermark, kills pre-clear flights,
   * then hands the sweep to a single merged drain.
   *
   * <p><b>One drain, not one scan per message.</b> A refused clear arrives on several stream threads
   * at once in a multi-Worker cluster, and a saturated dispatcher also routes every refused clear
   * here. The watermark's atomic advance rejects duplicates before scheduling, and surviving stamps
   * merge into one pending set drained by at most one worker so O(N) sweeps cannot flood the shared
   * scheduler and starve O(1) single-key invalidations.
   *
   * @param prefix  the cleared prefix, or {@code null} for a table-wide clear
   * @param version the effective clear stamp
   */
  private void dispatchClearFallback(@Nullable String prefix, long version) {
    if (!recordClear(prefix, version)) {
      // A local clear or an earlier peer clear already covered it. Sweeping again would kill flights
      // that started after that clear and walk the whole table for nothing.
      return;
    }
    synchronized (fallbackSweepLock) {
      if (prefix == null) {
        pendingFallbackFullStamp = Math.max(pendingFallbackFullStamp, version);
      } else {
        pendingFallbackPrefixes = mergePrefixStamp(pendingFallbackPrefixes, prefix, version);
      }
      if (fallbackSweepRunning) {
        // The running drain picks the merged stamp up on its next pass.
        return;
      }
      fallbackSweepRunning = true;
    }
    Runnable task = this::drainFallbackSweep;
    try {
      sweepExecutor.execute(task);
    } catch (RejectedExecutionException ignored) {
      // A rejected sweep runs inline so the clear still lands before the delivery is acknowledged.
      task.run();
    } catch (RuntimeException | Error failure) {
      // Any other submission failure leaves no task to clear the flag. Without this reset the drain
      // stays "running" forever: every later refused clear only merges into the pending sets, and
      // the prefix map grows for a sweep that will never be submitted.
      synchronized (fallbackSweepLock) {
        fallbackSweepRunning = false;
      }
      throw failure;
    }
  }

  private static Map<String, Long> mergePrefixStamp(@Nullable Map<String, Long> prefixes, String prefix, long stamp) {
    Map<String, Long> target = prefixes != null ? prefixes : new HashMap<>(2);
    target.merge(prefix, stamp, Math::max);
    return target;
  }

  /**
   * Drains every pending refusal watermark in one thread, looping while concurrent refusals keep
   * merging into the set, and releases the drain flag only after observing an empty set under the
   * lock — so a refusal that merges while this task is finishing either is picked up here or sees
   * the flag clear and submits its own drain.
   */
  private void drainFallbackSweep() {
    boolean drained = false;
    try {
      for (;;) {
        long fullStamp;
        Map<String, Long> prefixes;
        synchronized (fallbackSweepLock) {
          fullStamp = pendingFallbackFullStamp;
          prefixes = pendingFallbackPrefixes;
          pendingFallbackFullStamp = 0L;
          pendingFallbackPrefixes = null;
          if (fullStamp <= 0L && prefixes == null) {
            fallbackSweepRunning = false;
            drained = true;
            return;
          }
        }
        try {
          sweep(fullStamp, prunePrefixMarks(fullStamp, prefixes));
        } catch (RuntimeException e) {
          // The watermarks are already recorded, so the anti-resurrection guard holds and the
          // remaining entries converge through their hard TTL; the drain must continue.
          ZetaExceptionHandler.handleException("clear sweep failed", e);
        }
      }
    } finally {
      if (!drained) {
        boolean resubmit;
        synchronized (fallbackSweepLock) {
          resubmit = pendingFallbackFullStamp > 0L || pendingFallbackPrefixes != null;
          if (!resubmit) {
            fallbackSweepRunning = false;
          }
        }
        if (resubmit) {
          // An Error escaped the sweep after concurrent refusals merged into the pending set; the
          // loop never saw them, so a replacement drain must be submitted instead of clearing the
          // flag and leaving those watermarks unswept forever.
          Runnable task = this::drainFallbackSweep;
          try {
            sweepExecutor.execute(task);
          } catch (RejectedExecutionException ignored) {
            task.run();
          } catch (RuntimeException | Error failure) {
            synchronized (fallbackSweepLock) {
              fallbackSweepRunning = false;
            }
            throw failure;
          }
        }
      }
    }
  }

  /**
   * Returns the highest clear stamp covering {@code key}. The full-clear stamp is the floor; a prefix
   * clear contributes only when its prefix is a string prefix of the key. Zero means no clear applies
   * and the key is left untouched by the sweep.
   */
  private static long stampFor(String key, long fullStamp, String[] prefixes, long[] stamps) {
    long stamp = fullStamp;
    for (int i = 0; i < prefixes.length; i++) {
      if (stamps[i] > stamp && key.startsWith(prefixes[i])) {
        stamp = stamps[i];
      }
    }
    return stamp;
  }

  /**
   * Whether a peer REFRESH for an absent key may query the source here. Shared by apply time, the
   * deferred refresh task, and the peer write: an entry that was live when the task was queued can
   * expire before the write, and the gate that forbids cold loads must hold at the moment of the
   * write, not only at admission.
   *
   * <p>The global warm switch is checked first: turning it off during a source outage stops peer
   * REFRESHes from cold-loading as well as keep-warm renewals. The key's prewarm trigger then
   * decides whether this node's heat qualifies.
   */
  private boolean canColdRefresh(ResolvedKeyPolicy policy, String key) {
    return policies.isWarmEnabled() && heatView != null && heatView.matches(policy.prewarm(), key);
  }

  /**
   * Runs {@link CacheLoader#isCacheable} defensively against a non-null loader. A throwing loader is
   * treated as a refusal so a faulty policy cannot write an uncacheable value; the exception is
   * logged here and the caller degrades to an invalidation.
   */
  private boolean admitsValue(CacheLoader<String, Object> loader, String key, Object value) {
    try {
      return loader.isCacheable(key, value);
    } catch (Exception e) {
      log.warn("CacheLoader.isCacheable failed for key={}, degrading to INVALIDATE", key, e);
      return false;
    }
  }

  /**
   * Whether a strictly newer replacement is parked in {@code slot}. Only a strictly greater version
   * supersedes: an equal version keeps the first task, so duplicate broadcasts do not cascade into
   * repeated reloads.
   */
  private static boolean isSuperseded(RefreshSlot slot, long version) {
    RefreshTask next = slot.next;
    return next != null && next.version() > version;
  }

  /**
   * Highest covered stamp a settle has to honour: the task's own batch coverage merged with
   * everything {@link #scheduleAsyncRefresh} folded into the slot while the task ran. The slot's
   * read is lock-free; a merge that lands after this snapshot is still picked up by the drain loop
   * through {@code remaining}.
   */
  private static long effectiveCovered(long coveredVersion, RefreshSlot slot) {
    return Math.max(coveredVersion, slot.activeCovered);
  }

  /**
   * Settles a REFRESH that lost to a newer task. The covered removal is not applied here: it is
   * merged into the slot and honoured by whichever task settles last, so a replacement that writes
   * a newer value is not preceded by an eviction of the resident it was about to renew. The skip is
   * reported as {@code COVERED_BY_NEWER_EVENT} rather than as a failure.
   */
  private void onRefreshSuperseded(RefreshTask task) {
    fireOnSkipped(task.event(), SkipReason.COVERED_BY_NEWER_EVENT);
  }

  private static final NextRefresh NO_NEXT = new NextRefresh(null, 0L);
  private static final ReleasedSlot NO_RELEASED = new ReleasedSlot(null, 0L);

  /**
   * Promotes the queued replacement to active under the map's compute, returning it together with
   * the covered stamp it inherits: whatever the settled task did not satisfy. An unsatisfied stamp
   * is never dropped with the slot — with a replacement parked it is folded into the task it hands
   * over, and without one it is returned to the caller, which applies it before the slot disappears.
   * The {@code existing != slot} identity check keeps a replaced slot's task from being mutated.
   *
   * @param satisfiedUpTo the highest covered stamp the settled task satisfied
   */
  @SuppressWarnings("NullAway") // computeIfPresent returns null to retire the empty slot
  private NextRefresh pollNextRefresh(String key, RefreshSlot slot, long satisfiedUpTo) {
    NextRefresh[] result = { NO_NEXT };
    inFlightRefreshes.computeIfPresent(key, (k, existing) -> {
      if (existing != slot) {
        result[0] = NO_NEXT;
        return existing;
      }
      long remaining = existing.activeCovered > satisfiedUpTo ? existing.activeCovered : 0L;
      RefreshTask next = existing.next;
      if (next == null) {
        result[0] = remaining == 0L ? NO_NEXT : new NextRefresh(null, remaining);
        return null;
      }
      long nextActiveCovered = Math.max(existing.nextCovered, remaining);
      existing.activeVersion = next.version();
      existing.activeCovered = nextActiveCovered;
      existing.next = null;
      existing.nextCovered = 0L;
      result[0] = new NextRefresh(next, nextActiveCovered);
      return existing;
    });
    return result[0];
  }

  /**
   * Removes a rejected or failed slot and hands back its parked replacement plus the highest covered
   * stamp the slot still owed, so the caller can degrade both tasks at a version that also honours
   * the removal. The identity check prevents removing a slot that a newer submission has already
   * installed under the same key.
   */
  private ReleasedSlot releaseSlotOnRejection(String key, RefreshSlot slot) {
    ReleasedSlot[] result = { NO_RELEASED };
    inFlightRefreshes.computeIfPresent(key, (k, existing) -> {
      if (existing != slot) {
        result[0] = NO_RELEASED;
        return existing;
      }
      long covered = Math.max(existing.activeCovered, existing.nextCovered);
      result[0] = existing.next == null && covered == 0L ? NO_RELEASED : new ReleasedSlot(existing.next, covered);
      existing.next = null;
      existing.nextCovered = 0L;
      return null;
    });
    return result[0];
  }

  /**
   * Returns the entry only when it is non-null and not logically expired. Version and soft-expiry
   * guards must not resurrect an entry Caffeine refuses to serve; treating it as absent keeps a
   * stale resident from blocking a peer value.
   */
  private @Nullable CacheEntry liveResident(@Nullable CacheEntry entry) {
    return ttlPolicy.isLive(entry) ? entry : null;
  }

  /**
   * Captures an immutable {@link EntryView} for policy decisions. Policies see data version and TTL
   * state but cannot mutate the L1 entry, and the snapshot stays stable for the whole decision even
   * if a concurrent write changes the resident.
   */
  private @Nullable EntryView view(String key) {
    return ttlPolicy.snapshot(cache, key);
  }

  /**
   * Builds the read-only facts one policy decision may consult. Allocation is one small record per
   * decision, and only on the paths that actually call the policy.
   *
   * @param event   the effective event
   * @param current the resident snapshot, or {@code null}
   * @return the context handed to {@link SyncPolicy}
   */
  private SyncPolicy.Context context(SyncEvent event, @Nullable EntryView current) {
    return new PolicyContext(event, current, policies, heatView, warmScheduler);
  }

  /**
   * The read-only projection a {@link SyncPolicy} decides on. It holds the registry and the heat
   * query rather than the whole {@link SyncContext}, so a policy cannot reach the cache, the
   * lifecycle or the dispatcher through it.
   *
   * @param event         the effective event
   * @param entry         the resident snapshot, or {@code null}
   * @param heatView      the heat query, or {@code null} without a detection plane
   * @param warmScheduler the local renewal scheduler, or {@code null}
   * @param policies      the key policy registry
   */
  private record PolicyContext(
    SyncEvent event,
    @Nullable EntryView entry,
    KeyPolicyRegistry policies,
    @Nullable HeatView heatView,
    @Nullable WarmScheduler warmScheduler
  ) implements SyncPolicy.Context {
    private @Nullable String singleKey() {
      return event.isClear() ? null : event.key();
    }

    @Override
    public boolean isLocalHot() {
      String key = singleKey();
      return key != null && heatView != null && heatView.isLocalHot(key);
    }

    @Override
    public boolean isClusterHot() {
      String key = singleKey();
      return key != null && heatView != null && heatView.isClusterHot(key);
    }

    @Override
    public boolean isKeepWarmArmed() {
      String key = singleKey();
      return key != null && warmScheduler != null && warmScheduler.isArmed(key);
    }

    /**
     * {@inheritDoc}
     *
     * <p>A prefix clear carries a prefix rather than a key, and the registry resolves a prefix the
     * same way it resolves any business key, so a policy can still ask which family is being
     * swept. A table-wide clear names nothing and answers {@code null}.
     */
    @Override
    public @Nullable KeyPolicyView policy() {
      String key = event.key();
      return key == null ? null : policies.view(key);
    }
  }

  /**
   * Reports a successfully applied peer value after the L1 write settles. The entry is snapshotted at
   * call time so hooks observe the value that was written, not a later concurrent mutation.
   */
  private void fireAfterValueApplied(SyncEvent event, @Nullable CacheEntry entry) {
    if (hooks.isEmpty() || entry == null) {
      return;
    }
    EntryView view = Objects.requireNonNull(
      ttlPolicy.view(entry, TimeSource.monotonicMillis()),
      "a non-null entry yields a snapshot"
    );
    fireHooks("afterValueApplied", eventKey(event), hook -> hook.afterValueApplied(event, view));
  }

  /**
   * Reports a completed clear: the events with the stamps actually applied, and how many live
   * entries the sweep removed. The event list is built once and shared by every hook, so N hooks do
   * not rebuild N copies of it.
   */
  private void fireAfterClear(List<SyncEvent> accepted, int removed) {
    if (hooks.isEmpty()) {
      return;
    }
    List<SyncEvent> events = List.copyOf(accepted);
    fireHooks("afterClear", "clear", hook -> hook.afterClear(events, removed));
  }

  /**
   * Reports a completed local eviction. Called only after the version guard and the eviction itself
   * succeeded, so hooks never see an invalidation that did not take effect.
   */
  private void fireAfterInvalidate(SyncEvent event) {
    if (hooks.isEmpty()) {
      return;
    }
    fireHooks("afterInvalidate", eventKey(event), hook -> hook.afterInvalidate(event));
  }

  /**
   * Reports that a value event was downgraded to a versioned eviction. The reason is the original
   * refusal; a stale eviction is reported as a skip instead and does not reach this hook.
   */
  private void fireAfterValueDegraded(SyncEvent event, DegradeReason reason, DegradeEffect effect) {
    if (hooks.isEmpty()) {
      return;
    }
    fireHooks("afterValueDegraded", eventKey(event), hook -> hook.afterValueDegraded(event, reason, effect));
  }

  /**
   * Reports a message that the pipeline settled without a write. Every skip reason flows through this
   * one path so hooks have a complete, ordered view of what the batch did and did not apply.
   */
  private void fireOnSkipped(SyncEvent event, SkipReason reason) {
    if (hooks.isEmpty()) {
      return;
    }
    fireHooks("onSkipped", eventKey(event), hook -> hook.onSkipped(event, reason));
  }

  /**
   * Dispatches one hook callback through the shared guard. A throwing hook is logged and contained so
   * a user callback cannot abort the L1 mutation that just committed or prevent later hooks from
   * running.
   */
  private void fireHooks(String hookName, String key, Consumer<SyncHook> callback) {
    DecisionPlaneSupport.fireHooks(hooks, "SyncHook", hookName, key, callback, log);
  }

  /**
   * The key of a per-key event. Its presence is the wire contract this class is called under, so the
   * check lives here once instead of at every use site.
   */
  private static String keyOf(SyncEvent event) {
    return Objects.requireNonNull(event.key(), "a per-key sync event carries a key");
  }

  /**
   * Returns the event key for logs and hook diagnostics, substituting {@code "clear"} for clear
   * events whose key is null.
   */
  private static String eventKey(SyncEvent event) {
    return event.key() != null ? event.key() : "clear";
  }

  /** Captured context for one asynchronously executed peer REFRESH task. */
  private record RefreshTask(
    String key,
    SyncEvent event,
    SyncPolicy policy,
    long coveredVersion,
    ResolvedKeyPolicy resolvedPolicy,
    CacheLoader<String, Object> loader
  ) {
    /**
     * The effective version used for coalescing and guards, already re-stamped by the caller.
     */
    private long version() {
      return event.version();
    }
  }

  /**
   * Per-key coalescing slot: the executing task's version and outstanding covered stamp, plus at
   * most one newest replacement.
   *
   * <p>Every field is written under the {@code inFlightRefreshes} per-key bin lock (inside the
   * {@code compute} of {@link #scheduleAsyncRefresh}, {@link #pollNextRefresh} and
   * {@link #releaseSlotOnRejection}). {@link #activeCovered} is additionally {@code volatile}
   * because a settling task reads it without the lock. {@link #nextCovered} stays plain: it is
   * only ever read under that lock.
   */
  private static final class RefreshSlot {

    long nextCovered;
    volatile long activeVersion;
    volatile long activeCovered;
    volatile @Nullable RefreshTask next;

    /**
     * Creates a slot for a task about to run. The active version and its covered stamp are seeded
     * before submission so a concurrent newer task is parked as a replacement rather than starting
     * a second load.
     */
    private RefreshSlot(long activeVersion, long activeCovered) {
      this.activeVersion = activeVersion;
      this.activeCovered = activeCovered;
    }
  }

  /** The promoted replacement and the covered stamp it inherits. */
  private record NextRefresh(@Nullable RefreshTask task, long activeCovered) {}

  /** A released slot's parked replacement and the highest covered stamp the slot still owed. */
  private record ReleasedSlot(@Nullable RefreshTask pending, long coveredVersion) {}

  /**
   * One peer value write's post-image, or the guard that refused it.
   *
   * <p>A refusal names one of two families: a <b>skip</b> (a version guard or a tombstone already
   * covered the event, so nothing was to be done) or a <b>degradation</b> (the key's policy forbids
   * cold-populating an absent key, so the value path collapses into a local eviction). The two settle
   * through different hook methods, so the result carries them apart instead of one enum that would
   * make every reader test which half it got.
   *
   * @param current    the written entry, or {@code null} when the guard refused
   * @param refusal    the skip reason, or {@code null}
   * @param degradation the degradation reason, or {@code null}
   */
  private record WriteResult(
    @Nullable CacheEntry current,
    @Nullable SkipReason refusal,
    @Nullable DegradeReason degradation
  ) {
    private boolean applied() {
      return current != null;
    }

    private static WriteResult refused(SkipReason reason) {
      return new WriteResult(null, reason, null);
    }

    private static WriteResult degraded(DegradeReason reason) {
      return new WriteResult(null, null, reason);
    }
  }

  /** Distinct clear peer stamps with their effective local stamps, resolved in ascending order. */
  private record ClearStamps(long[] peers, long[] effective) {
    private long effectiveOf(long peerVersion) {
      int index = Arrays.binarySearch(peers, peerVersion);
      return index >= 0 ? effective[index] : peerVersion;
    }
  }
}
