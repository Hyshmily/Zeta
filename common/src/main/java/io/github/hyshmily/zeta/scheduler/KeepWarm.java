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
package io.github.hyshmily.zeta.scheduler;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.ReadObserver;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.VersionedValue;
import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import io.github.hyshmily.zeta.policy.ResolvedNamespacePolicy;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;

/**
 * Local hard-renewal scheduler.
 *
 * <p>Heat only decides whether a background load may be spent. A renewal replaces the value with
 * a freshly loaded one and re-arms the entry's own declared hard/soft durations; it never extends
 * the old value's life. A failed renewal leaves every deadline untouched and waits for the normal
 * expiry path.
 *
 * <p><b>Local-read gate.</b> A cluster lease alone is not enough to keep renewing: a node may
 * receive HOT for a key it never serves, and a lost COOL never arrives. A task scheduled by a
 * cluster signal therefore requires a real read observed since that warm cycle began. Local heat
 * is its own evidence, and a local admission also spends the namespace's {@code prewarm = LOCAL}
 * budget on an absent key.
 *
 * <p><b>One cycle per version, one verdict per cycle.</b> A cycle is bound to the resident's data
 * version and to the hard deadline it was planned against. A soft refresh rewrites the value
 * without moving the hard boundary, so it neither cancels nor re-times the pending cycle — doing
 * that on every soft write is a Zeno loop: each rewrite takes a smaller share of the shrinking
 * window, the renewal slips further out, and it is finally dropped as "too late" for a key that
 * never stopped being hot. A cycle that produced no value at all becomes an exhausted placeholder
 * for that version, which is what keeps a failing source from being re-hit on every read tide.
 */
@Internal
public final class KeepWarm implements WarmScheduler, ReadObserver, DisposableBean {

  /** Never schedule a renewal after this point: it would only re-load a dead key. */
  private static final long MIN_INTERVAL_MS = 200L;

  /** Earliest lead taken off the deadline when the configured lead is smaller. */
  private static final long LEAD_FLOOR_MS = 1_000L;

  /** Minimum spacing between two merges of one cycle's read evidence. */
  private static final long READ_EVIDENCE_RESOLUTION_MS = 500L;

  /** Spacing of a retry after a refusal that left the entry with expiry headroom. */
  private static final long RETRY_BACKOFF_MS = 500L;

  /** Retries a refused renewal may make before the cycle is given up. */
  private static final int MAX_RETRY_BACKOFFS = 4;

  private final Cache<String, CacheEntry> cache;
  private final HotKeyCache hotKeyCache;
  private final HeatView heatView;
  private final TtlPolicy ttlPolicy;
  private final StampClock stampClock;
  private final ZetaProperties.Warm config;
  private final BackgroundRefresher refresher;
  private final NamespacePolicyRegistry policies;
  private final ScheduledExecutorService scheduler;
  private final ConcurrentHashMap<String, WarmTask> tasks = new ConcurrentHashMap<>();

  /** Number of {@link WarmTask.State#EXHAUSTED} placeholders currently in {@link #tasks}. */
  private final AtomicInteger exhaustedPlaceholders = new AtomicInteger();

  private volatile boolean closed;

  /**
   * @param cache       the L1 table
   * @param hotKeyCache the L1 engine, used to spend a local-admission prewarm
   * @param heatView    the heat query
   * @param policies    the namespace policy registry
   * @param refresher   the shared refresh executor
   * @param scheduler   the scheduler for due tasks
   * @param stampClock  the data-stamp allocator for renewal loads
   * @param ttlPolicy   the shared TTL arithmetic
   * @param properties  the live configuration
   */
  public KeepWarm(
    Cache<String, CacheEntry> cache,
    HotKeyCache hotKeyCache,
    HeatView heatView,
    NamespacePolicyRegistry policies,
    BackgroundRefresher refresher,
    ScheduledExecutorService scheduler,
    StampClock stampClock,
    TtlPolicy ttlPolicy,
    ZetaProperties properties
  ) {
    this.cache = cache;
    this.hotKeyCache = hotKeyCache;
    this.heatView = heatView;
    this.policies = policies;
    this.refresher = refresher;
    this.scheduler = scheduler;
    this.stampClock = stampClock;
    this.ttlPolicy = ttlPolicy;
    this.config = properties.getWarm();
    if (scheduler instanceof ScheduledThreadPoolExecutor stpe) {
      // A write, a peer REFRESH, a soft refresh or an invalidation replaces the task; without this the
      // cancelled future, its task and its key stay in the delay queue until the original deadline.
      stpe.setRemoveOnCancelPolicy(true);
    }
  }

  /**
   * Offers one resident entry to the renewal scheduler. The key is coalesced to one task; a
   * newer data version replaces it, an equal version only refreshes the read evidence.
   *
   * @param key    the physical key
   * @param entry  the resident entry
   * @param signal why the event was raised
   * @return whether a renewal task is armed for the key after this call
   */
  @Override
  public boolean scheduleIfEligible(String key, CacheEntry entry, WarmSignal signal) {
    if (keepWarmInactive() || !canKeepWarm(key)) {
      return false;
    }
    return scheduleWithPolicy(key, entry, signal, TimeSource.monotonicMillis(), Long.MIN_VALUE);
  }

  /**
   * Whether a renewal cycle is armed for the key. An exhausted placeholder answers {@code false}:
   * the key has a record, but no live cycle.
   *
   * @param key the physical key
   * @return whether the key's task is armed
   */
  @Override
  public boolean isArmed(String key) {
    WarmTask task = tasks.get(key);
    return task != null && task.state == WarmTask.State.ARMED;
  }

  /**
   * Arm or refresh the key's renewal task. The caller has validated that the namespace has a
   * loader and that its trigger accepts the key, so the heat query does not run twice. The
   * already-armed check is lock-free: a read tide touches many keys, and an equal or newer task
   * only needs its read evidence refreshed.
   *
   * @param key            the physical key
   * @param entry          the resident entry
   * @param signal         why the event was raised
   * @param nowMono        one monotonic sample for this event
   * @param carryReadMono  read evidence to carry into a replacement cycle, or {@link Long#MIN_VALUE}
   * @return whether a renewal task is armed for the key after this call
   */
  private boolean scheduleWithPolicy(
    String key,
    CacheEntry entry,
    WarmSignal signal,
    long nowMono,
    long carryReadMono
  ) {    long version = entry.getDataVersion();
    WarmTask current = tasks.get(key);
    if (current != null && current.dataVersion > version) {
      return current.state == WarmTask.State.ARMED;
    }
    if (current != null && current.dataVersion == version) {
      if (current.state == WarmTask.State.ARMED && signal.isReadEvidence()) {
        current.recordRead(nowMono);
      }
      return current.state == WarmTask.State.ARMED;
    }
    if (current == null && tasks.size() >= config.getKeepWarm().getMaxTasks()) {
      return false;
    }
    RenewalPlan plan = planRenewal(entry, nowMono);
    if (plan == null) {
      // The new version declares a lifetime that must not be renewed (permanent, or a window below
      // the floor). Keeping the older task would renew a regime that no longer exists.
      if (current != null) {
        retire(key, current);
      }
      return false;
    }

    // The compute result is the task stored for the key, so a non-null armed result means the key
    // is armed: either the existing task was kept or a fresh one replaced it.
    WarmTask armed = tasks.compute(key, (k, existing) -> {
      // destroy() may have run between the entry check and this compute: never arm a task that
      // would wait on a scheduler which is shutting down.
      if (closed) {
        if (existing != null) {
          cancelTask(existing);
        }
        return null;
      }

      if (existing == null) {
        if (tasks.size() >= config.getKeepWarm().getMaxTasks()) {
          return null;
        }
      } else if (existing.dataVersion > version) {
        return existing;
      } else if (existing.dataVersion == version) {
        if (existing.state == WarmTask.State.ARMED && signal.isReadEvidence()) {
          existing.recordRead(nowMono);
        }
        return existing;
      }
      // A write replaces the resident value but is not evidence that this instance serves it. Carry
      // the previous cycle's observation and its start forward only while that observation is still
      // fresh and inside the new window: a long-lived write stream must not keep a read from hours
      // ago alive.
      long carried = signal == WarmSignal.WRITE && existing != null ? existing.lastReadMonoMs : carryReadMono;
      long armedAt = nowMono;
      long inheritedRead = Long.MIN_VALUE;
      if (carried != Long.MIN_VALUE) {
        long cycleStart = existing != null ? existing.armedAtMonoMs : carried;
        if (carried >= cycleStart && nowMono - carried <= plan.delayMs()) {
          inheritedRead = carried;
          armedAt = cycleStart;
        }
      }

      if (existing != null) {
        cancelTask(existing);
      }

      WarmTask task = new WarmTask(
        k,
        version,
        entry.getHardExpireAtMs(),
        plan.targetDeadlineMs(),
        armedAt,
        signal.isReadEvidence() ? nowMono : inheritedRead,
        // A new data version starts a new cycle: inheriting the old version's retry count would
        // hand a freshly written hot key a permanently exhausted back-off budget.
        0
      );

      try {
        task.future = scheduler.schedule(() -> fire(task), plan.delayMs(), TimeUnit.MILLISECONDS);
        return task;
      } catch (RejectedExecutionException e) {
        return null;
      }
    });
    // destroy() may have cleared the map while this compute was running; a task armed after that
    // clear would otherwise sit in the delay queue until it expires. The cancel is unconditional:
    // a failed remove means destroy() already cleared the entry, not that the future is gone.
    if (closed && armed != null) {
      retire(key, armed);
      return false;
    }
    return armed != null && armed.state == WarmTask.State.ARMED;
  }

  /** Shut down or warming disabled — the state every entry gate shares before any policy read. */
  private boolean stoppedOrDisabled() {
    return closed || !config.isEnabled();
  }

  /**
   * Whether every entry point can answer without touching its key: shut down, disabled, or no
   * namespace in the application keeps warm or prewarms locally. The last check is the frozen
   * registry's aggregate, so a deployment that never opts in pays one boolean read per tide
   * instead of one policy lookup and heat probe per read key.
   */
  private boolean inactive() {
    return stoppedOrDisabled() || (!policies.hasActiveKeepWarm() && !policies.hasActiveLocalPrewarm());
  }

  /**
   * The narrower gate for the renewal legs: shut down, disabled, or no namespace keeps warm.
   *
   * <p>{@link #inactive()} also counts local prewarm, so a deployment that only opted into
   * {@code prewarm = LOCAL} would keep walking every read tide through the renewal path — a policy
   * lookup per read key — for a scheduler that can never arm anything. Prewarm needs that wider
   * gate; renewal does not.
   */
  private boolean keepWarmInactive() {
    return stoppedOrDisabled() || !policies.hasActiveKeepWarm();
  }

  /**
   * Called by the detector when a key newly enters the local TopK.
   *
   * <p>Local admission is read evidence, so it serves both halves of a namespace's warming
   * contract: a resident key gets its renewal armed when {@code keepWarm} accepts local heat, and
   * an absent key is prewarmed when {@code prewarm} accepts it. Without the second half a
   * {@code prewarm = LOCAL} namespace never warmed anything on this node — nothing else in the
   * pipeline turns a local admission into a load.
   *
   * @param key the admitted key
   */
  public void onLocalAdmitted(String key) {
    if (inactive()) {
      return;
    }
    ResolvedNamespacePolicy policy = policies.resolve(key);
    CacheLoader<String, Object> loader = policy.loader();
    if (loader == null) {
      return;
    }
    CacheEntry resident = liveResident(key);
    long now = TimeSource.monotonicMillis();
    if (resident != null) {
      if (policy.keepWarm().allowsLocal()) {
        scheduleWithPolicy(key, resident, WarmSignal.LOCAL_ADMISSION, now, Long.MIN_VALUE);
      }
      return;
    }
    if (policy.prewarm().allowsLocal() && policy.ttl().prewarmable()) {
      // The admission's own counts are the read evidence, so a resident the load installs is armed
      // without waiting for another tide. A prewarm store does not offer itself to the scheduler
      // (that is what keeps prewarm from arming), so the arm is explicit once the store landed.
      hotKeyCache
        .warmAsync(key, loader, policy.ttl().hardTtlMs(), policy.ttl().softTtlMs())
        .thenAccept(outcome -> {
          if (outcome.applied()) {
            CacheEntry installed = liveResident(key);
            if (installed != null) {
              scheduleIfEligible(key, installed, WarmSignal.LOCAL_ADMISSION);
            }
          }
        });
    }
  }

  /**
   * Refreshes read evidence for scheduled tasks and closes the "resident before cluster HOT"
   * gap: a cluster-hot resident that has just been read gets a task without touching the read
   * path.
   *
   * <p>A task bound to an older data version is re-armed against the resident, except when the
   * newer entry is a pure soft rewrite of the same hard window: that cannot move this cycle's
   * renewal earlier, and cancelling for it is the Zeno loop described on the class.
   *
   * @param reads     the tide's counted keys (borrowed; valid over {@code [0, size)})
   * @param nowMonoMs one monotonic sample for the tide
   */
  @Override
  public void onReads(TideSnapshot reads, long nowMonoMs) {
    if (keepWarmInactive() || reads.isEmpty()) {
      return;
    }
    // Do not return on an empty task map or a missing cluster lease: a resident key can be read
    // for a while before either signal arrives, and this tide is the only place that can close
    // that gap without a read-path probe.
    String[] keys = reads.keys();
    // One size sample per tide; the loop maintains an approximation and every schedule still
    // re-checks the real bound under the map's bin lock.
    int approxSize = tasks.size();
    int maxTasks = config.getKeepWarm().getMaxTasks();
    for (int k = 0, n = reads.size(); k < n; k++) {
      approxSize = observeRead(keys[k], nowMonoMs, maxTasks, approxSize);
    }
  }

  /** Applies one read's evidence to its warm task, returning the running task-count estimate. */
  private int observeRead(String key, long nowMonoMs, int maxTasks, int approxSize) {
    WarmTask task = tasks.get(key);
    if (task != null) {
      if (task.state != WarmTask.State.ARMED) {
        // Exhausted or cancelled: this version must not spend another load, and the placeholder
        // stays until a newer version or cleanUp() retires it.
        return approxSize;
      }
      // One sample serves the whole tide, so a task re-armed mid-walk can already hold a newer
      // read; the evidence only ever moves forward.
      task.recordRead(nowMonoMs);
      CacheEntry raw = cache.policy().getIfPresentQuietly(key);
      if (raw == null) {
        // The resident is gone; a task bound to it has nothing left to renew.
        return retireObservedTask(key, task, approxSize);
      }
      // A logically expired resident may be the subject of a renewal already in flight, so only
      // a newer live version re-arms or retires the task from the tide.
      if (raw.getDataVersion() > task.dataVersion && !ttlPolicy.isLogicallyExpired(raw)) {
        if (raw.getHardExpireAtMs() == task.hardExpireAtMs && raw.getSoftExpireAtMs() >= task.targetDeadlineMs) {
          // A soft refresh: same hard boundary and no earlier soft deadline than the one this cycle
          // was planned against. The pending renewal is still the right one.
          return approxSize;
        }
        ResolvedNamespacePolicy policy = keepWarmPolicy(key);
        if (policy != null) {
          scheduleWithPolicy(key, raw, WarmSignal.READ, nowMonoMs, Long.MIN_VALUE);
        } else {
          return retireObservedTask(key, task, approxSize);
        }
      }
      return approxSize;
    }
    if (approxSize >= maxTasks) {
      return approxSize;
    }
    if (keepWarmPolicy(key) == null) {
      return approxSize;
    }
    CacheEntry resident = liveResident(key);
    if (resident != null && scheduleWithPolicy(key, resident, WarmSignal.READ, nowMonoMs, Long.MIN_VALUE)) {
      approxSize++;
    }
    return approxSize;
  }

  private int retireObservedTask(String key, WarmTask task, int approxSize) {
    if (tasks.remove(key, task)) {
      approxSize--;
      cancelTask(task);
    }
    return approxSize;
  }

  /**
   * Drops any scheduled renewal for the key.
   *
   * @param key the physical key
   */
  @Override
  public void cancel(String key) {
    cancel(key, Long.MAX_VALUE);
  }

  /**
   * Drops the key's renewal when it is bound to a data version at or below {@code versionCeiling}.
   * The version check is re-run under the map's bin lock: a task armed for a newer resident after
   * the caller decided to remove this key must survive, or a fresh value loses its renewal to the
   * removal of an older one.
   *
   * @param key            the physical key
   * @param versionCeiling the highest data version the caller's removal covers
   */
  @Override
  public void cancel(String key, long versionCeiling) {
    WarmTask current = tasks.get(key);
    if (current == null || current.dataVersion > versionCeiling) {
      return;
    }
    tasks.computeIfPresent(key, (k, existing) -> {
      if (existing.dataVersion > versionCeiling) {
        return existing;
      }
      cancelTask(existing);
      return null;
    });
  }

  /**
   * Drops the key's renewal unless the namespace's keep-warm trigger still accepts a live heat
   * signal. The trigger is re-judged here so a caller never has to know which sources the
   * namespace opted into.
   *
   * <p>A key with no armed task is the common case during a COOL sweep, so it costs one map
   * lookup and no policy resolution or heat probe.
   *
   * @param key the physical key
   */
  @Override
  public void cancelIfCold(String key) {
    WarmTask current = tasks.get(key);
    if (current == null || current.state != WarmTask.State.ARMED) {
      return;
    }
    ResolvedNamespacePolicy policy = policies.resolveForKeepWarm(key);
    if (policy != null && heatView.matches(policy.keepWarm(), key)) {
      return;
    }
    // Identity-compared under the bin lock: a task armed between the probe and this removal belongs
    // to a newer cycle and must not be cancelled by a verdict about the old one.
    tasks.computeIfPresent(key, (k, existing) -> {
      if (existing != current) {
        return existing;
      }
      cancelTask(existing);
      return null;
    });
  }

  /**
   * Reclaims exhausted placeholders whose resident is gone, whose hard deadline passed, or whose
   * entry was replaced by a newer version: none of them can ever be asked again, and none of them
   * is reachable by a rereads of the same version.
   *
   * <p>{@link #tasks} holds one entry per hot key, so a steady state with no exhausted cycle pays a
   * single counter read here.
   */
  public void cleanUp() {
    if (exhaustedPlaceholders.get() <= 0) {
      return;
    }
    long now = TimeSource.monotonicMillis();
    for (Map.Entry<String, WarmTask> entry : tasks.entrySet()) {
      WarmTask candidate = entry.getValue();
      if (candidate.state != WarmTask.State.EXHAUSTED) {
        continue;
      }
      CacheEntry resident = cache.policy().getIfPresentQuietly(entry.getKey());
      if (resident != null && resident.getDataVersion() <= candidate.dataVersion && resident.getHardExpireAtMs() > now) {
        continue;
      }
      // Removal is identity-compared under the bin lock and the counter is decremented by the same
      // single owner that flips the state, so a concurrent cancel of the same entry cannot
      // double-decrement.
      tasks.computeIfPresent(entry.getKey(), (k, existing) -> {
        if (existing != candidate) {
          return existing;
        }
        cancelTask(existing);
        return null;
      });
    }
  }

  /**
   * Re-judges heat, the local-read gate and the resident version, then submits one hard renewal.
   * Every early exit releases the task slot through the one {@code finally}; the renewal branch
   * hands the slot to its completion callback.
   *
   * @param task the due task
   */
  private void fire(WarmTask task) {
    boolean handedOff = false;
    try {
      if (task.state != WarmTask.State.ARMED || stoppedOrDisabled()) {
        return;
      }
      ResolvedNamespacePolicy policy = policies.resolve(task.key);
      CacheLoader<String, Object> loader = policy.loader();
      if (loader == null) {
        return;
      }
      // Query only the signal this trigger can accept: OFF accepts neither, LOCAL never touches
      // the lease table, CLUSTER never touches the local sketch, and ANY stops at the first hit.
      HeatTrigger trigger = policy.keepWarm();
      boolean localHot = trigger.allowsLocal() && heatView.isLocalHot(task.key);
      if (!localHot && (!trigger.allowsCluster() || !heatView.isClusterHot(task.key))) {
        return;
      }
      if (!localHot && task.lastReadMonoMs < task.armedAtMonoMs) {
        return;
      }
      CacheEntry resident = liveResident(task.key);
      if (resident == null) {
        return;
      }
      if (resident.getDataVersion() != task.dataVersion && resident.getHardExpireAtMs() != task.hardExpireAtMs) {
        // The resident was replaced and its hard boundary moved (a write or a peer REFRESH), so this
        // cycle's plan no longer describes it: re-arm against the resident, carrying this cycle's
        // read evidence while it still falls inside the new window. A pure soft rewrite leaves the
        // boundary alone and is renewed by the plan below.
        handedOff = true;
        if (tasks.remove(task.key, task)) {
          cancelTask(task);
          scheduleWithPolicy(task.key, resident, WarmSignal.RENEW, TimeSource.monotonicMillis(), task.lastReadMonoMs);
        }
        return;
      }
      CompletableFuture<BackgroundRefresher.RenewOutcome> renewal = refresher.renewHard(
        task.key,
        VersionedValue.stampedReload(task.key, loader, stampClock),
        loader::isCacheable
      );
      handedOff = true;
      renewal.whenComplete((outcome, error) -> onRenewalSettled(task, outcome, error));
    } finally {
      if (!handedOff) {
        retire(task.key, task);
      }
    }
  }

  /**
   * Settles one renewal: a cycle that produced a value re-arms from the resident, a refusal that
   * left the entry with headroom retries once after a short backoff, and anything else leaves an
   * exhausted placeholder so the same version is not loaded again.
   *
   * <p>Rescheduling from a failure is what turned a dead source into a 250 ms retry storm: the task
   * was removed, the next read tide saw a resident without a task and rebuilt the cycle, and the
   * failing source was queried again immediately, faster as expiry came closer.
   */
  private void onRenewalSettled(
    WarmTask task,
    BackgroundRefresher.@Nullable RenewOutcome outcome,
    @Nullable Throwable error
  ) {
    boolean settledWithValue =
      error == null &&
      (outcome instanceof BackgroundRefresher.RenewOutcome.Applied ||
        outcome == BackgroundRefresher.RenewOutcome.Skipped.SOFT_REFRESH ||
        outcome == BackgroundRefresher.RenewOutcome.Skipped.NEWER_VALUE);
    if (settledWithValue) {
      CacheEntry current = liveResident(task.key);
      if (current == null) {
        retire(task.key, task);
        return;
      }
      // Only the task that still owns the key may re-arm it. Removing the finished cycle makes the
      // replacement a fresh task even when the resident's version did not move; a task the
      // application cancelled or replaced must not be resurrected from its own completion.
      if (!tasks.remove(task.key, task)) {
        return;
      }
      // The renewal landed (or a soft settlement did): re-arm from the resident. The signal is not
      // read evidence and the finished cycle's read is not carried forward, so a cluster-only key
      // still needs a real read per cycle.
      scheduleWithPolicy(task.key, current, WarmSignal.RENEW, TimeSource.monotonicMillis(), Long.MIN_VALUE);
      return;
    }
    if (
      outcome == BackgroundRefresher.RenewOutcome.Skipped.LIMITER ||
      outcome == BackgroundRefresher.RenewOutcome.Skipped.EXECUTOR_REJECTED
    ) {
      if (retryAfterBackoff(task)) {
        return;
      }
    }
    markExhausted(task);
  }

  /**
   * Re-queues a refused cycle once, a short randomized delay later, while the entry still has
   * expiry headroom. A refusal is a capacity fact, not a source failure: dropping the task would
   * lose the renewal window when no further read arrives.
   *
   * @return whether a retry was armed
   */
  private boolean retryAfterBackoff(WarmTask task) {
    if (task.retries >= MAX_RETRY_BACKOFFS) {
      return false;
    }
    CacheEntry resident = liveResident(task.key);
    if (resident == null || resident.getHardExpireAtMs() <= TimeSource.monotonicMillis()) {
      return false;
    }
    long delayMs = RETRY_BACKOFF_MS + ThreadLocalRandom.current().nextLong(RETRY_BACKOFF_MS / 2L + 1L);
    RenewalPlan plan = planRenewal(resident, TimeSource.monotonicMillis());
    if (plan == null) {
      return false;
    }

    WarmTask retry = new WarmTask(
      task.key,
      resident.getDataVersion(),
      resident.getHardExpireAtMs(),
      plan.targetDeadlineMs(),
      task.armedAtMonoMs,
      task.lastReadMonoMs,
      task.retries + 1
    );
    WarmTask armed = tasks.compute(task.key, (k, existing) -> {
      // Only the cycle that produced this retry may install it. A missing entry means the cycle was
      // cancelled while the renewal was in flight — a COOL verdict, a newer write or a shutdown —
      // and re-creating it here would resurrect a warm loop the application already ended.
      if (closed || existing != task) {
        if (existing == task) {
          cancelTask(existing);
        }
        return existing == task ? null : existing;
      }
      cancelTask(existing);
      try {
        retry.future = scheduler.schedule(() -> fire(retry), delayMs, TimeUnit.MILLISECONDS);
        return retry;
      } catch (RejectedExecutionException e) {
        return null;
      }
    });
    // A shutdown that landed after the compute check cleared the map: the retry would otherwise sit
    // in the delay queue of a scheduler that will never run it.
    if (closed && armed == retry) {
      retire(task.key, retry);
      return false;
    }
    return armed == retry;
  }

  /**
   * Leaves the key's cycle in the map as an exhausted placeholder for its data version, so no read
   * tide can rebuild it and re-hit the source until a newer value replaces the entry.
   */
  private void markExhausted(WarmTask task) {
    tasks.computeIfPresent(task.key, (k, existing) -> {
      if (existing == task && task.markExhaustedOnce()) {
        task.future = null;
        exhaustedPlaceholders.incrementAndGet();
      }
      return existing;
    });
  }

  /** Removes the task if it still owns the key and cancels its pending fire. */
  private void retire(String key, WarmTask task) {
    if (tasks.remove(key, task)) {
      cancelTask(task);
    }
  }

  /**
   * Cancels a task and releases its placeholder count exactly once.
   *
   * <p>Every removal path — replacement by a newer version, COOL, invalidation, cleanup, shutdown,
   * retirement after a fire — goes through here. The increment lives on the ARMED→EXHAUSTED edge and
   * the decrement on the (EXHAUSTED|ARMED)→CANCELLED edge, both atomic and both owned by this one
   * helper, so a task can never be counted twice, leak a count, or drive the counter negative.
   */
  private void cancelTask(WarmTask task) {
    if (task.cancelAndWasExhausted()) {
      exhaustedPlaceholders.decrementAndGet();
    }
  }

  /**
   * The namespace's policy when it can keep warm at all, or {@code null}. The prefix form avoids
   * the string split a full {@link NamespacePolicyRegistry#resolve(String)} pays for every read of
   * a namespace that never opted in; the heat probe still runs, because the policy says which
   * sources count, not whether the key is hot now.
   */
  private @Nullable ResolvedNamespacePolicy keepWarmPolicy(String key) {
    ResolvedNamespacePolicy policy = policies.resolveForKeepWarm(key);
    return policy != null && heatView.matches(policy.keepWarm(), key) ? policy : null;
  }

  /** Whether the key's namespace declares a loader and its keep-warm trigger accepts the key. */
  private boolean canKeepWarm(String key) {
    return keepWarmPolicy(key) != null;
  }

  /**
   * The resident entry when it is still servable, or {@code null} when absent or logically
   * expired.
   */
  private @Nullable CacheEntry liveResident(String key) {
    CacheEntry resident = cache.policy().getIfPresentQuietly(key);
    return ttlPolicy.isLive(resident) ? resident : null;
  }

  /**
   * The delay before this entry's renewal and the deadline it is planned against, or {@code null}
   * when the entry must not be renewed.
   *
   * <p><b>Eligibility is the declared TTL, not the remaining window.</b> An entry that became hot
   * with 1.5 s left of a 60 s hard TTL is exactly the entry that needs renewing now; judging
   * eligibility by "remaining &lt; minWindow" refused it and let a live hot key expire. The
   * remaining window only shapes the lead: it is capped at a quarter of the window and never below
   * 1 s unless the window itself is smaller, so lead plus jitter always consumes less than 3/8 of
   * it, and a window already inside the floor renews at {@link #MIN_INTERVAL_MS}.
   *
   * @param entry   the resident entry whose deadlines bound the renewal
   * @param nowMono one monotonic sample for this event
   */
  private @Nullable RenewalPlan planRenewal(CacheEntry entry, long nowMono) {
    long hardDeadline = entry.getHardExpireAtMs();
    long softDeadline = entry.getSoftExpireAtMs();
    if (hardDeadline == Long.MAX_VALUE && softDeadline == Long.MAX_VALUE) {
      return null;
    }
    long minWindow = config.getKeepWarm().getMinWindowMs();
    long target;
    if (
      entry.getSoftTtlMs() >= minWindow &&
      softDeadline != Long.MAX_VALUE &&
      softDeadline < hardDeadline &&
      softDeadline > nowMono
    ) {
      target = softDeadline;
    } else if (entry.getHardTtlMs() >= minWindow && hardDeadline != Long.MAX_VALUE) {
      target = hardDeadline;
    } else {
      return null;
    }

    long window = Math.max(0L, target - nowMono);
    long leadMax = Math.min(config.getKeepWarm().getLeadMaxMs(), window / 4L);
    long leadFloor = Math.min(LEAD_FLOOR_MS, leadMax);
    long lead = Math.max(leadFloor, Math.min(leadMax, window / 8L));
    long jitter = lead > 1L ? ThreadLocalRandom.current().nextLong(lead / 2L) : 0L;
    return new RenewalPlan(Math.max(MIN_INTERVAL_MS, window - lead - jitter), target);
  }

  /** Stops all scheduled renewals at context shutdown. */
  @Override
  public void destroy() {
    closed = true;
    tasks.values().forEach(this::cancelTask);
    tasks.clear();
    exhaustedPlaceholders.set(0);
  }

  /** One renewal plan: how long to wait and the deadline the wait was measured against. */
  private record RenewalPlan(long delayMs, long targetDeadlineMs) {}

  /** One per-key warm cycle, bound to one data version and one hard deadline. */
  private static final class WarmTask {

    /** What the cycle is doing: a pending fire, a definitive refusal for this version, or removed. */
    private enum State {
      ARMED,
      EXHAUSTED,
      CANCELLED,
    }

    /** Atomic state-transition handle over {@link #state}. */
    private static final VarHandle STATE;

    /** Atomic max-merge handle over {@link #lastReadMonoMs}. */
    private static final VarHandle LAST_READ;

    static {
      try {
        STATE = MethodHandles.lookup().findVarHandle(WarmTask.class, "state", State.class);
        LAST_READ = MethodHandles.lookup().findVarHandle(WarmTask.class, "lastReadMonoMs", long.class);
      } catch (ReflectiveOperationException e) {
        throw new ExceptionInInitializerError(e);
      }
    }

    private final String key;
    private final long dataVersion;
    /** The hard deadline of the resident this cycle was planned against. */
    private final long hardExpireAtMs;
    /** The soft or hard deadline {@link #planRenewal} aimed for, used to ignore pure soft rewrites. */
    private final long targetDeadlineMs;
    private final long armedAtMonoMs;
    /** How many capacity refusals this cycle already retried. */
    private final int retries;
    private volatile State state = State.ARMED;
    /**
     * Highest read evidence of this cycle, raised only through {@link #LAST_READ}. Volatile so the
     * plain reader in {@code scheduleWithPolicy} observes a whole value: the CAS-merged field is a
     * {@code long}, and a non-volatile read of it can tear.
     */
    private volatile long lastReadMonoMs;
    private volatile @Nullable ScheduledFuture<?> future;

    /**
     * @param key              the physical key
     * @param dataVersion      the resident version this task is bound to
     * @param hardExpireAtMs   the hard deadline it was planned against
     * @param targetDeadlineMs the deadline the renewal aims for
     * @param armedAtMonoMs    when this warm cycle began, or the previous cycle's start when a write
     *                         replaced it
     * @param initialReadMonoMs the read evidence carried into this cycle, or {@link Long#MIN_VALUE}
     * @param retries          how many capacity refusals this cycle already retried
     */
    private WarmTask(
      String key,
      long dataVersion,
      long hardExpireAtMs,
      long targetDeadlineMs,
      long armedAtMonoMs,
      long initialReadMonoMs,
      int retries
    ) {
      this.key = key;
      this.dataVersion = dataVersion;
      this.hardExpireAtMs = hardExpireAtMs;
      this.targetDeadlineMs = targetDeadlineMs;
      this.armedAtMonoMs = armedAtMonoMs;
      this.lastReadMonoMs = initialReadMonoMs;
      this.retries = retries;
    }

    /**
     * Raises the read evidence to {@code nowMono}. Never lowers it: a read tide carries one sample
     * for the whole batch, while a task replaced during that walk is armed by a newer cycle — an
     * unconditional write of the older sample would push the evidence back before
     * {@link #armedAtMonoMs} and make the next fire read "no local read" for a key that was just
     * served.
     *
     * <p>An already-satisfying evidence is not re-merged within {@link #READ_EVIDENCE_RESOLUTION_MS}:
     * a warm key's every tide would otherwise pay a compare-and-exchange for a flag that is already
     * true, and 500 ms is far below the 2 s window the flag is judged in.
     */
    private void recordRead(long nowMono) {
      long cur = lastReadMonoMs;
      if (cur >= armedAtMonoMs && nowMono - cur < READ_EVIDENCE_RESOLUTION_MS) {
        return;
      }
      while (nowMono > cur) {
        long witness = (long) LAST_READ.compareAndExchange(this, cur, nowMono);
        if (witness == cur) {
          return;
        }
        cur = witness;
      }
    }

    /**
     * Makes this cycle exhausted, returning whether <em>this</em> call performed the transition. A
     * cycle already cancelled or exhausted returns {@code false}, so the placeholder counter moves
     * exactly once per task.
     */
    private boolean markExhaustedOnce() {
      return STATE.compareAndSet(this, State.ARMED, State.EXHAUSTED);
    }

    /**
     * Cancels the pending scheduled fire and reports whether the cycle was an exhausted
     * placeholder, which is what the caller needs to release its count. A task already dequeued by
     * the scheduler cannot be stopped here; {@link #state} is what keeps it from spending a
     * renewal.
     *
     * @return whether the task was {@link State#EXHAUSTED} before this call
     */
    private boolean cancelAndWasExhausted() {
      State previous = (State) STATE.getAndSet(this, State.CANCELLED);
      ScheduledFuture<?> scheduled = future;
      if (scheduled != null) {
        scheduled.cancel(false);
      }
      return previous == State.EXHAUSTED;
    }
  }
}
