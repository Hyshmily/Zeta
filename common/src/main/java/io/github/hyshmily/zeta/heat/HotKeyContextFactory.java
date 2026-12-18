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

import io.github.hyshmily.zeta.cache.EntryView;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import org.jspecify.annotations.Nullable;

/**
 * Creates the {@link HotKeyContext} for one applied decision.
 *
 * <p>Container wiring, not an extension point: autoconfiguration binds the framework's
 * collaborators once, and the decision listener calls {@link #create} per handler invocation. A
 * context belongs to exactly one decision and is never reused, so its event facts need no
 * synchronization.
 *
 * <p>It lives beside {@link HotKeyContext} rather than inside it so the public extension interface
 * exposes no internal collaborator.
 */
@Internal
@FunctionalInterface
public interface HotKeyContextFactory {
  /**
   * Creates the context for one applied decision, bound to the collaborators this factory captured.
   * Every call builds a new instance; a context is never cached or shared across decisions.
   *
   * @param decision     the applied decision
   * @param newlyHot     whether the decision changed the key from cold to hot
   * @param lease        the lease this decision installed, or {@code null}
   * @param endedLease   the lease this decision ended, or {@code null}
   * @param endReason    why {@code endedLease} ended, or {@code null}
   * @param fromSnapshot whether the decision arrived in a connect-time snapshot
   * @return the context to hand to {@link HotKeyHandler}
   */
  HotKeyContext create(
    WorkerDecision decision,
    boolean newlyHot,
    @Nullable HeatLease lease,
    @Nullable HeatLease endedLease,
    HeatLease.@Nullable EndReason endReason,
    boolean fromSnapshot
  );

  /**
   * Binds the factory to the framework's collaborators.
   *
   * @param cache         the L1 engine
   * @param heatView      the heat query
   * @param policies      the key policy registry
   * @param warmScheduler the local renewal scheduler, or {@code null} when warming is unavailable
   * @param ttlPolicy     the shared TTL arithmetic for expiry judgments
   * @return the bound factory
   */
  static HotKeyContextFactory of(
    HotKeyCache cache,
    HeatView heatView,
    KeyPolicyRegistry policies,
    @Nullable WarmScheduler warmScheduler,
    TtlPolicy ttlPolicy
  ) {
    return (decision, newlyHot, lease, endedLease, endReason, fromSnapshot) ->
      new DefaultContext(
        decision,
        newlyHot,
        lease,
        endedLease,
        endReason,
        fromSnapshot,
        cache,
        heatView,
        policies,
        warmScheduler,
        ttlPolicy
      );
  }

  /**
   * The default guarded context handed to {@link HotKeyHandler}. Constructed only by
   * {@link HotKeyContextFactory#of} with the framework's collaborators.
   */
  final class DefaultContext implements HotKeyContext {

    private final WorkerDecision decision;
    private final boolean newlyHot;
    private final @Nullable HeatLease lease;
    private final @Nullable HeatLease endedLease;
    private final HeatLease.@Nullable EndReason endReason;
    private final boolean fromSnapshot;
    private final HotKeyCache cache;
    private final HeatView heatView;
    private final KeyPolicyRegistry policies;
    private final @Nullable WarmScheduler warmScheduler;
    private final TtlPolicy ttlPolicy;

    private DefaultContext(
      WorkerDecision decision,
      boolean newlyHot,
      @Nullable HeatLease lease,
      @Nullable HeatLease endedLease,
      HeatLease.@Nullable EndReason endReason,
      boolean fromSnapshot,
      HotKeyCache cache,
      HeatView heatView,
      KeyPolicyRegistry policies,
      @Nullable WarmScheduler warmScheduler,
      TtlPolicy ttlPolicy
    ) {
      this.decision = decision;
      this.newlyHot = newlyHot;
      this.lease = lease;
      this.endedLease = endedLease;
      this.endReason = endReason;
      this.fromSnapshot = fromSnapshot;
      this.cache = cache;
      this.heatView = heatView;
      this.policies = policies;
      this.warmScheduler = warmScheduler;
      this.ttlPolicy = ttlPolicy;
    }

    @Override
    public WorkerDecision decision() {
      return decision;
    }

    @Override
    public boolean newlyHot() {
      return newlyHot;
    }

    @Override
    public @Nullable HeatLease lease() {
      return lease;
    }

    @Override
    public @Nullable HeatLease endedLease() {
      return endedLease;
    }

    @Override
    public HeatLease.@Nullable EndReason endReason() {
      return endReason;
    }

    @Override
    public boolean fromSnapshot() {
      return fromSnapshot;
    }

    @Override
    public String toString() {
      return (
        "HotKeyContext[key=" +
        decision.key() +
        ", newlyHot=" +
        newlyHot +
        ", fromSnapshot=" +
        fromSnapshot +
        ", endReason=" +
        endReason +
        "]"
      );
    }

    /**
     * {@inheritDoc}
     *
     * <p>Read from the frozen decision, so it still answers after the entry is gone.
     */
    @Override
    public String key() {
      return decision.key();
    }

    /**
     * {@inheritDoc}
     *
     * <p>One clock sample drives the snapshot and both expiry judgments, and the read is quiet: a
     * handler's probe never counts as an access or reaches the frequency sketch.
     */
    @Override
    public @Nullable EntryView entry() {
      return ttlPolicy.snapshot(cache.table(), key());
    }

    /**
     * {@inheritDoc}
     *
     * <p>The same quiet table probe, judged against the hard deadline only; a soft-expired but
     * servable entry still answers {@code true}.
     */
    @Override
    public boolean hasLiveEntry() {
      return cache.hasLiveEntry(key());
    }

    /**
     * {@inheritDoc}
     *
     * <p>Delegates to the engine, the one owner of "is a renewal armed": a context that repeated the
     * scheduler lookup would answer a second copy of the same rule.
     */
    @Override
    public boolean isKeepWarmArmed() {
      return cache.isKeepWarmArmed(key());
    }

    /**
     * {@inheritDoc}
     *
     * <p>Delegates to {@link HeatView}, which reads the local sketch and never the lease table.
     */
    @Override
    public boolean isLocalHot() {
      return heatView.isLocalHot(key());
    }

    /**
     * {@inheritDoc}
     *
     * <p>Delegates to {@link HeatView}: without a Worker plane there is no lease table, and the
     * answer is {@code false} without a lookup.
     */
    @Override
    public boolean isClusterHot() {
      return heatView.isClusterHot(key());
    }

    /**
     * {@inheritDoc}
     *
     * <p>One resolution of the key's policy, projected into the loader-free public record with both
     * trigger source layers and the live global warm switch.
     */
    @Override
    public KeyPolicyView policy() {
      return policies.view(key());
    }

    /**
     * {@inheritDoc}
     *
     * <p>The gates live in {@link WarmGate}, shared with {@code Zeta.Warm}: the decision dispatcher
     * consults the key's prewarm trigger, whereas a direct facade call does not.
     */
    @Override
    public CompletionStage<WarmOutcome> prewarm() {
      return WarmGate.prewarm(key(), policies, cache, heatView);
    }

    /**
     * {@inheritDoc}
     *
     * <p>The key's prewarm trigger is not consulted; the remaining gates live in {@link WarmGate}.
     */
    @Override
    public CompletionStage<WarmOutcome> prewarm(CacheLoader<String, ?> loader) {
      Objects.requireNonNull(loader, "loader");
      return WarmGate.prewarm(key(), loader, policies, cache);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Delegates to {@link WarmGate#renew(String, KeyPolicyRegistry, HotKeyCache)}.
     */
    @Override
    public CompletionStage<WarmOutcome> renew() {
      return WarmGate.renew(key(), policies, cache);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Delegates to {@link WarmGate#renew(String, CacheLoader, KeyPolicyRegistry, HotKeyCache)}.
     */
    @Override
    public CompletionStage<WarmOutcome> renew(CacheLoader<String, ?> loader) {
      Objects.requireNonNull(loader, "loader");
      return WarmGate.renew(key(), loader, policies, cache);
    }

    /**
     * {@inheritDoc}
     *
     * <p>A deployment without a scheduler answers {@code false} instead of throwing. The eligibility
     * judgment stays inside the scheduler, which is offered the resident entry with
     * {@link WarmSignal#HEAT}.
     */
    @Override
    public boolean armKeepWarm() {
      WarmScheduler scheduler = warmScheduler;
      if (scheduler == null) {
        return false;
      }
      CacheEntry resident = liveResident(key());
      return resident != null && scheduler.scheduleIfEligible(key(), resident, WarmSignal.HEAT);
    }

    /**
     * {@inheritDoc}
     *
     * <p>A no-op without a scheduler. The cold judgment stays inside the scheduler, so this method
     * cannot disagree with the policy that armed the task.
     */
    @Override
    public void cancelKeepWarmIfCold() {
      WarmScheduler scheduler = warmScheduler;
      if (scheduler != null) {
        scheduler.cancelIfCold(key());
      }
    }

    /**
     * The resident entry when still servable, read quietly so an internal probe never counts as an
     * access; {@code null} when absent or past its hard deadline.
     */
    private @Nullable CacheEntry liveResident(String key) {
      CacheEntry resident = cache.table().policy().getIfPresentQuietly(key);
      return ttlPolicy.isLive(resident) ? resident : null;
    }
  }
}
