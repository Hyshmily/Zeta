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

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.KeyPolicyView;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledExecutorService;
import org.jspecify.annotations.Nullable;

/**
 * Package-private {@link HeatContextFactory} implementation backed by the framework's
 * collaborators, keeping the guarded context classes out of {@link HeatContextFactory}'s public
 * interface surface.
 */
final class DefaultHeatContextFactory implements HeatContextFactory {

  private final HotKeyCache cache;
  private final HeatView heatView;
  private final KeyPolicyStore policies;
  private final @Nullable WarmScheduler warmScheduler;
  private final TtlPolicy ttlPolicy;
  private final long prewarmJitterMs;
  private final @Nullable ScheduledExecutorService prewarmScheduler;

  DefaultHeatContextFactory(
    HotKeyCache cache,
    HeatView heatView,
    KeyPolicyStore policies,
    @Nullable WarmScheduler warmScheduler,
    TtlPolicy ttlPolicy,
    long prewarmJitterMs,
    @Nullable ScheduledExecutorService prewarmScheduler
  ) {
    this.cache = cache;
    this.heatView = heatView;
    this.policies = policies;
    this.warmScheduler = warmScheduler;
    this.ttlPolicy = ttlPolicy;
    this.prewarmJitterMs = prewarmJitterMs;
    this.prewarmScheduler = prewarmScheduler;
  }

  @Override
  public HotContext hot(
    WorkerDecision decision,
    boolean newlyHot,
    HeatLease lease,
    @Nullable HeatLease replacedLease,
    boolean fromSnapshot
  ) {
    return new DefaultHotContext(
      decision,
      newlyHot,
      Objects.requireNonNull(lease, "lease"),
      replacedLease,
      fromSnapshot
    );
  }

  @Override
  public CoolContext cool(
    WorkerDecision decision,
    @Nullable HeatLease endedLease,
    HeatLease.@Nullable EndReason endReason,
    boolean fromSnapshot
  ) {
    return new DefaultCoolContext(decision, endedLease, endReason, fromSnapshot);
  }

  /**
   * Shared read-only projection over the factory's collaborators: the facts every applied
   * decision context answers the same way.
   */
  private abstract class BaseContext {

    final WorkerDecision decision;
    final boolean fromSnapshot;

    BaseContext(WorkerDecision decision, boolean fromSnapshot) {
      this.decision = decision;
      this.fromSnapshot = fromSnapshot;
    }

    public String key() {
      return decision.key();
    }

    public WorkerDecision decision() {
      return decision;
    }

    public boolean fromSnapshot() {
      return fromSnapshot;
    }

    public @Nullable EntryView entry() {
      return ttlPolicy.snapshot(cache.table(), key());
    }

    public boolean hasLiveEntry() {
      return cache.hasLiveEntry(key());
    }

    public boolean isLocalHot() {
      return heatView.isLocalHot(key());
    }

    public boolean isClusterHot() {
      return heatView.isClusterHot(key());
    }

    public boolean isKeepWarmArmed() {
      return cache.isKeepWarmArmed(key());
    }

    public KeyPolicyView policy() {
      return policies.view(key());
    }
  }

  /**
   * The default guarded context handed to {@link HeatPolicy#onHot(HotContext)}.
   */
  private final class DefaultHotContext extends BaseContext implements HotContext {

    private final boolean newlyHot;
    private final HeatLease lease;
    private final @Nullable HeatLease replacedLease;

    DefaultHotContext(
      WorkerDecision decision,
      boolean newlyHot,
      HeatLease lease,
      @Nullable HeatLease replacedLease,
      boolean fromSnapshot
    ) {
      super(decision, fromSnapshot);
      this.newlyHot = newlyHot;
      this.lease = lease;
      this.replacedLease = replacedLease;
    }

    @Override
    public HeatLease lease() {
      return lease;
    }

    @Override
    public boolean newlyHot() {
      return newlyHot;
    }

    @Override
    public @Nullable HeatLease replacedLease() {
      return replacedLease;
    }

    @Override
    public CompletionStage<WarmOutcome> prewarm() {
      return WarmGate.prewarm(key(), policies, cache, heatView, prewarmJitterMs, prewarmScheduler);
    }

    @Override
    public CompletionStage<WarmOutcome> prewarm(CacheLoader<?> loader) {
      Objects.requireNonNull(loader, "loader");
      return WarmGate.prewarm(key(), loader, policies, cache);
    }

    @Override
    public CompletionStage<WarmOutcome> renew() {
      return WarmGate.renew(key(), policies, cache);
    }

    @Override
    public CompletionStage<WarmOutcome> renew(CacheLoader<?> loader) {
      Objects.requireNonNull(loader, "loader");
      return WarmGate.renew(key(), loader, policies, cache);
    }

    @Override
    public boolean armKeepWarm() {
      if (warmScheduler == null) {
        return false;
      }
      CacheEntry resident = cache.table().policy().getIfPresentQuietly(key());
      if (resident == null || !ttlPolicy.isLive(resident)) {
        return false;
      }
      return warmScheduler.scheduleIfEligible(key(), resident, WarmSignal.HEAT);
    }

    @Override
    public String toString() {
      return "HotContext[key=" + decision.key() + ", newlyHot=" + newlyHot + ", fromSnapshot=" + fromSnapshot + "]";
    }
  }

  /**
   * The default guarded context handed to {@link HeatPolicy#onCool(CoolContext)}.
   */
  private final class DefaultCoolContext extends BaseContext implements CoolContext {

    private final @Nullable HeatLease endedLease;
    private final HeatLease.@Nullable EndReason endReason;

    DefaultCoolContext(
      WorkerDecision decision,
      @Nullable HeatLease endedLease,
      HeatLease.@Nullable EndReason endReason,
      boolean fromSnapshot
    ) {
      super(decision, fromSnapshot);
      this.endedLease = endedLease;
      this.endReason = endReason;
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
    public void cancelKeepWarmIfCold() {
      if (warmScheduler != null) {
        warmScheduler.cancelIfCold(key());
      }
    }

    @Override
    public String toString() {
      return "CoolContext[key=" + decision.key() + ", fromSnapshot=" + fromSnapshot + ", endReason=" + endReason + "]";
    }
  }
}
