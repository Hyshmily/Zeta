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

import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.util.Internal;
import java.util.concurrent.ScheduledExecutorService;
import org.jspecify.annotations.Nullable;

/**
 * Creates the {@link HotContext} or {@link CoolContext} for one applied Worker decision.
 *
 * <p>Container wiring, not an extension point: autoconfiguration binds the framework's
 * collaborators once, and the decision listener calls {@link #hot} or {@link #cool} per
 * {@link HeatPolicy} invocation. A context belongs to exactly one decision and is never reused, so
 * its event facts need no synchronization.
 *
 * <p>It lives beside {@link HeatContext} rather than inside it so the public extension interfaces
 * expose no internal collaborator.
 */
@Internal
public interface HeatContextFactory {
  /**
   * Creates the context for one applied HOT decision, bound to the collaborators this factory
   * captured. Every call builds a new instance; a context is never cached or shared across
   * decisions.
   *
   * @param decision      the applied decision
   * @param newlyHot      whether the decision changed the key from cold to hot
   * @param lease         the lease this decision installed (never {@code null})
   * @param replacedLease the previous dead-incarnation lease this grant replaced, or {@code null}
   * @param fromSnapshot  whether the decision arrived in a connect-time snapshot
   * @return the context to hand to {@link HeatPolicy#onHot(HotContext)}
   * @throws NullPointerException when {@code lease} is {@code null}
   */
  HotContext hot(
    WorkerDecision decision,
    boolean newlyHot,
    HeatLease lease,
    @Nullable HeatLease replacedLease,
    boolean fromSnapshot
  );

  /**
   * Creates the context for one applied COOL decision, bound to the collaborators this factory
   * captured. Every call builds a new instance; a context is never cached or shared across
   * decisions.
   *
   * @param decision     the applied decision
   * @param endedLease   the lease this decision ended, or {@code null} for a tombstone-only COOL
   * @param endReason    why {@code endedLease} ended, or {@code null} when no lease ended
   * @param fromSnapshot whether the decision arrived in a connect-time snapshot
   * @return the context to hand to {@link HeatPolicy#onCool(CoolContext)}
   */
  CoolContext cool(
    WorkerDecision decision,
    @Nullable HeatLease endedLease,
    HeatLease.@Nullable EndReason endReason,
    boolean fromSnapshot
  );

  /**
   * Binds the factory to the framework's collaborators.
   *
   * @param cache         the L1 engine
   * @param heatView      the heat query
   * @param policies      the key policy store
   * @param warmScheduler the local renewal scheduler, or {@code null} when warming is unavailable
   * @param ttlPolicy     the shared TTL arithmetic for expiry judgments
   * @return the bound factory
   */
  static HeatContextFactory of(
    HotKeyCache cache,
    HeatView heatView,
    KeyPolicyStore policies,
    @Nullable WarmScheduler warmScheduler,
    TtlPolicy ttlPolicy
  ) {
    return new DefaultHeatContextFactory(cache, heatView, policies, warmScheduler, ttlPolicy, 0L, null);
  }

  /**
   * Binds the factory with optional cluster-triggered prewarm jitter scheduled on
   * {@code prewarmScheduler}.
   */
  static HeatContextFactory of(
    HotKeyCache cache,
    HeatView heatView,
    KeyPolicyStore policies,
    @Nullable WarmScheduler warmScheduler,
    TtlPolicy ttlPolicy,
    long prewarmJitterMs,
    @Nullable ScheduledExecutorService prewarmScheduler
  ) {
    return new DefaultHeatContextFactory(
      cache,
      heatView,
      policies,
      warmScheduler,
      ttlPolicy,
      prewarmJitterMs,
      prewarmScheduler
    );
  }
}
