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

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.cache.EntryView;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import io.github.hyshmily.zeta.policy.ResolvedNamespacePolicy;
import io.github.hyshmily.zeta.scheduler.WarmScheduler;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
import io.github.hyshmily.zeta.util.Internal;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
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
   * @param policies      the namespace policy registry
   * @param warmScheduler the local renewal scheduler, or {@code null} when warming is unavailable
   * @param ttlPolicy     the shared TTL arithmetic for expiry judgments
   * @return the bound factory
   */
  static HotKeyContextFactory of(
    HotKeyCache cache,
    HeatView heatView,
    NamespacePolicyRegistry policies,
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
}

/**
 * The default guarded context handed to {@link HotKeyHandler}. Constructed only by
 * {@link HotKeyContextFactory#of} with the framework's collaborators.
 */
@Internal
record DefaultContext(
  WorkerDecision decision,
  boolean newlyHot,
  @Nullable HeatLease lease,
  @Nullable HeatLease endedLease,
  HeatLease.@Nullable EndReason endReason,
  boolean fromSnapshot,
  HotKeyCache cache,
  HeatView heatView,
  NamespacePolicyRegistry policies,
  @Nullable WarmScheduler warmScheduler,
  TtlPolicy ttlPolicy
) implements HotKeyContext {
  /**
   * {@inheritDoc}
   *
   * <p>Read from the frozen decision, so it still answers after the entry is gone.
   */
  @Override
  public String key() {
    return decision.cacheKey();
  }

  /**
   * {@inheritDoc}
   *
   * <p>Decoded through {@link CacheKeysPolicy#keyBodyOf(String)}, the one owner of the delimiter
   * arithmetic: a TYPED and a PLAIN encoding of the same key answer the same body.
   */
  @Override
  public String rawKey() {
    return CacheKeysPolicy.keyBodyOf(key());
  }

  /**
   * {@inheritDoc}
   *
   * <p>Frozen with the decision, so a context a handler retained keeps answering for it.
   */
  @Override
  public boolean newlyHot() {
    return newlyHot;
  }

  /**
   * {@inheritDoc}
   *
   * <p>Decoded through {@link CacheKeysPolicy#logicalNamespaceOf(String)}, so a TYPED and a PLAIN
   * encoding of the same namespace answer the same name.
   */
  @Override
  public @Nullable String namespace() {
    return CacheKeysPolicy.logicalNamespaceOf(key());
  }

  /**
   * {@inheritDoc}
   *
   * <p>One clock sample drives the snapshot and both expiry judgments, and the read is quiet: a
   * handler's probe never counts as an access or reaches the frequency sketch.
   */
  @Override
  public @Nullable EntryView entry() {
    return EntryView.snapshot(cache.table(), key(), ttlPolicy);
  }

  /**
   * {@inheritDoc}
   *
   * <p>The same quiet table probe, judged against the hard deadline only; a soft-expired but
   * servable entry still answers {@code true}.
   */
  @Override
  public boolean hasLiveEntry() {
    return liveResident(key()) != null;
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
   * <p>A deployment without a scheduler answers {@code false} without touching the key.
   */
  @Override
  public boolean isKeepWarmArmed() {
    WarmScheduler scheduler = warmScheduler;
    return scheduler != null && scheduler.isArmed(key());
  }

  /**
   * {@inheritDoc}
   *
   * <p>One resolution of the key's namespace policy, projected into the public record: no loader
   * handle, no internal source fields, no allocation per query beyond the record itself.
   */
  @Override
  public Policy policy() {
    ResolvedNamespacePolicy resolved = policies.resolve(key());
    return new Policy(
      resolved.ttl(),
      resolved.prewarm(),
      resolved.keepWarm(),
      resolved.loader() != null,
      policies.isWarmEnabled()
    );
  }

  /**
   * {@inheritDoc}
   *
   * <p>The gates run cheapest-first and in policy order: the global switch, the loader, the trigger,
   * the TTL contract, then the resident probe. A namespace with {@code prewarm = OFF} therefore never
   * reads the table at all.
   */
  @Override
  public CompletableFuture<WarmOutcome> prewarm() {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.future();
    }
    String key = key();
    ResolvedNamespacePolicy policy = policies.resolve(key);
    CacheLoader<String, ?> loader = policy.loader();
    if (loader == null) {
      return WarmOutcome.NO_LOADER.future();
    }
    if (policy.prewarm() == HeatTrigger.OFF) {
      return WarmOutcome.TRIGGER_REJECTED.future();
    }
    if (!policy.ttl().prewarmable()) {
      return WarmOutcome.DYNAMIC_TTL.future();
    }
    if (liveResident(key) != null) {
      return WarmOutcome.ALREADY_RESIDENT.future();
    }
    if (!heatView.matches(policy.prewarm(), key)) {
      return WarmOutcome.TRIGGER_REJECTED.future();
    }
    return warm(key, loader, policy.ttl().hardTtlMs(), policy.ttl().softTtlMs());
  }

  /**
   * {@inheritDoc}
   *
   * <p>The residency read is a quiet pre-check; {@code warmAsync} re-checks it before starting the
   * load and reports what is resident when the load settles. The namespace's prewarm trigger is
   * never consulted.
   */
  @Override
  public CompletableFuture<WarmOutcome> prewarm(CacheLoader<String, ?> loader) {
    Objects.requireNonNull(loader, "loader");
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.future();
    }
    String key = key();
    ResolvedNamespacePolicy policy = policies.resolve(key);
    if (!policy.ttl().prewarmable()) {
      return WarmOutcome.DYNAMIC_TTL.future();
    }
    if (liveResident(key) != null) {
      return WarmOutcome.ALREADY_RESIDENT.future();
    }
    return warm(key, loader, policy.ttl().hardTtlMs(), policy.ttl().softTtlMs());
  }

  /**
   * {@inheritDoc}
   *
   * <p>Explicit TTLs are the caller's declaration, so the namespace's dynamic-TTL marker is not
   * consulted: that marker exists because a <em>derived</em> lifetime cannot be guessed, and this
   * call does not guess one. The durations are validated here, before the load is submitted: an
   * unresolved {@code 0}/{@code -1} hard TTL or a negative soft TTL fails without spending a
   * source query.
   */
  @Override
  public CompletableFuture<WarmOutcome> prewarm(CacheLoader<String, ?> loader, long hardTtlMs, long softTtlMs) {
    Objects.requireNonNull(loader, "loader");
    CacheEntry.requireResolvedHardTtl(hardTtlMs, "hardTtlMs");
    CacheEntry.requireEncodableTtl(softTtlMs, "softTtlMs");
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.future();
    }
    String key = key();
    if (liveResident(key) != null) {
      return WarmOutcome.ALREADY_RESIDENT.future();
    }
    return warm(key, loader, hardTtlMs, softTtlMs);
  }

  /**
   * {@inheritDoc}
   *
   * <p>No trigger check: the caller asked for a renewal of a resident entry, and the renewal spends
   * the same budget any other background load does.
   */
  @Override
  public CompletableFuture<WarmOutcome> renew() {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.future();
    }
    String key = key();
    CacheLoader<String, ?> loader = policies.resolve(key).loader();
    if (loader == null) {
      return WarmOutcome.NO_LOADER.future();
    }
    return renew(key, loader);
  }

  /**
   * {@inheritDoc}
   *
   * <p>A caller-supplied loader replaces the namespace's, so only the global switch and residency
   * gate it.
   */
  @Override
  public CompletableFuture<WarmOutcome> renew(CacheLoader<String, ?> loader) {
    Objects.requireNonNull(loader, "loader");
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.future();
    }
    return renew(key(), loader);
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

  /**
   * Submits one prewarm for the frozen decision's key and maps a refusal into the outcome
   * vocabulary. The key comes from the decision, so this helper cannot warm a key other than the one
   * the context describes.
   */
  private CompletableFuture<WarmOutcome> warm(
    String key,
    CacheLoader<String, ?> loader,
    long hardTtlMs,
    long softTtlMs
  ) {
    return cache.warmAsync(key, objectLoader(loader), hardTtlMs, softTtlMs);
  }

  /** Submits one renewal for the frozen decision's key. */
  private CompletableFuture<WarmOutcome> renew(String key, CacheLoader<String, ?> loader) {
    if (liveResident(key) == null) {
      return WarmOutcome.ABSENT_OR_EXPIRED.future();
    }
    return cache.renewAsync(key, objectLoader(loader));
  }

  /**
   * Narrows a loader to the {@code Object} the cache stores. The cast does not change what the
   * loader produces; it only aligns the type parameter with the L1 table's value type.
   */
  @SuppressWarnings("unchecked")
  private static CacheLoader<String, Object> objectLoader(CacheLoader<String, ?> loader) {
    return (CacheLoader<String, Object>) loader;
  }
}
