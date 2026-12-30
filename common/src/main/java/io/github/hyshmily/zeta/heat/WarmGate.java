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
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.ResolvedKeyPolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.util.Internal;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.jspecify.annotations.Nullable;

/**
 * The single admission path for every proactive async warming action — prewarm and resident
 * renewal — shared by {@link HotContext} and {@code Zeta.Warm}.
 *
 * <p><b>One gate order for every caller.</b> Both entry points apply the exact same cheapest-first
 * checks (global switch, loader presence, optional trigger, residency) and submit directly through
 * {@link HotKeyCache}, returning {@link WarmOutcome} constants on synchronous refusals so neither
 * plane can drift on gate order or outcome classification.
 *
 * <p><b>Who consults the trigger.</b> A decision-driven call ({@link HotContext#prewarm()}) passes
 * the {@link HeatView} so the key's prewarm trigger gets its vote; a direct facade call
 * ({@code zeta.warm().prewarm(key)}) passes {@code null} because the caller explicitly named the
 * key. A caller-supplied loader always bypasses the trigger: the caller already decided to spend
 * the load.
 */
@Internal
public final class WarmGate {

  /** Utility class — no instantiation. */
  private WarmGate() {}

  /**
   * Admits and submits a cold prewarm through the key's resolved pattern loader and TTL baseline.
   *
   * <p>Gates run cheapest first: the live global switch ({@link WarmOutcome#DISABLED}), loader
   * presence ({@link WarmOutcome#NO_LOADER}), an {@code OFF} prewarm trigger, residency
   * ({@link WarmOutcome#ALREADY_RESIDENT}), and finally the heat signal the trigger accepts
   * ({@link WarmOutcome#TRIGGER_REJECTED}). A refused request completes immediately with the
   * cached outcome stage and never touches the source.
   *
   * @param key      the validated business key to warm
   * @param policies the key policy store
   * @param cache    the L1 engine
   * @param heatView the heat query giving the prewarm trigger its vote, or {@code null} when the
   *                 caller named the key directly and bypasses the trigger
   * @return a stage carrying the terminal outcome; a refusal completes immediately
   */
  public static CompletionStage<WarmOutcome> prewarm(
    String key,
    KeyPolicyStore policies,
    HotKeyCache cache,
    @Nullable HeatView heatView
  ) {
    return prewarm(key, policies, cache, heatView, 0L, null);
  }

  /**
   * Cluster-triggered prewarm variant with optional random dispersion jitter scheduled on
   * {@code scheduler}. Runs the full admission gate sequence before drawing jitter so keys with no
   * loader, an {@code OFF} trigger, a live resident, or a missing heat signal return immediately
   * without queuing a delayed task, then re-runs the same gates when the delayed task fires.
   */
  public static CompletionStage<WarmOutcome> prewarm(
    String key,
    KeyPolicyStore policies,
    HotKeyCache cache,
    @Nullable HeatView heatView,
    long prewarmJitterMs,
    @Nullable ScheduledExecutorService scheduler
  ) {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.stage();
    }
    ResolvedKeyPolicy policy = policies.resolve(key);
    CacheLoader<Object> loader = policy.loader();
    if (loader == null) {
      return WarmOutcome.NO_LOADER.stage();
    }
    if (heatView != null && policy.prewarm() == HeatTrigger.OFF) {
      return WarmOutcome.TRIGGER_REJECTED.stage();
    }
    if (cache.hasLiveEntry(key)) {
      return WarmOutcome.ALREADY_RESIDENT.stage();
    }
    if (heatView != null && !heatView.matches(policy.prewarm(), key)) {
      return WarmOutcome.TRIGGER_REJECTED.stage();
    }

    if (prewarmJitterMs > 0L && scheduler != null && heatView != null) {
      long delayMs = ThreadLocalRandom.current().nextLong(prewarmJitterMs + 1L);
      if (delayMs > 0L) {
        return scheduleDelayedPrewarm(key, policies, cache, heatView, delayMs, scheduler);
      }
    }
    return cache.warmAsync(key, loader, policy.ttl().hardTtlMs(), policy.ttl().softTtlMs());
  }

  private static CompletionStage<WarmOutcome> scheduleDelayedPrewarm(
    String key,
    KeyPolicyStore policies,
    HotKeyCache cache,
    HeatView heatView,
    long delayMs,
    ScheduledExecutorService scheduler
  ) {
    DelayedPrewarmFuture result = new DelayedPrewarmFuture();
    try {
      ScheduledFuture<?> scheduled = scheduler.schedule(
        () -> {
          if (result.isCancelled()) {
            return;
          }
          try {
            prewarm(key, policies, cache, heatView).whenComplete((outcome, error) -> {
              if (error != null) {
                result.completeExceptionally(error);
              } else {
                result.complete(outcome);
              }
            });
          } catch (Throwable t) {
            result.completeExceptionally(t);
          }
        },
        delayMs,
        TimeUnit.MILLISECONDS
      );
      result.attach(scheduled);
      return result;
    } catch (RejectedExecutionException rejected) {
      return policies.isWarmEnabled() ? WarmOutcome.SATURATED.stage() : WarmOutcome.DISABLED.stage();
    }
  }

  private static final class DelayedPrewarmFuture extends CompletableFuture<WarmOutcome> {

    private volatile @Nullable ScheduledFuture<?> task;

    private void attach(ScheduledFuture<?> scheduled) {
      this.task = scheduled;
      if (isCancelled()) {
        scheduled.cancel(false);
      }
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      boolean cancelled = super.cancel(mayInterruptIfRunning);
      ScheduledFuture<?> scheduled = this.task;
      if (cancelled && scheduled != null) {
        scheduled.cancel(false);
      }
      return cancelled;
    }
  }

  /**
   * Admits and submits a cold prewarm through a caller-supplied loader under the key's resolved
   * TTL baseline (its pattern declaration or the global default). The prewarm trigger is
   * deliberately not consulted: the caller already decided to spend the load.
   *
   * @param key      the validated business key to warm
   * @param loader   the validated caller loader
   * @param policies the key policy store
   * @param cache    the L1 engine
   * @return a stage carrying the terminal outcome; a refusal completes immediately
   */
  public static CompletionStage<WarmOutcome> prewarm(
    String key,
    CacheLoader<?> loader,
    KeyPolicyStore policies,
    HotKeyCache cache
  ) {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.stage();
    }
    if (cache.hasLiveEntry(key)) {
      return WarmOutcome.ALREADY_RESIDENT.stage();
    }
    Ttl ttl = policies.resolveTtl(key);
    return cache.warmAsync(key, erase(loader), ttl.hardTtlMs(), ttl.softTtlMs());
  }

  /**
   * Admits and submits an async resident renewal through the key's resolved pattern loader,
   * re-arming the resident entry's own declared hard and soft lifetimes. Absent or hard-expired
   * keys answer {@link WarmOutcome#ABSENT_OR_EXPIRED} without touching the source.
   *
   * @param key      the validated business key to renew
   * @param policies the key policy store
   * @param cache    the L1 engine
   * @return a stage carrying the terminal outcome; a refusal completes immediately
   */
  public static CompletionStage<WarmOutcome> renew(String key, KeyPolicyStore policies, HotKeyCache cache) {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.stage();
    }
    CacheLoader<Object> loader = policies.resolve(key).loader();
    if (loader == null) {
      return WarmOutcome.NO_LOADER.stage();
    }
    return renewResident(key, loader, cache);
  }

  /**
   * Admits and submits an async resident renewal through a caller-supplied loader, re-arming the
   * resident entry's own declared hard and soft lifetimes.
   *
   * @param key      the validated business key to renew
   * @param loader   the validated caller loader
   * @param policies the key policy store
   * @param cache    the L1 engine
   * @return a stage carrying the terminal outcome; a refusal completes immediately
   */
  public static CompletionStage<WarmOutcome> renew(
    String key,
    CacheLoader<?> loader,
    KeyPolicyStore policies,
    HotKeyCache cache
  ) {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.stage();
    }
    return renewResident(key, erase(loader), cache);
  }

  /**
   * Shared renewal gate: answers {@link WarmOutcome#ABSENT_OR_EXPIRED} for a key with no servable
   * resident (a renewal replaces residents, it never resurrects a key), otherwise submits the
   * reload through the engine.
   *
   * @param key    the validated business key to renew
   * @param loader the resolved or caller-supplied loader
   * @param cache  the L1 engine
   * @return a stage carrying the terminal outcome
   */
  private static CompletionStage<WarmOutcome> renewResident(String key, CacheLoader<Object> loader, HotKeyCache cache) {
    if (!cache.hasLiveEntry(key)) {
      return WarmOutcome.ABSENT_OR_EXPIRED.stage();
    }
    return cache.renewAsync(key, loader);
  }

  /**
   * Aligns a caller-typed loader with the L1 table's {@code Object} value type. Safe because the
   * loader is only ever invoked for this key and its result is stored and read back as
   * {@code Object} until the caller casts it.
   */
  @SuppressWarnings("unchecked")
  private static CacheLoader<Object> erase(CacheLoader<?> loader) {
    return (CacheLoader<Object>) loader;
  }
}
