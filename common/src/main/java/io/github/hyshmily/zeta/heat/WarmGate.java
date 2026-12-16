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
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.ResolvedKeyPolicy;
import io.github.hyshmily.zeta.util.Internal;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import org.jspecify.annotations.Nullable;

/**
 * The single admission path for every proactive async warming action — prewarm and resident
 * renewal — shared by {@link HotKeyContext} and {@code Zeta.Warm}.
 *
 * <p><b>One gate order for every caller.</b> Both entry points apply the exact same cheapest-first
 * checks (global switch, loader presence, optional trigger, residency) and submit directly through
 * {@link HotKeyCache}, returning {@link WarmOutcome} constants on synchronous refusals so neither
 * plane can drift on gate order or outcome classification.
 */
@Internal
public final class WarmGate {

  /** Utility class — no instantiation. */
  private WarmGate() {}

  /**
   * Admits and submits a cold prewarm through the key's resolved pattern loader and TTL contract.
   *
   * @param key      the validated business key to warm
   * @param policies the key policy registry
   * @param cache    the L1 engine
   * @param heatView the heat query giving the prewarm trigger its vote, or {@code null} when the
   *                 caller named the key directly and bypasses the trigger
   * @return a stage carrying the terminal outcome; a refusal completes immediately
   */
  public static CompletionStage<WarmOutcome> prewarm(
    String key,
    KeyPolicyRegistry policies,
    HotKeyCache cache,
    @Nullable HeatView heatView
  ) {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.stage();
    }
    ResolvedKeyPolicy policy = policies.resolve(key);
    CacheLoader<String, Object> loader = policy.loader();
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
    return cache.warmAsync(key, loader, policy.ttl().hardTtlMs(), policy.ttl().softTtlMs());
  }

  /**
   * Admits and submits a cold prewarm through a caller-supplied loader under the key's resolved
   * TTL contract.
   *
   * @param key      the validated business key to warm
   * @param loader   the validated caller loader
   * @param policies the key policy registry
   * @param cache    the L1 engine
   * @return a stage carrying the terminal outcome
   */
  public static CompletionStage<WarmOutcome> prewarm(
    String key,
    CacheLoader<String, ?> loader,
    KeyPolicyRegistry policies,
    HotKeyCache cache
  ) {
    return prewarmWith(key, loader, null, policies, cache);
  }

  /**
   * Admits and submits a cold prewarm through a caller-supplied loader with an explicit hard
   * lifetime, inheriting the global soft-refresh window. The duration is validated before any
   * switch or residency check so invalid arguments fail consistently regardless of runtime state.
   *
   * @param key      the validated business key to warm
   * @param loader   the validated caller loader
   * @param hardTtl  the hard lifetime (at least 1 millisecond)
   * @param policies the key policy registry
   * @param cache    the L1 engine
   * @return a stage carrying the terminal outcome
   */
  public static CompletionStage<WarmOutcome> prewarm(
    String key,
    CacheLoader<String, ?> loader,
    Duration hardTtl,
    KeyPolicyRegistry policies,
    HotKeyCache cache
  ) {
    TtlContract ttl = policies.resolveDeclaredTtl(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"), 0L);
    return prewarmWith(key, loader, ttl, policies, cache);
  }

  /**
   * Admits and submits a cold prewarm through a caller-supplied loader under explicit durations.
   * Both durations are validated before any switch or residency check so invalid arguments fail
   * consistently regardless of runtime state.
   *
   * @param key      the validated business key to warm
   * @param loader   the validated caller loader
   * @param hardTtl  the hard lifetime (at least 1 millisecond)
   * @param softTtl  the soft window, or {@code null} to disable it
   * @param policies the key policy registry
   * @param cache    the L1 engine
   * @return a stage carrying the terminal outcome
   */
  public static CompletionStage<WarmOutcome> prewarm(
    String key,
    CacheLoader<String, ?> loader,
    Duration hardTtl,
    @Nullable Duration softTtl,
    KeyPolicyRegistry policies,
    HotKeyCache cache
  ) {
    return prewarmWith(key, loader, TtlContract.of(hardTtl, softTtl), policies, cache);
  }

  private static CompletionStage<WarmOutcome> prewarmWith(
    String key,
    CacheLoader<String, ?> loader,
    @Nullable TtlContract explicitTtl,
    KeyPolicyRegistry policies,
    HotKeyCache cache
  ) {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.stage();
    }
    if (cache.hasLiveEntry(key)) {
      return WarmOutcome.ALREADY_RESIDENT.stage();
    }
    TtlContract ttl = explicitTtl != null ? explicitTtl : policies.resolveTtl(key);
    return cache.warmAsync(key, erase(loader), ttl.hardTtlMs(), ttl.softTtlMs());
  }

  /**
   * Admits and submits an async resident renewal through the key's resolved pattern loader,
   * re-arming the resident entry's own declared hard and soft lifetimes.
   *
   * @param key      the validated business key to renew
   * @param policies the key policy registry
   * @param cache    the L1 engine
   * @return a stage carrying the terminal outcome
   */
  public static CompletionStage<WarmOutcome> renew(String key, KeyPolicyRegistry policies, HotKeyCache cache) {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.stage();
    }
    CacheLoader<String, Object> loader = policies.resolve(key).loader();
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
   * @param policies the key policy registry
   * @param cache    the L1 engine
   * @return a stage carrying the terminal outcome
   */
  public static CompletionStage<WarmOutcome> renew(
    String key,
    CacheLoader<String, ?> loader,
    KeyPolicyRegistry policies,
    HotKeyCache cache
  ) {
    if (!policies.isWarmEnabled()) {
      return WarmOutcome.DISABLED.stage();
    }
    return renewResident(key, erase(loader), cache);
  }

  private static CompletionStage<WarmOutcome> renewResident(
    String key,
    CacheLoader<String, Object> loader,
    HotKeyCache cache
  ) {
    if (!cache.hasLiveEntry(key)) {
      return WarmOutcome.ABSENT_OR_EXPIRED.stage();
    }
    return cache.renewAsync(key, loader);
  }

  /** Aligns a caller-typed loader with the L1 table's {@code Object} value type. */
  @SuppressWarnings("unchecked")
  private static CacheLoader<String, Object> erase(CacheLoader<String, ?> loader) {
    return (CacheLoader<String, Object>) loader;
  }
}
