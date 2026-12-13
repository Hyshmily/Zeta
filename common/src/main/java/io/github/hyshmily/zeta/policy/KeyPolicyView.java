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
package io.github.hyshmily.zeta.policy;

import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlContract;
import java.util.Objects;

/**
 * The only public view of a key's effective warming policy: what the facade's
 * {@link io.github.hyshmily.zeta.Zeta.Warm} resolves, and what the extension points
 * ({@link io.github.hyshmily.zeta.heat.HotKeyContext#policy()} and
 * {@link io.github.hyshmily.zeta.sync.local.SyncPolicy.Context#policy()}) project.
 *
 * <p><b>Why loader-free.</b> The internal {@link ResolvedKeyPolicy} holds the key's
 * {@code CacheLoader}, which callers must not invoke directly: calling {@code loader.reload} on an
 * ordered dispatcher blocks every key queued behind it and bypasses SingleFlight, the background
 * permit limiter, the circuit breaker and the version guard. This view carries
 * {@link #hasLoader()} instead, and every load still goes through a facade verb.
 *
 * <p><b>Source attribution.</b> {@link #prewarmSource()} and {@link #keepWarmSource()} identify the
 * layer that decided each trigger ({@code YAML_OVERRIDE}, {@code PROGRAMMATIC}, or {@code GLOBAL}),
 * so custom handlers and sync policies can respect an operator's emergency YAML override without
 * re-reading configuration:
 *
 * <pre>{@code
 * KeyPolicyView policy = zeta.warm().resolve("users:vip:42");
 * if (!policy.warmEnabled() || !policy.hasLoader()) {
 *   return;
 * }
 * if (policy.prewarmSource() == KeyPolicyView.Source.YAML_OVERRIDE
 *     && policy.prewarm() == HeatTrigger.OFF) {
 *   return; // operator explicitly disabled prewarm via YAML
 * }
 * zeta.warm().prewarm("users:vip:42");
 * }</pre>
 *
 * @param ttl            the resolved cold-path TTL contract (hard and soft baselines)
 * @param prewarm        the effective prewarm trigger
 * @param keepWarm       the effective keep-warm trigger
 * @param hasLoader      whether the governing policy resolves to a background loader
 * @param warmEnabled    whether the global warm switch ({@code zeta.local.warm.enabled}) is on
 * @param prewarmSource  the configuration layer that decided {@link #prewarm}
 * @param keepWarmSource the configuration layer that decided {@link #keepWarm}
 */
public record KeyPolicyView(
  TtlContract ttl,
  HeatTrigger prewarm,
  HeatTrigger keepWarm,
  boolean hasLoader,
  boolean warmEnabled,
  Source prewarmSource,
  Source keepWarmSource
) {
  /** The configuration layer that decided one resolved warming trigger. */
  public enum Source {
    /** An operator override under {@code zeta.local.warm.overrides}. */
    YAML_OVERRIDE,
    /** A programmatic {@link ZetaWarmConfigurer} registration (or inherited from one). */
    PROGRAMMATIC,
    /** The global {@code zeta.local.warm.*} default. */
    GLOBAL,
  }

  /** Validates that all non-primitive projection fields are non-null. */
  public KeyPolicyView {
    Objects.requireNonNull(ttl, "ttl");
    Objects.requireNonNull(prewarm, "prewarm");
    Objects.requireNonNull(keepWarm, "keepWarm");
    Objects.requireNonNull(prewarmSource, "prewarmSource");
    Objects.requireNonNull(keepWarmSource, "keepWarmSource");
  }

  /**
   * Projects one resolved policy, adding the live global warm switch held by the registry.
   *
   * @param policy      the resolved key policy
   * @param warmEnabled whether the global warm switch is on
   * @return the loader-less projection
   * @throws NullPointerException when {@code policy} is {@code null}
   */
  public static KeyPolicyView of(ResolvedKeyPolicy policy, boolean warmEnabled) {
    Objects.requireNonNull(policy, "policy");
    return new KeyPolicyView(
      policy.ttl(),
      policy.prewarm(),
      policy.keepWarm(),
      policy.hasLoader(),
      warmEnabled,
      policy.prewarmSource(),
      policy.keepWarmSource()
    );
  }
}
