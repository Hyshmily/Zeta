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

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Loader-free read-only projection of a key's effective policy.
 *
 * @param matchedPattern the canonical matched pattern (e.g. {@code "users:*"} or {@code "catalog:{0}:{1}"}), or {@code null} for the global default
 * @param ttl            the resolved pattern TTL baseline
 * @param prewarm        the effective prewarm trigger
 * @param keepWarm       the effective keep-warm trigger
 * @param hasLoader      whether a single-key background loader is available
 * @param hasBatchLoader whether a batch background loader is available
 * @param warmEnabled    whether the global warm switch ({@code zeta.warm.enabled}) is on
 * @param prewarmSource  the layer that decided {@link #prewarm}
 * @param keepWarmSource the layer that decided {@link #keepWarm}
 */
public record KeyPolicyView(
  @Nullable String matchedPattern,
  Ttl ttl,
  HeatTrigger prewarm,
  HeatTrigger keepWarm,
  boolean hasLoader,
  boolean hasBatchLoader,
  boolean warmEnabled,
  Source prewarmSource,
  Source keepWarmSource
) {
  /** The configuration layer that decided one resolved warming trigger. */
  public enum Source {
    /** An operator override under {@code zeta.warm.overrides}. */
    YAML_OVERRIDE,
    /** A programmatic {@link ZetaKeyPolicyConfigurer} or {@code @ZetaCached(pattern = ...)} declaration. */
    PROGRAMMATIC,
    /** The global {@code zeta.warm.*} default. */
    GLOBAL,
  }

  public KeyPolicyView {
    Objects.requireNonNull(ttl, "ttl");
    Objects.requireNonNull(prewarm, "prewarm");
    Objects.requireNonNull(keepWarm, "keepWarm");
    Objects.requireNonNull(prewarmSource, "prewarmSource");
    Objects.requireNonNull(keepWarmSource, "keepWarmSource");
  }

  static KeyPolicyView of(ResolvedKeyPolicy policy, boolean warmEnabled) {
    return new KeyPolicyView(
      policy.matchedPattern(),
      policy.ttl(),
      policy.prewarm(),
      policy.keepWarm(),
      policy.hasLoader(),
      policy.hasBatchLoader(),
      warmEnabled,
      policy.prewarmSource(),
      policy.keepWarmSource()
    );
  }
}
