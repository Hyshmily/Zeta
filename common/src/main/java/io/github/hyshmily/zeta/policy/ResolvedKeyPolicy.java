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
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.util.Internal;
import org.jspecify.annotations.Nullable;

/**
 * The fully resolved policy for one key or pattern: its cold-path {@link TtlContract}, both
 * effective warming triggers with their source layers, and the optional background
 * {@link CacheLoader}. Every non-loader field is concrete.
 *
 * <p><b>Precedence &amp; inheritance.</b> A key settles by exact pattern, then longest matching
 * prefix, then the global default. Within a pattern, each dimension resolves as
 * {@link KeyPolicyView.Source#YAML_OVERRIDE} &gt; {@link KeyPolicyView.Source#PROGRAMMATIC} &gt;
 * nearest parent prefix &gt; {@link KeyPolicyView.Source#GLOBAL}. Inheritance is expanded once at
 * startup freeze, so lookups never walk the pattern hierarchy at runtime.
 *
 * <p><b>Internal, not published.</b> The resolved form carries the loader, so it is the registry's
 * own working type: publication would hand callers a {@link CacheLoader} they can invoke on an
 * ordered dispatcher, bypassing SingleFlight, the permit limiter, the circuit breaker and the
 * version guard. Everything a caller may see is the loader-free {@link KeyPolicyView}, which the
 * facade's {@link io.github.hyshmily.zeta.Zeta.Warm} resolves and both extension points
 * ({@code HotKeyContext}, {@link io.github.hyshmily.zeta.sync.local.SyncPolicy.Context}) project.
 *
 * @param ttl            the resolved cold-path TTL baseline (hard and soft lifetimes)
 * @param prewarm        the effective prewarm trigger
 * @param prewarmSource  the configuration layer that decided {@link #prewarm}
 * @param keepWarm       the effective keep-warm trigger
 * @param keepWarmSource the configuration layer that decided {@link #keepWarm}
 * @param loader         the resolved background loader, or {@code null} when none is bound
 */
@Internal
public record ResolvedKeyPolicy(
  TtlContract ttl,
  HeatTrigger prewarm,
  KeyPolicyView.Source prewarmSource,
  HeatTrigger keepWarm,
  KeyPolicyView.Source keepWarmSource,
  @Nullable CacheLoader<String, Object> loader
) {
  /**
   * Whether this policy resolves to a background loader (declared on this pattern, inherited from a
   * wider prefix, bound via {@code @ZetaCached(warmPattern = ...)}, or supplied by the fallback
   * loader).
   *
   * @return {@code true} when a background loader is available
   */
  public boolean hasLoader() {
    return loader != null;
  }
}
