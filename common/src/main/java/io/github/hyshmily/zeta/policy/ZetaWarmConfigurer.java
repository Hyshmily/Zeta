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

/**
 * Startup hook for declaring programmatic background-warming policies, cold-path TTL baselines and
 * background loaders.
 *
 * <p>Expose one or more implementations as Spring {@code @Bean}s. All beans run once after
 * singleton creation and before cache listeners start; their declarations are merged with
 * {@code @ZetaCached(warmPattern = ...)} loaders and {@code zeta.local.warm.overrides}, validated
 * (any active trigger without a loader fails startup), and frozen into an immutable lookup table.
 *
 * <p>Declarations are startup-only and live for the lifetime of the application context. For dynamic
 * or multi-tenant key spaces, register a {@link WarmRegistry#fallbackLoader(io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader) fallbackLoader}.
 *
 * <pre>{@code
 * @Bean
 * ZetaWarmConfigurer warmConfigurer(UserRepository users, BannerRepository banners) {
 *   return registry -> {
 *     registry.pattern("users:*", rule ->
 *       rule.ttl(Duration.ofMinutes(5), Duration.ofMinutes(1))
 *         .warm(HeatTrigger.ANY)
 *         .loader(key -> users.findById(key.substring("users:".length())))
 *     );
 *
 *     registry.pattern("home_banner", rule ->
 *       rule.ttlPermanent(Duration.ofSeconds(30))
 *         .prewarm(HeatTrigger.CLUSTER)
 *         .keepWarm(HeatTrigger.ANY)
 *         .loader(ignored -> banners.loadHomeBanner())
 *     );
 *   };
 * }
 * }</pre>
 */
@FunctionalInterface
public interface ZetaWarmConfigurer {
  /**
   * Register background loaders, static cold-path TTLs and default heat triggers.
   *
   * @param registry the startup-only pattern registry
   */
  void configure(WarmRegistry registry);
}
