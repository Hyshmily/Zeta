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

import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import java.time.Duration;
import org.jspecify.annotations.Nullable;

/**
 * Startup-only pattern registry handed to {@link ZetaWarmConfigurer#configure(WarmRegistry)}.
 *
 * <p><b>One identity, one syntax.</b> A declaration names a {@link KeyPattern}: {@code "users:*"}
 * for a prefix family, or {@code "home_banner"} for one exact business key. The same string an
 * operator writes under {@code zeta.local.warm.overrides} is what a configurer passes here, so code
 * and YAML spell one rule one way and startup freeze merges them.
 *
 * <p><b>Longest-prefix inheritance.</b> A narrower pattern (e.g. {@code "users:vip:*"} or exact
 * {@code "users:admin"}) inherits any undeclared loader, TTL or trigger from its nearest wider
 * prefix ({@code "users:*"}), and falls back to global {@code zeta.local.*} defaults otherwise.
 *
 * <p><b>The loader receives the business key verbatim.</b> A loader bound to {@code "users:*"} is
 * handed {@code "users:42"} exactly as written, with no envelope or decoding layer. Every builder
 * returned by {@link #pattern(String)} must finish with {@link KeyRegistration#register()}; an
 * unregistered builder fails startup instead of silently dropping the rule.
 *
 * <pre>{@code
 * registry.pattern("users:*")
 *   .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1)) // hard=5m, soft=1m
 *   .warm(HeatTrigger.ANY)
 *   .loader(key -> userRepo.findById(key.substring("users:".length())))
 *   .register();
 *
 * registry.pattern("users:vip:*")
 *   .ttl(Duration.ofMinutes(30), null) // hard=30m, soft disabled; inherits loader & triggers
 *   .register();
 *
 * registry.pattern("home_banner")
 *   .ttlPermanent(Duration.ofSeconds(30))
 *   .prewarm(HeatTrigger.CLUSTER)
 *   .keepWarm(HeatTrigger.LOCAL)
 *   .loader(CacheLoader.admitting(ignored -> bannerRepo.load(), Banner::isPublished))
 *   .register();
 *
 * registry.fallbackLoader(key -> genericRepo.load(key));
 * }</pre>
 */
public interface WarmRegistry {
  /**
   * Start declaring one key pattern. Call {@link KeyRegistration#register()} to publish the rule.
   *
   * @param pattern {@code "users:*"} for a prefix family, or an exact business key
   * @return the self-typed builder for this declaration
   * @throws IllegalArgumentException when {@code pattern} is blank, a bare {@code "*"}, or carries
   *                                  a {@code '*'} anywhere but its last character
   */
  KeyRegistration pattern(String pattern);

  /**
   * Register a deployment-wide fallback loader for keys no pattern (or ancestor prefix) provides a
   * loader for. At most one fallback loader may be registered; a second call fails startup.
   *
   * <p>Because {@link CacheLoader} is a {@link FunctionalInterface}, plain lambdas, method
   * references and full loaders carrying {@code isCacheable} / {@code reload} all bind through this
   * single method.
   *
   * @param loader the fallback loader (never {@code null})
   * @throws NullPointerException  when {@code loader} is {@code null}
   * @throws IllegalStateException when a fallback loader is already registered
   */
  void fallbackLoader(CacheLoader<String, ?> loader);

  /**
   * Self-typed builder for one pattern's triggers, cold-path TTL contract and optional background
   * loader. Setters may be chained in any order and must end with {@link #register()}.
   */
  interface KeyRegistration {
    /**
     * Set the code-side default prewarm trigger (loads a missing entry when the heat signal fires).
     *
     * @param trigger the prewarm trigger (never {@code null})
     * @return this builder
     */
    KeyRegistration prewarm(HeatTrigger trigger);

    /**
     * Set the code-side default keep-warm trigger (renews a resident entry before expiry when the
     * heat signal fires).
     *
     * @param trigger the keep-warm trigger (never {@code null})
     * @return this builder
     */
    KeyRegistration keepWarm(HeatTrigger trigger);

    /**
     * Set both {@link #prewarm(HeatTrigger)} and {@link #keepWarm(HeatTrigger)} to {@code trigger}.
     *
     * @param trigger the trigger for both dimensions (never {@code null})
     * @return this builder
     */
    default KeyRegistration warm(HeatTrigger trigger) {
      return prewarm(trigger).keepWarm(trigger);
    }

    /**
     * Turn both triggers off ({@code prewarm = OFF, keepWarm = OFF}) while keeping any declared
     * loader and TTL contract.
     *
     * @return this builder
     */
    default KeyRegistration disableWarm() {
      return prewarm(HeatTrigger.OFF).keepWarm(HeatTrigger.OFF);
    }

    /**
     * Declare the pattern's static hard lifetime for cold-path loads (prewarm, absent refresh and
     * cold peer {@code REFRESH}), leaving the soft window to {@code zeta.local.soft-ttl-ms}.
     *
     * <p>To disable the soft window explicitly, use {@link #ttl(Duration, Duration)} with
     * {@code softTtl = null}.
     *
     * @param hardTtl the pattern's hard lifetime, at least 1 millisecond
     * @return this builder
     * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond or not
     *                                  representable as an encodable millisecond count
     * @throws NullPointerException     when {@code hardTtl} is {@code null}
     * @throws IllegalStateException    when a TTL is already declared on this builder
     */
    KeyRegistration ttl(Duration hardTtl);

    /**
     * Declare the pattern's static hard lifetime and soft window for cold-path loads.
     *
     * <p>Pass {@code softTtl = null} to disable the soft window explicitly (the builder equivalent
     * of {@code softTtl = -1} on {@code @ZetaCached}). A non-null value must be at least 1
     * millisecond.
     *
     * @param hardTtl the pattern's hard lifetime, at least 1 millisecond
     * @param softTtl the pattern's soft window, or {@code null} to disable it
     * @return this builder
     * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond, or
     *                                  {@code softTtl} is non-null and below 1 millisecond
     * @throws NullPointerException     when {@code hardTtl} is {@code null}
     * @throws IllegalStateException    when a TTL is already declared on this builder
     */
    KeyRegistration ttl(Duration hardTtl, @Nullable Duration softTtl);

    /**
     * Declare the pattern's cold-path entries permanent (no hard expiry), leaving the soft window
     * to {@code zeta.local.soft-ttl-ms}.
     *
     * @return this builder
     * @throws IllegalStateException when a TTL is already declared on this builder
     */
    KeyRegistration ttlPermanent();

    /**
     * Declare the pattern's cold-path entries permanent (no hard expiry), with an explicit soft
     * window or {@code null} to disable it.
     *
     * @param softTtl the soft window, or {@code null} to disable it
     * @return this builder
     * @throws IllegalArgumentException when {@code softTtl} is non-null and below 1 millisecond
     * @throws IllegalStateException    when a TTL is already declared on this builder
     */
    KeyRegistration ttlPermanent(@Nullable Duration softTtl);

    /**
     * Bind the pattern's background loader. The same loader serves prewarm, keep-warm,
     * {@code zeta.refresh(key)} and peer {@code REFRESH}, and receives the business key verbatim.
     *
     * <p>Because {@link CacheLoader} is a {@link FunctionalInterface}, plain lambdas
     * ({@code key -> repo.load(key)}), method references and full loaders declaring
     * {@code isCacheable} or {@code reload} all bind here.
     *
     * <p>Optional: omit when an ancestor prefix, a fallback loader, or
     * {@code @ZetaCached(warmPattern = ...)} supplies the loader.
     *
     * @param loader the background loader (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code loader} is {@code null}
     * @throws IllegalStateException when a loader is already set on this builder
     */
    KeyRegistration loader(CacheLoader<String, ?> loader);

    /**
     * Publish the declaration to the registry. Every builder must be published exactly once; an
     * unpublished builder fails startup.
     *
     * @throws IllegalStateException when the builder declares no loader, no trigger and no TTL, or
     *                               when it was already published
     */
    void register();
  }
}
