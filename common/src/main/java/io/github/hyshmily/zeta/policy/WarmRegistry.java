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
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Supplier;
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
 * <p><b>The loader receives the business key verbatim (or its suffix).</b> A
 * {@link KeyRegistration#loader(CacheLoader)} bound to {@code "users:*"} is handed {@code "users:42"}
 * exactly as written, with no envelope or decoding layer; use
 * {@link KeyRegistration#suffixLoader(CacheLoader)} on a prefix pattern when the loader only needs
 * the suffix after the prefix ({@code "42"}). Every declaration runs inside
 * {@link #pattern(String, Consumer)} and publishes automatically when the lambda returns.
 *
 * <pre>{@code
 * registry.pattern("users:*", rule -> rule
 *   .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1)) // hard=5m, soft=1m
 *   .warm(HeatTrigger.ANY)
 *   .suffixLoader(userId -> userRepo.findById(userId)));
 *
 * registry.pattern("users:vip:*", rule -> rule
 *   .ttl(Duration.ofMinutes(30), null)); // hard=30m, soft disabled; inherits loader & triggers
 *
 * registry.pattern("home_banner", rule -> rule
 *   .ttlPermanent(Duration.ofSeconds(30))
 *   .prewarm(HeatTrigger.CLUSTER)
 *   .keepWarm(HeatTrigger.LOCAL)
 *   .loader(CacheLoader.supplying(bannerRepo::load, Banner::isPublished)));
 *
 * registry.fallbackLoader(key -> genericRepo.load(key));
 * }</pre>
 */
public interface WarmRegistry {
  /**
   * Declare one key pattern. The {@code spec} callback configures a scoped {@link KeyRegistration}
   * builder that publishes automatically when {@code spec} returns normally and seals immediately
   * afterwards.
   *
   * @param pattern {@code "users:*"} for a prefix family, or an exact business key
   * @param spec    configures the pattern's triggers, TTL contract, and/or loader (never {@code null})
   * @throws NullPointerException     when {@code spec} is {@code null}
   * @throws IllegalArgumentException when {@code pattern} is blank, a bare {@code "*"}, or carries
   *                                  a {@code '*'} anywhere but its last character
   * @throws IllegalStateException    when {@code spec} declares no loader, no trigger and no TTL
   */
  void pattern(String pattern, Consumer<KeyRegistration> spec);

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
   * Scoped builder for one pattern's triggers, pattern TTL contract and optional background
   * loader. Setters may be chained in any order inside {@link #pattern(String, Consumer)} and are
   * sealed once the callback returns.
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
     * Declare the pattern's static hard lifetime for implicit fills (read-through misses, prewarm,
     * absent refresh and cold peer {@code REFRESH}), leaving the soft window to
     * {@code zeta.local.soft-ttl-ms}.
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
     * Declare the pattern's static hard lifetime and soft window for implicit fills.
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
     * Declare the pattern's implicit-fill entries permanent (no hard expiry), leaving the soft
     * window to {@code zeta.local.soft-ttl-ms}.
     *
     * @return this builder
     * @throws IllegalStateException when a TTL is already declared on this builder
     */
    KeyRegistration ttlPermanent();

    /**
     * Declare the pattern's implicit-fill entries permanent (no hard expiry), with an explicit soft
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
     * @throws IllegalStateException when a loader is already set on this builder or its scope is
     *                               closed
     */
    KeyRegistration loader(CacheLoader<String, ?> loader);

    /**
     * Bind a key-free background loader (such as a singleton or method reference), equivalent to
     * {@code loader(CacheLoader.supplying(loader))}.
     *
     * @param loader the background supplier (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code loader} is {@code null}
     * @throws IllegalStateException when a loader is already set on this builder or its scope is
     *                               closed
     */
    default KeyRegistration loader(Supplier<?> loader) {
      return loader(CacheLoader.supplying(Objects.requireNonNull(loader, "loader")));
    }

    /**
     * Bind a suffix-scoped background loader on a prefix pattern ({@code "users:*"}). The
     * pattern's literal prefix (e.g. {@code "users:"}) is stripped before invoking {@code load},
     * {@code reload}, and {@code isCacheable}.
     *
     * @param loader the background loader receiving the key suffix (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code loader} is {@code null}
     * @throws IllegalStateException when this pattern is an exact key, a loader is already set on
     *                               this builder, or its scope is closed
     */
    KeyRegistration suffixLoader(CacheLoader<String, ?> loader);
  }
}
