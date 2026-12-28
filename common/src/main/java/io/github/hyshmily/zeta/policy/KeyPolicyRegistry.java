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

import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Startup-only pattern registry handed to
 * {@link ZetaKeyPolicyConfigurer#configure(KeyPolicyRegistry)}.
 *
 * <p>Governs pattern {@link Ttl} contracts (used by implicit fills and omitted-TTL {@code put}s),
 * background single/batch loaders, circuit-breaker sharding, and prewarm/keep-warm triggers.
 *
 * <p><b>One identity, one syntax.</b> A declaration names a {@link KeyPattern}: {@code "users:*"}
 * for a prefix family, or {@code "home_banner"} for one exact business key. The same string an
 * operator writes under {@code zeta.warm.overrides} is what a configurer passes here, so code and
 * YAML spell one rule one way and startup freeze merges them.
 *
 * <p><b>Longest-prefix inheritance.</b> A key resolves by <b>exact pattern, then longest matching
 * prefix, then the global default</b>. Inside one pattern the dimensions resolve by <b>YAML
 * override, then programmatic registration, then the nearest wider prefix, then the global
 * default</b>. A narrower pattern (e.g. {@code "users:vip:*"} or exact {@code "users:admin"})
 * inherits any undeclared loader, TTL side or trigger from its nearest wider prefix
 * ({@code "users:*"}), and falls back to global {@code zeta.*} defaults otherwise — so an
 * operator's emergency {@code "users:vip:*": prewarm: OFF} keeps the value path and lifetime the
 * wider rule declared. Inheritance is expanded once, at freeze, so the runtime path is one exact
 * lookup, one {@code startsWith} scan in longest-first order, or the default.
 *
 * <p><b>One owner per dimension.</b> A pattern declares a dimension once: two loaders, or two
 * different static TTL declarations, for one pattern are a second owner rather than a merge and
 * are refused. Repeated identical trigger or TTL declarations are idempotent; a second loader
 * registration for the same pattern is refused. The loader and the TTL belong to the programmatic
 * registration: a YAML override carries neither, and the two triggers additionally accept the
 * override.
 *
 * <p><b>The loader receives the business key verbatim (or its suffix).</b> A
 * {@link KeyRegistration#loader(CacheLoader)} bound to {@code "users:*"} is handed {@code "users:42"}
 * exactly as written, with no envelope or decoding layer; use
 * {@link KeyRegistration#suffixLoader(CacheLoader)} on a prefix pattern when the loader only needs
 * the suffix after the prefix ({@code "42"}). Every declaration runs inside
 * {@link #pattern(String, Consumer)} and publishes automatically when the lambda returns.
 *
 * <p><b>Failure modes.</b> Every refusal is an {@link IllegalArgumentException} or
 * {@link IllegalStateException} at startup, so a mistyped pattern or a half-declared rule fails the
 * context instead of producing a rule that never fires. Freeze validation additionally rejects an
 * active trigger with no resolvable loader and a YAML override naming a pattern nothing declares
 * and no prefix covers.
 *
 * <pre>{@code
 * registry.pattern("users:*", rule -> rule
 *   .ttl(Duration.ofMinutes(5), Duration.ofMinutes(1)) // hard=5m, soft=1m
 *   .warm(HeatTrigger.ANY)
 *   .suffixLoader(userId -> userRepo.findById(userId)));
 *
 * registry.pattern("users:vip:*", rule -> rule
 *   .hardTtl(Duration.ofMinutes(30))
 *   .disableSoftTtl()); // hard=30m, soft disabled; inherits loader & triggers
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
public interface KeyPolicyRegistry {
  /**
   * Declares one key pattern ({@code "users:*"} or an exact business key). The scoped
   * {@link KeyRegistration} seals and publishes automatically when {@code spec} returns; a
   * declaration that names no loader, no trigger and no TTL is rejected, as is a second
   * declaration of the same dimension on the same pattern.
   *
   * @param pattern {@code "users:*"} for a prefix family, or an exact business key
   * @param spec    configures the pattern's triggers, TTL contract, and/or loader (never {@code null})
   * @throws NullPointerException     when {@code spec} is {@code null}
   * @throws IllegalArgumentException when {@code pattern} is blank, a bare {@code "*"}, or carries
   *                                  a {@code '*'} anywhere but its last character
   * @throws IllegalStateException    when {@code spec} declares no loader, no trigger and no TTL,
   *                                  or re-declares a dimension already set on this pattern
   */
  void pattern(String pattern, Consumer<KeyRegistration> spec);

  /**
   * Registers the deployment-wide fallback single-key loader for keys no pattern (or ancestor
   * prefix) provides a loader for. At most one fallback loader may be registered; a second call
   * fails startup.
   *
   * <p>Because {@link CacheLoader} is a {@link FunctionalInterface}, plain lambdas, method
   * references and full loaders carrying {@code isCacheable} / {@code reload} all bind through this
   * single method.
   *
   * @param loader the fallback loader (never {@code null})
   * @throws NullPointerException  when {@code loader} is {@code null}
   * @throws IllegalStateException when a fallback loader is already registered
   */
  void fallbackLoader(CacheLoader<?> loader);

  /**
   * Registers the deployment-wide fallback batch loader for keys no pattern (or ancestor prefix)
   * provides a loader for. At most one fallback batch loader may be registered; a second call
   * fails startup.
   *
   * <p>When no single-key {@link #fallbackLoader(CacheLoader)} is registered, single-key operations
   * adapt this batch loader automatically, so one fallback is enough for both read shapes.
   *
   * @param loader the fallback batch loader (never {@code null})
   * @throws NullPointerException  when {@code loader} is {@code null}
   * @throws IllegalStateException when a fallback batch loader is already registered
   */
  void fallbackBatchLoader(BatchCacheLoader<?> loader);

  /**
   * Scoped builder for one pattern's triggers, pattern TTL contract and optional background
   * loaders. Setters may be chained in any order inside {@link #pattern(String, Consumer)} and are
   * sealed once the callback returns; calling a setter after the scope is closed throws
   * {@link IllegalStateException}.
   */
  interface KeyRegistration {
    /**
     * Sets the code-side default prewarm trigger (loads a missing entry when the heat signal
     * fires). A YAML override under {@code zeta.warm.overrides} still wins at resolution time.
     *
     * @param trigger the prewarm trigger (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code trigger} is {@code null}
     * @throws IllegalStateException when a prewarm trigger is already set on this builder, or its
     *                               scope is closed
     */
    KeyRegistration prewarm(HeatTrigger trigger);

    /**
     * Sets the code-side default keep-warm trigger (renews a resident entry before expiry when the
     * heat signal fires). A YAML override under {@code zeta.warm.overrides} still wins at
     * resolution time.
     *
     * @param trigger the keep-warm trigger (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code trigger} is {@code null}
     * @throws IllegalStateException when a keep-warm trigger is already set on this builder, or its
     *                               scope is closed
     */
    KeyRegistration keepWarm(HeatTrigger trigger);

    /**
     * Sets both {@link #prewarm(HeatTrigger)} and {@link #keepWarm(HeatTrigger)} to
     * {@code trigger}.
     *
     * @param trigger the trigger for both dimensions (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code trigger} is {@code null}
     * @throws IllegalStateException when either trigger is already set on this builder, or its
     *                               scope is closed
     */
    default KeyRegistration warm(HeatTrigger trigger) {
      return prewarm(trigger).keepWarm(trigger);
    }

    /**
     * Turns both prewarm and keep-warm triggers off while keeping loaders and TTL declarations.
     * The explicit opt-out for a pattern that would otherwise inherit an active trigger from a
     * wider prefix or the global default.
     *
     * @return this builder
     * @throws IllegalStateException when either trigger is already set on this builder, or its
     *                               scope is closed
     */
    default KeyRegistration disableWarm() {
      return prewarm(HeatTrigger.OFF).keepWarm(HeatTrigger.OFF);
    }

    /**
     * Declares the complete hard and soft lifetime baseline from {@code ttl} ({@code !hasSoftTtl()}
     * disables soft instead of inheriting it). Hard and soft are both owned by this call, so
     * combining it with {@link #hardTtl(Duration)}, {@link #hardTtlPermanent()},
     * {@link #softTtl(Duration)}, or {@link #disableSoftTtl()} on the same builder is rejected.
     *
     * @param ttl the resolved lifetime baseline (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code ttl} is {@code null}
     * @throws IllegalStateException when the hard or soft TTL is already declared on this builder,
     *                               or its scope is closed
     */
    KeyRegistration ttl(Ttl ttl);

    /**
     * Declares the complete lifetime baseline with an explicit hard TTL and soft expiry disabled,
     * equivalent to {@code ttl(Ttl.of(hardTtl))}. Unlike {@link #hardTtl(Duration)}, this disables
     * the soft window rather than inheriting it from a wider prefix.
     *
     * @param hardTtl the pattern's hard lifetime, at least 1 millisecond
     * @return this builder
     * @throws NullPointerException     when {@code hardTtl} is {@code null}
     * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond, not
     *                                  representable as a {@code long} millisecond count, or above
     *                                  the packed maximum
     * @throws IllegalStateException    when the hard or soft TTL is already declared on this
     *                                  builder, or its scope is closed
     */
    default KeyRegistration ttl(Duration hardTtl) {
      return ttl(Ttl.of(hardTtl));
    }

    /**
     * Declares the complete lifetime baseline with an explicit hard TTL and an optional soft window
     * ({@code null} disables soft expiry), equivalent to {@code ttl(Ttl.of(hardTtl, softTtl))}.
     *
     * @param hardTtl the pattern's hard lifetime, at least 1 millisecond
     * @param softTtl the pattern's soft window, or {@code null} to disable it
     * @return this builder
     * @throws NullPointerException     when {@code hardTtl} is {@code null}
     * @throws IllegalArgumentException when {@code hardTtl} or a non-null {@code softTtl} is below
     *                                  1 millisecond, not representable as a {@code long}
     *                                  millisecond count, or above the packed maximum
     * @throws IllegalStateException    when the hard or soft TTL is already declared on this
     *                                  builder, or its scope is closed
     */
    default KeyRegistration ttl(Duration hardTtl, @Nullable Duration softTtl) {
      return ttl(Ttl.of(hardTtl, softTtl));
    }

    /**
     * Declares a permanent hard lifetime with soft expiry disabled, equivalent to
     * {@code ttl(Ttl.permanent())}. Unlike {@link #hardTtlPermanent()}, this disables the soft
     * window rather than inheriting it from a wider prefix.
     *
     * @return this builder
     * @throws IllegalStateException when the hard or soft TTL is already declared on this builder,
     *                               or its scope is closed
     */
    default KeyRegistration ttlPermanent() {
      return ttl(Ttl.permanent());
    }

    /**
     * Declares a permanent hard lifetime with an optional soft refresh window ({@code null}
     * disables soft expiry), equivalent to {@code ttl(Ttl.permanent(softTtl))}.
     *
     * @param softTtl the pattern's soft window, or {@code null} to disable it
     * @return this builder
     * @throws IllegalArgumentException when a non-null {@code softTtl} is below 1 millisecond, not
     *                                  representable as a {@code long} millisecond count, or above
     *                                  the packed maximum
     * @throws IllegalStateException    when the hard or soft TTL is already declared on this
     *                                  builder, or its scope is closed
     */
    default KeyRegistration ttlPermanent(@Nullable Duration softTtl) {
      return ttl(Ttl.permanent(softTtl));
    }

    /**
     * Declares only the hard lifetime, allowing the soft window to be inherited from the nearest
     * wider prefix or the global default.
     *
     * @param hardTtl the pattern's hard lifetime, at least 1 millisecond
     * @return this builder
     * @throws IllegalArgumentException when {@code hardTtl} is below 1 millisecond, not
     *                                  representable as a {@code long} millisecond count, or above
     *                                  the packed maximum
     * @throws NullPointerException     when {@code hardTtl} is {@code null}
     * @throws IllegalStateException    when the hard TTL is already declared on this builder, or
     *                                  its scope is closed
     */
    KeyRegistration hardTtl(Duration hardTtl);

    /**
     * Declares only the hard lifetime as permanent, allowing the soft window to be inherited from
     * the nearest wider prefix or the global default.
     *
     * @return this builder
     * @throws IllegalStateException when the hard TTL is already declared on this builder, or its
     *                               scope is closed
     */
    KeyRegistration hardTtlPermanent();

    /**
     * Declares only the soft window, allowing the hard lifetime to be inherited from the nearest
     * wider prefix or the global default.
     *
     * @param softTtl the pattern's soft window, at least 1 millisecond
     * @return this builder
     * @throws IllegalArgumentException when {@code softTtl} is below 1 millisecond, not
     *                                  representable as a {@code long} millisecond count, or above
     *                                  the packed maximum
     * @throws NullPointerException     when {@code softTtl} is {@code null}
     * @throws IllegalStateException    when the soft TTL is already declared on this builder, or
     *                                  its scope is closed
     */
    KeyRegistration softTtl(Duration softTtl);

    /**
     * Explicitly disables only the soft window, allowing the hard lifetime to be inherited from the
     * nearest wider prefix or the global default. The way for a narrow pattern to turn off a soft
     * window it would otherwise inherit.
     *
     * @return this builder
     * @throws IllegalStateException when the soft TTL is already declared on this builder, or its
     *                               scope is closed
     */
    KeyRegistration disableSoftTtl();

    /**
     * Binds a single-key background loader receiving the business key verbatim. The same loader
     * serves prewarm, keep-warm, {@code zeta.refresh(key)} and peer {@code REFRESH}.
     *
     * <p>Because {@link CacheLoader} is a {@link FunctionalInterface}, plain lambdas
     * ({@code key -> repo.load(key)}), method references and full loaders declaring
     * {@code isCacheable} or {@code reload} all bind here.
     *
     * <p>Optional: omit when an ancestor prefix, a fallback loader, or {@code @ZetaCached} supplies
     * the loader.
     *
     * @param loader the background loader (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code loader} is {@code null}
     * @throws IllegalStateException when a loader is already set on this builder or its scope is
     *                               closed
     */
    KeyRegistration loader(CacheLoader<?> loader);

    /**
     * Binds a key-free background supplier, equivalent to
     * {@code loader(CacheLoader.supplying(loader))}: the supplier is invoked with no argument and
     * every non-{@code null} result is admitted.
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
     * Binds a suffix-scoped background loader on a prefix pattern ({@code "users:*"}). The
     * pattern's literal prefix (e.g. {@code "users:"}) is stripped before invoking {@code load},
     * {@code reload}, and {@code isCacheable}.
     *
     * @param loader the background loader receiving the key suffix (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code loader} is {@code null}
     * @throws IllegalStateException when this pattern is an exact key, a loader is already set on
     *                               this builder, or its scope is closed
     */
    KeyRegistration suffixLoader(CacheLoader<?> loader);

    /**
     * Binds a typed suffix-scoped loader on a prefix pattern ({@code "users:*"}). The literal
     * prefix is stripped and handed to {@code parser} to recover the domain id, which is then passed
     * to {@code loader}. Malformed suffixes (where {@code parser} returns {@code null} or throws)
     * yield {@code null} without invoking {@code loader}, so one bad key never fails a read.
     *
     * @param parser converts the key suffix to a domain id, returning {@code null} for a malformed
     *               suffix
     * @param loader loads the value for a parsed id; may return {@code null}
     * @param <ID>   the domain id type
     * @return this builder
     * @throws NullPointerException  when {@code parser} or {@code loader} is {@code null}
     * @throws IllegalStateException when this pattern is an exact key, a loader is already set on
     *                               this builder, or its scope is closed
     */
    <ID> KeyRegistration suffixLoader(
      Function<String, ? extends @Nullable ID> parser,
      Function<ID, ? extends @Nullable Object> loader
    );

    /**
     * Binds a batch background loader receiving full business keys. When no single-key
     * {@link #loader(CacheLoader)} is declared on this pattern, single-key operations adapt this
     * batch loader automatically.
     *
     * @param loader the batch background loader (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code loader} is {@code null}
     * @throws IllegalStateException when a batch loader is already set on this builder or its scope
     *                               is closed
     */
    KeyRegistration batchLoader(BatchCacheLoader<?> loader);

    /**
     * Binds a suffix-scoped batch loader on a prefix pattern ({@code "users:*"}). The literal
     * prefix is stripped before delegating, and the returned map keys are re-prefixed with the full
     * business key; {@code null} or empty results are passed through as "no values".
     *
     * @param loader the batch background loader receiving key suffixes (never {@code null})
     * @return this builder
     * @throws NullPointerException  when {@code loader} is {@code null}
     * @throws IllegalStateException when this pattern is an exact key, a batch loader is already
     *                               set on this builder, or its scope is closed
     */
    KeyRegistration suffixBatchLoader(BatchCacheLoader<?> loader);

    /**
     * Binds a typed suffix-scoped batch loader on a prefix pattern ({@code "users:*"}). Malformed
     * suffixes (where {@code parser} returns {@code null} or throws) are skipped without failing
     * the batch; if none parse, {@code loader} is not called and the result is empty. Loaded ids
     * are mapped back to their original full business keys.
     *
     * @param parser converts a key suffix to a domain id, returning {@code null} for a malformed
     *               suffix
     * @param loader loads the values for one set of parsed ids; may return {@code null}
     * @param <ID>   the domain id type
     * @return this builder
     * @throws NullPointerException  when {@code parser} or {@code loader} is {@code null}
     * @throws IllegalStateException when this pattern is an exact key, a batch loader is already
     *                               set on this builder, or its scope is closed
     */
    <ID> KeyRegistration suffixBatchLoader(
      Function<String, ? extends @Nullable ID> parser,
      Function<Set<ID>, ? extends @Nullable Map<ID, ?>> loader
    );
  }
}
