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
package io.github.hyshmily.zeta.annotation;

import io.github.hyshmily.zeta.cache.cachesupport.policy.StalePolicy;
import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares a read-through cache on the annotated method — the declarative form
 * of
 * {@link io.github.hyshmily.zeta.Zeta#get(String, io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader,
 * io.github.hyshmily.zeta.cache.cachesupport.policy.GetPolicy)}.
 *
 * <p>
 * <b>The method body is the loader.</b> A hit returns the cached value and
 * never runs the body; a miss runs the body once and stores the result in L1 under the key
 * {@link #key()} produced. Because the body is handed to the
 * engine as a real loader, a soft-expired entry is served stale while one
 * background refresh runs behind the caller (design decisions: annotation
 * reads) and concurrent same-key misses merge through SingleFlight.
 *
 * <p>
 * <b>The key is the caller's string, and it must be written out.</b> There is no namespace and no
 * implicit default key: a method whose key expression is absent fails startup, and the expression's
 * result is the literal cache key — {@code "'users:' + #id"} addresses {@code users:42}. Nothing is
 * prefixed, encoded or decoded, so the same text reaches the cache, a {@code CacheLoader}, a
 * {@code SyncEvent} and a Worker rule. The prefix is the author's to write, which is also what makes
 * a plain {@code "users:42"} a legal programmatic key for the same entry.
 *
 * <pre>{@code
 * @ZetaCached(key = "'users:' + #id", warmPattern = "users:*")
 * User findUser(Long id) {
 *   return repository.load(id);
 * }
 *
 * @ZetaCached(
 *   key = "'quotes:' + #symbol",
 *   condition = "#symbol != null && !#symbol.isBlank()",
 *   unless = "#result.stale()",
 *   softTtl = "1000",
 *   hardTtl = "5000",
 *   stalePolicy = StalePolicy.SOFT_REFRESH
 * )
 * Quote quote(String symbol) {
 *   return feed.snapshot(symbol);
 * }
 *
 * @ZetaCached(key = "'home_banner'", warmPattern = "home_banner", hardTtl = "${app.cache.banner-ttl-ms:60000}")
 * Optional<Banner> homeBanner() {
 *   return bannerRepository.findCurrent();
 * }
 * }</pre>
 *
 * <p>
 * <b>Contract.</b>
 * <ul>
 * <li>{@code null} is never stored: a {@code null} result or an empty
 * {@code Optional} writes no entry and the next read re-invokes the body.</li>
 * <li>A body exception propagates to the caller unchanged and stores nothing.
 * Zeta does not convert a business failure into a value.</li>
 * <li>A background refresh cannot resume the interceptor chain
 * ({@code MethodInvocation.proceed()} is single-shot), so it invokes the
 * target method reflectively — normally <b>without</b> the transaction
 * interceptor and without method security. That is true even when the refresh
 * executor runs the task on the calling thread. When only a proxy can invoke
 * the annotated view (a repository or scoped-proxy fallback), the reflective
 * call necessarily proceeds through the remaining advice chain; this cache
 * advice is bypassed for that one call so the stale entry cannot be served,
 * but a transaction advice outside it may run. A method whose body depends on
 * request-scoped state must therefore not be given a soft TTL. A refresh
 * failure reaches the engine's failure path (WARN plus a closed retry window),
 * so a failing source is not re-run on every stale read.</li>
 * <li>Configuration is validated when the bean is proxied: a blank or absent key expression, a
 * conflicting verb, two views declaring the same read/write verb with different attributes, a
 * {@code void}/{@code Void} return, an unparsable expression, an unknown SpEL
 * variable (when the method's parameter names are discoverable), an
 * out-of-range {@code #pN}/{@code #aN}, a digits-only TTL literal outside the
 * {@code long} range, a constant TTL expression that evaluates negative, an invocation-dependent
 * {@code hardTtl}/{@code softTtl} expression on a read, or a pre-body
 * {@code #result} fails startup, not the first
 * call. Every candidate method of the bean is checked on the first pointcut
 * question, including through a JDK proxy.</li>
 * <li>{@code #pN}/{@code #aN} always address parameter {@code N}: the
 * positional aliases are written after the discovered names, so a parameter
 * that happens to be named {@code p1} cannot move {@code #p1} to another slot.
 * {@code #root}, {@code #this} and {@code #result} are bound ahead of the
 * parameter table, so a parameter with one of those names is legal, is omitted
 * from the table, and the reserved name never resolves to it.</li>
 * </ul>
 *
 * <p>
 * <b>One verb family per method.</b> A method carries {@code @ZetaCached} alone, a
 * {@link ZetaPut} (optionally with {@link ZetaInvalidate} declarations), or
 * {@code @ZetaInvalidate} alone. A read never shares a method with a write or a removal, and a
 * write never shares one with a removal-only view; any other combination is rejected at method
 * resolution. A composed annotation that meta-annotates one of the verbs is discovered with its
 * {@code @AliasFor} overrides.
 *
 * <p>
 * <b>Warming is declared, never inferred.</b> A key expression has no pattern the layer could
 * derive on its own, so a method that should also be its family's background loader says so
 * explicitly with {@link #warmPattern()}; a method without one takes no part in prewarming or
 * renewal, and its triggers and renewal window belong to
 * {@link io.github.hyshmily.zeta.policy.ZetaWarmConfigurer} and {@code zeta.local.warm.overrides}.
 * The annotation's own {@link #hardTtl()}/{@link #softTtl()} are a static lifetime declaration: they
 * apply to the entry a call creates, and when the method declares {@code warmPattern} they are also
 * registered as that pattern's TTL contract so prewarm, refresh and renewal share the same
 * lifetime. Per-invocation TTL belongs to {@link ZetaPut}, not to a read.
 *
 * <p>
 * <b>{@code Optional} contracts.</b> A method returning {@code Optional<T>}
 * stores the unwrapped {@code T}, so a raw and an optional read of the same
 * domain value share one entry; a hit is rewrapped as {@code Optional.of(value)}.
 * {@code Optional.empty()} is a null result and is never stored.
 */
@Target({ ElementType.METHOD, ElementType.ANNOTATION_TYPE })
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface ZetaCached {
  /**
   * SpEL expression resolving the cache key, evaluated once per call with the
   * method arguments bound as {@code #p0}/{@code #a0} and by parameter name
   * ({@code #id}) — discovered from the method that declares the verb
   * annotation, falling back to the most-specific method when the declaring view
   * has no parameter metadata, so an interface method without metadata still
   * binds by name.
   * {@code #root.methodName}, {@code #root.target},
   * {@code #root.targetClass} and {@code #root.args}
   * are available. {@code #result} is not: the key is resolved before the body
   * runs.
   *
   * <p><b>Mandatory, with no default.</b> There is no namespace to fall back on and no canonical
   * argument encoding to invent, so an absent expression has no meaning: two methods whose bare
   * {@code find(Long id)} were folded into one key would collide and fail on a
   * {@code ClassCastException} at read time. Declaring the attribute without a default makes that a
   * compile error instead of a wrong entry.
   *
   * <p><b>The result is the key text.</b> A {@code String} result is used as written. Any other
   * non-null value is converted with {@link String#valueOf(Object)}, so {@code key = "#id"} on a
   * {@code Long} addresses {@code "42"} — and nothing else: no type tag, no length prefix, so
   * {@code 42L} and {@code Integer.valueOf(42)} address the same entry. A container result (an
   * array, a {@code Collection} or a {@code Map}) is rejected rather than stringified into an
   * identity hash, because {@code [I@1a2b3c} is never a key anyone meant. A blank result, and a
   * {@code null} one, fail the call.
   *
   * <p>A context-free expression is folded to a constant key at resolution; a constant
   * {@code null} or blank key fails startup instead of failing every call.
   *
   * @return the key expression
   */
  String key();

  /**
   * SpEL expression deciding whether this call enters the cache at all,
   * evaluated before the key and before the body. A {@code false} result runs
   * the body directly: no L1 lookup, no loader and no key resolution. This is
   * the supported way to skip a cache for a nullable key argument —
   * {@code condition = "#id != null"} — without making the key expression accept a null argument.
   *
   * <p>
   * {@code #result} is not available: the expression runs before the body. A
   * malformed expression fails startup. At evaluation time a {@code null} result is treated as
   * {@code false}, any other result is coerced to a Boolean, and a throwing expression propagates
   * to the caller: a broken admission guard never silently admits a call the caller meant to bypass.
   *
   * @return the entry condition, or empty for "always enter the cache"
   */
  String condition() default "";

  /**
   * SpEL expression deciding whether this result is stored, evaluated at most
   * once per load with {@code #result} bound to the unwrapped domain value.
   * {@code true} serves the value but writes no entry — the {@code unless}
   * contract of Spring's {@code @Cacheable}, without requiring Spring Cache.
   *
   * <p>
   * A malformed expression fails startup. At evaluation time a {@code null} result does not veto,
   * any other result is coerced to a Boolean, and a throwing expression propagates to the caller
   * instead of silently storing a value the veto was meant to reject.
   *
   * @return the store veto expression, or empty for "always store"
   */
  String unless() default "";

  /**
   * Hard TTL declaration: the absolute lifetime of the entry this method creates.
   *
   * <p><b>Static only.</b> The declaration is resolved once at startup: a value that depends on
   * the invocation (a parameter, {@code #root}, a Spring bean) is rejected when the bean is proxied,
   * because a read never decides an entry's lifetime per call — use {@link ZetaPut} for a dynamic
   * TTL. A method that declares {@code warmPattern} registers this lifetime as the pattern's TTL
   * contract as well, so prewarm, refresh and renewal store under the same window.
   *
   * <p>Accepted forms (surrounding whitespace is trimmed):
   * <ul>
   * <li>Empty/blank or {@code "0"}: inherits the key's pattern TTL contract, or {@code zeta.local.hard-ttl-ms}
   * when no pattern declares one.</li>
   * <li>Human-readable durations: {@code "500ms"}, {@code "30s"}, {@code "5m"}, {@code "1h"},
   * {@code "7d"} (case-insensitive suffixes {@code ms}, {@code s}, {@code m}, {@code h}, {@code d})
   * and ISO-8601 durations ({@code "PT5M"}, {@code "P7D"} via {@link java.time.Duration#parse}).
   * Non-positive ({@code <= 0}) or overflowing durations fail with
   * {@link IllegalArgumentException}.</li>
   * <li>{@code "permanent"} (case-insensitive, {@code hardTtl} only) or {@link Long#MAX_VALUE}: the
   * entry never expires.</li>
   * <li>Integer milliseconds (optionally signed): positive values up to the encodable ceiling
   * {@code 2147483647000} ms. A hard TTL cannot be switched off, so {@code "-1"} and {@code "off"}
   * are rejected; other negative numbers and digits-only literals outside {@code long} fail
   * startup.</li>
   * <li>{@code ${...}} placeholders (for example {@code "${app.cache.ttl:5m}"}): resolved to text
   * before literal/duration parsing and never compiled as SpEL.</li>
   * <li>Context-free SpEL expressions (for example
   * {@code "T(java.time.Duration).ofMinutes(5)"}): evaluated once at startup; an expression may
   * return a {@link java.time.Duration} (at least 1ms and fitting in {@code long} millis), a
   * {@link Number} (exact integral milliseconds), or a {@link String} parsed under the same
   * literal/keyword/duration rules. Expressions that read invocation state are rejected at startup.</li>
   * </ul>
   *
   * @return the hard TTL literal, duration, placeholder, or static expression
   */
  String hardTtl() default "";

  /**
   * Soft TTL declaration — how long the entry is served without revalidation before a background
   * refresh is armed.
   *
   * <p>Supports the same static forms and evaluation rules as {@link #hardTtl()}: human-readable
   * durations ({@code "500ms"}, {@code "30s"}, {@code "5m"}, {@code "1h"}, {@code "7d"}), ISO-8601
   * durations ({@code "PT5M"}), integer milliseconds, {@code ${...}} placeholders, and context-free
   * SpEL expressions returning {@link java.time.Duration}, {@link Number}, or a duration/keyword
   * {@link String}. Expressions that read invocation state are rejected at startup.
   *
   * <p>Keyword rules specific to {@code softTtl}: {@code "off"} (case-insensitive, {@code softTtl}
   * only) and {@code "-1"} disable the soft window outright (no warming path resurrects it),
   * {@code ""} or {@code "0"} inherits the key's pattern TTL contract (or
   * {@code zeta.local.soft-ttl-ms} when none declares one), positive durations extend up to
   * {@code 2147483647000} ms, and {@code "permanent"} is rejected on {@code softTtl}.
   *
   * @return the soft TTL literal, duration, placeholder, or static expression
   */
  String softTtl() default "";

  /**
   * Whether this access is reported to the Worker for hot-key detection. {@code false} keeps the
   * read out of the reporting pipeline while leaving L1 behaviour untouched — the form for a
   * low-frequency admin or health view whose hits would only add noise to the frequency signal.
   *
   * <p>The access is still counted locally: {@link io.github.hyshmily.zeta.Zeta.TagMode} separates
   * the two, and this attribute drives the report half only.
   *
   * @return whether reads of this method feed the Worker detection plane
   */
  boolean report() default true;

  /**
   * The key pattern this read method background-loads for its family, or empty when this method is
   * not a loader.
   *
   * <p><b>One declaration, and it must be invertible.</b> Supports {@code ${...}} placeholders. A
   * background load holds a key and nothing else, so the method has to accept an argument the key's
   * own text reproduces:
   * <ul>
   * <li>A prefix pattern ({@code "users:*"}) requires exactly one non-varargs parameter of a
   * reversible scalar type ({@code String}, any primitive or wrapper, {@code BigInteger},
   * {@code BigDecimal}, {@code UUID}, {@code LocalDate}, {@code LocalTime}, {@code LocalDateTime},
   * {@code Instant}, {@code Duration}, or an enum whose {@code toString()} equals {@code name()}),
   * and the key expression must evaluate to {@code patternLiteral + arg} without referencing
   * {@code #root} or Spring beans ({@code @beanName}).</li>
   * <li>An exact pattern ({@code "home_banner"}) requires a zero-argument method and a key equal to
   * the pattern without referencing {@code #root} or Spring beans.</li>
   * </ul>
   * Every other shape (including bare {@code "*"} or middle wildcards such as
   * {@code "users:*:profile"}) fails startup, because the loader would otherwise invoke the method
   * with a value no caller ever passed — bind complex loaders through
   * {@link io.github.hyshmily.zeta.policy.ZetaWarmConfigurer} instead.
   *
   * <p><b>What the load cannot honor.</b> It runs on the unwrapped target, so transaction or
   * method-security advice on the method is not part of it; the plan therefore refuses a
   * {@link #condition()} and an {@link #unless()} that reads invocation arguments or {@code #root}
   * ({@code #result} and {@code @beanName} are allowed in {@code unless}). A method whose body
   * depends on caller-scoped advice must bind its loader programmatically.
   *
   * <p><b>One loader per pattern.</b> Two read methods may not name the same pattern: the second
   * would make which value a broadcast warms depend on declaration order.
   *
   * @return the pattern this method warms, or empty when it warms nothing
   */
  String warmPattern() default "";

  /**
   * What to do when the entry is soft-expired (stale). Defaults to
   * {@link StalePolicy#SOFT_REFRESH}: serve the stale value and arm exactly one background refresh.
   * {@link StalePolicy#REVALIDATE} blocks the caller and reloads instead; {@link StalePolicy#RETURN}
   * serves the stale value and never refreshes.
   *
   * <p>{@code REVALIDATE} requires a soft window: a method whose {@code softTtl} is a constant
   * {@code "-1"} or {@code "off"} has none, so the combination fails startup rather than silently
   * degrading to {@code RETURN}. A {@code softTtl} that only resolves at call time cannot be judged
   * here; the engine then keeps the declaration and applies the disabled-window rule at runtime.
   *
   * @return the stale-entry policy for this read
   */
  StalePolicy stalePolicy() default StalePolicy.SOFT_REFRESH;
}
