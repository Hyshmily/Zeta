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

import io.github.hyshmily.zeta.cache.cachesupport.policy.InvalidatePolicy;
import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Repeatable;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares "this call makes that key wrong" — the declarative form of
 * {@link io.github.hyshmily.zeta.Zeta#invalidate(String, InvalidatePolicy)},
 * {@link io.github.hyshmily.zeta.Zeta#invalidateAll(java.util.Collection, InvalidatePolicy)}, or
 * {@link io.github.hyshmily.zeta.Zeta#clearPrefix(String, InvalidatePolicy)}.
 *
 * <p>
 * Nothing is stored and nothing is loaded: the entry is removed locally
 * and/or broadcast to peers according to {@link #scope()} — both by default.
 * Peer convergence is best-effort and bounded by TTL, not by latency.
 *
 * <p>
 * <b>Exactly one target.</b> A declaration removes one key ({@link #key()}), a batch of keys from
 * an array or {@code Iterable} ({@link #keys()}), or every key under a prefix ({@link #prefix()}).
 * The three are strictly mutually exclusive — mapping to {@code invalidate}, {@code invalidateAll},
 * and {@code clearPrefix} — and a declaration that names none or more than one fails startup:
 * "remove nothing" is never what an author meant, and letting it pass would leave a permanently
 * stale entry behind a declaration that looks correct.
 *
 * <p>
 * <b>Key or prefix, never both.</b> A key is one entry's exact text ({@code "'users:' + #id"}), and
 * a prefix is the family it belongs to ({@code "'users:'"}). The prefix form is the annotation's
 * spelling of {@code clearPrefix}: it sweeps every key of the family, which is why it cannot also
 * name one key. A prefix that stops short of a separator sweeps more than the author may expect —
 * {@code "user"} collects {@code users:1} as well — so a family prefix should end with one.
 *
 * <p>
 * <b>Ordering.</b> By default the removal runs after the body returns, so a
 * body that throws leaves the cache untouched; with the default advice ordering
 * the transaction has already committed by then, and a custom order that places
 * the transaction outside makes the facade defer the removal to after-commit.
 * {@link #beforeInvocation()} flips that for the wedge case — a body that must
 * observe an empty cache — and then the removal also bypasses the transaction's
 * after-commit deferral, because "before the body" and "after commit" cannot
 * both hold.
 *
 * <p>
 * <b>{@code #result}.</b> The default (after-the-body) form resolves its key
 * after the body returned, so the key expression may read {@code #result} — an
 * invalidation keyed by an id the body generated. A key that does not read
 * {@code #result} is resolved before the body when no condition is present, so a
 * null argument or evaluation failure surfaces before the business side effect;
 * a present condition gates key resolution and, in the after-the-body form, is
 * itself evaluated after the body.
 * {@code beforeInvocation = true}
 * resolves the key before the body runs, where {@code #result} does not exist.
 *
 * <p>
 * <b>A null result is evaluated by SpEL, not special-cased.</b> A key that
 * dereferences a null result — {@code #result.id} on a body that returned
 * {@code null} — fails at evaluation, after the body ran. A key that must
 * tolerate a nullable return writes {@code #result?.id}: safe navigation
 * yields {@code null}, and a null key is a no-op removal. A non-null result
 * whose selected property is null also yields a null key and is skipped. An
 * expression that handles null itself
 * ({@code #result != null ? #result.id : #fallbackId})
 * runs unchanged and removes its fallback key. A key that a pre-body phase
 * resolves treats a null resolution as a configuration error; a post-body key
 * (result-dependent, or resolved after a condition) treats a null as a no-op.
 *
 * <p>
 * <b>Repeatable.</b> A method may declare several invalidations, each with its
 * own target and policy — a write that must drop both an id key and a
 * secondary index key. Removals are independent, so their execution order is
 * not a contract; two unrelated views must still declare the same list in the
 * same order to be recognized as one declaration. A read verb ({@link ZetaCached}) may not share
 * the method with an invalidation; a {@link ZetaPut} may.
 *
 * <p>
 * <b>One read or write verb per method</b> — see {@link ZetaCached}.
 *
 * <pre>{@code
 * @ZetaInvalidate(key = "'users:' + #id")
 * void rename(String id, String name) {
 *   repository.rename(id, name);
 * }
 *
 * @ZetaInvalidate(prefix = "'users:'")
 * void importAll(List<User> users) {
 *   repository.insertAll(users);
 * }
 *
 * @ZetaInvalidate(key = "'users:' + #id")
 * @ZetaInvalidate(keys = "#emailKeys")
 * void delete(String id, List<String> emailKeys) {
 *   repository.delete(id);
 * }
 *
 * @ZetaInvalidate(
 *   key = "'orders:' + #result.id",
 *   condition = "#result != null && #result.cancelled()",
 *   scope = InvalidatePolicy.Scope.BOTH
 * )
 * Order cancelOrder(Long orderId) {
 *   return repository.cancel(orderId);
 * }
 *
 * @ZetaInvalidate(key = "'config:' + #key", beforeInvocation = true)
 * void reloadConfig(String key) {
 *   repository.refresh(key);
 * }
 * }</pre>
 */
@Target({ ElementType.METHOD, ElementType.ANNOTATION_TYPE })
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Repeatable(ZetaInvalidates.class)
public @interface ZetaInvalidate {
  /**
   * SpEL expression resolving the key to remove. The arguments are
   * bound as {@code #p0}/{@code #a0} and by parameter name; {@code #root.*} is
   * always bound, and {@code #result} is bound for the default
   * after-the-body form (never for {@link #beforeInvocation()}). A key that
   * does not read {@code #result} is resolved before the body when no
   * {@link #condition()} is present, so a null argument fails before the side
   * effect; a present condition gates key resolution and, in the after-the-body
   * form, is itself evaluated after the body. Once a condition defers resolution
   * past the body, a null key is a no-op removal rather than a pre-body failure.
   *
   * <p>Empty means "this declaration does not target one key", which is legal only when
   * {@link #keys()} or {@link #prefix()} is declared instead ({@code key}, {@code keys}, and
   * {@code prefix} are strictly mutually exclusive). A blank resolved key is a configuration error,
   * exactly as on {@link ZetaCached#key()}.
   *
   * @return the key expression, or empty when the declaration targets {@link #keys()} or
   *         {@link #prefix()}
   */
  String key() default "";

  /**
   * SpEL expression resolving the keys to remove — the declarative form of
   * {@link io.github.hyshmily.zeta.Zeta#invalidateAll(java.util.Collection, InvalidatePolicy)}.
   *
   * <p>The expression is evaluated in the same phase as {@link #key()} and may read {@code #result}
   * under the same rules. It must resolve to an array or an {@link Iterable}; every non-null
   * element is converted to one key and removed in one engine batch call. An empty collection is a
   * no-op; more than 1024 distinct keys fails the call instead of building an unbounded key list. A
   * top-level {@code null} fails when resolved before the body and is a no-op when resolved after
   * it.
   *
   * <p>{@link #key()}, {@code keys}, and {@link #prefix()} are strictly mutually exclusive (mapping
   * respectively to {@code invalidate}, {@code invalidateAll}, and {@code clearPrefix}).
   *
   * @return the keys expression, or empty when the declaration targets {@link #key()} or
   *         {@link #prefix()}
   */
  String keys() default "";

  /**
   * SpEL expression resolving the prefix whose whole family is removed — the declarative form of
   * {@link io.github.hyshmily.zeta.Zeta#clearPrefix(String, InvalidatePolicy)}.
   *
   * <p>The expression is evaluated in the same phase as a key of the same declaration and may read
   * {@code #result} under the same rules. {@link #key()}, {@link #keys()}, and {@code prefix} are
   * strictly mutually exclusive.
   *
   * <p><b>Overlapping prefixes.</b> A flat key space has no delimiter discipline, so
   * {@code "'users:'"} also collects {@code users:vip:1} — which is what makes one clear of a wide
   * family safe. The reverse does not hold: clearing {@code "'users:vip:'"} leaves the rest of the
   * users family alone.
   *
   * @return the prefix expression, or empty when the declaration targets {@link #key()} or
   *         {@link #keys()}
   */
  String prefix() default "";

  /**
   * SpEL expression deciding whether this removal runs, evaluated in the same
   * phase as the removal it guards: before the body when
   * {@link #beforeInvocation()} is {@code true}, after it otherwise. A
   * {@code false} result skips the removal; the body still runs. With the
   * default after-the-body form, {@code #result} is available and refers to the
   * unwrapped returned value; a pre-invocation condition must not read it.
   *
   * <p>
   * A malformed expression fails startup. At evaluation time a {@code null} result is treated as
   * {@code false}, any other result is coerced to a Boolean, and a throwing expression propagates
   * to the caller: a broken guard never silently skips a removal the caller meant to run.
   *
   * @return the removal condition, or empty for "always remove"
   */
  String condition() default "";

  /**
   * Whether the removal runs before the body instead of after it. A
   * pre-invocation removal resolves its key, prefix and condition before the body runs,
   * so none of them may depend on {@code #result}; declaring one is rejected at
   * resolution.
   *
   * @return {@code true} to invalidate before invoking the method
   */
  boolean beforeInvocation() default false;

  /**
   * Where the invalidation applies: {@link InvalidatePolicy.Scope#BOTH}
   * (default) removes locally and notifies peers, {@code LOCAL} keeps the
   * message channel quiet, {@code REMOTE} notifies peers and keeps this
   * instance's entry.
   *
   * @return the invalidation scope
   */
  InvalidatePolicy.Scope scope() default InvalidatePolicy.Scope.BOTH;
}
