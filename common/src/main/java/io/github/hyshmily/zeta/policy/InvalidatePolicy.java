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
 * Immutable invalidation options: <b>where</b> the removal applies and
 * <b>when</b> it runs. The annotation layer prebuilds one instance per plan and
 * reuses it for every invocation; the type is immutable, so sharing is safe.
 *
 * <p>One of the closed option types, matching the read side
 * ({@link GetPolicy}), the write side ({@link PutPolicy}), and the refresh side
 * ({@link RefreshPolicy}).
 *
 * <h2>Scope</h2>
 * {@link Scope#LOCAL} removes this instance's entry only; {@link Scope#REMOTE}
 * broadcasts the invalidation to peers without touching the local entry (the
 * caller already refreshed it by another route — binlog replay, bulk import,
 * an operator script); {@link Scope#BOTH} does both and is the default.
 * Broadcasts are fire-and-forget fan-out tolerated by TTL convergence, never a
 * blocking wait for peer acknowledgement (design decisions: sync messages).
 *
 * <h2>Transactional timing</h2>
 * By default an invalidation inside an active transaction defers to
 * {@code afterCommit} (registration order becomes version order, a rollback
 * leaks no removal — design decisions: invalidation). {@code immediate = true} bypasses that
 * deferral and executes on the calling thread. This exists for
 * {@code @ZetaInvalidate(beforeInvocation = true)} and for callers that must evict before a
 * transaction finishes.
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Default: evict locally and broadcast to peers (deferred to afterCommit in a transaction)
 * zeta.invalidate("users:42");
 *
 * // Single-instance / local-only eviction
 * zeta.invalidate("users:42", InvalidatePolicy.localOnly());
 *
 * // Notify peers only (this node already refreshed its own entry)
 * zeta.invalidate("users:42", InvalidatePolicy.remoteOnly());
 *
 * // Execute immediately on the calling thread even inside an active transaction
 * zeta.invalidate("users:42", InvalidatePolicy.immediate());
 * zeta.invalidatePrefix("users:", InvalidatePolicy.localOnly().withImmediate(true));
 * }</pre>
 */
public final class InvalidatePolicy {

  /**
   * Where an invalidation applies. The three values are closed: a broadcast and
   * a local removal are independent, but "neither" is not a meaningful request.
   */
  public enum Scope {
    /** Remove the local entry only; send nothing. */
    LOCAL,
    /** Send the invalidation to peers only; leave the local entry untouched. */
    REMOTE,
    /** Remove locally and notify peers (the default). */
    BOTH;

    /** Whether peers are notified. */
    public boolean remote() {
      return this != LOCAL;
    }
  }

  /** Singleton carrying all-default semantics (both sides, transactional deferral). */
  private static final InvalidatePolicy DEFAULTS = new InvalidatePolicy(Scope.BOTH, false);
  /** Singleton carrying immediate cluster-wide invalidation semantics. */
  private static final InvalidatePolicy IMMEDIATE = new InvalidatePolicy(Scope.BOTH, true);
  /** Singleton carrying local-only semantics. */
  private static final InvalidatePolicy LOCAL_ONLY = new InvalidatePolicy(Scope.LOCAL, false);
  /** Singleton carrying peer-only semantics. */
  private static final InvalidatePolicy REMOTE_ONLY = new InvalidatePolicy(Scope.REMOTE, false);
  /** Singleton carrying immediate local-only semantics. */
  private static final InvalidatePolicy LOCAL_IMMEDIATE = new InvalidatePolicy(Scope.LOCAL, true);
  /** Singleton carrying immediate peer-only semantics. */
  private static final InvalidatePolicy REMOTE_IMMEDIATE = new InvalidatePolicy(Scope.REMOTE, true);

  /**
   * Whether the removal bypasses the active-transaction after-commit deferral and executes on the
   * calling thread.
   */
  private final boolean immediate;

  /** Where the invalidation applies; never {@code null}. */
  private final Scope scope;

  private InvalidatePolicy(Scope scope, boolean immediate) {
    this.scope = scope;
    this.immediate = immediate;
  }

  /**
   * Returns the shared all-defaults options: removed locally and synchronized
   * to peer instances, transaction-aware.
   *
   * @return the default options singleton
   */
  public static InvalidatePolicy defaults() {
    return DEFAULTS;
  }

  /**
   * Returns the shared local-only options: no sync message is sent, only the
   * local entry is removed.
   *
   * @return the local-only options singleton
   */
  public static InvalidatePolicy localOnly() {
    return LOCAL_ONLY;
  }

  /**
   * Returns the shared peer-only options: the local entry is left untouched and every peer is told
   * to drop its copy.
   *
   * <p>The form for a writer that already refreshed its own entry by another route — a binlog
   * replay, a bulk import, an operator script — so the removal must travel outward only. The
   * counterpart of {@link #localOnly()}: together the two named scopes cover every single-sided
   * policy, and neither of them has to spell a {@link Scope} value.
   *
   * @return the peer-only options singleton
   */
  public static InvalidatePolicy remoteOnly() {
    return REMOTE_ONLY;
  }

  /**
   * Returns the shared immediate cluster-wide options ({@link Scope#BOTH}, {@code immediate = true}):
   * removes locally and broadcasts immediately on the calling thread, bypassing any active
   * transaction's {@code afterCommit} deferral.
   *
   * <p>Named {@code immediate()} because the component accessor is {@link #isImmediate()}.
   *
   * @return the immediate cluster-wide options singleton
   */
  public static InvalidatePolicy immediate() {
    return IMMEDIATE;
  }

  /**
   * Returns options with {@code immediate} semantics for an explicit scope: the removal bypasses
   * the active-transaction after-commit deferral and executes on the calling thread.
   *
   * @param scope where the invalidation applies (never {@code null})
   * @return immediate invalidation options for {@code scope}
   * @throws NullPointerException when {@code scope} is {@code null}
   */
  public static InvalidatePolicy immediate(Scope scope) {
    return of(scope, true);
  }

  /**
   * Returns where the invalidation applies: locally, remotely, or both.
   *
   * @return the invalidation scope (never {@code null})
   */
  public Scope scope() {
    return scope;
  }

  /**
   * Returns whether the invalidation bypasses the active-transaction after-commit deferral and
   * executes on the calling thread.
   *
   * @return whether transaction deferral is bypassed
   */
  public boolean isImmediate() {
    return immediate;
  }

  /**
   * Whether peers are notified. Alias for {@code scope().remote()}, named for
   * callers that read the flag as "sync on/off".
   *
   * @return {@code true} for {@link Scope#BOTH} and {@link Scope#REMOTE}
   */
  public boolean isSync() {
    return scope.remote();
  }

  /**
   * Copy setter: a new policy with the scope replaced; this instance is unchanged.
   *
   * @param scope where the invalidation applies (never {@code null})
   * @return a new policy carrying the timing flag unchanged
   * @throws NullPointerException when {@code scope} is {@code null}
   */
  public InvalidatePolicy withScope(Scope scope) {
    return of(scope, immediate);
  }

  /**
   * Copy setter: a new policy with the transaction timing replaced; this instance is unchanged.
   *
   * @param immediate whether the removal bypasses the active-transaction after-commit deferral
   * @return a new policy carrying the scope unchanged
   */
  public InvalidatePolicy withImmediate(boolean immediate) {
    return of(scope, immediate);
  }

  /**
   * Returns the canonical instance for the given scope and timing, rejecting a {@code null} scope
   * at construction instead of surfacing it as an NPE several frames deeper in the call.
   *
   * @param scope     where the invalidation applies (never {@code null})
   * @param immediate whether the removal bypasses the after-commit deferral
   * @return the cached policy instance
   * @throws NullPointerException when {@code scope} is {@code null}
   */
  private static InvalidatePolicy of(Scope scope, boolean immediate) {
    Objects.requireNonNull(scope, "scope must not be null");
    return switch (scope) {
      case BOTH -> immediate ? IMMEDIATE : DEFAULTS;
      case LOCAL -> immediate ? LOCAL_IMMEDIATE : LOCAL_ONLY;
      case REMOTE -> immediate ? REMOTE_IMMEDIATE : REMOTE_ONLY;
    };
  }

  /**
   * Two policies are equal when their scope and immediate flag both match. Because every
   * combination is a cached singleton, equality is reference equality in practice.
   *
   * @param other the object to compare with
   * @return whether {@code other} is an equivalent policy
   */
  @Override
  public boolean equals(@Nullable Object other) {
    return other instanceof InvalidatePolicy policy && scope == policy.scope && immediate == policy.immediate;
  }

  @Override
  public int hashCode() {
    return 31 * scope.hashCode() + Boolean.hashCode(immediate);
  }

  @Override
  public String toString() {
    return "InvalidatePolicy[scope=" + scope + ", immediate=" + immediate + "]";
  }
}
