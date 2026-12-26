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

import org.jspecify.annotations.Nullable;

/**
 * Immutable per-invocation refresh options: whether peers are notified and whether execution
 * bypasses active-transaction deferral.
 *
 * <p>One of the closed option types, matching the read side ({@link GetPolicy}), the write side
 * ({@link PutPolicy}), and the invalidation side ({@link InvalidatePolicy}).
 *
 * <p><b>Scope ({@code sync}).</b> When {@code false} (the default), the refresh reloads only the
 * local entry. When {@code true}, a successful reload also broadcasts a {@code REFRESH} sync
 * message so peers refresh or drop their copy (fire-and-forget fan-out tolerated by TTL
 * convergence).
 *
 * <p><b>Transactional timing ({@code immediate}).</b> By default, a refresh inside an active
 * transaction defers to {@code afterCommit} so callers do not publish uncommitted backing state.
 * Setting {@code immediate = true} bypasses that deferral and executes on the calling thread.
 *
 * <p><b>Copy setters are named {@code with*}, never {@code set*}.</b> Every knob is replaced by
 * returning a new instance and leaving the receiver unchanged, so a prebuilt policy stays safe to
 * share across calls and threads. Every combination is a cached singleton.
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Local-only refresh, deferred to afterCommit inside a transaction (the default)
 * zeta.refresh("users:42", loader, RefreshPolicy.defaults());
 *
 * // Reload locally and broadcast REFRESH to peers
 * zeta.refresh("users:42", loader, RefreshPolicy.synced());
 *
 * // Local-only refresh on the calling thread, bypassing afterCommit deferral
 * zeta.refresh("users:42", loader, RefreshPolicy.immediate());
 *
 * // Broadcast REFRESH and bypass transaction deferral
 * zeta.refresh("users:42", loader, RefreshPolicy.syncedImmediate());
 * }</pre>
 */
public final class RefreshPolicy {

  /** Singleton carrying cluster-synced deferred semantics. */
  private static final RefreshPolicy SYNCED = new RefreshPolicy(true, false);
  /** Singleton carrying all-default semantics (local-only, deferred). */
  private static final RefreshPolicy DEFAULTS = new RefreshPolicy(false, false);
  /** Singleton carrying local-only immediate semantics. */
  private static final RefreshPolicy IMMEDIATE = new RefreshPolicy(false, true);
  /** Singleton carrying cluster-synced immediate semantics. */
  private static final RefreshPolicy SYNCED_IMMEDIATE = new RefreshPolicy(true, true);

  /** Whether the refresh bypasses active-transaction {@code afterCommit} deferral. */
  private final boolean immediate;

  /** Whether a successful local reload also broadcasts a cluster {@code REFRESH}. */
  private final boolean sync;

  private RefreshPolicy(boolean sync, boolean immediate) {
    this.sync = sync;
    this.immediate = immediate;
  }

  /**
   * Returns the shared default options: local-only refresh, deferred to {@code afterCommit} inside
   * an active transaction.
   *
   * @return the default options singleton
   */
  public static RefreshPolicy defaults() {
    return DEFAULTS;
  }

  /**
   * Returns the shared cluster-synced options: reloads locally and broadcasts {@code REFRESH} to
   * peers, deferred to {@code afterCommit} inside an active transaction.
   *
   * @return the synced options singleton
   */
  public static RefreshPolicy synced() {
    return SYNCED;
  }

  /**
   * Returns the shared immediate local-only options: reloads locally on the calling thread,
   * bypassing active-transaction {@code afterCommit} deferral.
   *
   * <p>Named {@code immediate()} because the component accessor is {@link #isImmediate()}.
   *
   * @return the immediate local-only options singleton
   */
  public static RefreshPolicy immediate() {
    return IMMEDIATE;
  }

  /**
   * Returns the shared immediate cluster-synced options: reloads locally and broadcasts
   * {@code REFRESH} to peers on the calling thread, bypassing active-transaction
   * {@code afterCommit} deferral.
   *
   * @return the immediate cluster-synced options singleton
   */
  public static RefreshPolicy syncedImmediate() {
    return SYNCED_IMMEDIATE;
  }

  /**
   * Returns whether a successful reload broadcasts {@code REFRESH} to peers.
   *
   * @return whether cluster sync is enabled
   */
  public boolean isSync() {
    return sync;
  }

  /**
   * Returns whether execution bypasses active-transaction {@code afterCommit} deferral and runs on
   * the calling thread.
   *
   * @return whether transaction deferral is bypassed
   */
  public boolean isImmediate() {
    return immediate;
  }

  /**
   * Copy setter: a new policy with cluster sync replaced; this instance is unchanged.
   *
   * @param sync whether peers are notified with a {@code REFRESH} broadcast
   * @return a policy carrying {@code sync} and the same {@code immediate} flag
   */
  public RefreshPolicy withSync(boolean sync) {
    return of(sync, immediate);
  }

  /**
   * Copy setter: a new policy with transaction timing replaced; this instance is unchanged.
   *
   * @param immediate whether the refresh bypasses active-transaction {@code afterCommit} deferral
   * @return a policy carrying {@code immediate} and the same {@code sync} flag
   */
  public RefreshPolicy withImmediate(boolean immediate) {
    return of(sync, immediate);
  }

  /**
   * Returns the canonical instance for the given knob pair.
   *
   * @param sync      whether a successful reload broadcasts {@code REFRESH}
   * @param immediate whether the refresh bypasses active-transaction deferral
   * @return the cached policy instance
   */
  private static RefreshPolicy of(boolean sync, boolean immediate) {
    if (sync) {
      return immediate ? SYNCED_IMMEDIATE : SYNCED;
    }
    return immediate ? IMMEDIATE : DEFAULTS;
  }

  /**
   * Two policies are equal when their sync and immediate flags both match. Because every
   * combination is a cached singleton, equality is reference equality in practice.
   *
   * @param other the object to compare with
   * @return whether {@code other} is an equivalent policy
   */
  @Override
  public boolean equals(@Nullable Object other) {
    return other instanceof RefreshPolicy policy && sync == policy.sync && immediate == policy.immediate;
  }

  @Override
  public int hashCode() {
    return 31 * Boolean.hashCode(sync) + Boolean.hashCode(immediate);
  }

  @Override
  public String toString() {
    return "RefreshPolicy[sync=" + sync + ", immediate=" + immediate + "]";
  }
}
