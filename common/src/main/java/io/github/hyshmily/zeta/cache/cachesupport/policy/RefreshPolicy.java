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
package io.github.hyshmily.zeta.cache.cachesupport.policy;

/**
 * Immutable per-invocation refresh options: whether peers are notified and whether execution
 * bypasses active-transaction deferral.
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
 * @param sync      whether a successful local reload also broadcasts a cluster {@code REFRESH}
 * @param immediate whether the refresh bypasses active-transaction {@code afterCommit} deferral
 */
public record RefreshPolicy(boolean sync, boolean immediate) {
  /** Singleton carrying cluster-synced deferred semantics. */
  private static final RefreshPolicy SYNCED = new RefreshPolicy(true, false);
  /** Singleton carrying all-default semantics (local-only, deferred). */
  private static final RefreshPolicy DEFAULTS = new RefreshPolicy(false, false);
  /** Singleton carrying local-only immediate semantics. */
  private static final RefreshPolicy IMMEDIATE = new RefreshPolicy(false, true);
  /** Singleton carrying cluster-synced immediate semantics. */
  private static final RefreshPolicy SYNCED_IMMEDIATE = new RefreshPolicy(true, true);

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
   * <p>Named {@code localImmediate()} because the {@code immediate} record component already claims
   * the {@link #immediate()} accessor name.
   *
   * @return the immediate local-only options singleton
   */
  public static RefreshPolicy localImmediate() {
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

  private static RefreshPolicy of(boolean sync, boolean immediate) {
    if (sync) {
      return immediate ? SYNCED_IMMEDIATE : SYNCED;
    }
    return immediate ? IMMEDIATE : DEFAULTS;
  }
}
