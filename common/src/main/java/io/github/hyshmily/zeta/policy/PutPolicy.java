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

import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.util.Internal;
import java.time.Duration;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Immutable per-invocation write options, carrying the resolved storage-side
 * decisions for a single cache <em>write</em> operation.
 *
 * <p>One of the closed option types: each type carries exactly the knobs
 * its call family honors. The write family honors TTL overrides, cluster sync
 * control and transaction timing — nothing else — so write options <em>cannot</em> name a
 * reader, a stale-policy, or failure semantics. The sibling policies are
 * {@link GetPolicy}, {@link InvalidatePolicy}, and {@link RefreshPolicy}.
 *
 * <h2>Defaults</h2>
 * {@link #defaults()} is cluster-synced ({@code sync = true}, matching {@link InvalidatePolicy}),
 * transaction-deferred and inherits both TTL sides. In standalone mode
 * ({@code zeta.sync.enabled=false}) sync is a no-op; in clustered deployments peers are told to
 * <b>drop</b> their copy of the key at the write's version. Use {@link #localOnly()} to skip the
 * broadcast, and {@link #immediate()} / {@link #withImmediate(boolean)} to bypass active-transaction
 * {@code afterCommit} deferral.
 *
 * <h2>TTL sentinels</h2>
 * <ul>
 *   <li><b>Hard TTL</b>: {@code 0} = inherit the key's pattern {@link Ttl} contract, then the global
 *       default; a positive value (up to the packed maximum) is used verbatim;
 *       {@link Long#MAX_VALUE} = permanent (never hard-expires). A hard TTL has no "disabled" state,
 *       so any other negative value is rejected.</li>
 *   <li><b>Soft TTL</b>: {@code 0} = inherit the key's pattern {@link Ttl} contract (disabled when
 *       the pattern declares no soft window); {@code -1} = disabled (no stale-while-revalidate
 *       window); a positive value is used verbatim. Any other negative value is rejected.</li>
 * </ul>
 * The public factories take {@link Duration} with no sentinel integers: {@code null} soft TTL means
 * "disable the soft window", and {@link #permanent()} / {@link #permanent(Duration)} declare a
 * non-expiring hard lifetime.
 *
 * <p><b>Explicit hard TTL.</b> {@link #hardTtl(Duration)} overrides only the hard TTL and inherits
 * the soft window from the key's pattern contract. Use {@link #of(Ttl)} or
 * {@link #disableSoftTtl()} to switch the soft window off explicitly.
 *
 * <h2>Sync semantics</h2>
 * {@code sync} controls whether peers are told to drop their copy of the key
 * (fire-and-forget fan-out, lost messages tolerated by TTL convergence — never
 * a blocking wait for peer acknowledgement). The value never travels: a peer
 * removes the entry at the write's {@code dataVersion} and reloads it through
 * its own loader on the next read, so a local-only writer is the only node
 * allowed to hold a value the loader would not produce.
 *
 * <p>A {@code put} is pure cache maintenance: it carries no business writer.
 * "Mutate the source, then update the cache" orchestration belongs to the
 * caller.
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Cluster-synced write with configured default TTLs (the default policy)
 * zeta.put("users:42", user);
 *
 * // Local-only write with configured default TTLs
 * zeta.put("users:42", user, PutPolicy.localOnly());
 *
 * // Synced write with explicit hard and soft durations
 * zeta.put("users:42", user, PutPolicy.of(Ttl.of(Duration.ofMinutes(5), Duration.ofSeconds(30))));
 *
 * // Override only the hard TTL; the soft TTL still inherits the pattern/global default
 * zeta.put("users:42", user, PutPolicy.hardTtl(Duration.ofMinutes(5)));
 *
 * // Permanent entry (never hard-expires; removed only by eviction or invalidation)
 * zeta.put("config:tax-rate", rate, PutPolicy.permanent());
 *
 * // Bypass active-transaction afterCommit deferral
 * zeta.put("users:42", user, PutPolicy.immediate());
 * }</pre>
 */
public final class PutPolicy {

  /** Singleton: inherit pattern/global TTL, cluster sync on, transaction-deferred. */
  private static final PutPolicy DEFAULTS = new PutPolicy(0L, 0L, true, false);
  /** Singleton: inherit pattern/global TTL, cluster sync on, immediate. */
  private static final PutPolicy IMMEDIATE = new PutPolicy(0L, 0L, true, true);
  /** Singleton: inherit pattern/global TTL, local-only, transaction-deferred. */
  private static final PutPolicy LOCAL_ONLY = new PutPolicy(0L, 0L, false, false);
  /** Singleton: inherit pattern/global TTL, local-only, immediate. */
  private static final PutPolicy LOCAL_IMMEDIATE = new PutPolicy(0L, 0L, false, true);

  /** Whether this write bypasses active-transaction {@code afterCommit} deferral. */
  private final boolean immediate;

  /** Hard TTL override in milliseconds ({@code 0} = inherit, {@link Long#MAX_VALUE} = permanent). */
  private final long hardTtlMs;

  /** Soft TTL override in milliseconds ({@code 0} = inherit, {@code -1} = disabled). */
  private final long softTtlMs;

  /** Whether peers are told to invalidate this key. */
  private final boolean sync;

  private PutPolicy(long hardTtlMs, long softTtlMs, boolean sync, boolean immediate) {
    this.hardTtlMs = hardTtlMs;
    this.softTtlMs = softTtlMs;
    this.sync = sync;
    this.immediate = immediate;
  }

  /**
   * Constructs a policy from declared millisecond TTL overrides (used by {@code @ZetaPut}).
   *
   * @param hardTtlMs {@code 0} = inherit pattern/global, positive = explicit, {@link Long#MAX_VALUE} = permanent
   * @param softTtlMs {@code 0} = inherit pattern/global, {@code -1} = disabled, positive = explicit
   * @param sync      whether peers are told to invalidate this key
   * @param immediate whether to bypass active-transaction {@code afterCommit} deferral
   * @return the constructed policy
   * @throws IllegalArgumentException when a TTL is negative (other than the soft {@code -1}
   *                                  sentinel) or outside the packed range other than
   *                                  {@link Long#MAX_VALUE}
   */
  @Internal
  public static PutPolicy fromDeclared(long hardTtlMs, long softTtlMs, boolean sync, boolean immediate) {
    TtlPolicy.requireDeclaredHardTtl(hardTtlMs, "hardTtlMs");
    TtlPolicy.requireDeclaredSoftTtl(softTtlMs, "softTtlMs");
    return of(hardTtlMs, softTtlMs, sync, immediate);
  }

  /**
   * Returns the shared all-defaults options: inherit pattern/global TTL, cluster sync on,
   * transaction-deferred.
   *
   * @return the default options singleton
   */
  public static PutPolicy defaults() {
    return DEFAULTS;
  }

  /**
   * Returns the shared local-only options: inherit pattern/global TTL, no peer broadcast,
   * transaction-deferred. The form for single-instance deployments or a write whose value must not
   * force peers to reload.
   *
   * @return the local-only options singleton
   */
  public static PutPolicy localOnly() {
    return LOCAL_ONLY;
  }

  /**
   * Returns the shared immediate cluster-synced options: inherit pattern/global TTL, cluster sync
   * on, bypassing active-transaction {@code afterCommit} deferral (applies locally and broadcasts on
   * the calling thread).
   *
   * <p>Named {@code immediate()} because the component accessor is {@link #isImmediate()}.
   *
   * @return the immediate cluster-synced options singleton
   */
  public static PutPolicy immediate() {
    return IMMEDIATE;
  }

  /**
   * Returns a cluster-synced policy carrying the given {@link Ttl} baseline: the hard and soft
   * lifetimes of {@code ttl} replace both TTL overrides, while sync and transaction timing stay at
   * their defaults. A {@code ttl} without a soft window disables soft expiry.
   *
   * @param ttl the resolved lifetime baseline (never {@code null})
   * @return a synced, transaction-deferred policy carrying both lifetimes of {@code ttl}
   * @throws NullPointerException when {@code ttl} is {@code null}
   */
  public static PutPolicy of(Ttl ttl) {
    return DEFAULTS.withTtl(ttl);
  }

  /**
   * Returns a cluster-synced policy overriding only the hard lifetime; the soft TTL inherits the
   * key's pattern contract and stays disabled when the pattern declares none.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return a synced policy carrying {@code hardTtl} and inheriting the soft window
   */
  public static PutPolicy hardTtl(Duration hardTtl) {
    return DEFAULTS.withHardTtl(hardTtl);
  }

  /**
   * Returns a cluster-synced permanent policy with soft expiry disabled: the hard window never
   * closes and the entry is removed only by eviction or invalidation.
   *
   * @return a synced policy with a permanent hard lifetime and no soft window
   */
  public static PutPolicy permanent() {
    return of(Long.MAX_VALUE, -1L, true, false);
  }

  /**
   * Returns a cluster-synced permanent policy with an optional soft refresh window ({@code null}
   * disables soft): the entry never hard-expires, but a soft window still arms background refreshes
   * once it elapses.
   *
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a synced policy with a permanent hard lifetime and the resolved soft window
   * @throws IllegalArgumentException when a non-null {@code softTtl} is below 1 millisecond, not
   *                                  representable as a {@code long} millisecond count, or above the
   *                                  packed maximum
   */
  public static PutPolicy permanent(@Nullable Duration softTtl) {
    long soft = softTtl == null ? -1L : TtlPolicy.requireDurationMs(softTtl, "softTtl");
    return of(Long.MAX_VALUE, soft, true, false);
  }

  /**
   * Returns the declared hard TTL override in milliseconds.
   *
   * @return {@code 0} = inherit pattern/global, positive = explicit, {@link Long#MAX_VALUE} = permanent
   */
  public long hardTtlMs() {
    return hardTtlMs;
  }

  /**
   * Returns the declared soft TTL override in milliseconds.
   *
   * @return {@code 0} = inherit pattern/global, {@code -1} = disabled, positive = explicit
   */
  public long softTtlMs() {
    return softTtlMs;
  }

  /**
   * Returns whether peers are told to invalidate this key (fire-and-forget, value-less).
   *
   * @return whether cluster sync is enabled
   */
  public boolean isSync() {
    return sync;
  }

  /**
   * Returns whether this write bypasses active-transaction {@code afterCommit} deferral and executes
   * on the calling thread.
   *
   * @return whether transaction deferral is bypassed
   */
  public boolean isImmediate() {
    return immediate;
  }

  /**
   * Copy setter replacing both lifetimes from {@code ttl}; sync and transaction timing are
   * unchanged. A {@code ttl} without a soft window disables soft expiry (the {@code -1} sentinel).
   *
   * @param ttl the resolved lifetime baseline (never {@code null})
   * @return a new policy carrying both lifetimes of {@code ttl} and the other knobs unchanged
   * @throws NullPointerException when {@code ttl} is {@code null}
   */
  public PutPolicy withTtl(Ttl ttl) {
    Objects.requireNonNull(ttl, "ttl");
    long soft = ttl.hasSoftTtl() ? ttl.softTtlMs() : -1L;
    return of(ttl.hardTtlMs(), soft, sync, immediate);
  }

  /**
   * Copy setter for both lifetimes at once: one policy built instead of two chained copies, and one
   * place where {@code null} means "no soft window" rather than the {@code -1} sentinel.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a new policy carrying both lifetimes and the other knobs unchanged
   * @throws IllegalArgumentException when a non-null duration is below 1 millisecond, not
   *                                  representable as a {@code long} millisecond count, or above the
   *                                  packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public PutPolicy withTtl(Duration hardTtl, @Nullable Duration softTtl) {
    long hard = TtlPolicy.requireDurationMs(hardTtl, "hardTtl");
    long soft = softTtl == null ? -1L : TtlPolicy.requireDurationMs(softTtl, "softTtl");
    return of(hard, soft, sync, immediate);
  }

  /**
   * Copy setter: a new policy with the hard TTL replaced by a duration; this instance is unchanged
   * and the soft TTL override (inherit, disabled or explicit) is preserved.
   *
   * <p>The {@link Duration} form carries a duration and nothing else: it has no "inherit" spelling,
   * because a policy that inherits simply does not call this setter. Sub-millisecond durations are
   * rejected rather than truncated — {@code ofNanos(500)} would otherwise become {@code 0ms}, which
   * the declaration vocabulary reads as "inherit the configured default", so a caller asking for a
   * 500µs lifetime would silently get the deployment default.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return a new policy carrying the other knobs unchanged
   * @throws IllegalArgumentException when the duration is below 1 millisecond, not representable as
   *                                  a {@code long} millisecond count, or above the packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public PutPolicy withHardTtl(Duration hardTtl) {
    return of(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"), softTtlMs, sync, immediate);
  }

  /**
   * Copy setter: a new policy whose hard window never closes; this instance is unchanged. Equivalent
   * to {@link #of(long, long, boolean, boolean)} with {@link Long#MAX_VALUE} for {@code hardTtlMs};
   * the soft TTL override is preserved.
   *
   * @return a new policy carrying a permanent hard lifetime and the other knobs unchanged
   */
  public PutPolicy withPermanentHardTtl() {
    return of(Long.MAX_VALUE, softTtlMs, sync, immediate);
  }

  /**
   * Copy setter: a new policy with the soft TTL replaced by a duration; this instance is unchanged.
   * To switch the soft window off, use {@link #disableSoftTtl()}; to inherit the pattern/global soft
   * TTL, use {@link #defaults()} as the base.
   *
   * @param softTtl the soft window, at least 1 millisecond
   * @return a new policy carrying the other knobs unchanged
   * @throws IllegalArgumentException when the duration is below 1 millisecond, not representable as
   *                                  a {@code long} millisecond count, or above the packed maximum
   * @throws NullPointerException     when {@code softTtl} is {@code null}
   */
  public PutPolicy withSoftTtl(Duration softTtl) {
    return of(hardTtlMs, TtlPolicy.requireDurationMs(softTtl, "softTtl"), sync, immediate);
  }

  /**
   * Copy setter: a new policy whose soft window is switched off; this instance is unchanged.
   * Equivalent to {@link #of(long, long, boolean, boolean)} with {@code -1L} for {@code softTtlMs}:
   * no stale-while-revalidate window, so the entry is served fresh until its hard deadline.
   *
   * @return a new policy carrying a disabled soft window and the other knobs unchanged
   */
  public PutPolicy disableSoftTtl() {
    return of(hardTtlMs, -1L, sync, immediate);
  }

  /**
   * Copy setter: a new policy with the cluster-sync flag replaced; this instance is unchanged.
   *
   * @param sync whether peers are told to invalidate this key
   * @return a new policy carrying the TTL overrides and timing flag unchanged
   */
  public PutPolicy withSync(boolean sync) {
    return sync == this.sync ? this : of(hardTtlMs, softTtlMs, sync, immediate);
  }

  /**
   * Copy setter: a new policy with the transaction-timing flag replaced; this instance is unchanged.
   *
   * @param immediate whether this write bypasses active-transaction {@code afterCommit} deferral
   * @return a new policy carrying the TTL overrides and sync flag unchanged
   */
  public PutPolicy withImmediate(boolean immediate) {
    return immediate == this.immediate ? this : of(hardTtlMs, softTtlMs, sync, immediate);
  }

  /**
   * Returns the canonical instance for the given knob quadruple, reusing the four all-inherit
   * singletons so the common policies allocate nothing.
   *
   * @param hardTtlMs hard TTL override ({@code 0} = inherit, {@link Long#MAX_VALUE} = permanent)
   * @param softTtlMs soft TTL override ({@code 0} = inherit, {@code -1} = disabled)
   * @param sync      whether peers are told to invalidate this key
   * @param immediate whether to bypass active-transaction deferral
   * @return the policy instance
   */
  private static PutPolicy of(long hardTtlMs, long softTtlMs, boolean sync, boolean immediate) {
    if (hardTtlMs == 0L && softTtlMs == 0L) {
      if (sync) {
        return immediate ? IMMEDIATE : DEFAULTS;
      }
      return immediate ? LOCAL_IMMEDIATE : LOCAL_ONLY;
    }
    return new PutPolicy(hardTtlMs, softTtlMs, sync, immediate);
  }

  /**
   * Two policies are equal when their hard TTL, soft TTL, sync flag and immediate flag all match.
   *
   * @param other the object to compare with
   * @return whether {@code other} is an equivalent policy
   */
  @Override
  public boolean equals(@Nullable Object other) {
    return (
      other instanceof PutPolicy policy &&
      hardTtlMs == policy.hardTtlMs &&
      softTtlMs == policy.softTtlMs &&
      sync == policy.sync &&
      immediate == policy.immediate
    );
  }

  @Override
  public int hashCode() {
    int result = Long.hashCode(hardTtlMs);
    result = 31 * result + Long.hashCode(softTtlMs);
    result = 31 * result + Boolean.hashCode(sync);
    return 31 * result + Boolean.hashCode(immediate);
  }

  @Override
  public String toString() {
    return (
      "PutPolicy[hardTtlMs=" +
      hardTtlMs +
      ", softTtlMs=" +
      softTtlMs +
      ", sync=" +
      sync +
      ", immediate=" +
      immediate +
      "]"
    );
  }
}
