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

import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import java.time.Duration;
import java.util.function.LongSupplier;
import org.jspecify.annotations.Nullable;

/**
 * Immutable per-invocation write options, carrying the resolved storage-side
 * decisions for a single cache <em>write</em> operation.
 *
 * <p>One of three closed option records: each record carries exactly the knobs
 * its call family honors. The write family honors TTL overrides and cluster
 * sync control — nothing else — so write options <em>cannot</em> name a
 * reader, a stale-policy, or failure semantics. The read side is
 * {@link GetPolicy}, the invalidation side {@link InvalidatePolicy}.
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
 * caller. The default is local-only; {@link #synced()} upgrades a single call
 * to a version-stamped cluster write.
 *
 * <h2>Usage</h2>
 * <pre>{@code
 * // Local-only write with configured default TTLs
 * zeta.put("users:42", user);
 *
 * // Local write with explicit hard and soft durations
 * zeta.put("users:42", user, PutPolicy.ofTtl(Duration.ofMinutes(5), Duration.ofSeconds(30)));
 *
 * // Cluster-synced write: update local L1 and tell peers to drop their copy
 * zeta.put("users:42", user, PutPolicy.synced());
 * zeta.put("users:42", user, PutPolicy.synced(Duration.ofMinutes(5)));
 * zeta.put("users:42", user, PutPolicy.synced(Duration.ofMinutes(5), null)); // no soft window
 *
 * // Permanent entry (never hard-expires; removed only by eviction or invalidation)
 * zeta.put("config:tax-rate", rate, PutPolicy.permanentHardTtl().withSync(true));
 * }</pre>
 *
 * @param hardTtlMs lazy hard TTL override in milliseconds ({@code 0} = use the
 *                  configured default); evaluated at most once per cache call
 * @param softTtlMs lazy soft TTL override in milliseconds ({@code 0} = use the configured default,
 *                  {@code -1} = disabled); evaluated at most once per cache call
 * @param sync      whether peers are told to invalidate this key
 */
public record PutPolicy(LongSupplier hardTtlMs, LongSupplier softTtlMs, boolean sync) {
  /** Singleton carrying cluster-sync semantics with no TTL override. */
  private static final PutPolicy SYNC = new PutPolicy(GetPolicy.ZERO, GetPolicy.ZERO, true);

  /** Singleton carrying all-default semantics (no TTL override, local-only). */
  private static final PutPolicy DEFAULTS = new PutPolicy(GetPolicy.ZERO, GetPolicy.ZERO, false);

  /**
   * Compact constructor: {@code null} suppliers are normalized to a zero
   * supplier so accessors never return {@code null}.
   */
  public PutPolicy {
    if (hardTtlMs == null) hardTtlMs = GetPolicy.ZERO;
    if (softTtlMs == null) softTtlMs = GetPolicy.ZERO;
  }

  /**
   * Returns the shared all-defaults options: no TTL override, local-only.
   *
   * @return the default options singleton
   */
  public static PutPolicy defaults() {
    return DEFAULTS;
  }

  /**
   * Returns the shared cluster-sync options: no TTL override, peers told to
   * invalidate the key. Named {@code synced()} because the record component
   * {@code sync} already claims the {@code sync()} accessor name.
   *
   * @return the sync options singleton
   */
  public static PutPolicy synced() {
    return SYNC;
  }

  /**
   * The defaults with one hard lifetime declared.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return a new policy carrying {@code hardTtl} and every other knob at its default
   * @throws IllegalArgumentException when the duration is below 1 millisecond or above the packed
   *                                  maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static PutPolicy ofTtl(Duration hardTtl) {
    return DEFAULTS.withHardTtl(hardTtl);
  }

  /**
   * The defaults with both lifetimes declared.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a new policy carrying both lifetimes and every other knob at its default
   * @throws IllegalArgumentException when a non-null duration is below 1 millisecond or above the
   *                                  packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static PutPolicy ofTtl(Duration hardTtl, @Nullable Duration softTtl) {
    return DEFAULTS.withTtl(hardTtl, softTtl);
  }

  /**
   * A cluster-synced write with one hard lifetime declared (soft TTL inherits the configured
   * default).
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return a new policy carrying {@code hardTtl} and peer notification
   * @throws IllegalArgumentException when the duration is below 1 millisecond or above the packed
   *                                  maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static PutPolicy synced(Duration hardTtl) {
    return SYNC.withHardTtl(hardTtl);
  }

  /**
   * A cluster-synced write with both lifetimes declared: the form a "write it and tell the peers"
   * call needs without chaining two copy setters.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a new policy carrying both lifetimes, peer notification and every other knob at its
   *         default
   * @throws IllegalArgumentException when a non-null duration is below 1 millisecond or above the
   *                                  packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public static PutPolicy synced(Duration hardTtl, @Nullable Duration softTtl) {
    return SYNC.withTtl(hardTtl, softTtl);
  }

  /**
   * A write policy whose entries never hard-expire. The named form of
   * {@code withHardTtl(Long.MAX_VALUE)}.
   *
   * @return a new policy with a permanent hard lifetime and every other knob at its default
   */
  public static PutPolicy permanentHardTtl() {
    return DEFAULTS.withPermanentHardTtl();
  }

  /**
   * Builds write options from static TTL overrides with explicit cluster sync
   * control.
   *
   * @param hardTtlMs hard TTL override ({@code 0} = configured default;
   *                  {@link Long#MAX_VALUE} for permanent entry)
   * @param softTtlMs soft TTL override ({@code 0} = configured default, {@code -1} = disabled)
   * @param sync      whether peers are told to invalidate this key
   * @return a new options instance
   */
  public static PutPolicy create(long hardTtlMs, long softTtlMs, boolean sync) {
    if (hardTtlMs == 0L && softTtlMs == 0L) {
      // The all-default pair is one of the two shared instances; nothing to build.
      return sync ? SYNC : DEFAULTS;
    }
    return new PutPolicy(GetPolicy.ttlSupplier(hardTtlMs), GetPolicy.softTtlSupplier(softTtlMs), sync);
  }

  /**
   * Copy setter: a new policy with the hard TTL replaced by a static value; this instance is
   * unchanged.
   *
   * @param hardTtlMs hard TTL override ({@code 0} = configured default;
   *                  {@link Long#MAX_VALUE} for a permanent entry)
   * @return a new policy carrying the other knobs unchanged
   * @throws IllegalArgumentException when the value is negative, or above the
   *                                  packed maximum other than {@link Long#MAX_VALUE}
   */
  public PutPolicy withHardTtl(long hardTtlMs) {
    return new PutPolicy(GetPolicy.ttlSupplier(hardTtlMs), softTtlMs, sync);
  }

  /**
   * Copy setter for a lazy hard TTL supplier; this instance is unchanged.
   *
   * @param hardTtlMs the lazy override, or {@code null} for no override
   * @return a new policy carrying the other knobs unchanged
   */
  @SuppressWarnings("NullAway") // the compact constructor normalizes a null supplier to a zero one
  public PutPolicy withHardTtl(@Nullable LongSupplier hardTtlMs) {
    return new PutPolicy(hardTtlMs, softTtlMs, sync);
  }

  /**
   * Copy setter: a new policy with the soft TTL replaced by a static value; this instance is
   * unchanged.
   *
   * @param softTtlMs soft TTL override ({@code 0} = configured default, {@code -1} = disabled)
   * @return a new policy carrying the other knobs unchanged
   * @throws IllegalArgumentException when the value is negative other than {@code -1}, or above the
   *                                  packed maximum other than {@link Long#MAX_VALUE}
   */
  public PutPolicy withSoftTtl(long softTtlMs) {
    return new PutPolicy(hardTtlMs, GetPolicy.softTtlSupplier(softTtlMs), sync);
  }

  /**
   * Copy setter: a new policy with the hard TTL replaced by a duration; this instance is unchanged.
   *
   * <p>The {@link Duration} form carries a duration and nothing else — see
   * {@link GetPolicy#withHardTtl(Duration)} for why a sub-millisecond value is rejected instead of
   * truncated into the "inherit" sentinel.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @return a new policy carrying the other knobs unchanged
   * @throws IllegalArgumentException when the duration is below 1 millisecond, not representable as
   *                                  a {@code long} millisecond count, or above the packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public PutPolicy withHardTtl(Duration hardTtl) {
    return withHardTtl(TtlPolicy.requireDurationMs(hardTtl, "hardTtl"));
  }

  /**
   * Copy setter: a new policy with the soft TTL replaced by a duration; this instance is unchanged.
   * To switch the soft window off, use {@link #disableSoftTtl()}.
   *
   * @param softTtl the soft window, at least 1 millisecond
   * @return a new policy carrying the other knobs unchanged
   * @throws IllegalArgumentException when the duration is below 1 millisecond, not representable as
   *                                  a {@code long} millisecond count, or above the packed maximum
   * @throws NullPointerException     when {@code softTtl} is {@code null}
   */
  public PutPolicy withSoftTtl(Duration softTtl) {
    return withSoftTtl(TtlPolicy.requireDurationMs(softTtl, "softTtl"));
  }

  /**
   * Copy setter: a new policy whose soft window is switched off; this instance is unchanged. The
   * named form of {@code withSoftTtl(-1L)}.
   *
   * @return a new policy carrying a disabled soft window and the other knobs unchanged
   */
  public PutPolicy disableSoftTtl() {
    return withSoftTtl(-1L);
  }

  /**
   * Copy setter: a new policy whose hard window never closes; this instance is unchanged. The
   * named form of {@code withHardTtl(Long.MAX_VALUE)}.
   *
   * @return a new policy carrying a permanent hard lifetime and the other knobs unchanged
   */
  public PutPolicy withPermanentHardTtl() {
    return withHardTtl(Long.MAX_VALUE);
  }

  /**
   * Copy setter for both lifetimes at once: one record built instead of two chained copies, and one
   * place where {@code null} means "no soft window" rather than the {@code -1} sentinel.
   *
   * @param hardTtl the hard lifetime, at least 1 millisecond
   * @param softTtl the soft window, or {@code null} to disable it
   * @return a new policy carrying both lifetimes and the other knobs unchanged
   * @throws IllegalArgumentException when a non-null duration is below 1 millisecond or above the
   *                                  packed maximum
   * @throws NullPointerException     when {@code hardTtl} is {@code null}
   */
  public PutPolicy withTtl(Duration hardTtl, @Nullable Duration softTtl) {
    return new PutPolicy(
      GetPolicy.ttlSupplier(TtlPolicy.requireDurationMs(hardTtl, "hardTtl")),
      GetPolicy.softTtlSupplier(softTtl),
      sync
    );
  }

  /**
   * Copy setter for a lazy soft TTL supplier; this instance is unchanged.
   *
   * @param softTtlMs the lazy override, or {@code null} for no override
   * @return a new policy carrying the other knobs unchanged
   */
  @SuppressWarnings("NullAway") // the compact constructor normalizes a null supplier to a zero one
  public PutPolicy withSoftTtl(@Nullable LongSupplier softTtlMs) {
    return new PutPolicy(hardTtlMs, softTtlMs, sync);
  }

  /**
   * Copy setter: a new policy with the cluster-sync flag replaced; this instance is unchanged.
   *
   * @param sync whether peers are told to invalidate this key
   * @return a new policy carrying the TTL overrides unchanged
   */
  public PutPolicy withSync(boolean sync) {
    // The no-TTL pair is the shared ZERO supplier, so flipping the flag on a defaults-built instance
    // must land on the same singleton the factory returns: otherwise two identical option sets
    // compare unequal purely because one of them was assembled instead of looked up.
    if (hardTtlMs == GetPolicy.ZERO && softTtlMs == GetPolicy.ZERO) {
      return sync ? SYNC : DEFAULTS;
    }
    return new PutPolicy(hardTtlMs, softTtlMs, sync);
  }
}
