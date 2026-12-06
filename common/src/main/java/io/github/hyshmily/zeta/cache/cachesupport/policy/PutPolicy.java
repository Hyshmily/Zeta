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
 * @param hardTtlMs lazy hard TTL override in milliseconds ({@code 0}/{@code -1} = use the
 *                  configured default); evaluated at most once per cache call
 * @param softTtlMs lazy soft TTL override in milliseconds ({@code 0} = use the configured default,
 *                  {@code -1} = disabled); evaluated at most once per cache call
 * @param sync      whether peers are told to invalidate this key
 */
public record PutPolicy(LongSupplier hardTtlMs, LongSupplier softTtlMs, boolean sync) {
  /** Singleton carrying all-default semantics (no TTL override, local-only). */
  private static final PutPolicy DEFAULTS = new PutPolicy(GetPolicy.ZERO, GetPolicy.ZERO, false);

  /** Singleton carrying cluster-sync semantics with no TTL override. */
  private static final PutPolicy SYNC = new PutPolicy(GetPolicy.ZERO, GetPolicy.ZERO, true);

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
   * Builds write options from static TTL overrides with explicit cluster sync
   * control.
   *
   * @param hardTtlMs hard TTL override ({@code 0}/{@code -1} = configured default;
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
   * @param hardTtlMs hard TTL override ({@code 0}/{@code -1} = configured default;
   *                  {@link Long#MAX_VALUE} for a permanent entry)
   * @return a new policy carrying the other knobs unchanged
   * @throws IllegalArgumentException when the value is negative other than {@code -1}, or above the
   *                                  packed maximum other than {@link Long#MAX_VALUE}
   */
  public PutPolicy setHardTtl(long hardTtlMs) {
    return new PutPolicy(GetPolicy.ttlSupplier(hardTtlMs), softTtlMs, sync);
  }

  /**
   * Copy setter for a lazy hard TTL supplier; this instance is unchanged.
   *
   * @param hardTtlMs the lazy override, or {@code null} for no override
   * @return a new policy carrying the other knobs unchanged
   */
  @SuppressWarnings("NullAway") // the compact constructor normalizes a null supplier to a zero one
  public PutPolicy setHardTtl(@Nullable LongSupplier hardTtlMs) {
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
  public PutPolicy setSoftTtl(long softTtlMs) {
    return new PutPolicy(hardTtlMs, GetPolicy.softTtlSupplier(softTtlMs), sync);
  }

  /**
   * Copy setter for a lazy soft TTL supplier; this instance is unchanged.
   *
   * @param softTtlMs the lazy override, or {@code null} for no override
   * @return a new policy carrying the other knobs unchanged
   */
  @SuppressWarnings("NullAway") // the compact constructor normalizes a null supplier to a zero one
  public PutPolicy setSoftTtl(@Nullable LongSupplier softTtlMs) {
    return new PutPolicy(hardTtlMs, softTtlMs, sync);
  }

  /**
   * Copy setter: a new policy with the cluster-sync flag replaced; this instance is unchanged.
   *
   * @param sync whether peers are told to invalidate this key
   * @return a new policy carrying the TTL overrides unchanged
   */
  public PutPolicy setSync(boolean sync) {
    // The no-TTL pair is the shared ZERO supplier, so flipping the flag on a defaults-built instance
    // must land on the same singleton the factory returns: otherwise two identical option sets
    // compare unequal purely because one of them was assembled instead of looked up.
    if (hardTtlMs == GetPolicy.ZERO && softTtlMs == GetPolicy.ZERO) {
      return sync ? SYNC : DEFAULTS;
    }
    return new PutPolicy(hardTtlMs, softTtlMs, sync);
  }
}
