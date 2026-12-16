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
package io.github.hyshmily.zeta.heat;

import io.github.hyshmily.zeta.cache.CacheKeysPolicy;
import io.github.hyshmily.zeta.model.DecisionStamp;
import io.github.hyshmily.zeta.util.TimeSource;
import java.time.Duration;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * One cluster heat lease: the key, the Worker decision that granted it, and how long this node has
 * held it. It carries no TTL and no value; those belong to the data plane.
 *
 * <p><b>Only HOT leases leave the lease table.</b> A COOL decision writes a short tombstone so a
 * late HOT at a lower version cannot resurrect the key, but a tombstone is table bookkeeping: every
 * public API that hands a {@code HeatLease} out — {@link HotKeyContext#lease()},
 * {@link HotKeyContext#endedLease()}, {@link HotKeyListener}, {@link HeatView#clusterLease(String)}
 * — names a lease that was really hot. A caller therefore reads {@link #key()} and
 * {@link #stamp()} without a "is this one real" test, and the tombstone's existence stays an
 * implementation detail of {@link HeatDirectory}.
 *
 * <p><b>Time is an age, not a coordinate.</b> The grant instant is a node-local monotonic sample;
 * publishing it would make two nodes' leases look comparable when they are not, and invite callers
 * to subtract it from a clock of their own. {@link #age()} answers the only question that survives
 * the clock's locality — how long this node has held the lease — and the raw sample stays internal.
 *
 * <pre>{@code
 * HeatLease lease = zeta.detector().clusterLease("users:42");
 * if (lease != null && lease.inPrefix("users:")) {
 *   log.info("hot key={} owner={} epoch={} age={}",
 *       lease.key(), lease.stamp().nodeId(), lease.stamp().epoch(), lease.age());
 * }
 * }</pre>
 */
public final class HeatLease {

  private final String key;
  private final DecisionStamp stamp;
  private final long grantedAtMonoMs;

  /**
   * Creates one lease. Callers in this package guarantee non-null {@code key} and {@code stamp}.
   *
   * @param key             the business key
   * @param stamp           the Worker decision stamp
   * @param grantedAtMonoMs the monotonic observation time
   */
  HeatLease(String key, DecisionStamp stamp, long grantedAtMonoMs) {
    this.key = key;
    this.stamp = stamp;
    this.grantedAtMonoMs = grantedAtMonoMs;
  }

  /**
   * The business key this lease covers, exactly as the caller wrote it.
   *
   * @return the business key
   */
  public String key() {
    return key;
  }

  /**
   * The Worker decision stamp that granted this lease: its kind, version, owning Worker and epoch.
   *
   * @return the decision stamp
   */
  public DecisionStamp stamp() {
    return stamp;
  }

  /**
   * Whether this lease's key sits under {@code prefix}.
   *
   * <p>The only structural test a flat key supports: reachability is {@code startsWith}, and the
   * caller owns the separator — pass {@code users:} so a {@code users_audit} key does not match.
   *
   * @param prefix the key prefix to test, non-null and non-blank
   * @return whether {@link #key()} starts with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public boolean inPrefix(String prefix) {
    return CacheKeysPolicy.startsWith(prefix, key);
  }

  /**
   * Strips {@code prefix} from {@link #key()} when it matches, or returns {@code null} otherwise.
   *
   * @param prefix the key prefix to strip, non-null and non-blank
   * @return the key suffix after {@code prefix}, or {@code null} when {@link #key()} does not
   *         start with {@code prefix}
   * @throws IllegalArgumentException when {@code prefix} is {@code null} or blank
   */
  public @Nullable String stripPrefix(String prefix) {
    return CacheKeysPolicy.stripPrefix(prefix, key);
  }

  /**
   * How long this node has held the lease as of this call, clamped at zero.
   *
   * <p>Measured on the same node-local monotonic clock that took the grant, so it is a duration
   * this node can answer alone — unlike the grant instant itself, which an absolute-looking number
   * invites callers to compare across nodes it cannot be compared with.
   *
   * @return the lease age, never negative
   */
  public Duration age() {
    return Duration.ofMillis(Math.max(0L, TimeSource.monotonicMillis() - grantedAtMonoMs));
  }

  /**
   * The node-local monotonic sample this lease was granted at, for the table's own expiry
   * arithmetic.
   *
   * @return the grant instant on the monotonic clock
   */
  long grantedAtMonoMs() {
    return grantedAtMonoMs;
  }

  /**
   * Whether this record grants heat. Package-private: a tombstone is table bookkeeping and never
   * reaches a caller — see the class documentation.
   *
   * @return whether the stamp is a HOT grant
   */
  boolean hot() {
    return stamp.isHot();
  }

  /**
   * Whether this record is a COOL tombstone. Package-private for the same reason as
   * {@link #hot()}.
   *
   * @return whether the stamp is a COOL decision
   */
  boolean cool() {
    return stamp.isCool();
  }

  @Override
  public boolean equals(@Nullable Object other) {
    return (
      other instanceof HeatLease lease &&
      grantedAtMonoMs == lease.grantedAtMonoMs &&
      key.equals(lease.key) &&
      stamp.equals(lease.stamp)
    );
  }

  @Override
  public int hashCode() {
    return Objects.hash(key, stamp, grantedAtMonoMs);
  }

  @Override
  public String toString() {
    return "HeatLease[key=" + key + ", stamp=" + stamp + ", grantedAtMonoMs=" + grantedAtMonoMs + "]";
  }

  /** Why a cluster heat lease ended. */
  public enum EndReason {
    /** A Worker COOL decision revoked the lease. */
    COOL,
    /** The issuing Worker incarnation is gone or restarted. */
    INCARNATION_DEAD,
    /** The bounded lease table evicted the entry. */
    EVICTED,
  }
}
