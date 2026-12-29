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
package io.github.hyshmily.zeta.worker.detection.lifecycle;

import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import org.jspecify.annotations.Nullable;

/**
 * One HOT seat.
 *
 * <p><b>Membership is state.</b> An entry's presence in the registry's map is the whole of "this
 * key is HOT"; there is no {@code state} enum and no pending/active transition field. Cooling
 * removes the entry, and removal is the single point at which the seat is released.
 *
 * <p><b>The entry is also the cool-down timer's node.</b> Its wheel links, link state and
 * {@code nextCheckAt} deadline belong to its {@link TimerWheel} (design decisions: worker
 * cooling).
 *
 * <p>Fields are written under the key's stripe lock; {@link #belowSince} and {@link #nextCheckAt}
 * are additionally {@code volatile} so the endpoint can read them lock-free. The wheel links are
 * guarded by the owning wheel's lock. {@link #wheelState} is written under that lock except for one
 * hand-off: the registry clears {@code DETACHED} to {@code UNSCHEDULED} under the key's stripe lock
 * after {@link TimerWheel#pollDetached()} has removed the node from every list. A stale read of the
 * volatile fields costs a misleading diagnostic, never a wrong decision.
 */
public final class HE {

  /** Sentinel for "not below the LOW_QPS band"; no monotonic clock reaches it. */
  public static final long NOT_BELOW = Long.MAX_VALUE;

  /** Sentinel for "holding a replayed key until traffic confirmation"; no monotonic clock reaches it. */
  public static final long REPLAY_HOLD = Long.MIN_VALUE + 1L;

  /** Sentinel for "removed from the registry"; no monotonic clock reaches it. */
  static final long RETIRED = Long.MIN_VALUE;

  /**
   * The binding captured at promotion: the rule that judged the key and the counters of its id.
   * Keeping it in the entry makes a cool-down or an abort two field reads instead of a second
   * lookup through the published rule set.
   */
  private final RuleBinding binding;

  /** Promotion instant on the monotonic axis. {@code COOL_FOR_EXPIRE} counts from here. */
  private final long promotedAt;

  /** The decision version carried by this promotion. */
  private final long version;

  /** The cache key this entry was promoted for; the wheel and the map identity guard both use it. */
  private final String key;

  /** Deadline of the scheduled check, and the timer's variable time. Monotonic milliseconds. */
  volatile long nextCheckAt;

  /**
   * The LOW_QPS dwell start, written under the key's stripe lock and read by the endpoint.
   * {@link #NOT_BELOW} means the key is hot but at or above its cool band, {@link #REPLAY_HOLD}
   * marks a key holding a predictive replay window, and {@link #RETIRED} means the entry left the
   * registry; every other value is the instant it first dropped below the band. All sentinels are
   * outside any monotonic instant, so zero and negative timestamps stay real.
   */
  volatile long belowSince = NOT_BELOW;

  /** Previous node in the owning wheel's bucket (or pending) list; null when unscheduled. */
  @Nullable
  HE wheelPrev;

  /** Next node in the owning wheel's bucket (or pending) list; null when unscheduled. */
  @Nullable
  HE wheelNext;

  /**
   * The node's wheel relation: {@link TimerWheel#UNSCHEDULED}, {@link TimerWheel#SCHEDULED} or
   * {@link TimerWheel#DETACHED}.
   *
   * <p>Written under the wheel lock, except the {@code DETACHED -> UNSCHEDULED} hand-off in
   * {@link HotKeyRegistry#evaluate(HE)} after the node has left every list; that write runs under the
   * key's stripe lock. {@code volatile} publishes the transition to a concurrent
   * {@code reschedule}/{@code deschedule}.
   */
  volatile int wheelState;

  HE(String key, RuleBinding binding, long promotedAt, long version) {
    this(key, binding, promotedAt, version, binding.rule().firstDue(promotedAt), NOT_BELOW);
  }

  HE(String key, RuleBinding binding, long promotedAt, long version, long nextCheckAt, long belowSince) {
    this.key = key;
    this.binding = binding;
    this.promotedAt = promotedAt;
    this.version = version;
    this.nextCheckAt = nextCheckAt;
    this.belowSince = belowSince;
  }

  /** The bucket and pending sentinels: a self-linked node that is never scheduled or evaluated. */
  @SuppressWarnings({ "NullAway", "NullAway.Init" })
  private HE() {
    this.key = null;
    this.binding = null;
    this.promotedAt = 0L;
    this.version = 0L;
    this.wheelNext = this;
    this.wheelPrev = this;
  }

  /** Creates the wheel's self-linked bucket/pending sentinel; it is never scheduled or evaluated. */
  static HE sentinel() {
    return new HE();
  }

  /** @return the cache key this entry was promoted for */
  public String key() {
    return key;
  }

  /** @return the rule this key was promoted under */
  public HotKeyRule rule() {
    return binding.rule();
  }

  /** @return the rule and counters this key was promoted under */
  public RuleBinding binding() {
    return binding;
  }

  /** @return promotion instant, monotonic milliseconds */
  public long promotedAt() {
    return promotedAt;
  }

  /** @return the promotion's decision version */
  public long version() {
    return version;
  }

  /**
   * The LOW_QPS dwell start as exposed to readers.
   *
   * <p>{@link #RETIRED} and {@link #REPLAY_HOLD} are internal state sentinels, not clock readings:
   * both report {@link #NOT_BELOW}, the same answer a live entry above its cool band gives. Keeping
   * the translation here lets a caller make one volatile read and subtract without guarding extra
   * sentinels; every other raw value is a real monotonic instant, including zero and negatives.
   *
   * @return the LOW_QPS dwell start, or {@link #NOT_BELOW} when the key is not below the band,
   *         is holding a replay window, or has been retired
   */
  public long belowSince() {
    long since = belowSince;
    return since == RETIRED || since == REPLAY_HOLD ? NOT_BELOW : since;
  }

  /** @return whether this entry is holding a predictive replay window awaiting graduation */
  public boolean isReplayHold() {
    return belowSince == REPLAY_HOLD;
  }

  /** @return whether this entry has been removed from the registry and can only be discarded */
  public boolean retired() {
    return belowSince == RETIRED;
  }

  /**
   * Marks this entry removed. Called under the key's stripe lock, after the identity-matched map
   * removal; the tombstone is what lets a fired event tell a live successor from its own retired
   * reference without a second map lookup.
   */
  void retire() {
    belowSince = RETIRED;
  }

  /** @return the due time of the registered check, monotonic milliseconds */
  public long nextCheckAt() {
    return nextCheckAt;
  }
}
