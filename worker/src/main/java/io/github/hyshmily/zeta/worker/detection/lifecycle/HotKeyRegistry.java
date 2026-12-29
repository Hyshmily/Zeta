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

import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.RuleBinding;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/**
 * The authoritative HOT set: who is hot, for how long, and under which rule.
 *
 * <p>
 * Three invariants hold here (design decisions: worker pipeline):
 *
 * <ol>
 * <li><b>Seat conservation.</b> {@code permits.availablePermits() + hotKeys.size() == capacity} at
 * every quiescent point. A promotion acquires before it inserts; a cool-down releases only when
 * {@code hotKeys.remove(key, entry)} reports that <em>this</em> thread removed <em>that</em> entry.
 * The two-argument remove is the single commit point: a one-argument remove would let a swept check
 * and a fired check each release the same seat.</li>
 * <li><b>Event identity.</b> The wheel schedules the entry object itself. Every removal retires it
 * ({@link HE#RETIRED}) under the stripe lock, so an evaluation reads the entry's own tombstone
 * instead of hashing the key for a second map lookup. A cooled-and-re-promoted key has a different
 * entry, so a stale event is discarded without a token and without a second release.</li>
 * <li><b>Version causality.</b> The decision version is allocated inside the lock that performs the
 * transition, so version order equals transition order even though the send happens later on
 * another thread.</li>
 * </ol>
 *
 * <p>
 * Both mutations and promotion take a per-key stripe lock; {@link #isHot} and {@link #isCurrent} are
 * lock-free map reads. All writers of the map take the same stripe, which makes "check then insert"
 * and "check then remove" safe without a second structure. A stripe holder may then take the owning
 * wheel's lock (stripe → wheel); the wheel never takes a stripe while holding its own lock, so the
 * order cannot invert.
 */
public class HotKeyRegistry {

  /** Stripe bounds: a power of two so the index is a mask. */
  private static final int MIN_STRIPES = 256;
  private static final int MAX_STRIPES = 4_096;

  private final WorkerDetectionMetrics metrics;
  private final AtomicLong decisionVersion;
  private final WindowProbe windowProbe;
  private final CoolingWheels wheels;

  private final AtomicInteger replayHoldCount = new AtomicInteger();
  private final ConcurrentHashMap<String, HE> hotKeys = new ConcurrentHashMap<>();
  private final LongAdder rejected = new LongAdder();
  private final ReentrantLock[] stripes;
  private final Semaphore permits;
  private final int stripeMask;
  private final int capacity;

  /**
   * The read-only window sum the LOW_QPS check needs, taken at the evaluation instant. The instant
   * is a parameter rather than a second clock sample: the evaluation already read the clock for the
   * deadline and the lateness metric, and a second reading can land in the next slice and answer a
   * different window than the one the check was scheduled for.
   */
  @FunctionalInterface
  public interface WindowProbe {
    /**
     * @param key   the cache key
     * @param nowMs the monotonic instant the sum is taken at
     * @return the key's sliding-window sum
     */
    long windowSumAt(String key, long nowMs);
  }

  /**
   * Creates the registry.
   *
   * @param capacity        HOT seats ({@code >= 1})
   * @param metrics         detection meters (a meter-less instance is a no-op)
   * @param decisionVersion Worker-wide causal version allocator
   * @param windowProbe     read-only window probe, normally {@code detector::windowSumAt}
   * @param wheels          the cool-down wheels the entries are scheduled on
   */
  public HotKeyRegistry(
    int capacity,
    WorkerDetectionMetrics metrics,
    AtomicLong decisionVersion,
    WindowProbe windowProbe,
    CoolingWheels wheels
  ) {
    this.wheels = wheels;
    this.metrics = metrics;
    this.capacity = capacity;
    this.windowProbe = windowProbe;
    this.decisionVersion = decisionVersion;
    this.permits = new Semaphore(capacity, false);
    // Size the stripe array to the seat count instead of leaving a 10k-seat registry on 256 stripes
    // (~39 keys per stripe): the lock is held across the LOW_QPS window read and the wheel re-arm,
    // so a collision serializes unrelated keys. The bounds keep a tiny deployment from allocating 4k
    // locks and a huge one from allocating a lock array larger than it can use.
    int wanted = Math.min(MAX_STRIPES, Math.max(MIN_STRIPES, capacity));
    int stripeCount = 1 << (Integer.SIZE - Integer.numberOfLeadingZeros(wanted - 1));
    this.stripeMask = stripeCount - 1;
    this.stripes = new ReentrantLock[stripeCount];
    for (int i = 0; i < stripeCount; i++) {
      stripes[i] = new ReentrantLock();
    }
  }

  /**
   * Whether the key currently holds a seat. Lock-free.
   *
   * @param key the cache key
   * @return {@code true} when an entry exists
   */
  public boolean isHot(String key) {
    return hotKeys.containsKey(key);
  }

  /**
   * Whether the given promotion version still owns the key's HOT seat. Lock-free.
   *
   * <p>A decision is produced under the stripe lock that performed its transition but submitted
   * after the lock is released, so the key can cool — or cool and re-promote — before delivery.
   * The promotion stands exactly while its entry is still the one in the map.
   *
   * @param key     the cache key
   * @param version the promotion's decision version
   * @return {@code true} while this exact promotion owns the key's seat
   */
  public boolean isCurrent(String key, long version) {
    HE entry = hotKeys.get(key);
    return entry != null && entry.version() == version;
  }

  /**
   * Promotes a key to HOT if a seat is free, and schedules its first check.
   *
   * <p>
   * The binding is the one {@code RuleResolver.resolveIfEligible} already checked against the
   * governing rule's {@code hotCount}; the registry takes only the seat/lifecycle decision and never
   * re-resolves or re-binds a rule. The returned entry is the promotion: a caller that holds it marks
   * the promotion submitted and builds the HOT decision without a second map lookup.
   *
   * <p>The promotion instant is sampled under the stripe lock, so the entry's lifetime and its first
   * cool-down deadline start when the transition commits (design decisions: worker detection).
   *
   * <p>The exhausted-seat check runs before the stripe lock so a full seat table rejects without
   * contending on the stripes that cooling threads need to release seats (design decisions: worker
   * cooling).
   *
   * @param key     the cache key
   * @param binding the eligible rule binding the key was resolved under
   * @return the committed entry, or {@code null} when the key is already hot or no seat is available
   */
  @Nullable
  public HE promote(String key, RuleBinding binding) {
    if (permits.availablePermits() == 0) {
      // No seat can be taken right now. A key that is already hot is not a rejection; any other key
      // is refused without touching the stripe, and its next report retries once a cool-down frees a
      // seat.
      if (!hotKeys.containsKey(key)) {
        rejected.increment();
      }
      return null;
    }
    int hash = spread(key);
    ReentrantLock lock = stripe(hash);
    lock.lock();
    try {
      return promoteLocked(hash, key, binding);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Promotes under the key's stripe lock: takes the seat, schedules the entry's first check and
   * then publishes the entry.
   *
   * <p>The schedule precedes the map publication, so an entry visible to the lock-free repair scan
   * already has a wheel owner.
   *
   * @param hash    the key's spread hash, reused for the wheel selection
   * @param key     the cache key
   * @param binding the eligible rule binding
   * @return the committed entry, or {@code null} when the key is already hot or no seat is available
   */
  @Nullable
  private HE promoteLocked(int hash, String key, RuleBinding binding) {
    if (hotKeys.containsKey(key)) {
      return null;
    }
    if (!permits.tryAcquire()) {
      rejected.increment();
      return null;
    }

    long version = decisionVersion.incrementAndGet();
    HE entry = new HE(key, binding, TimeSource.monotonicMillis(), version);
    TimerWheel wheel = wheels.select(hash);
    wheel.schedule(entry);
    hotKeys.put(key, entry);
    binding.recordPromotion();
    return entry;
  }

  /**
   * Promotes a replayed key to HOT with a {@link HE#REPLAY_HOLD} window lasting {@code holdMs}.
   *
   * <p>Never evicts an organic hot key and leaves {@link #rejected()} untouched; returns {@code null}
   * when the key already holds a seat or every seat is occupied.
   *
   * @param key     the cache key
   * @param binding the active rule binding resolved for {@code key}
   * @param holdMs  hold duration in milliseconds ({@code >= 1})
   * @return the committed replay entry, or {@code null} when already hot or at capacity
   */
  @Nullable
  public HE promoteReplay(String key, RuleBinding binding, long holdMs) {
    if (hotKeys.containsKey(key) || permits.availablePermits() == 0) {
      return null;
    }
    int hash = spread(key);
    ReentrantLock lock = stripe(hash);
    lock.lock();
    try {
      return promoteReplayLocked(hash, key, binding, holdMs);
    } finally {
      lock.unlock();
    }
  }

  @Nullable
  private HE promoteReplayLocked(int hash, String key, RuleBinding binding, long holdMs) {
    if (hotKeys.containsKey(key) || !permits.tryAcquire()) {
      return null;
    }

    long now = TimeSource.monotonicMillis();
    long version = decisionVersion.incrementAndGet();
    long due = saturatedAdd(now, holdMs);
    HE entry = new HE(key, binding, now, version, due, HE.REPLAY_HOLD);
    TimerWheel wheel = wheels.select(hash);
    wheel.schedule(entry);
    replayHoldCount.incrementAndGet();
    hotKeys.put(key, entry);
    binding.recordPromotion();
    return entry;
  }

  private static long saturatedAdd(long instant, long positiveMs) {
    long sum = instant + positiveMs;
    return sum < instant ? Long.MAX_VALUE : sum;
  }

  /**
   * Undoes a promotion whose HOT decision never reached the wire.
   *
   * <p>
   * Called for a synchronous enqueue refusal and for every terminal drop on the delivery path. The
   * HOT never reached any App, so this is not a rollback of a published state — it is "the promotion
   * never happened". Without it a dropped HOT would hold its seat until the key cooled on its own,
   * and under {@code COOL_FOR_LOW_QPS} a key that stays hot never cools: enough drops would fill the
   * seat cap and disable detection. Identity-guarded, so a concurrent cool-and-re-promote cannot be
   * undone by a stale failure; the promotion is recorded as aborted, keeping
   * {@code promotions == cools + aborted + active} checkable.
   *
   * <p>The lock-free pre-check is exact: decision versions are monotonic, an entry's version is
   * final, and a version's insert is visible to the delivery path before any abort of that version
   * can be observed, so a version that is not current can never become current again. Most
   * delivery-path aborts are no-ops for a superseded or already-cooled key, and those return
   * without taking the stripe lock (design decisions: worker detection).
   *
   * @param key     the cache key
   * @param version the decision version of the promotion to undo
   */
  public void abort(String key, long version) {
    if (!isCurrent(key, version)) {
      return;
    }
    int hash = spread(key);
    ReentrantLock lock = stripe(hash);
    lock.lock();
    try {
      HE entry = hotKeys.get(key);
      if (entry != null && entry.version() == version && removeAndRelease(entry, wheels.select(hash))) {
        entry.binding().recordAbort();
        metrics.countAbortedPromotion();
      }
    } finally {
      lock.unlock();
    }
  }

  /**
   * Evaluates one due check, applying its verdict.
   *
   * <p>
   * The fired entry is re-checked under the lock: a cool or an abort since it was scheduled retired
   * it, and the tombstone discards the event without a second map lookup. A concurrent re-arm that
   * moved {@code nextCheckAt} forward makes this evaluation re-link the fresh deadline instead of
   * reading the window. The owner also clears the node's {@code DETACHED} hand-off here, so a repair
   * that lost the stripe race sees a decided entry instead of re-linking it behind this evaluation.
   *
   * <p>
   * The re-arm and the cool-down both move the entry's wheel node inside this critical section, which
   * makes the wheel's deadline, the map membership and the seat permit one atomic transition. The
   * check records its lateness against the deadline this call is about to replace.
   *
   * @param fired the entry the wheel fired; must have come from this registry
   * @return the COOL decision when this call released the seat, otherwise {@code null}
   */
  @Nullable
  public ZetaDecision evaluate(HE fired) {
    int hash = spread(fired.key());
    return evaluate(fired, hash, wheels.select(hash));
  }

  /**
   * Evaluates one due check on the wheel that handed it over.
   *
   * <p>The cool-down owner already advances a specific wheel, so it passes that wheel instead of
   * making the registry re-select it from the key's hash; the stripe is still derived from the hash,
   * which is what makes the wheel's keys share this lock with nobody else.
   *
   * @param fired the entry the wheel fired
   * @param wheel the wheel that detached it
   * @return the COOL decision when this call released the seat, otherwise {@code null}
   */
  @Nullable
  ZetaDecision evaluate(HE fired, TimerWheel wheel) {
    return evaluate(fired, spread(fired.key()), wheel);
  }

  @Nullable
  private ZetaDecision evaluate(HE fired, int hash, TimerWheel wheel) {
    ReentrantLock lock = stripe(hash);
    lock.lock();
    try {
      // The wheel handed the node over as DETACHED and left it that way: a concurrent repair must
      // still defer to this evaluation. The stripe lock now serializes the two, so the owner can
      // clear the state before re-linking or classifying the entry.
      if (fired.wheelState == TimerWheel.DETACHED) {
        fired.wheelState = TimerWheel.UNSCHEDULED;
      }
      if (fired.retired()) {
        return null;
      }

      long now = TimeSource.monotonicMillis();
      if (now < fired.nextCheckAt) {
        // A concurrent re-arm moved the deadline after the wheel detached the node. Re-link the
        // fresh deadline; the node is UNSCHEDULED, so this is the schedule, not a move.
        wheel.reschedule(fired);
        return null;
      }

      // The check is due and this call owns it. Sample the lateness against the deadline that is
      // about to be replaced; a concurrent repair cannot move it under the same stripe lock.
      metrics.recordCoolingLateness(Math.max(0L, now - fired.nextCheckAt));

      HotKeyRule rule = fired.binding().rule();
      boolean wasReplayHold = fired.isReplayHold();
      if (rule.isExpire()) {
        if (wasReplayHold) {
          long currentSum = windowProbe.windowSumAt(fired.key(), now);
          long ruleTotal = rule.hasShare() ? fired.binding().trafficSumAt(now) : 0L;
          // Uses 2-arg eligible intentionally: steady peak traffic during hold already raised the
          // EWMA baseline, so re-checking surgeRatio would falsely expire an active hot key.
          if (rule.eligible(currentSum, ruleTotal)) {
            rearmNextProbe(fired, rule.firstDue(now), HE.NOT_BELOW, wheel);
            replayHoldCount.decrementAndGet();
            metrics.countReplayGraduated();
            return null;
          }
          return markTerminal(fired, wheel, WorkerDetectionMetrics.CoolReason.REPLAY_EXPIRE);
        }
        return markTerminal(fired, wheel, WorkerDetectionMetrics.CoolReason.EXPIRE);
      }

      // A recovered window re-arms from now and clears the dwell; a window still below the cool band
      // cools immediately from a replay hold or keeps/starts the LOW_QPS dwell otherwise.
      long currentSum = windowProbe.windowSumAt(fired.key(), now);
      long ruleTotal = rule.hasShare() ? fired.binding().trafficSumAt(now) : 0L;
      if (!rule.belowCoolBand(currentSum, ruleTotal)) {
        rearmNextProbe(fired, rule.firstDue(now), HE.NOT_BELOW, wheel);
        if (wasReplayHold) {
          replayHoldCount.decrementAndGet();
          metrics.countReplayGraduated();
        } else {
          metrics.countRecheck();
        }
        return null;
      }
      if (wasReplayHold) {
        return markTerminal(fired, wheel, WorkerDetectionMetrics.CoolReason.REPLAY_EXPIRE);
      }
      long belowSince = fired.belowSince == HE.NOT_BELOW ? now : fired.belowSince;
      if (now - belowSince >= rule.lowQpsForMs()) {
        return markTerminal(fired, wheel, WorkerDetectionMetrics.CoolReason.LOW_QPS);
      }
      rearmNextProbe(fired, rule.nextDue(now, belowSince), belowSince, wheel);
      return null;
    } finally {
      lock.unlock();
    }
  }

  /**
   * Re-links every entry whose registered check is missing.
   *
   * <p>
   * An unscheduled node has no wheel owner, so the scan re-links it on the first sweep. A node still
   * linked in a wheel is only late — moving it would take every stripe and wheel lock again while
   * the wheel thread is already catching up, amplifying exactly the pause that made it late. A
   * detached node is already in the owner's batch and is left alone. The scan is only a hint: the
   * stripe lock re-checks the predicate, so a check the owner handled between scan and lock is left
   * alone. The wheel stays the only evaluator; a dead wheel owner cannot be replaced here, and the
   * App's hot hard TTL bounds the keys it held.
   *
   * @return the number of lost checks the scan re-linked
   */
  public int repair() {
    int repaired = 0;
    for (HE candidate : hotKeys.values()) {
      if (!needsRepair(candidate)) {
        continue;
      }

      int hash = spread(candidate.key());
      ReentrantLock lock = stripe(hash);
      lock.lock();
      try {
        if (candidate.retired() || !needsRepair(candidate)) {
          continue;
        }
        // The wheel is the only evaluator: re-link the lost node and wake its owner. A node the
        // owner detached between the check and the wheel lock is a no-op, not a repair.
        if (wheels.select(hash).reschedule(candidate)) {
          repaired++;
        }
      } finally {
        lock.unlock();
      }
    }
    return repaired;
  }

  /**
   * Whether the entry's check is lost. Only {@link TimerWheel#UNSCHEDULED} means no owner: a node
   * linked in a bucket or detached into the owner's batch is still the wheel's responsibility.
   *
   * @param entry the candidate entry
   * @return {@code true} when the scan should re-link the entry
   */
  private static boolean needsRepair(HE entry) {
    return entry.wheelState == TimerWheel.UNSCHEDULED;
  }

  /** @return the number of keys currently holding a seat */
  public int size() {
    return hotKeys.size();
  }

  /** @return the number of live seats still in {@link HE#REPLAY_HOLD} */
  public int replayHoldCount() {
    return replayHoldCount.get();
  }

  /**
   * The highest decision version this Worker has allocated.
   *
   * <p>Read before a connect-time snapshot walks the set: a promotion allocates its version before
   * it publishes the entry, so every entry the walk misses is above this value. The App's
   * difference-revoke only touches leases at or below the fence, which is what keeps it from ending
   * a grant the snapshot simply had not seen yet.
   *
   * @return the newest allocated version, {@code 0} before the first decision
   */
  public long lastDecisionVersion() {
    return decisionVersion.get();
  }

  /**
   * A zero-copy, weakly consistent view of the live HOT set, for the connect-time snapshot.
   *
   * @return the entries that hold a seat as the walk passes their bin
   */
  public Collection<HE> hotEntries() {
    return Collections.unmodifiableCollection(hotKeys.values());
  }

  /** @return the seat capacity */
  public int capacity() {
    return capacity;
  }

  /** @return cumulative promotions refused because every seat was taken */
  public long rejected() {
    return rejected.sum();
  }

  /**
   * Free seats. With {@link #size()} this must always sum to
   * {@link #capacity()}.
   *
   * @return the semaphore's available permits
   */
  int availableSeats() {
    return permits.availablePermits();
  }

  /**
   * The entry for a key, for diagnostics.
   *
   * @param key the cache key
   * @return the entry, or {@code null} when the key is not hot
   */
  @Nullable
  public HE entry(String key) {
    return hotKeys.get(key);
  }

  /**
   * Registers the next check for an entry that stays hot.
   *
   * <p>Called under the key lock. Sets the next deadline, writes {@code belowSince} only when it
   * changes (a key that stayed above its cool band already holds {@link HE#NOT_BELOW}, so
   * rewriting it would issue a needless volatile store and fence), and links the node in the wheel.
   *
   * @param entry      the entry
   * @param due        the next deadline, monotonic milliseconds
   * @param belowSince the dwell start to publish, or {@link HE#NOT_BELOW}
   * @param wheel      the entry's wheel
   */
  private void rearmNextProbe(HE entry, long due, long belowSince, TimerWheel wheel) {
    entry.nextCheckAt = due;
    if (entry.belowSince != belowSince) {
      entry.belowSince = belowSince;
    }
    wheel.reschedule(entry);
  }

  /**
   * Releases the seat, if this call is the one that removes the entry. The two-argument remove is
   * the whole guard: {@code false} means a competing due check already committed the cool-down, and
   * this call must not release a second permit. Called under the key lock.
   *
   * @return the cool-down decision, or {@code null} when the entry was already gone
   */
  @Nullable
  private ZetaDecision markTerminal(HE entry, TimerWheel wheel, WorkerDetectionMetrics.CoolReason reason) {
    if (!removeAndRelease(entry, wheel)) {
      return null;
    }
    entry.binding().recordCool();
    metrics.countCoolReason(reason);
    return ZetaDecision.cool(entry.key(), decisionVersion.incrementAndGet());
  }

  /**
   * The one seat-release protocol: unlink the entry from the map, retire it, return its permit and
   * deschedule its wheel node. The identity-matched map removal is the commit point — a concurrent
   * cool-down or abort that lost it must not release a second permit. Called under the key's stripe
   * lock; the wheel node is removed after the permit so the seat is released exactly once whatever
   * later step throws.
   *
   * @param entry the entry this call believes it owns
   * @param wheel the wheel the entry is scheduled on
   * @return {@code true} when this call removed the entry and released its seat
   */
  private boolean removeAndRelease(HE entry, TimerWheel wheel) {
    if (!hotKeys.remove(entry.key(), entry)) {
      return false;
    }
    if (entry.isReplayHold()) {
      replayHoldCount.decrementAndGet();
    }
    entry.retire();
    permits.release();
    wheel.deschedule(entry);
    return true;
  }

  /** The spread of a key's hash, shared by the stripe and wheel selections. */
  private static int spread(String key) {
    int hash = key.hashCode();
    return hash ^ (hash >>> 16);
  }

  private ReentrantLock stripe(int spreadHash) {
    return stripes[spreadHash & stripeMask];
  }
}
