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
package io.github.hyshmily.zeta.worker.dispatch;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.ZetaDecision;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import jakarta.annotation.PreDestroy;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Queue;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.context.SmartLifecycle;

/**
 * The single submission point for Worker decisions: one HOT queue, one COOL queue, and a drain thread
 * that rate-limits both.
 *
 * <p>
 * A COOL releases a seat and a HOT spends one, so the two decisions get separate queues and token
 * buckets: a mass-heat wave of promotions must not delay the demotions that make room for them. The
 * drain sends COOL first, then HOT, each capped by its per-round burst; a submission only offers to a
 * bounded queue and never waits for a send. A COOL already superseded by a newer HOT yields one round
 * when the HOT lane can send, so the next pass drops the obsolete demotion in memory instead of
 * demoting and re-promoting every App.
 *
 * <p>
 * Newer decisions make older ones obsolete through the older item's own hand-off word. An older HOT
 * is dropped before the offer when a newer decision is already pending, and before the funnel when its
 * registry promotion is gone; an older COOL is always retained as the fallback demotion and is
 * suppressed only by the broadcaster's accepted record. A decision older than
 * {@code max-decision-age-ms} is dropped at the funnel after the in-memory state machine proves it
 * would otherwise be sent.
 *
 * <p>
 * Delivery is fire-and-forget: a decision is sent once and never retried. A HOT that reached no
 * session, or whose send call failed, returns its seat through {@link Rollback}, identity-guarded by
 * the decision version so a later promotion of the same key is never undone. A refused submission
 * returns {@code false} so the
 * caller aborts its own promotion; a submission dropped because a newer decision is already pending
 * aborts internally and returns {@code true}.
 *
 * <p>
 * <b>A connect-time snapshot runs here too.</b> It is not a decision and spends no token, but it must
 * be <em>produced</em> by the same thread: it reads the version fence and then walks the HOT set, and
 * only the drain's single thread can guarantee that no HOT it missed was sent between two chunks of
 * the snapshot that describes it (see {@link HotSnapshotPublisher}).
 *
 * <p>
 * design decisions: decision delivery
 */
@Slf4j
@Internal
public class DecisionDispatcher implements SmartLifecycle {

  /**
   * Retry pace after a failed send; the transport, not a token bucket, is the reason to pause.
   */
  private static final long FAILURE_BACKOFF_MS = 10L;

  /**
   * Most queue items one lane may process in a round. Sends are separately capped by the lane burst;
   * this bound keeps a continuously refilled lane of terminal items from monopolizing the single
   * drain thread.
   */
  private static final int LANE_WORK_BUDGET = 1_024;

  /**
   * Pending item lifecycle, one orthogonal bit per fact. {@link #UNQUEUED} is the construction state:
   * the item is not visible to the drain until {@link Pending#enqueue(int)} runs immediately before
   * the queue offer, so a refused offer returns it to a state no other thread has observed.
   * {@link #QUEUED} records the successful offer; {@link #OWNED} records that exactly one thread owns
   * the item's terminal outcome. Every lifecycle bit is disjoint from the flags below, so an
   * ownership tryClaim and a supersede mark never invalidate each other.
   */
  private static final int UNQUEUED = 0;
  private static final int QUEUED = 1;
  private static final int OWNED = 1 << 1;

  /**
   * Set when a newer decision for the key is already published: on the map value it displaced, or on
   * an older COOL queued behind a newer item. The drain skips the identity removal for such an item
   * because the map points at, or past, a different item. It is also set by
   * {@link Pending#drop()} on an older HOT that is never offered, which is how
   * {@link #submit} recognises that drop without a second result channel.
   */
  private static final int SUPERSEDED_BY_PENDING = 1 << 2;

  /**
   * Set by the first round in which a cool head yields to a newer pending HOT. The bit lives on the
   * item, so a head that has yielded once sends on the next round and the dispatcher keeps no
   * reference to a processed item.
   */
  private static final int YIELDED_ONCE = 1 << 3;

  /** A HOT was offered to the hot lane, which the parked drain saw as empty. */
  private static final int WAKE_HOT = 1;

  /** A COOL was offered to the cool lane, which the parked drain saw as empty. */
  private static final int WAKE_COOL = 1 << 1;

  /**
   * A submission displaced an already queued HOT decision for its key, so the hot lane's head may
   * have become terminal in place without either lane becoming non-empty.
   */
  private static final int WAKE_SUPERSEDE = 1 << 2;

  /** A connect-time snapshot was queued, which the parked drain saw as an empty snapshot queue. */
  private static final int WAKE_SNAPSHOT = 1 << 3;

  /**
   * Snapshot publications one round may run. Each walks the whole HOT set, so a burst of reconnects
   * must not hold the decision lanes behind a long series of walks.
   */
  private static final int SNAPSHOT_BUDGET = 2;

  private static final VarHandle WAKE_MASK;

  static {
    try {
      WAKE_MASK = MethodHandles.lookup().findVarHandle(DecisionDispatcher.class, "wakeMask", int.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /** Hands an undelivered HOT promotion back to the registry. */
  @FunctionalInterface
  public interface Rollback {
    /**
     * @param key             the key whose promotion is undone
     * @param decisionVersion the version of the HOT decision that never reached the wire
     */
    void abort(String key, long decisionVersion);

    /**
     * A no-op callback for constructions that do not own a registry (tests, embedded use).
     */
    Rollback NOOP = (key, decisionVersion) -> {};
  }

  /**
   * Reads the registry's current promotion for a key: whether the transition that allocated the HOT's
   * version still owns the key's seat.
   */
  @FunctionalInterface
  public interface Probe {
    /**
     * @param key             the key the decision is about
     * @param decisionVersion the version of the HOT decision
     * @return {@code true} while the registry still holds exactly this promotion
     */
    boolean isCurrent(String key, long decisionVersion);

    /**
     * A probe that never reports a promotion stale, for constructions without a registry.
     */
    Probe ALWAYS = (key, decisionVersion) -> true;
  }

  /**
   * A decision, the instant its queue residency ends, and the hand-off state between {@link #submit}
   * and the drain.
   *
   * <p>
   * All hand-off facts — not yet offered, queued, owned, displaced, yielded — live in one
   * {@code volatile int} updated through {@link #STATE}, so the item stays one small allocation and
   * the submitter and the drain never maintain two overlapping status fields.
   */
  private static final class Pending {

    private volatile int state = UNQUEUED;
    private static final VarHandle STATE;

    static {
      try {
        STATE = MethodHandles.lookup().findVarHandle(Pending.class, "state", int.class);
      } catch (ReflectiveOperationException e) {
        throw new ExceptionInInitializerError(e);
      }
    }

    /**
     * First monotonic instant at which the decision is expired, from the queue's residency bound.
     */
    final long expiresAtMs;

    final ZetaDecision decision;

    /**
     * Whether offering this item displaced a queued decision for the same key. Written and read by
     * the submitting thread only, so it needs no atomic: it decides the wake bits below.
     */
    boolean supersededPrevious;

    Pending(ZetaDecision decision, long expiresAtMs) {
      this.decision = decision;
      this.expiresAtMs = expiresAtMs;
    }

    /**
     * Publishes the item as queued with every lifecycle flag already in the word and offers it to
     * the lane. Called immediately before the offer, so the drain can only observe the finished
     * state; no other thread can see the item yet, so the write needs no CAS. A refused offer
     * returns the item to the construction state, which no other thread has observed.
     *
     * @param queue        the lane queue to offer to
     * @param initialFlags the lifecycle bits decided under the bucket lock
     * @return {@code true} when the queue accepted the item
     */
    boolean enqueue(ArrayBlockingQueue<Pending> queue, int initialFlags) {
      state = QUEUED | initialFlags;
      if (queue.offer(this)) {
        return true;
      }
      state = UNQUEUED;
      return false;
    }

    /**
     * @return whether the queue offer was refused, so this item never became visible
     */
    boolean refused() {
      return state == UNQUEUED;
    }

    /**
     * Takes ownership of a queued item; {@code false} when it was never queued or already owned.
     *
     * <p>
     * One atomic read-modify-write with no retry loop: the ownership bit is disjoint from every other
     * lifecycle flag, so a concurrent {@link #supersede()} cannot invalidate this tryClaim and force a
     * re-read.
     */
    boolean tryClaim() {
      int previous = (int) STATE.getAndBitwiseOr(this, OWNED);
      return (previous & (QUEUED | OWNED)) == QUEUED;
    }

    /**
     * @return whether some thread already took ownership of this item's terminal outcome
     */
    boolean owned() {
      return (state & OWNED) != 0;
    }

    /**
     * Marks this item as displaced in {@link #queued} by a newer decision.
     */
    void supersede() {
      // The bit is disjoint from QUEUED/OWNED, so the OR cannot disturb a concurrent tryClaim.
      STATE.getAndBitwiseOr(this, SUPERSEDED_BY_PENDING);
    }

    /**
     * Marks this item's one allowed yield to a newer pending HOT.
     *
     * <p>The bit is disjoint from every lifecycle flag, so one atomic OR both tests and sets it
     * without a retry loop. A head that has already yielded returns {@code false} and is sent on
     * this round instead of yielding again.
     *
     * @return {@code true} when this call set the bit; {@code false} when the head had already
     *         yielded
     */
    boolean tryMarkYielded() {
      return ((int) STATE.getAndBitwiseOr(this, YIELDED_ONCE) & YIELDED_ONCE) == 0;
    }

    /**
     * Marks an older HOT dropped before its offer because a newer decision is pending. The QUEUED
     * bit stays clear, so {@link #dropped()} can tell this path from an item that was actually
     * queued.
     */
    void drop() {
      state = SUPERSEDED_BY_PENDING;
    }

    /**
     * @return whether this HOT was dropped before the offer because a newer decision was pending
     */
    boolean dropped() {
      return state == SUPERSEDED_BY_PENDING;
    }

    /**
     * @return whether a newer decision for this key was published while this item was queued
     */
    boolean superseded() {
      return (state & SUPERSEDED_BY_PENDING) != 0;
    }

    /** @return the causal decision version */
    long version() {
      return decision.decisionVersion();
    }

    /** @return the decision's cache key */
    String key() {
      return decision.cacheKey();
    }

    /** @return the decision kind */
    DecisionKind kind() {
      return decision.kind();
    }

    /** @return whether this item carries a HOT decision */
    boolean hot() {
      return kind() == DecisionKind.HOT;
    }
  }

  /**
   * One queue and its token bucket. The two lanes differ only in capacity, rate and burst; the drain
   * logic is identical and lives in {@link #drain(Lane)}.
   *
   * <p>
   * The queue is a strict multi-producer/single-consumer channel: only the drain thread removes
   * items, and it removes each one exactly once. A look-ahead slot keeps the head between the
   * readiness test, the terminal classification and the send, so one item costs one
   * {@link ArrayBlockingQueue} lock acquisition instead of a {@code peek} followed by a
   * {@code poll}. The producers never touch the slot.
   */
  private static final class Lane {

    private final ArrayBlockingQueue<Pending> queue;
    private final int burst;
    private final int rate;

    /** Touched only by the drain thread. */
    private double tokens;

    /**
     * The head the drain already removed from the queue, held until this thread settles or sends it.
     * Written only by the drain thread; {@code volatile} so the depth gauges can count it.
     */
    private volatile @Nullable Pending peeked;

    private Lane(int capacity, int rate, int burst) {
      this.rate = rate;
      this.burst = burst;
      this.queue = new ArrayBlockingQueue<>(capacity);
    }

    /**
     * The lane's head, taking it out of the queue on the first call after the slot was consumed.
     *
     * @return the head, or {@code null} when the lane holds nothing
     */
    @Nullable
    private Pending peek() {
      Pending head = peeked;
      if (head == null) {
        head = queue.poll();
        peeked = head;
      }
      return head;
    }

    /**
     * Consumes the look-ahead slot.
     *
     * @return the head that was held, or {@code null} when the slot was empty
     */
    @Nullable
    private Pending consumePeeked() {
      Pending head = peeked;
      peeked = null;
      return head;
    }

    private boolean isEmpty() {
      return peeked == null && queue.isEmpty();
    }

    private int depth() {
      return queue.size() + (peeked != null ? 1 : 0);
    }

    /**
     * Refills at the sustained rate, capped at one second of budget or the per-round burst when that
     * is larger. A burst above the rate would otherwise be unreachable: the bucket would cap the
     * round below the configured burst, silently ignoring the setting.
     */
    private void refill(double elapsedSeconds) {
      tokens = Math.min(Math.max(rate, burst), tokens + elapsedSeconds * rate);
    }

    /**
     * Nanoseconds until this lane can make progress without a new submission: the first token, or the
     * queued head reaching its age bound. The caller passes the head it already peeked, so a wait
     * bound costs no second queue visit.
     *
     * @param head  the lane's head, or {@code null} when the lane is empty
     * @param nowMs the monotonic sample of this wait
     * @return nanoseconds to the earlier of the two events, or {@link Long#MAX_VALUE} when the lane
     *         cannot act on its own
     */
    private long nanosToNextEvent(@Nullable Pending head, long nowMs) {
      if (head == null) {
        return Long.MAX_VALUE;
      }
      if (tokens >= 1.0d) {
        return 0L;
      }
      long nanosToToken = (long) Math.ceil(((1.0d - tokens) * 1_000_000_000.0d) / rate);
      long nanosToExpiry = TimeUnit.MILLISECONDS.toNanos(saturatedRemainingMs(head.expiresAtMs, nowMs));
      return Math.min(nanosToToken, nanosToExpiry);
    }

    /**
     * Remaining milliseconds to the head's expiry, saturated at both ends. A plain subtraction
     * overflows when the expiry is the {@link Long#MAX_VALUE} sentinel and the monotonic clock is
     * negative, turning an effectively unbounded wait into a non-positive one.
     */
    private static long saturatedRemainingMs(long expiresAtMs, long nowMs) {
      long remaining = expiresAtMs - nowMs;
      if (((expiresAtMs ^ nowMs) & (expiresAtMs ^ remaining)) < 0L) {
        return expiresAtMs > nowMs ? Long.MAX_VALUE : 0L;
      }
      return Math.max(0L, remaining);
    }
  }

  /**
   * What one round settled. {@code sent} drives the token accounting; {@code processed} also counts
   * items that ended in memory, so a round that only discarded terminal decisions still advances the
   * loop instead of waiting for a token.
   */
  private record RoundResult(int sent, int processed) {
    private static final RoundResult NONE = new RoundResult(0, 0);
  }

  private final WorkerDetectionMetrics metrics;
  private final WorkerBroadcaster broadcaster;
  private final Rollback rollback;
  private final Probe probe;

  /**
   * Newest queued or in-flight decision per key; the value is the queue item itself, so a newer
   * submission marks the displaced item through its own state word instead of boxing a version or
   * forcing the drain to hash the key again. Every terminal outcome removes the entry when it still
   * maps to that item, so the map is bounded by the queues. The offer and the publication are one
   * per-key step (see {@link #submit}).
   */
  private final ConcurrentHashMap<String, Pending> queued = new ConcurrentHashMap<>();

  /**
   * Connect-time snapshot publications waiting for the drain thread. Unbounded in theory, but only
   * one entry per session open, and each entry is a reference to a per-session sink.
   */
  private final Queue<Runnable> snapshots = new ConcurrentLinkedQueue<>();

  /**
   * Parks the drain while it has nothing it can do, and is released only by a submission whose fact
   * the parked drain is waiting for (see {@link #wakeMask}) or by {@link #shutdown()}.
   */
  private final Semaphore pendingSignal = new Semaphore(0);

  /**
   * The conditions only a new submission can satisfy while the drain is parked: {@link #WAKE_HOT},
   * {@link #WAKE_COOL} and {@link #WAKE_SUPERSEDE}. Written immediately before the drain sleeps and
   * cleared on wake, so it is {@code 0} for the whole of an active drain and failure backoff and a
   * submission costs one volatile read instead of a semaphore operation.
   */
  private volatile int wakeMask;

  /**
   * The drain owner, created by {@link #start()}. A restart reuses this field only after the
   * previous owner has exited, so a lane never has two consumers.
   */
  @GuardedBy("this")
  private @Nullable Thread drainThread;

  private final long maxAgeMs;
  private final Lane coolLane;
  private final Lane hotLane;

  /**
   * Set by {@link #start()}, cleared by {@link #shutdown()} or by the drain's own exit; new
   * submissions are dropped and counted while it is false.
   */
  private volatile boolean running;

  /** Whether {@link #shutdown()} already ran; guards the single stop against {@code stop()} + {@code @PreDestroy}. */
  @GuardedBy("this")
  private boolean stopped;

  /** Refill clock, touched only by the drain thread. */
  private long lastRefillNanos;

  /** Drain-thread only: whether the last round's send attempt failed. */
  private boolean sendFailed;

  /**
   * Creates the dispatcher. The drain thread starts with the context lifecycle, so no decision is
   * read while the remaining Worker beans are still being initialized.
   *
   * @param hotCapacity       pending HOT decisions before drop-on-saturation
   * @param coolCapacity      pending COOL decisions before drop-on-saturation
   * @param hotRate           HOT sends per second
   * @param coolRate          COOL sends per second
   * @param hotBurst          most HOT sends in one round
   * @param coolBurst         most COOL sends in one round
   * @param maxAgeMs          maximum queue residency before a decision is dropped
   * @param broadcaster       the funnel every decision is sent through
   * @param metrics           detection meters (a meter-less instance is a no-op)
   * @param rollback undo sink for a HOT that never reaches the wire
   * @param probe currency probe for a queued HOT
   */
  public DecisionDispatcher(
    int hotCapacity,
    int coolCapacity,
    int hotRate,
    int coolRate,
    int hotBurst,
    int coolBurst,
    long maxAgeMs,
    WorkerBroadcaster broadcaster,
    WorkerDetectionMetrics metrics,
    Rollback rollback,
    Probe probe
  ) {
    this.broadcaster = broadcaster;
    this.metrics = metrics;
    this.rollback = rollback;
    this.probe = probe;
    this.maxAgeMs = maxAgeMs;
    this.hotLane = new Lane(hotCapacity, hotRate, hotBurst);
    this.coolLane = new Lane(coolCapacity, coolRate, coolBurst);
  }

  /**
   * Submits one HOT promotion produced by the registry. A refused enqueue returns the seat before
   * this call completes; the caller owns no rollback.
   *
   * @param promoted the promotion to deliver; carries the positive decision version the registry
   *                 allocated under the key's stripe lock
   */
  public void submit(HE promoted) {
    if (!submit(promoted.decision())) {
      abort(promoted.key(), promoted.version());
    }
  }

  /**
   * Submits one decision for delivery.
   *
   * @param decision the HOT or COOL decision; its caller guarantees the positive causal version the
   *                 registry allocated under the key's lock
   * @return {@code true} when the caller must not undo the promotion: the decision was queued, or
   *         this call dropped an older decision because a newer pending decision superseded it;
   *         {@code false} when the decision was dropped and the caller owns the promotion rollback
   */
  public boolean submit(ZetaDecision decision) {
    DecisionKind kind = decision.kind();
    if (!running) {
      drop(kind);
      return false;
    }

    ArrayBlockingQueue<Pending> queue = (kind == DecisionKind.COOL ? coolLane : hotLane).queue;

    Pending current = new Pending(decision, expiresAt(TimeSource.monotonicMillis()));
    // The offer and the publication are one per-key step: the bin lock makes the newest decision visible
    // before a newer one can replace it, and a refused offer leaves the previous record untouched.
    queued.compute(decision.cacheKey(), (key, previous) -> offer(current, previous, queue));
    if (current.dropped()) {
      // A strictly newer decision already ran, so the entry this HOT created is gone or replaced and
      // the identity-guarded abort is a no-op. This HOT never entered a queue.
      abort(current);
      metrics.countSupersededDecision(kind);
      return true;
    }

    if (current.refused()) {
      drop(kind);
      return false;
    }
    // The drain owns the terminal outcome from here. Its identity-matched remove cannot pass the bin lock
    // this compute held while offering, so the record is either still present (the drain will remove it)
    // or already replaced by a newer submission. Shutdown may have flipped running between the check and
    // the offer: this thread takes the item's ownership and reports the drop, and the drain skips the
    // owned item in O(1) instead of this path scanning the queue for it.
    if (!running && current.tryClaim()) {
      forget(current);
      drop(kind);
      return false;
    }

    int need = kind == DecisionKind.COOL ? WAKE_COOL : WAKE_HOT;
    if (current.supersededPrevious) {
      need |= WAKE_SUPERSEDE;
    }
    signalIfNeeded(need);
    return true;
  }

  /**
   * Queues one connect-time snapshot to be sampled and sent on the drain thread.
   *
   * <p>A snapshot is not rate-limited: a session cannot interpret a single decision without the
   * state it connects to, so it does not spend a token. It is still serialized with the decision
   * lanes, which is what makes its fence exact.
   *
   * @param publish the publication to run on the drain thread; it captures the target session
   */
  public void submitSnapshot(Runnable publish) {
    if (!running) {
      return;
    }
    snapshots.add(publish);
    signalIfNeeded(WAKE_SNAPSHOT);
  }

  /**
   * Wakes the parked drain when this submission satisfies one of the conditions it is waiting on.
   *
   * <p>{@link #wakeMask} names those conditions, so a submission that cannot change what the parked
   * drain would find — the common case of another HOT queued behind a token-starved head — signals
   * nothing, and a submission during an active round touches no semaphore at all. The successful
   * claim clears the mask before releasing, so a burst of submissions produces at most one release
   * and the drain re-reads both lanes on the single wakeup it gets.
   *
   * @param need the wake bits this submission satisfies
   */
  private void signalIfNeeded(int need) {
    int mask = wakeMask;
    while ((mask & need) != 0) {
      if (WAKE_MASK.compareAndSet(this, mask, 0)) {
        pendingSignal.release();
        return;
      }
      mask = wakeMask;
    }
  }

  /**
   * Saturating expiry: a huge age must not wrap to a negative instant that expires instantly.
   */
  private long expiresAt(long nowMs) {
    long expiresAt = nowMs + maxAgeMs;
    return expiresAt < nowMs || expiresAt == Long.MAX_VALUE ? Long.MAX_VALUE : expiresAt + 1L;
  }

  /**
   * The per-key publication step, run under the map's bin lock: decides which item the map keeps and
   * offers the new one when it is still needed.
   *
   * <p>
   * A newer pending decision drops an older HOT before the offer. An older COOL is queued behind the
   * newer item without taking ownership of the map: it is the corrective demotion if the newer
   * decision fails. Equal versions are duplicates and both may be enqueued, but the map tracks the
   * copy offered last so a newer decision still finds a predecessor after the first one settles.
   *
   * @param current  the item to offer
   * @param previous the map's current item, or {@code null}
   * @param queue    the lane queue {@code current} belongs to
   * @return the item the map should keep
   */
  private @Nullable Pending offer(Pending current, @Nullable Pending previous, ArrayBlockingQueue<Pending> queue) {
    if (!running) {
      return previous;
    }

    if (previous != null && previous.version() > current.version()) {
      if (current.hot()) {
        // The newer decision owns the key's delivery; this older HOT changes nothing and must not
        // consume a queue slot.
        current.drop();
      } else {
        // An older COOL is the fallback demotion if the newer decision fails. It is queued behind
        // the newer item without taking ownership of the map; the drain skips its map removal.
        current.enqueue(queue, SUPERSEDED_BY_PENDING);
      }
      return previous;
    }

    if (!current.enqueue(queue, 0)) {
      return previous;
    }

    // Every lifecycle bit is decided under the bin lock and published by this one plain write. The
    // item is not visible to the drain before the offer, so no atomic OR is needed: the drain either
    // polls the finished word or does not see the item at all.
    if (previous != null && previous.version() < current.version()) {
      previous.supersede();
      // Only a displaced HOT can become terminal in place; a COOL never coalesces on a pending
      // supersede, so waking the drain for one only burns an empty round.
      if (previous.hot()) {
        current.supersededPrevious = true;
      }
    }

    // An equal version is a duplicate offered while the first copy is still queued: both may be
    // enqueued, and the map tracks the copy offered last. The earlier copy is not marked; the cool
    // yield reads the map directly, so a newer HOT behind the duplicate still suppresses the head.
    return current;
  }

  /**
   * The single delivery loop: refill both buckets, drain COOL before HOT, and block on the submission
   * semaphore when both queues are empty. A failed send backs off instead of spinning, and shutdown
   * breaks the loop only after the current round so the final drain owns the remainder.
   */
  @SuppressWarnings("all")
  private void drainLoop() {
    lastRefillNanos = System.nanoTime();
    // Start with the budget a steady-state bucket would hold after one second, so the decisions
    // submitted at startup are not held for a full refill period at a low configured rate; the
    // sustained rate still governs every later round.
    hotLane.tokens = Math.min(hotLane.rate, hotLane.burst);
    coolLane.tokens = Math.min(coolLane.rate, coolLane.burst);
    try {
      while (running || !queuesEmpty()) {
        try {
          RoundResult round = drainRound();
          if (sendFailed) {
            if (!running) {
              break;
            }
            // Keep the transport-failure retry pace; a failed decision never consumes a token.
            Thread.sleep(FAILURE_BACKOFF_MS);
            continue;
          }
          if (round.sent() > 0 || round.processed() > 0) {
            // A round that only settled terminal decisions is also progress: the next round continues
            // the backlog without waiting for a token those decisions do not need.
            continue;
          }
          if (!awaitWork()) {
            break;
          }
        } catch (RuntimeException e) {
          log.error("Decision drain round failed; retrying after {}ms", FAILURE_BACKOFF_MS, e);
          if (!running) {
            break;
          }
          Thread.sleep(FAILURE_BACKOFF_MS);
        } catch (Error e) {
          log.error("Decision drain thread terminated by Error; stopping dispatcher", e);
          throw e;
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } finally {
      // The drain thread is the only consumer. If it exits for any reason (including an Error),
      // submissions must stop believing the dispatcher is alive: otherwise they keep filling
      // queues nobody drains and leak HOT seats until saturation.
      running = false;
      drainRemaining();
    }
  }

  /**
   * One send round: publish the queued snapshots, then refill both buckets and drain COOL before
   * HOT.
   *
   * <p>A send failure is global: do not pull a HOT only to lose it in the same outage. The round
   * still returns the COOL count so the caller can account for the tokens it spent.
   *
   * @return the decisions sent and the items whose queue residency ended this round
   */
  private RoundResult drainRound() {
    refill();
    sendFailed = false;
    int published = publishSnapshots();
    RoundResult cool = drain(coolLane);
    RoundResult hot = sendFailed ? RoundResult.NONE : drain(hotLane);
    return new RoundResult(cool.sent() + hot.sent(), cool.processed() + hot.processed() + published);
  }

  /**
   * Publishes up to {@link #SNAPSHOT_BUDGET} queued snapshots. A failing publication is logged and
   * dropped: the session still receives every decision from here on, it just starts from an empty
   * lease table, which is the state it would have had without the snapshot.
   *
   * @return the publications this round ran
   */
  private int publishSnapshots() {
    int published = 0;
    Runnable task;
    while (published < SNAPSHOT_BUDGET && (task = snapshots.poll()) != null) {
      try {
        task.run();
      } catch (RuntimeException e) {
        log.warn("Connect-time hot snapshot failed; the session keeps the decisions that follow", e);
      }
      published++;
    }
    return published;
  }

  /**
   * Waits until this round has work it can do without a new submission.
   *
   * <p>The heads are peeked once and reused for the readiness test and for the wait bound. When there
   * is nothing to do the method publishes {@link #wakeMask} — the facts only a new submission can
   * supply — and then re-checks the lanes and the sampled hot head, so a submission that ran before
   * the mask was visible is picked up here instead of being lost. The head check closes the window in
   * which a hot head becomes terminal in place without any lane changing: a newer submission marks
   * it, or the registry releases its promotion. The wait is bounded by the next token refill or the
   * head's age bound, and unbounded only while both lanes are empty, where a release is the only
   * wakeup.
   *
   * @return {@code false} when shutdown was observed and the loop must stop
   * @throws InterruptedException when the drain thread is interrupted
   */
  // tryAcquire's result is intentionally ignored: waking and timing out both continue the round.
  @SuppressWarnings("all")
  private boolean awaitWork() throws InterruptedException {
    Pending hotHead = hotLane.peek();
    Pending coolHead = coolLane.peek();
    if (readyToWork(hotHead, coolHead)) {
      return true;
    }
    // Clear a permit released by a wake this round already consumed as work; the mask is not yet
    // published, so no submission can add one behind this drain. Re-check shutdown after the drain:
    // shutdown clears the flag before it releases, so a discarded release always leaves a visible stop.
    pendingSignal.drainPermits();
    if (!running) {
      return false;
    }
    // Only a non-null hot head can become terminal in place: a newer submission marks it, or the
    // registry releases it. The snapshot bit covers a publication queued while this drain sleeps;
    // pair publishing this mask with the post-publish re-checks so either change racing the
    // publication is caught instead of lost.
    wakeMask =
      (hotHead == null ? WAKE_HOT : WAKE_SUPERSEDE) |
      (coolHead == null ? WAKE_COOL : 0) |
      (snapshots.isEmpty() ? WAKE_SNAPSHOT : 0);
    // A head the peek already holds cannot be replaced by a submission; only an empty lane can gain
    // one, and that submission satisfies the wake bit published above.
    Pending hotAfter = hotHead != null ? hotHead : hotLane.peek();
    Pending coolAfter = coolHead != null ? coolHead : coolLane.peek();
    try {
      if (
        hotAfter != hotHead ||
        coolAfter != coolHead ||
        !snapshots.isEmpty() ||
        (hotHead != null && supersededHot(hotHead))
      ) {
        return true;
      }
      if (hotAfter == null && coolAfter == null) {
        pendingSignal.acquire();
      } else {
        pendingSignal.tryAcquire(nanosToNextEvent(hotAfter, coolAfter), TimeUnit.NANOSECONDS);
      }
      return true;
    } finally {
      wakeMask = 0;
    }
  }

  /** @return whether no lane and no snapshot queue holds pending work */
  private boolean queuesEmpty() {
    return coolLane.isEmpty() && hotLane.isEmpty() && snapshots.isEmpty();
  }

  /**
   * Whether either lane can act now. A lane with a token can send; without one, a head the funnel
   * would settle in memory (superseded, expired or elided) leaves without a send budget. A cool head
   * with a token always counts: the next round either sends it or yields once to a newer HOT that the
   * hot lane can send in the same round.
   *
   * @param hotHead  the hot lane's head, or {@code null} when that lane is empty
   * @param coolHead the cool lane's head, or {@code null} when that lane is empty
   * @return {@code true} when the next round can make progress without a new submission
   */
  private boolean readyToWork(@Nullable Pending hotHead, @Nullable Pending coolHead) {
    if (!snapshots.isEmpty()) {
      return true;
    }
    if (hotHead != null && (hotLane.tokens >= 1.0d || isTerminalHead(hotHead))) {
      return true;
    }
    return coolHead != null && (coolLane.tokens >= 1.0d || isTerminalHead(coolHead));
  }

  /**
   * Whether the funnel would settle this head without a send. Mirrors the checks in
   * {@link #drain(Lane)}: a HOT with a newer pending decision or a released promotion, or any head
   * the broadcaster's state machine classifies as terminal.
   *
   * @param head the lane head
   * @return {@code true} when the head can leave without a token
   */
  private boolean isTerminalHead(Pending head) {
    return supersededHot(head) || broadcaster.classify(head.decision, head.expiresAtMs) != null;
  }

  /**
   * Nanoseconds until the drain has something to do without a new submission: the first starved lane
   * receives a token, or a queued head reaches {@code maxAgeMs} and becomes droppable. Both buckets
   * refill from the same elapsed time, so the earlier refill unblocks the round.
   *
   * @param hotHead  the hot lane's head, or {@code null} when that lane is empty
   * @param coolHead the cool lane's head, or {@code null} when that lane is empty
   * @return the wait bound for the drain's semaphore
   */
  private long nanosToNextEvent(@Nullable Pending hotHead, @Nullable Pending coolHead) {
    long now = TimeSource.monotonicMillis();
    long nanos = Math.min(coolLane.nanosToNextEvent(coolHead, now), hotLane.nanosToNextEvent(hotHead, now));
    return nanos == Long.MAX_VALUE ? TimeUnit.MILLISECONDS.toNanos(FAILURE_BACKOFF_MS) : nanos;
  }

  /**
   * Drains one lane for at most its per-round burst.
   *
   * <p>
   * With a token available the drain polls and hands the decision to the funnel. The pending map is
   * the one check the funnel cannot make: it suppresses an older HOT behind a newer queued decision,
   * while a COOL is corrected only by the accepted record. The funnel applies its in-memory state
   * machine before the queue's age bound, with one accepted-decision read and one clock sample, so a
   * decision that cannot change the cluster's state is never reported expired.
   *
   * <p>
   * A COOL with a newer HOT still pending yields only when it is still sendable: the HOT is accepted
   * first, and the next pass drops the demotion as superseded instead of demoting and re-promoting
   * every App. The item's own {@code YIELDED_ONCE} bounds the yield to one round per head.
   *
   * @param lane the lane to drain
   * @return the decisions sent and the items whose queue residency ended
   */
  private RoundResult drain(Lane lane) {
    int sent = 0;
    int processed = 0;
    double tokens = lane.tokens;
    try {
      // A terminal head does not consume a send budget, but it does consume a work slot. Without the
      // second bound a continuously refilled lane of elided/superseded/expired items would keep this
      // loop inside one lane forever and delay the other lane's sendable decisions.
      while (sent < lane.burst && processed < LANE_WORK_BUDGET) {
        Pending head = lane.peek();
        if (head == null) {
          break;
        }
        // An owned head was withdrawn by a submission that lost the shutdown race: its outcome is
        // already settled, so it leaves the lane without a claim, a send or a work-budget refund.
        if (head.owned()) {
          lane.consumePeeked();
          processed++;
          continue;
        }
        // Whenever this lane cannot send the head, settle the terminal in-memory outcomes first. A COOL
        // that yields to a newer HOT must still shed an obsolete or expired head; otherwise it blocks
        // every decision behind it even though it would never take the wire.
        boolean yieldToHot = lane == coolLane && tokens >= 1.0d && hasNewerHotPending(head) && head.tryMarkYielded();
        if (tokens < 1.0d || yieldToHot) {
          if (!discardHeadIfTerminal(lane, head)) {
            break;
          }
          processed++;
          continue;
        }
        // Consume the look-ahead slot; the item is the head already peeked this pass.
        lane.consumePeeked();
        processed++;
        if (!head.tryClaim()) {
          continue;
        }
        WorkerBroadcaster.Delivery delivery = null;
        try {
          // Two checks the funnel cannot make: a newer HOT may still be queued and not yet accepted,
          // and the registry may have moved past this promotion. Both apply to HOT only.
          delivery = deliver(head);
          // Spend the token before the outcome bookkeeping: the publish already returned, so a metrics
          // or rollback failure must not refund a send that reached the wire.
          if (delivery == WorkerBroadcaster.Delivery.SENT) {
            tokens -= 1.0d;
            sent++;
          }
          applyOutcome(head, delivery);
          if (delivery == WorkerBroadcaster.Delivery.FAILED) {
            break;
          }
        } catch (RuntimeException | Error e) {
          if (delivery == null) {
            rollbackHot(head);
            metrics.countDroppedDecision(head.kind());
            logDeliveryLoss();
          }
          throw e;
        } finally {
          forget(head);
        }
      }
    } finally {
      lane.tokens = tokens;
    }
    return new RoundResult(sent, processed);
  }

  /**
   * Classifies and delivers a claimed item. A HOT superseded before the funnel is terminal without a
   * send: the newer transition already replaced or removed its registry entry, so the identity-guarded
   * abort is a no-op and needs no accepted-record read. This pre-funnel {@code SUPERSEDED} is charged
   * here; the funnel charges the outcomes it returns, and
   * {@link #applyOutcome(Pending, WorkerBroadcaster.Delivery)} charges only {@code EXPIRED} plus the
   * seat rollback.
   */
  private WorkerBroadcaster.Delivery deliver(Pending pending) {
    if (supersededHot(pending)) {
      metrics.countSupersededDecision(pending.kind());
      return WorkerBroadcaster.Delivery.SUPERSEDED;
    }
    return broadcaster.send(pending.decision, pending.expiresAtMs);
  }

  /**
   * Applies one delivery outcome: the {@code EXPIRED} meter, the delivery-loss line, the HOT
   * rollback and the global send-failure flag that stops the round. SENT, ELIDED and UNDELIVERED
   * leave the seat alone; UNDELIVERED reached no peer, so its HOT seat is returned with no backoff.
   * No outcome touches the broadcaster's accepted record: the record is wire truth, and a HOT that
   * never reached a session cannot change the cluster's state.
   */
  private void applyOutcome(Pending pending, WorkerBroadcaster.Delivery outcome) {
    switch (outcome) {
      case SENT, ELIDED -> {
      }
      case UNDELIVERED, SUPERSEDED -> abort(pending);
      case FAILED -> {
        logDeliveryLoss();
        abort(pending);
        sendFailed = true;
      }
      case EXPIRED -> {
        abort(pending);
        metrics.countExpiredDecision(pending.kind());
        logDeliveryLoss();
      }
    }
  }

  /**
   * Whether the cool lane should yield this round to a newer HOT that is still pending: the map's
   * newest item for the key is a HOT that outranks the head, and the hot lane can send.
   *
   * <p>
   * The map is the authority, not the head's supersede bit: an equal-version duplicate replaces the
   * map value without marking the copy it displaced, so the bit cannot prove that no newer HOT is
   * pending.
   *
   * @param head the cool lane's head
   * @return {@code true} when the head must wait for the HOT lane
   */
  private boolean hasNewerHotPending(Pending head) {
    if (hotLane.tokens < 1.0d) {
      return false;
    }
    Pending latest = queued.get(head.key());
    return latest != null && latest.hot() && latest.version() > head.version();
  }

  /**
   * Removes a head that is already obsolete or expired while the lane has no token. The checks are
   * terminal in-memory outcomes and cost no send budget: one is the queue's own hand-off state, the
   * other the funnel's state machine and age bound, so an obsolete head is never reported expired.
   *
   * <p>
   * A COOL is only terminal through the funnel: an older queued HOT never suppresses a demotion,
   * because that HOT may still fail. Blocking here costs no send: the lane's token gates every COOL
   * behind the head equally.
   *
   * <p>
   * The head is already out of the queue — the look-ahead slot holds it — so this settles it by
   * consuming that slot, never by searching the queue for it.
   *
   * @param lane the lane to inspect
   * @param head the lane's look-ahead head
   * @return {@code true} when the loop should re-check the lane, {@code false} when the head is still
   *         sendable or the lane is empty
   */
  private boolean discardHeadIfTerminal(Lane lane, Pending head) {
    // A HOT behind a newer pending decision, or behind a promotion the registry has already released,
    // is terminal without an accepted-record read: the newer transition already replaced or removed
    // the entry this HOT created, so the identity-guarded abort is a no-op. A COOL never coalesces
    // this way; only the funnel's state machine may drop a demotion before the send.
    boolean superseded = supersededHot(head);
    WorkerBroadcaster.Verdict verdict = superseded ? null : broadcaster.classify(head.decision, head.expiresAtMs);
    if (!superseded && verdict == null) {
      return false;
    }

    lane.consumePeeked();
    if (!head.tryClaim()) {
      // A submission that lost the shutdown race withdrew this item and owns its outcome.
      return true;
    }
    try {
      WorkerBroadcaster.Delivery delivery;
      if (verdict == null) {
        metrics.countSupersededDecision(head.kind());
        delivery = WorkerBroadcaster.Delivery.SUPERSEDED;
      } else {
        delivery = broadcaster.commit(verdict, head.decision);
      }
      applyOutcome(head, delivery);
    } finally {
      forget(head);
    }
    return true;
  }

  /**
   * Whether a HOT is obsolete before the funnel: a newer decision for the same key is already queued
   * or in flight, or the registry no longer holds the promotion.
   *
   * <p>
   * The registry probe closes the stalled-submit window: a report thread can stall between the
   * transition that allocated the version and this submission while the key cools — or cools and
   * re-promotes — and the newer decision's own delivery may be refused, expired or failed, so neither
   * {@link #queued} nor the accepted record is guaranteed to remember it. A COOL is never suppressed
   * this way: the newer HOT may not reach the wire, and the demotion is the correction.
   *
   * @param pending the decision to test
   * @return {@code true} when an older HOT must not reach the funnel
   */
  private boolean supersededHot(Pending pending) {
    if (!pending.hot()) {
      return false;
    }
    return (pending.superseded() || !probe.isCurrent(pending.key(), pending.version()));
  }

  /**
   * Drops the key's pending entry only when it still belongs to this decision. A superseded item was
   * displaced by a newer one, so the map does not point at it and the removal cannot succeed; skipping it
   * saves the bin lock.
   */
  private void forget(Pending pending) {
    if (!pending.superseded()) {
      queued.remove(pending.key(), pending);
    }
  }

  /**
   * Returns a HOT seat for a decision dropped before the funnel, after proving its exact version was not
   * already accepted.
   *
   * <p>
   * A duplicate submission whose exact version already reached the funnel describes a promotion the
   * cluster may still hold hot; the abort would remove a live seat. A strictly newer accepted version
   * does not short-circuit: the transition that superseded this HOT owns the seat and the
   * identity-guarded abort is a no-op for it.
   *
   * @param pending the dropped decision
   */
  private void rollbackHot(Pending pending) {
    if (!pending.hot()) {
      return;
    }
    if (broadcaster.acceptedVersion(pending.key()) == pending.version()) {
      return;
    }
    abort(pending);
  }

  private void abort(Pending pending) {
    if (pending.hot()) {
      abort(pending.key(), pending.version());
    }
  }

  private void abort(String key, long version) {
    rollback.abort(key, version);
  }

  /**
   * Counts one decision the dispatcher refused or lost before the funnel, and reports it.
   *
   * @param kind the decision kind
   */
  private void drop(DecisionKind kind) {
    metrics.countDroppedDecision(kind);
    logDeliveryLoss();
  }

  /**
   * Refills both lanes from the elapsed monotonic time; the drain thread is the only caller.
   *
   * <p>No tokens are created after shutdown: the shutdown contract spends the budget available at
   * that instant, so a slow transport must not be kept alive by a bucket that keeps refilling.
   */
  private void refill() {
    if (!running) {
      return;
    }
    long now = System.nanoTime();
    double elapsedSeconds = (now - lastRefillNanos) / 1_000_000_000.0d;
    if (elapsedSeconds <= 0) {
      return;
    }

    hotLane.refill(elapsedSeconds);
    coolLane.refill(elapsedSeconds);
    lastRefillNanos = now;
  }

  /**
   * Counts and rolls back everything still queued after the drain thread has exited. COOL first, then
   * HOT, matching the live drain's order and the seat ledger. A snapshot still queued here belongs to
   * a session the shutdown is about to complete, so it is dropped rather than published.
   */
  private void drainRemaining() {
    snapshots.clear();
    drainLaneRemaining(coolLane);
    drainLaneRemaining(hotLane);
  }

  /**
   * Empties one lane after shutdown: the look-ahead head first, then the queue. Each item is claimed
   * so a submission that withdrew it concurrently does not get a second terminal outcome; an item the
   * submission already owns is skipped in O(1).
   *
   * @param lane the lane to empty
   */
  private void drainLaneRemaining(Lane lane) {
    Pending head = lane.consumePeeked();
    if (head != null) {
      settleRemaining(head);
    }
    Pending pending;
    while ((pending = lane.queue.poll()) != null) {
      settleRemaining(pending);
    }
  }

  /**
   * Settles one item the drain thread never sent: counted as dropped and its HOT seat returned.
   *
   * @param pending the queued decision
   */
  private void settleRemaining(Pending pending) {
    if (!pending.tryClaim()) {
      return;
    }
    try {
      drop(pending.kind());
      rollbackHot(pending);
    } finally {
      forget(pending);
    }
  }

  /**
   * Reports a decision that was not delivered, aggregating the cause classes in
   * one DEBUG line; the per-type drop meter carries the volume.
   */
  private void logDeliveryLoss() {
    log.debug(
      "Failed to deliver decision(s) (send failures, saturation drops and expired decisions; " +
        "fire-and-forget, no retry)"
    );
  }

  /** @return pending HOT decisions */
  public int hotDepth() {
    return hotLane.depth();
  }

  /** @return pending COOL decisions */
  public int coolDepth() {
    return coolLane.depth();
  }

  /**
   * Starts the drain after the context has published every bean. Called once per context; a second
   * call after {@link #shutdown()} is rejected instead of leaving the queues without a consumer.
   */
  @Override
  public synchronized void start() {
    if (running) {
      return;
    }
    if (stopped) {
      throw new IllegalStateException("DecisionDispatcher has already been shut down");
    }
    running = true;
    Thread thread = new ZetaThreadFactory("zeta-worker-broadcast").newThread(this::drainLoop);
    drainThread = thread;
    thread.start();
  }

  @Override
  public void stop() {
    shutdown();
  }

  @Override
  public boolean isRunning() {
    return running;
  }

  /**
   * Stops after the cooling scheduler ({@code MAX_VALUE - 10}) and before the Worker's stream
   * endpoint completes its sessions, so no HOT or COOL is submitted once the final drain has begun
   * and every decision that drain sends still reaches a connected App.
   */
  @Override
  public int getPhase() {
    return Integer.MAX_VALUE - 20;
  }

  /**
   * Stops the dispatcher at context shutdown. Decisions already queued are sent with the tokens
   * available at that instant; anything left is counted as dropped and its HOT seat is returned.
   * Submissions after shutdown are dropped and counted.
   *
   * <p>
   * Shutdown never waits for the token buckets to refill: the join timeout is for a send call that
   * does not return. If the drain is still alive after the bounded join it is interrupted and given a
   * second bounded join; a blocking publish call can ignore the interrupt, so the final state is
   * reported rather than claimed impossible. A second call returns without joining again.
   */
  @PreDestroy
  public void shutdown() {
    Thread thread;
    synchronized (this) {
      if (drainThread == null || stopped) {
        running = false;
        return;
      }
      running = false;
      stopped = true;
      thread = drainThread;
    }
    pendingSignal.release();
    boolean interrupted = false;
    try {
      thread.join(5_000L);
      if (thread.isAlive()) {
        thread.interrupt();
        thread.join(1_000L);
      }
    } catch (InterruptedException e) {
      interrupted = true;
      thread.interrupt();
    }
    if (thread.isAlive()) {
      log.warn("Decision drain thread did not stop within the shutdown joins; the send call is blocking the interrupt");
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }
}
