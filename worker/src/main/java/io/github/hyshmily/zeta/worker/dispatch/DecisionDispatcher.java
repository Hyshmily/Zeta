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
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.ZetaDecision;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.github.hyshmily.zeta.worker.detection.DecisionSink;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HE;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import jakarta.annotation.PreDestroy;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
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
 * registry promotion is gone; a duplicate at the same version is elided in memory without taking a
 * queue slot. An older COOL is always retained as the fallback demotion and is suppressed only by
 * the broadcaster's accepted record. A decision older than {@code maxDecisionAgeMs} is dropped at
 * the funnel after the in-memory state machine proves it would otherwise be sent.
 *
 * <p>
 * Delivery is fire-and-forget: a decision is sent once and never retried. A HOT that reached no
 * session, or whose send call failed, returns its seat through {@link Rollback}, identity-guarded by
 * the decision version so a later promotion of the same key is never undone. A submission that is
 * refused, withdrawn at shutdown or left over at shutdown returns the seat here, so no caller has to
 * interpret an outcome.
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
public class DecisionDispatcher implements SmartLifecycle, DecisionSink {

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
   * Pending item lifecycle, one orthogonal bit per fact. {@code UNQUEUED} is the construction state:
   * the item is not visible to the drain until {@link Pending#enqueue} runs immediately before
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
   * Set on a submission whose version equals the key's pending record. The duplicate never enters a
   * queue and is counted as elided; the map keeps the original item.
   */
  private static final int DROPPED_ELIDED = 1 << 3;

  /** A HOT was offered to the hot lane, which the parked drain saw as empty. */
  private static final int WAKE_HOT = 1;

  /** A COOL was offered to the cool lane, which the parked drain saw as empty. */
  private static final int WAKE_COOL = 1 << 1;

  /**
   * A submission displaced the hot lane's head, so that head may have become terminal in place
   * without either lane becoming non-empty.
   */
  private static final int WAKE_SUPERSEDE = 1 << 2;

  /** A connect-time snapshot was queued, which the parked drain saw as an empty snapshot queue. */
  private static final int WAKE_SNAPSHOT = 1 << 3;

  /** Maximum targets coalesced into one shared connect-time snapshot walk per drain round. */
  private static final int SNAPSHOT_BATCH_LIMIT = 64;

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
   * The hand-off facts live in one {@code volatile int} updated through {@link #STATE}. The yield
   * mark and the head hint are private to the drain and the submitting thread respectively.
   */
  static final class Pending implements BooleanSupplier {

    private volatile int state = UNQUEUED;
    private static final VarHandle STATE;

    static {
      try {
        STATE = MethodHandles.lookup().findVarHandle(Pending.class, "state", int.class);
      } catch (ReflectiveOperationException e) {
        throw new ExceptionInInitializerError(e);
      }
    }

    final String key;
    final long version;
    final long expiresAtMs;
    final boolean hot;

    /** Whether offering this item displaced the hot head; submitting thread only. */
    boolean supersededHead;

    /** Whether this head already yielded to a newer HOT; drain thread only. */
    boolean yielded;

    Pending(String key, long version, long expiresAtMs, boolean hot) {
      this.key = key;
      this.version = version;
      this.expiresAtMs = expiresAtMs;
      this.hot = hot;
    }

    /**
     * Publishes the item as queued with its lifecycle flags already in the word, then offers it. The
     * drain cannot see the item before the offer, so the write needs no CAS; a refused offer returns
     * it to the construction state.
     *
     * @param queue        the lane queue to offer to
     * @param initialFlags the lifecycle bits decided under the bucket lock
     * @return whether the queue accepted the item
     */
    boolean enqueue(ArrayBlockingQueue<Pending> queue, int initialFlags) {
      state = QUEUED | initialFlags;
      if (queue.offer(this)) {
        return true;
      }
      state = UNQUEUED;
      return false;
    }

    /** Claims this item's terminal outcome for the funnel's in-memory settlement. */
    @Override
    public boolean getAsBoolean() {
      return tryClaim();
    }

    /**
     * Takes ownership of a queued item. One atomic OR: the bit is disjoint from every other lifecycle
     * flag, so a concurrent {@link #supersede()} cannot invalidate the claim.
     */
    boolean tryClaim() {
      int previous = (int) STATE.getAndBitwiseOr(this, OWNED);
      return (previous & (QUEUED | OWNED)) == QUEUED;
    }

    /** @return whether some thread already owns this item's terminal outcome */
    boolean owned() {
      return (state & OWNED) != 0;
    }

    /** Marks this item as displaced in {@link #queued} by a newer decision. */
    void supersede() {
      STATE.getAndBitwiseOr(this, SUPERSEDED_BY_PENDING);
    }

    /** Marks an older HOT dropped before its offer because a newer decision is pending. */
    void drop() {
      state = SUPERSEDED_BY_PENDING;
    }

    /** Marks a same-version duplicate elided before the offer. */
    void elide() {
      state = DROPPED_ELIDED;
    }

    /** @return whether a newer decision for this key was published while this item was queued */
    boolean superseded() {
      return (state & SUPERSEDED_BY_PENDING) != 0;
    }

    /** @return the decision kind, derived from the single hand-off fact the drain needs */
    DecisionKind kind() {
      return hot ? DecisionKind.HOT : DecisionKind.COOL;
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
  static final class Lane {

    final ArrayBlockingQueue<Pending> queue;
    private final double maxTokens;
    private final int burst;
    private final int rate;

    /** Touched only by the drain thread. */
    private double tokens;

    /**
     * The head the drain already removed from the queue, held until this thread settles or sends it.
     * Written only by the drain thread; {@code volatile} so the depth gauges can count it.
     */
    volatile @Nullable Pending peeked;

    Lane(int capacity, int rate, int burst) {
      this(new ArrayBlockingQueue<>(capacity), rate, burst);
    }

    Lane(ArrayBlockingQueue<Pending> queue, int rate, int burst) {
      this.queue = queue;
      this.maxTokens = Math.max(rate, burst);
      this.burst = burst;
      this.rate = rate;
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
     * Refills at the sustained rate up to the precomputed ceiling: a burst above the rate must stay
     * reachable, so the ceiling is the larger of one second's rate and the per-round burst.
     */
    private void refill(double elapsedSeconds) {
      tokens = Math.min(maxTokens, tokens + elapsedSeconds * rate);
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
    long nanosToNextEvent(@Nullable Pending head, long nowMs) {
      if (head == null) {
        return Long.MAX_VALUE;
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

  /** Targets queued via {@link #submitSnapshot(FrameSender.Target)} for shared snapshot encoding. */
  private final Queue<FrameSender.Target> snapshotTargets = new ConcurrentLinkedQueue<>();

  /** Batch publisher invoked on the drain thread with up to {@value #SNAPSHOT_BATCH_LIMIT} targets. */
  private volatile @Nullable Consumer<List<FrameSender.Target>> snapshotBatchPublisher;

  /**
   * Parks the drain while it has nothing it can do, and is released only by a submission whose fact
   * the parked drain is waiting for (see {@link #wakeMask}) or by {@link #shutdown()}.
   */
  private final Semaphore pendingSignal = new Semaphore(0);

  /**
   * The facts only a new submission can supply while the drain is parked: {@link #WAKE_HOT},
   * {@link #WAKE_COOL}, a displaced {@link #WAKE_SUPERSEDE} hot head and {@link #WAKE_SNAPSHOT}.
   * Written immediately before the drain waits and cleared on wake, so an active drain and a failure
   * backoff keep it at {@code 0} and a submission costs one volatile read, not a semaphore operation.
   */
  volatile int wakeMask;

  /** The one drain thread, created by {@link #start()} and cleared by {@link #shutdown()}. */
  @GuardedBy("this")
  private @Nullable Thread drainThread;

  private final LongSupplier nanoSource;
  private final long maxAgeMs;
  private final Lane coolLane;
  private final Lane hotLane;

  /**
   * Set by {@link #start()}, cleared by {@link #shutdown()} or by the drain's own exit; new
   * submissions are dropped and counted while it is false.
   */
  volatile boolean running;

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
    this(
      hotCapacity,
      coolCapacity,
      hotRate,
      coolRate,
      hotBurst,
      coolBurst,
      maxAgeMs,
      broadcaster,
      metrics,
      rollback,
      probe,
      System::nanoTime
    );
  }

  DecisionDispatcher(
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
    Probe probe,
    LongSupplier nanoSource
  ) {
    this(
      new Lane(hotCapacity, hotRate, hotBurst),
      new Lane(coolCapacity, coolRate, coolBurst),
      maxAgeMs,
      broadcaster,
      metrics,
      rollback,
      probe,
      nanoSource
    );
  }

  DecisionDispatcher(
    Lane hotLane,
    Lane coolLane,
    long maxAgeMs,
    WorkerBroadcaster broadcaster,
    WorkerDetectionMetrics metrics,
    Rollback rollback,
    Probe probe,
    LongSupplier nanoSource
  ) {
    this.broadcaster = broadcaster;
    this.metrics = metrics;
    this.rollback = rollback;
    this.probe = probe;
    this.maxAgeMs = maxAgeMs;
    this.hotLane = hotLane;
    this.coolLane = coolLane;
    this.nanoSource = nanoSource;
  }

  /**
   * Submits one HOT promotion produced by the registry. A refused or shutdown-withdrawn enqueue
   * returns the seat before this call completes; the caller owns no rollback.
   *
   * @param promoted the promotion to deliver; carries the positive decision version the registry
   *                 allocated under the key's stripe lock
   */
  @Override
  public void submit(HE promoted) {
    submit(promoted.key(), DecisionKind.HOT, promoted.version());
  }

  /**
   * Submits one decision for delivery, taking the rollback on every path that never reaches the wire.
   *
   * @param decision the HOT or COOL decision; its caller guarantees the positive causal version the
   *                 registry allocated under the key's lock
   */
  @Override
  public void submit(ZetaDecision decision) {
    submit(decision.cacheKey(), decision.kind(), decision.decisionVersion());
  }

  /**
   * The one submission path. The offer and the per-key publication are a single step under the map's
   * bin lock, so the drain never observes a half-published item and a refused offer leaves the
   * previous record untouched.
   *
   * <p>Every exit that does not queue the decision settles through {@link #refuse}: it is counted as
   * dropped and a HOT returns its seat before this call completes.
   */
  private void submit(String key, DecisionKind kind, long version) {
    if (!running) {
      refuse(key, kind, version);
      return;
    }

    ArrayBlockingQueue<Pending> queue = (kind == DecisionKind.COOL ? coolLane : hotLane).queue;
    Pending current = new Pending(key, version, expiresAt(TimeSource.monotonicMillis()), kind == DecisionKind.HOT);
    queued.compute(key, (cacheKey, previous) -> offer(current, previous, queue));
    int state = current.state;
    if ((state & QUEUED) == 0) {
      if (state == DROPPED_ELIDED) {
        metrics.countElidedDecision(kind);
      } else if (state == SUPERSEDED_BY_PENDING) {
        metrics.countSupersededDecision(kind);
      } else {
        refuse(key, kind, version);
      }
      return;
    }
    // Shutdown may have flipped running while this thread waited for the bin lock. Claiming the item
    // here keeps the final drain from settling it twice; the drain skips an owned head in O(1).
    if (!running && current.tryClaim()) {
      forget(current);
      refuse(key, kind, version);
      return;
    }

    int need = kind == DecisionKind.COOL ? WAKE_COOL : WAKE_HOT;
    if (current.supersededHead) {
      need |= WAKE_SUPERSEDE;
    }
    signalIfNeeded(need);
  }

  /**
   * Configures the shared snapshot publisher invoked with batches of targets submitted via
   * {@link #submitSnapshot(FrameSender.Target)}.
   *
   * @param publisher consumer walking the HOT set once per batch, never {@code null}
   */
  public void setSnapshotPublisher(Consumer<List<FrameSender.Target>> publisher) {
    this.snapshotBatchPublisher = Objects.requireNonNull(publisher, "publisher must not be null");
  }

  /**
   * Queues one session target to receive a shared connect-time snapshot encoded once per batch on
   * the drain thread.
   *
   * @param target the target session sender
   * @throws IllegalStateException when {@link #setSnapshotPublisher(Consumer)} was not called
   */
  public void submitSnapshot(FrameSender.Target target) {
    Objects.requireNonNull(target, "target must not be null");
    if (snapshotBatchPublisher == null) {
      throw new IllegalStateException(
        "snapshot publisher must be configured before submitSnapshot(FrameSender.Target)"
      );
    }
    if (!running) {
      return;
    }
    snapshotTargets.add(target);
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
   * An equal version is a duplicate of the pending decision and is elided in memory, without a queue
   * slot or a map replacement. A strictly newer pending decision drops an older HOT before the offer;
   * an older COOL is queued behind it without taking ownership of the map as the corrective demotion
   * if the newer send fails.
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

    if (previous != null && previous.version == current.version) {
      current.elide();
      return previous;
    }

    if (previous != null && previous.version > current.version) {
      if (current.hot) {
        current.drop();
      } else {
        current.enqueue(queue, SUPERSEDED_BY_PENDING);
      }
      return previous;
    }

    if (!current.enqueue(queue, 0)) {
      return previous;
    }

    // The supersede bit is published before the head-slot read; together with the drain's slot write,
    // mask write and bit read this is a Dekker pair, so a parked drain cannot miss the new head state.
    if (previous != null) {
      previous.supersede();
      if (previous.hot && previous == hotLane.peeked) {
        current.supersededHead = true;
      }
    }
    return current;
  }

  /** Initializes the refill clock and seeds both buckets with their cold-start budget. */
  void initDrain() {
    lastRefillNanos = nanoSource.getAsLong();
    // Start with the budget a steady-state bucket would hold after one second, so the decisions
    // submitted at startup are not held for a full refill period at a low configured rate; the
    // sustained rate still governs every later round.
    hotLane.tokens = Math.min(hotLane.rate, hotLane.burst);
    coolLane.tokens = Math.min(coolLane.rate, coolLane.burst);
  }

  /**
   * The single delivery loop: refill both buckets, drain COOL before HOT, and block on the submission
   * semaphore when both queues are empty. A failed send backs off instead of spinning, and shutdown
   * breaks the loop only after the current round so the final drain owns the remainder.
   */
  private void drainLoop() {
    initDrain();
    try {
      // The shutdown drain covers the decision lanes only: a snapshot still queued when shutdown
      // begins belongs to a session that is about to close, and publishing it is pure waste.
      while (running || !lanesEmpty()) {
        try {
          boolean progressed = drainOnce();
          if (sendFailed) {
            // Keep the transport-failure retry pace; a failed decision never consumes a token. The
            // wait is on the submission semaphore, so shutdown ends it at once instead of after the
            // full backoff, and the loop then exits without one more doomed send.
            if (!backoff()) {
              break;
            }
            continue;
          }
          if (progressed) {
            // A round that only settled terminal decisions is also progress: the next round continues
            // the backlog without waiting for a token those decisions do not need.
            continue;
          }
          if (!awaitWork()) {
            break;
          }
        } catch (RuntimeException e) {
          log.error("Decision drain round failed; retrying after {}ms", FAILURE_BACKOFF_MS, e);
          if (!backoff()) {
            break;
          }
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
   * <p>A send failure is global: do not pull a HOT only to lose it in the same outage.
   *
   * @return whether this round ended the residency of any item, including a published snapshot
   */
  boolean drainOnce() {
    refill();
    sendFailed = false;
    // Snapshots are published only while the dispatcher is live: one queued by a session that opened
    // just before shutdown describes a connection that is about to close, and rendering it would walk
    // the whole hot set into a peer that is already going away.
    int published = running ? publishSnapshots() : 0;
    boolean cool = drain(coolLane);
    boolean hot = !sendFailed && drain(hotLane);
    return published > 0 || cool || hot;
  }

  /**
   * Publishes up to {@link #SNAPSHOT_BATCH_LIMIT} queued snapshot targets in one shared walk. A
   * failing publication is logged and dropped: the sessions still receive every decision from here
   * on, starting from an empty lease table.
   *
   * @return the number of targets drained this round
   */
  private int publishSnapshots() {
    Consumer<List<FrameSender.Target>> batchPublisher = snapshotBatchPublisher;
    if (batchPublisher == null) {
      return 0;
    }
    List<FrameSender.Target> batch = null;
    int published = 0;
    FrameSender.Target target;
    while (published < SNAPSHOT_BATCH_LIMIT && (target = snapshotTargets.poll()) != null) {
      if (batch == null) {
        batch = new ArrayList<>(16);
      }
      batch.add(target);
      published++;
    }
    if (batch != null) {
      try {
        batchPublisher.accept(batch);
      } catch (RuntimeException e) {
        log.warn("Connect-time hot snapshot batch failed; sessions keep the decisions that follow", e);
      }
    }
    return published;
  }

  private boolean hasSnapshots() {
    return !snapshotTargets.isEmpty();
  }

  /**
   * Waits until this round has work it can do without a new submission.
   *
   * <p>A lane slot the last round emptied can gain a head only from a new submission; the drain
   * hands that head to the next round instead of re-classifying it here. With nothing to do it
   * publishes {@link #wakeMask} and re-checks the queues, the snapshot queue and the hot head, so a
   * change racing the publication is caught instead of lost. The wait is bounded by the next token
   * refill or the head's age bound, and unbounded only while both lanes are empty.
   *
   * @return {@code false} when shutdown was observed and the loop must stop
   * @throws InterruptedException when the drain thread is interrupted
   */
  boolean awaitWork() throws InterruptedException {
    Pending hotHead = hotLane.peeked;
    Pending coolHead = coolLane.peeked;
    if ((hotHead == null && hotLane.peek() != null) || (coolHead == null && coolLane.peek() != null)) {
      return true;
    }
    if (running && hasSnapshots()) {
      return true;
    }
    // Clear a permit released by a wake this round already consumed as work. Shutdown clears the flag
    // before it releases, so a discarded release always leaves a visible stop.
    pendingSignal.drainPermits();
    if (!running) {
      return false;
    }
    wakeMask = (hotHead == null ? WAKE_HOT : WAKE_SUPERSEDE) | (coolHead == null ? WAKE_COOL : 0) | WAKE_SNAPSHOT;
    // Producers only offer to the queue; the look-ahead slot is drain-only. A head offered after the
    // completeness test above is therefore visible only through peek(), which also fills the slot.
    Pending hotAfter = hotHead != null ? hotHead : hotLane.peek();
    Pending coolAfter = coolHead != null ? coolHead : coolLane.peek();
    try {
      if (
        hotAfter != hotHead || coolAfter != coolHead || hasSnapshots() || (hotHead != null && supersededHot(hotHead))
      ) {
        return true;
      }
      if (hotAfter == null && coolAfter == null) {
        pendingSignal.acquire();
      } else {
        long waitNanos = nanosToNextEvent(hotAfter, coolAfter);
        if (waitNanos > 0L && pendingSignal.tryAcquire(waitNanos, TimeUnit.NANOSECONDS) && !running) {
          return false;
        }
      }
      return true;
    } finally {
      wakeMask = 0;
    }
  }

  /** @return whether either decision lane still holds work */
  private boolean lanesEmpty() {
    return coolLane.isEmpty() && hotLane.isEmpty();
  }

  /**
   * Waits out the failure backoff, returning early when shutdown releases the wait.
   *
   * <p>The wait goes through the submission semaphore rather than {@link Thread#sleep}: the wake mask
   * is zero here, so no submission can consume a permit and only shutdown's release ends it early —
   * which is what lets a shutdown-interrupted backoff stop the loop instead of sending one more
   * decision that is certain to fail again.
   *
   * @return {@code false} when shutdown was observed and the loop must stop
   * @throws InterruptedException when the drain thread is interrupted
   */
  @SuppressWarnings("ResultOfMethodCallIgnored")
  private boolean backoff() throws InterruptedException {
    pendingSignal.drainPermits();
    if (!running) {
      return false;
    }
    // Either a shutdown release or timeout ends the pause; running decides whether the loop exits.
    pendingSignal.tryAcquire(FAILURE_BACKOFF_MS, TimeUnit.MILLISECONDS);
    return running;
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
    return Math.min(coolLane.nanosToNextEvent(coolHead, now), hotLane.nanosToNextEvent(hotHead, now));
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
   * every App. The head's own yield mark bounds this to one round per head.
   *
   * @param lane the lane to drain
   * @return whether any item's queue residency ended this pass
   */
  private boolean drain(Lane lane) {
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
        boolean yieldToHot = lane == coolLane && tokens >= 1.0d && !head.yielded && hasNewerHotPending(head);
        if (yieldToHot) {
          head.yielded = true;
        }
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
          // A newer HOT may still be queued, and the registry may have moved past this promotion.
          delivery = deliver(head);
          // Spend the token before the outcome bookkeeping so a later failure cannot refund a frame
          // that already reached the wire. UNDELIVERED encoded and fanned out that frame too: charging
          // it keeps a disconnected or fully buffered cluster from spinning through the backlog.
          if (delivery == WorkerBroadcaster.Delivery.SENT || delivery == WorkerBroadcaster.Delivery.UNDELIVERED) {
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
          }
          throw e;
        } finally {
          forget(head);
        }
      }
    } finally {
      lane.tokens = tokens;
    }
    return processed > 0;
  }

  /**
   * Classifies and delivers a claimed item. A HOT superseded before the funnel is terminal without a
   * send: the newer transition already replaced or removed its registry entry. This pre-funnel
   * outcome is charged here; every outcome the funnel returns is charged by the funnel.
   */
  private WorkerBroadcaster.Delivery deliver(Pending pending) {
    if (supersededHot(pending)) {
      metrics.countSupersededDecision(pending.kind());
      return WorkerBroadcaster.Delivery.SUPERSEDED;
    }
    return broadcaster.send(pending.key, pending.kind(), pending.version, pending.expiresAtMs);
  }

  /**
   * Applies one delivery outcome's seat rollback and the global send-failure flag. The funnel owns
   * every meter and its accepted record; a SUPERSEDED decision needs no abort because the newer
   * transition already removed this promotion from the registry.
   */
  private void applyOutcome(Pending pending, WorkerBroadcaster.Delivery outcome) {
    switch (outcome) {
      case SENT, ELIDED, SUPERSEDED -> {
      }
      case UNDELIVERED, EXPIRED -> abort(pending);
      case FAILED -> {
        abort(pending);
        sendFailed = true;
      }
    }
  }

  /**
   * Whether the cool lane should yield this round to a newer HOT that is still pending.
   *
   * <p>
   * The supersede bit is exact: an equal version is elided before it reaches the map, so a set bit
   * proves a strictly newer decision displaced this head. The map read then confirms that decision is
   * still a HOT the hot lane can send.
   *
   * @param head the cool lane's head
   * @return {@code true} when the head must wait for the HOT lane
   */
  private boolean hasNewerHotPending(Pending head) {
    if (!head.superseded() || hotLane.tokens < 1.0d) {
      return false;
    }
    Pending latest = queued.get(head.key);
    return latest != null && latest.hot && latest.version > head.version;
  }

  /**
   * Removes a head that is already obsolete or expired while the lane cannot send it. The head is out
   * of the queue and held in the look-ahead slot, so it settles by consuming that slot.
   *
   * @param lane the lane to inspect
   * @param head the lane's look-ahead head
   * @return {@code true} when the loop should re-check the lane, {@code false} when the head is still
   *         sendable
   */
  private boolean discardHeadIfTerminal(Lane lane, Pending head) {
    if (supersededHot(head)) {
      lane.consumePeeked();
      if (!head.tryClaim()) {
        // A submission that lost the shutdown race withdrew this item and owns its outcome.
        return true;
      }
      try {
        metrics.countSupersededDecision(head.kind());
      } finally {
        forget(head);
      }
      return true;
    }

    WorkerBroadcaster.Delivery delivery = broadcaster.settleIfTerminal(
      head.key,
      head.kind(),
      head.version,
      head.expiresAtMs,
      head
    );
    if (delivery == null) {
      // The funnel classified the head as sendable, or a submitter withdrew it after the terminal
      // classification inside settleIfTerminal and before the claim; in the latter case the item is
      // owned and leaves the lane without a second outcome here.
      if (head.owned()) {
        lane.consumePeeked();
        return true;
      }
      return false;
    }
    lane.consumePeeked();
    try {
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
    if (!pending.hot) {
      return false;
    }
    return pending.superseded() || !probe.isCurrent(pending.key, pending.version);
  }

  /**
   * Drops the key's pending entry only when it still belongs to this decision. A superseded item was
   * displaced by a newer one, so the map does not point at it and the removal cannot succeed; skipping it
   * saves the bin lock.
   */
  private void forget(Pending pending) {
    if (!pending.superseded()) {
      queued.remove(pending.key, pending);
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
    if (!pending.hot) {
      return;
    }
    if (broadcaster.acceptedVersion(pending.key) == pending.version) {
      return;
    }
    abort(pending);
  }

  private void abort(Pending pending) {
    if (pending.hot) {
      rollback.abort(pending.key, pending.version);
    }
  }

  /**
   * Settles one submission that never enters a lane: counted as dropped, and a HOT returns the seat
   * the registry allocated for it. Every refused or shutdown-withdrawn submission in
   * {@link #submit} settles here, so the caller owns no rollback.
   *
   * @param key     the decision's cache key
   * @param kind    the decision kind
   * @param version the version of the decision that never reached the wire
   */
  private void refuse(String key, DecisionKind kind, long version) {
    drop(kind);
    if (kind == DecisionKind.HOT) {
      rollback.abort(key, version);
    }
  }

  /**
   * Counts one decision the dispatcher refused or lost before the funnel, and reports it with the
   * decision it was.
   *
   * @param kind the decision kind
   */
  private void drop(DecisionKind kind) {
    metrics.countDroppedDecision(kind);
    if (log.isDebugEnabled()) {
      log.debug("Dropped {} decision before the funnel", kind);
    }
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
    long now = nanoSource.getAsLong();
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
    snapshotTargets.clear();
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

  /** @return the HOT decision lane */
  Lane hotLane() {
    return hotLane;
  }

  /** @return the current park wake mask */
  int wakeMask() {
    return wakeMask;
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
   * call is rejected instead of leaving the queues without a consumer — whether the first start
   * already ran (the thread handle is held from then on) or a shutdown got there first.
   */
  @Override
  public synchronized void start() {
    if (running) {
      return;
    }
    if (stopped || drainThread != null) {
      throw new IllegalStateException("DecisionDispatcher has already been started or shut down");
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
      // Both flags before the null check: a shutdown that arrives before start — a context that
      // failed while initializing, where @PreDestroy still runs — must leave the dispatcher
      // permanently stopped, not silently startable afterwards.
      running = false;
      stopped = true;
      thread = drainThread;
      drainThread = null;
    }
    if (thread == null) {
      // Never started, or already shut down: nothing to join and no waiter to release.
      return;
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
