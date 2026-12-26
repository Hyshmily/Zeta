/*
 * Copyright 2026 Hyshmily. All Rights Reserved.
 *
 * Portions of this file are derived from Caffeine
 * (https://github.com/ben-manes/caffeine), Copyright Ben Manes, licensed
 * under the Apache License, Version 2.0.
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
package io.github.hyshmily.zeta.counter;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.executor.PeriodicScheduler;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import javax.security.auth.Destroyable;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.util.Assert;

/**
 * Per-key routing counter: aggregates high-frequency single-key increments and delivers them as
 * flat {@link TideSnapshot}s, each paired with the monotonic window it accumulated over (the
 * denominator an arrival-rate controller needs).
 *
 * <p>Heat-aware routing (writer-local map for hot keys, direct shared-table increment for cold
 * keys), the exact-versus-approximate precision split, the promotion boundary and floor governor,
 * and the tide pacing are specified in {@code docs/design-decisions.md} (design decisions: counting
 * engine). This class owns the protocol: each {@code Ceils} slot has a single writer, which
 * publishes a fresh claim with the slot's key, tag and initial count before setting the occupancy
 * bit, and later increments as opaque stores; a drain merges the difference against its private
 * {@code drained[]} baseline without touching the writer's slots, and the table rotation retires the
 * outgoing reservoir through its own in-flight counter so a writer reserves either the outgoing
 * table (and is waited for) or the fresh one.
 */
abstract class WaveCounterHotFields {

  /** Maximum number of promoted hot keys. */
  final int hotLimit;

  /** Routing beacon: 2+2 bit role evidence over {@code hotLimit * 32} rooms, 4 bits per room. */
  final long[] beacon;

  /** Bit mask of the beacon's power-of-two room space. */
  final int beaconMask;

  /** Distinct local keys a writer accumulates before its bulk add. */
  final int opMaxCount;

  /** Cold-path admission ceiling: the capacity plus headroom, or {@link Long#MAX_VALUE}. */
  final long capacityLimit;

  /** Hash-sampling mask of the distinct-key estimate. */
  final int approxSampleMask;

  /** Add credited to the distinct-key estimate per sampled first insert. */
  final long approxSampleStep;

  /**
   * The current accumulation table plus its in-flight merge counter. Replaced wholesale at every
   * delivery: a writer either reserves on the table it read (and the rotation waits for it) or
   * observes the replacement and reserves on the fresh table.
   */
  @SuppressWarnings("java:S3077")
  volatile WaveCounter.Reservoir reservoir;

  /**
   * Lifecycle flag: {@code true} after {@link WaveCounter#destroy()}. The fast-path add does not
   * test it (the local map is thread-private and its counts are dropped with the counter); the slow
   * path and every deliverer/lifecycle access read it, the count path with the cheapest access mode
   * that preserves the contract (OPAQUE).
   */
  @SuppressWarnings("unused")
  boolean shutdown;

  WaveCounterHotFields(
    int hotLimit,
    long[] beacon,
    int beaconMask,
    int opMaxCount,
    long capacityLimit,
    int approxSampleMask,
    long approxSampleStep
  ) {
    this.hotLimit = hotLimit;
    this.beacon = beacon;
    this.beaconMask = beaconMask;
    this.opMaxCount = opMaxCount;
    this.capacityLimit = capacityLimit;
    this.approxSampleMask = approxSampleMask;
    this.approxSampleStep = approxSampleStep;
    // The reservoir carries the admission mode: it decides whether the distinct-key estimate is
    // sampled (capacity guard) or falls back to the table's own size (no guard to feed).
    this.reservoir = new WaveCounter.Reservoir(capacityLimit != Long.MAX_VALUE);
  }
}

/**
 * 128 bytes of padding after the routing block. HotSpot lays the whole hierarchy out in one pass,
 * grouping fields by width, so this pad only guarantees that the deliverer's own bookkeeping in the
 * subclass starts a full line-pair below the block — it does not separate fields of the same width
 * across the inheritance boundary.
 */
@SuppressWarnings("unused")
abstract class WaveCounterHotPad extends WaveCounterHotFields {

  long p01, p02, p03, p04, p05, p06, p07, p08;
  long p09, p10, p11, p12, p13, p14, p15, p16;

  WaveCounterHotPad(
    int hotLimit,
    long[] beacon,
    int beaconMask,
    int opMaxCount,
    long capacityLimit,
    int approxSampleMask,
    long approxSampleStep
  ) {
    super(hotLimit, beacon, beaconMask, opMaxCount, capacityLimit, approxSampleMask, approxSampleStep);
  }
}

@Slf4j
@Internal
public class WaveCounter extends WaveCounterHotPad implements InitializingBean, Destroyable {

  /**
   * Tide-pacer still band (WindowClimber's {@code stableBand}
   * / AuditClock discipline): a backlog move smaller than this (5% of
   * {@link #EARLY_TIDE_THRESHOLD_KEYS}) is noise — it neither moves the
   * smoothed reference (anti-ping-pong deadband) nor counts as a burst.
   * A move within the band leaves the cadence still; movement is decayed,
   * never reset, so a single big tide cannot toggle the ramp.
   */
  private static final long PACER_STILL_BAND_KEYS = WaveCounter.EARLY_TIDE_THRESHOLD_KEYS / 20;

  /** Re-engage threshold of the quiet bypass (2x entry — hysteresis band), counts/sec. */
  private static final long QUIET_REENGAGE_RATE_PER_SEC = 2 * WaveCounter.QUIET_RATE_PER_SEC;

  /**
   * Audit-clock ceiling (WindowClimber's {@code AUDIT_WAIT_MAX} analog):
   * the audit wait may stretch to at most this many healthy tides,
   * reached only after a completed FAILED release at the deepest ladder
   * rung (2 x {@code MoonsTidalForce.TIDAL_BACKOFF_MAX}).
   */
  private static final int AUDIT_WAIT_MAX = 2 * MoonsTidalForce.TIDAL_BACKOFF_MAX;

  /**
   * Anchor stable band (WindowClimber's {@code Reading.stableBand}
   * discipline): the veto requires the floor to be measurably AWAY from
   * the last confirmed anchor — more than this many counts above
   * {@code anchorFloor}. 2% of the floor domain ({@link #FLOOR_MAX}),
   * floored at 1, so a raise that confirmed leaves the floor at least one
   * full probe step above the anchor and every legitimate veto still
   * fires; only 1-2-add jitter around the anchor is absorbed (a veto
   * would retreat to a position the floor is already at — the move
   * changes nothing and costs flicker).
   */
  private static final int ANCHOR_BAND = Math.max(1, WaveCounter.FLOOR_MAX / 50);

  /**
   * Quiescence window (1 ms) after the table swap before snapshotting: the bound on a cold writer
   * preempted between reference capture and its store.
   */
  private static final long SNAPSHOT_QUIESCENCE_NANOS = 1_000_000L;

  /**
   * Empty-tide ladder (WindowClimber's {@code Ladder}): each
   * consecutive EMPTY tide stretches the next cadence by a power of two,
   * capping at this multiple of {@code deliverIntervalMs} — idle cycles
   * stop paying the 1ms quiescence, the decay sweep and the scheduler
   * wakeup every 500ms. Any non-empty tide resets the streak (the
   * ladder's confirm). The stretch is capped at 2x so a burst is
   * detected within at most two base intervals.
   */
  private static final int EMPTY_TIDE_STRETCH_CAP_MULTIPLE = 2;

  /**
   * Initial capacity AND shrink floor of the deliverer-side reused scan
   * arrays ({@link #candidateIdx}, {@link #aboveKthIdx}, {@link #splitIdx}, {@link #splitHashes},
   * {@link #selectValues}). As the floor it bounds the
   * shrink in {@link #shrinkScanArrays(int)}: a workload whose steady state sits at
   * or below this size never resizes the arrays at all, so the shrink only ever reclaims the
   * overshoot of a past cardinality spike.
   */
  private static final int SCAN_ARRAY_INITIAL_CAPACITY = 1024;

  /**
   * Backlog threshold for adaptive delivery: a tide that delivered this many
   * distinct keys (≈20% of the reporter's 100k capacity cap) re-schedules at
   * {@link #EARLY_TIDE_MIN_INTERVAL_MS}; below it the delay scales linearly
   * back to {@code deliverIntervalMs}.
   */
  private static final int EARLY_TIDE_THRESHOLD_KEYS = 20_000;

  /** Default delivery cadence for the shared snapshot, in milliseconds. */
  public static final long DEFAULT_DELIVER_INTERVAL_MS = 500;

  /**
   * Upper bound for pre-sizing the fresh shared table at each tide swap.
   *
   * <p>
   * The new table is sized from the cycle's approximate distinct-key
   * add so high-cardinality workloads avoid repeated {@link
   * ConcurrentHashMap} resizes. The cap keeps a pathological burst from
   * pinning a needlessly large empty table; beyond this the table grows on demand.
   */
  private static final int MAX_RESERVOIR_PREALLOC = 1 << 20;

  /**
   * Adaptive-delivery floor: under backlog the tide re-schedules at no less
   * than this interval, bounding burst detection latency and keeping the
   * reporter's reservoir away from its capacity cap.
   */
  private static final long EARLY_TIDE_MIN_INTERVAL_MS = 50;

  /** Power-of-two shift per consecutive empty tide (1 = at most 2x the base). */
  private static final int EMPTY_TIDE_STRETCH_MAX_SHIFT = 1;

  /**
   * Bounded spin iterations for the {@code settle-writes} wait. Hot merges
   * are µs-scale (a bounded 256-slot drainInto), so spinning briefly with
   * {@link Thread#onSpinWait()} avoids the yield syscall for the common
   * short wait; the bound guarantees a preempted writer cannot stall the
   * deliverer on a busy-spin for longer than a few µs before yielding.
   */
  private static final int SETTLE_SPIN_ITERATIONS = 1024;

  /**
   * Promotion-governor saturation fraction: the hot set is "full" at 90% of
   * {@link #hotLimit}.
   */
  private static final double SATURATION_FRACTION = 0.9;

  /**
   * Shrink hysteresis factor for the reused scan arrays: an array is
   * downsized only when it holds at least this multiple of the current
   * tide's need (see {@link #shrinkScanArrays(int)}). The band keeps
   * cardinality oscillation from resizing on every tide — an array must
   * drift to 4x the working set before a copy is paid, and a rebounding
   * workload regrows into the retained slack for free.
   */
  private static final int SCAN_ARRAY_SHRINK_FACTOR = 4;

  /**
   * Tide-pacer release rate (WindowClimber's {@code Rates}
   * smoothing): when the backlog falls, the smoothed reference folds the
   * new value with this EMA constant (~5-tide memory), so a burst's fast
   * cadence decays back to the base over several tides instead of
   * snapping the very next quiet tide (the ping-pong of the raw law).
   * The attack side folds the FULL burst immediately (see
   * {@link #PACER_STILL_BAND_KEYS}) so burst detection latency is
   * unchanged.
   */
  private static final double PACER_RELEASE_RATE = 0.2;

  /**
   * Flood volume rate (counts/sec) for the P2 stale-floor collapse
   * (design decisions: counting engine): only genuinely high-volume windows collapse instantly; a
   * high-volume quiet window under the SEED floor is the noise filter's
   * designed job (the seed floor is inert — threshold is
   * {@code max(floor, boundary)} anyway), and moderate-volume stale floors
   * keep the existing bounded self-healing (4-tide decay + empty-set
   * collapse).
   *
   * <p>
   * A lower gate would also fire on legitimate quiet windows at 2500-5000
   * counts/sec — a raise-walk in flight over a set that briefly reads
   * renewal 0 — flood-collapsing the walk and locking the arm on a
   * transient, not a regime change. 5000 reserves the instant collapse for
   * genuinely high-volume stale floors; moderate ones keep the bounded
   * self-healing.
   */
  private static final long FLOOD_RATE_PER_SEC = 5_000;

  /**
   * Accumulated wall time the quiet condition must hold before the bypass
   * engages, and the high-volume condition before the floor returns: a
   * quiet REGIME lasts seconds, not 1-2 tides (at the 50ms burst cadence a
   * 4-tide confirm is only 200ms — volume swings must not bounce the floor
   * between 1 and 10).
   */
  private static final long QUIET_CONFIRM_MS = 2_000;

  /**
   * Per-tide count threshold below which the regime is "quiet" (design decisions: counting engine):
   * with a volume this small the promotion floor's noise-filtering role is
   * vacuous (there is no noise to filter), the hot set is empty, and the
   * empty slots cost nothing — the governor bypasses the floor
   * ({@link #QUIET_FLOOR} = 1) so ANY key routes hot (the fast-add path),
   * and the {@link #MIN_PROMOTION_KEYS} scan gate is lifted so sub-minimum
   * quiet snapshots still promote (the decay freeze cannot leave a stale
   * floor behind a frozen set; design decisions: counting engine). The seed floor re-engages at
   * {@link #QUIET_REENGAGE_RATE_PER_SEC} (2x the entry — hysteresis band against
   * volume hovering at the boundary).
   */
  private static final long QUIET_RATE_PER_SEC = 100;

  /**
   * Default number of DISTINCT keys a writer's local map holds before it stops claiming: a new key
   * past this bound bypasses to the shared table once instead of forcing a local wipe. Half of
   * {@link #LOCAL_CAPACITY} keeps the open-addressing probe from filling.
   */
  public static final int DEFAULT_MAX_OPCOUNT = 256;

  /**
   * Default maximum number of promoted hot keys. The counting beacon stays L2-resident
   * at this limit; larger hot sets are carried by the cold path without loss.
   */
  public static final int DEFAULT_HOT_LIMIT = 1024;

  /**
   * Ceiling on {@code hotLimit} (2^25 ≈ 33.5M hot keys): the beacon room
   * space is {@code hotLimit * 32} rooms, so this cap bounds it at 2^30
   * rooms (2^26 longs, 512 MiB), the sizing loop's ceiling for a
   * power-of-two mask. A math guard, not a sizing knob — no real hot set
   * approaches it.
   */
  private static final int MAX_HOT_LIMIT = 1 << 25;

  /**
   * Promotion-governor renewal target (WindowClimber
   * borrowings): the share of active hot slots whose key earned traffic
   * this tide below which the governor treats the hot set as distressed.
   * Probed on real workloads: a healthy single-key set reads 1.0, a
   * two-key set with one drifter 0.5, a fully drifted set 0.0.
   */
  private static final double RENEWAL_TARGET = 0.5;

  /**
   * Minimum snapshot size for promotion (Caffeine
   * WindowClimber's min-signal discipline): a snapshot with fewer
   * distinct keys than this carries no meaningful distribution — the
   * histogram boundary would collapse to the smallest non-zero bucket
   * and promote everything. The decay would reclaim the slots within 4
   * tides anyway, so this guards against wasted promotion work on
   * startup noise, not permanent pollution; below this size the
   * promotion pass is skipped entirely.
   */
  private static final int MIN_PROMOTION_KEYS = 16;

  /**
   * See {@link #QUIET_CONFIRM_MS}: the re-engage confirm (fast — a burst must
   * return quickly).
   */
  private static final long NOISE_CONFIRM_MS = 500;

  /**
   * Minimum snapshot distinct keys for the flood signature (tiny snapshots are
   * noise, not floods).
   */
  private static final int FLOOD_MIN_DISTINCT = 32;

  /**
   * Hard cap on concurrently REGISTERED writer maps ({@link #hotRegistry}),
   * i.e. on the number of live threads that may own a private hot map at
   * once (~12.8 KB each ≈ 50 MB at the cap).
   *
   * <p>
   * The registry is reaped once per tide and the pool is capped at
   * {@link #CEIL_POOL_CAP}, which is enough for pooled-writer deployments
   * (a bounded thread pool reuses its maps) but NOT for thread-per-request
   * deployments, where one tide interval creates more writers than the pool
   * can recycle: the registry then fills to this cap within that interval
   * and stays resident until the next tide — {@code 4096 * 12.8 KB ≈ 50 MB}
   * plus an O(threads) walk on every tide. Past this cap a new writer gets
   * no local map and counts straight into the shared table (see
   * {@link #acquireLocal()}). A virtual thread never registers at all:
   * {@link #acquireLocal()} refuses it before this cap is consulted.
   *
   * <p>
   * 4096 keeps every realistic platform thread pool (a Tomcat executor is
   * hundreds) far below the cap, so only genuine thread churn pays the
   * cold-path fallback.
   */
  private static final int MAX_HOT_WRITERS = 4096;

  /**
   * {@code Thread.isVirtual()} when the runtime provides it (Java 21+), {@code null} when it does
   * not (Java 17). Resolved once: the method is absent from the Java 17 API the artifact targets,
   * so the lookup is reflective and the result is a capability flag, not a per-call dispatch.
   */
  private static final @Nullable MethodHandle IS_VIRTUAL = isVirtualHandle();

  /** Resolve {@code Thread.isVirtual}, or {@code null} on a runtime that has no virtual threads. */
  private static @Nullable MethodHandle isVirtualHandle() {
    try {
      return MethodHandles.lookup().findVirtual(Thread.class, "isVirtual", MethodType.methodType(boolean.class));
    } catch (ReflectiveOperationException absentBeforeJava21) {
      return null;
    }
  }

  /**
   * Whether {@code thread} is a virtual thread.
   *
   * <p>A virtual thread never owns a private hot map: it is a per-request writer, so it can never
   * accumulate the batch that justifies one, and the map it would allocate would stay registered
   * until the next tide reaps it. Its counts take the cold path instead, which is where a writer
   * that adds a handful of times belonged all along.
   *
   * @param thread the calling thread
   * @return {@code true} when the runtime reports a virtual thread
   */
  private static boolean isVirtualThread(Thread thread) {
    MethodHandle probe = IS_VIRTUAL;
    if (probe == null) {
      return false;
    }
    try {
      return (boolean) probe.invokeExact(thread);
    } catch (Throwable unexpected) {
      // A capability probe must not fail a count: treat an unresolvable probe as a platform thread.
      return false;
    }
  }

  /**
   * Log2-bucket add for the promotion boundary LOCATION table (see the
   * tide's promotion pass): the top-down accumulation over this histogram
   * locates the boundary bucket in O(1) expected; the boundary VALUE is
   * the exact k-th largest add selected within that bucket (design decisions: counting engine).
   * Kept as a location table only; the boundary value selection is separate.
   *
   * <p>A positive {@code long} has at most 63 significant bits, so
   * {@code 63 - numberOfLeadingZeros(v)} lands in {@code [0, 62]} — every
   * bucket is reachable and {@code 1L << bucket} stays positive.
   */
  private static final int HISTOGRAM_BUCKETS = 63;

  /**
   * Slots {@link Ceils#tryDirectHit} walks along the key's own probe chain before it gives up and
   * consults the shared beacon. Four covers every key this writer claimed at the default load
   * factor; a longer walk would spend the same L1 compares on keys the caller has never seen.
   */
  private static final int DIRECT_PROBE_LIMIT = 4;

  /**
   * EWMA weight of the per-tide volume signal (fast — the regime switches are
   * wall-clock-debounced).
   */
  private static final double VOLUME_ALPHA = 0.5;

  /**
   * Local map capacity (power of two); must be ≥ 2 × opMaxCount so probing never
   * fills it.
   */
  private static final int LOCAL_CAPACITY = 512;

  /**
   * Absolute floor for promotion: a key is never promoted
   * below this per-cycle add, regardless of the histogram boundary —
   * guards against noise keys (counting 1-9 per cycle) taking hot slots.
   * Kept low so relative hot spots at low traffic still qualify (an
   * absolute threshold silently fails for keys that carry most of a
   * low-volume cycle's traffic).
   *
   * <p>
   * This is the {@link #moonsTidalForce}'s seed and lower clamp: the promotion
   * floor is adaptive, never above {@link #FLOOR_MAX}.
   */
  private static final int PROMOTION_FLOOR = 10;

  /**
   * Ceils-pool cap: the maximum number of drained per-writer hot maps
   * retained for reuse (~9KB each with the drain baseline ≈ 2.3MB at the cap). A burst of thread
   * deaths with no new writers must not pin the whole wave's maps forever;
   * the steady-state pool is one tide's dead-writer add anyway.
   */
  private static final int CEIL_POOL_CAP = 256;

  /**
   * Confirm shield (design decisions: counting engine): tides the RAISE ladder stays refractory
   * after a raise CONFIRM, so the machine cannot re-arm into an immediate
   * arm-confirm cycle — the alternating-workload ratchet (arm at F, 3
   * at-target tides, confirm at F, immediate re-arm; each cycle that
   * passes the step gates ratchets the floor up until the empty-set
   * collapse has to undo the probe). The rung is NOT touched (only the
   * reward state), so a genuine regime shift re-arms once the shield
   * expires; the release direction is unaffected (its ladder is separate).
   * 8 keeps the re-arm cycle rare without delaying a genuine shift;
   * Caffeine's park-shield analog is 32 samples, four times this.
   */
  private static final int CONFIRM_SHIELD = 8;

  /**
   * Promotion-governor budgeted retreat strides (WindowClimber's veto-return).
   */
  private static final int RETURN_BUDGET = 8;

  /**
   * Descent slope-probe persistence (design decisions: counting engine): consecutive descent tides
   * the retreat must keep under-earning its OWN start (the renewal at the
   * veto arm, refreshed by the last probe sample, minus the noise margin)
   * before the descent's direction (down toward the anchor) is falsified
   * and the retreat pivots — a mini version of the veto probe's 2-tide
   * window at the descent scale (a single tide invites noise to pivot).
   */
  private static final int SLOPE_STREAK = 2;

  /**
   * Beacon decay sweep period (design decisions: counting engine): the halving decay runs once every
   * this many PROMOTED tides; on the intervening tides the evidence freezes
   * and only the active size is counted (see {@link #countActive()}).
   * A period of 2 extends the 2-tide memory to 4 tides — a drifted-away key
   * survives up to three quiet tides before its slots free, which is the
   * designed cost that keeps periodic earners (earn/miss/miss patterns) on
   * the hot path. The sweep is a deliverer-side phase, never a per-op cost.
   */
  private static final int DECAY_PERIOD = 2;

  /**
   * Promotion-governor initial probe step, in add units. Dual role (design
   * decisions: sketch): the upper bound (and saturation point) of the density-priced
   * raise stride (a raise below the density gate never moves more than this
   * per tide), and the first stride of a release walk (the arm's stride is
   * exactly {@code STEP_INITIAL} — see {@link MoonsTidalForce#releaseStride()}).
   */
  private static final int STEP_INITIAL = 8;

  /**
   * Direction-probe window (design decisions: counting engine, WindowClimber's direction probing):
   * tides the veto HOLDS the current position and samples the live
   * renewal before committing to a retreat. A recovery (at or above
   * {@link #RENEWAL_TARGET}) within the window settles here and re-plants
   * the anchor — the veto's direction hypothesis (down toward the anchor)
   * is only a hypothesis; the confirm's verified claim is the
   * counter-evidence. A persistent shortfall deepens to the veto anchor. A single
   * tide would let a noise blip settle a veto; the sampled minimum
   * mirrors the walk's own 3-tide confirm discipline at the veto scale.
   */
  private static final int PROBE_STREAK = 2;

  /**
   * Release-walk stride ceiling. The release law prices the stride from
   * the smoothed renewal against the walk's own crash bar, clamped to
   * [1, {@value}]; the ceiling keeps a fully healthy set from traversing
   * the whole floor domain in a single tide. It is intentionally not
   * scaled with {@link #STEP_INITIAL}: the raise direction uses smaller,
   * more conservative steps while a healthy release may still move faster
   * back toward the seed.
   */
  private static final int STRIDE_MAX = 32;

  /**
   * Promotion-governor veto streak: consecutive distress tides after
   * which a failed raise probe retreats to where it started
   * (WindowClimber's {@code Anchor} veto / probe-walk undo).
   */
  private static final int VETO_STREAK = 4;

  /** The bypass floor of the quiet regime: promote on the boundary alone. */
  private static final int QUIET_FLOOR = 1;

  /**
   * Promotion-governor ceiling on the floor; the seed and lower clamp are
   * {@link #PROMOTION_FLOOR}.
   */
  private static final int FLOOR_MAX = 256;

  /**
   * Promotion-governor audit wait: healthy-and-still tides after which a
   * raised floor is probed one step back down (WindowClimber's
   * {@code AuditClock} re-testing a still equilibrium) — releases the
   * ratchet a distress phase left behind.
   */
  private static final int AUDIT_WAIT = 8;

  /** Access handle for the lifecycle flag (opaque on the count path). */
  private static final VarHandle SHUTDOWN;

  static {
    SHUTDOWN = varHandle(WaveCounterHotFields.class, "shutdown", boolean.class);
  }

  /**
   * Resolves a field's {@link VarHandle}; a missing field is a programming error that must
   * fail class initialization rather than surface later on the hot path.
   *
   * @param owner the class declaring the field
   * @param name  the field name
   * @param type  the field type
   * @return the resolved handle
   */
  private static VarHandle varHandle(Class<?> owner, String name, Class<?> type) {
    try {
      return MethodHandles.lookup().findVarHandle(owner, name, type);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /**
   * Writer registry for hot local maps, so the deliverer can add residual
   * data of dead writers (detected via {@link Thread#isAlive()}).
   */
  final ConcurrentHashMap<Thread, Ceils> hotRegistry = new ConcurrentHashMap<>();

  /**
   * Ceils recycling pool: a dead writer's fully drained map is reset and returned here
   * by the tide; the first hot add of a new writer claims it instead of allocating a
   * ~12.8 KB map that dies with its thread. Only the deliverer pushes (dead writers'
   * maps), any writer claims, and the size is capped at {@link #CEIL_POOL_CAP}.
   */
  final ConcurrentLinkedQueue<Ceils> ceilPool = new ConcurrentLinkedQueue<>();

  /**
   * Adaptive promotion floor: probes up through bounded raise-walks when the hot set
   * under-earns the cold reservoir, drops toward the boundary when healthy keys are
   * blocked, and retreats or audits back down. Written only by the deliverer, so no
   * synchronization. design decisions: counting engine.
   */
  final MoonsTidalForce moonsTidalForce = new MoonsTidalForce();

  /**
   * Serializes a whole tide body against {@link #destroy()}. The single-shot chain arms the next
   * tide from inside the running body, so without this lock a tide starting after {@code destroy()}
   * entered its final drain could overlap the table rotation, the promotion state and the consumer
   * callback. The lock is outer to the per-map {@code Ceils.lock} and {@code tideScheduleGate}, so
   * its acquisition order cannot cycle with them; it also owns {@link #lastSnapshotAtMs} (the
   * rotation and its timestamp are one step under this lock).
   */
  private final ReentrantLock tideExecutionLock = new ReentrantLock();

  /**
   * Thread-local hot aggregation map (writer-private). The value is deliberately
   * retained across tides; the registry entry is reclaimed when the writer dies and
   * the retired thread's ThreadLocalMap is collected with it.
   *
   * <p>{@link Ceils} must stay static: a non-static map would hold
   * {@code WaveCounter.this} through a never-removed value, so the entry's weak key
   * could never clear and a destroyed counter would stay pinned for every writer
   * thread's lifetime. The owner is passed per call instead.
   */
  @SuppressWarnings("java:S5164") // retained for pooled-writer reuse; reclaimed via hotRegistry
  private final ThreadLocal<Ceils> hotLocals = new ThreadLocal<>();

  /**
   * Number of registered writers ({@link #hotRegistry} entries), maintained as its own counter:
   * {@link ConcurrentHashMap#size()} walks every counter cell, which a per-request thread churn
   * would pay on every claim. Approximate at the cap — the check precedes the registration.
   */
  final AtomicInteger hotWriterCount = new AtomicInteger();

  /** Size guard for {@link #ceilPool} (single pusher, so the add is exact). */
  private final AtomicInteger ceilPoolSize = new AtomicInteger();

  /**
   * Counts the cold-path drops made by the soft capacity guard — a drop path
   * of its own, separate from the reporter's dead-worker, unroutable,
   * routing-queue and dispatcher counters. At high key cardinality the
   * Worker's view under-counts by exactly the dropped tail, so the counter
   * is the operator's signal that {@code capacity} is too small for the
   * workload. Exposed through {@link #coldCapacityDrops()} (design decisions: counting engine).
   */
  private final LongAdder coldCapacityDrops = new LongAdder();

  /** Executor for the self-rescheduling tide; shut down only when {@link #ownsScheduler}. */
  private final @Nullable ScheduledExecutorService scheduler;

  /**
   * Log2-bucket promotion histogram — the boundary LOCATION table only
   * (design decisions: counting engine): the top-down accumulation locates the
   * boundary bucket, and the boundary value is the exact k-th largest add
   * selected within it (quickselect over the packed values, see
   * {@link #selectBoundary}). Reused across tides instead of allocated per
   * tide (the deliverer is the only writer). Zeroed with {@link Arrays#fill}
   * at the start of each promotion pass.
   */
  private final int[] histogram = new int[HISTOGRAM_BUCKETS];

  /**
   * Reused promotion-pass state (deliverer-only): one instance per counter instead of one per
   * promoted tide. The pass is a plain field holder, so reuse keeps the promotion path free of a
   * per-tide allocation and lets the phase methods read and write the same object the JIT already
   * has in hand instead of passing nine primitives through every call.
   */
  private final PromotionPass pass = new PromotionPass();

  /**
   * Reused snapshot collector (deliverer-only, under {@link #tideExecutionLock}): drains the
   * retired table through {@link ConcurrentHashMap#forEach} so the walk allocates no per-entry
   * {@code MapEntry}, and hands its two arrays to the delivered {@link TideSnapshot}. The arrays
   * are freshly allocated per tide (the consumer receives them by reference and must not retain
   * them), so the only saving is the entry objects — 24B each, ~2.4MB per 100k-key tide.
   */
  private final SnapshotCollector collector = new SnapshotCollector();

  /** Cached tide callback so each {@link #scheduleTide(long)} arm allocates no method-reference wrapper. */
  private final Runnable tideTask = this::tide;

  /**
   * Holder for the single pending one-shot tide. The gate serializes the arm in
   * {@link #scheduleTide(long)} against the cancel in {@link #destroy()}; a racy double-arm
   * would run two concurrent tides.
   */
  private final Object tideScheduleGate = new Object();

  /**
   * Pacing state for the adaptive tide cadence: EWMA-smoothed
   * backlog (fast attack, slow release, still band) plus the empty-tide
   * stretch ladder. Written only by the deliverer thread, so no
   * synchronization.
   */
  final TidePacer pacer = new TidePacer();

  /**
   * Receives every delivered snapshot; invoked on the deliverer thread, or on the caller's thread
   * for the final window of {@link #destroy()}.
   */
  private final BatchConsumer batchConsumer;

  /** Whether this counter created the scheduler and therefore shuts it down in {@link #destroy()}. */
  private final boolean ownsScheduler;

  /** Monotonic nanosecond clock for the snapshot quiescence window and default quickselect seed. */
  private final LongSupplier nanoSource;

  /** The single pending one-shot tide. */
  @GuardedBy("tideScheduleGate")
  private @Nullable ScheduledFuture<?> pendingTide;

  /**
   * Monotonic time of the last table rotation (the deliverer and the teardown path, under
   * {@link #tideExecutionLock}). The delta to the next rotation is the window the next snapshot
   * accumulated over — the rate denominator the feed loop needs. {@code 0} = no rotation yet; the
   * first window falls back to the base.
   */
  @GuardedBy("tideExecutionLock")
  private long lastSnapshotAtMs;

  /**
   * Whether {@link #afterPropertiesSet()} started the self-rescheduling delivery
   * chain.
   */
  volatile boolean deliveryStarted;

  /**
   * Whether an external controller (the reporter's feed loop, apply mode) owns
   * the cadence. Set by the first {@link #adjustDeliverIntervalMs} and never
   * cleared: backlog pressure then no longer compresses the base, because the
   * loop scores its input against a rate measured over the window that input
   * produced — two controllers on one actuator cannot both own it. The
   * empty-tide ladder still applies: it fires only when there is no sample, and
   * a rate is invariant to the window it was measured over.
   */
  private volatile boolean externalCadence;

  /**
   * Cadence of shared-table snapshot delivery, clamped up to
   * {@link #EARLY_TIDE_MIN_INTERVAL_MS} at construction. {@link #scheduleTide}
   * clamps every fire to that floor anyway, so a sub-floor configuration would
   * only desynchronize the interval the loop reports from the cadence it
   * actually runs — and an unclamped {@code 0} becomes the first window's
   * length, turning a normal add into an {@code +Infinity} counts/sec rate that
   * trivially satisfies the P2 flood signature's rate gate. The config layer
   * ({@code zeta.local.report-interval-ms})
   * does not validate the value, so the clamp lives at the consumption point.
   *
   * <p>
   * Mutable through {@link #adjustDeliverIntervalMs}: the value is the
   * BASE the cadence adaptations act around — backlog pressure compresses
   * a non-empty tide's delay from this base down to the floor, the empty-tide
   * ladder stretches an idle cycle up to 2x this base, and the feed-loop
   * interval tuner (report path only) moves the base itself. The first external
   * adjustment transfers ownership ({@link #externalCadence}): the pressure
   * compression then steps aside so the applied window is exactly the caller's
   * input. Volatile: the tide loop re-reads it on every fire, so an adjustment
   * takes effect at the next scheduled tide without re-arming anything.
   */
  private volatile long deliverIntervalMs;

  /**
   * Deliverer-private pseudo-random state seeding the boundary quickselect's pivot draw
   * (deliverer-only). Seeded per instance, so two counters — or two process runs — never walk the
   * same pivot sequence: a seed derived only from the input size is reproducible, and an adversarial
   * key distribution can then be built to hit the partition's quadratic case on every tide.
   */
  private int selectPrngState;

  /**
   * Compact value buffer for the boundary selection (deliverer-only, reused like
   * {@link #candidateIdx}): the exact k-th largest is selected over a copied {@code long[]} of the
   * candidate values, never over an indirect index view and never over the delivered
   * {@code counts[]} itself.
   *
   * <p>
   * Copying is what protects the snapshot order: the three-way partition permutes its input, and
   * the delivered arrays' order drives the incumbent split and the promotion pass. A compact value
   * array also turns the selection into a sequential scan over fresh longs instead of a
   * random-access chase through an index view, and its three-way post-condition yields the
   * qualifying count directly ({@code n - lt}; design decisions: counting engine). Grown on demand
   * and shrunk with the other scan arrays.
   */
  long[] selectValues = new long[SCAN_ARRAY_INITIAL_CAPACITY];

  /**
   * Promotion candidate index list, reused across tides instead of allocated
   * per tide (the deliverer is the only writer): snapshot indices (into the
   * delivered {@code keys[]} / {@code counts[]}) of the keys at or above the
   * floor, collected in the histogram sweep. Cleared at the start of each
   * promotion pass and only read within the same pass, so stale entries from
   * a skipped pass are never observed.
   *
   * <p>
   * Index views instead of entry lists: the split and the promotion scan
   * need only the value (the threshold test) and the avalanched hash (the
   * beacon tests) — never the key itself, and never a second copy of the
   * counts, which the snapshot already holds flat. The hash is derived from
   * {@code keys[i]} only for the keys that survive a view's threshold filter
   * (see {@link #splitIncumbents} and {@link #computeReading}), so a
   * 100k-key tide pays a few thousand {@code String} dereferences instead of
   * one per entry.
   *
   * <p>
   * Grown on demand by the sweep and opportunistically shrunk by
   * {@link #shrinkScanArrays(int)} after a cardinality spike (the lifecycle
   * the other views share).
   */
  int[] candidateIdx = new int[SCAN_ARRAY_INITIAL_CAPACITY];

  /**
   * Kth-shortcut candidate list (design decisions: counting engine, deliverer-only, reused like
   * {@link #candidateIdx}): snapshot indices of every key at or above the previous tide's exact
   * boundary ({@link #lastKth}), collected in the histogram sweep — one extra comparison per
   * snapshot entry. When the list holds at least {@link #hotLimit} keys and is not
   * disproportionately larger than the view the bucket path would scan,
   * {@link #selectBoundary} selects the exact k-th largest over THIS list instead of the
   * boundary-bucket properties: the list provably contains every key that can rank in the top
   * {@code hotLimit} (see the method's Javadoc for the lemma), so stable workloads skip the
   * in-bucket selection whose size is the bucket, not the boundary. It also serves as the scan view
   * for the incumbent split and the promotion pass (see {@code PromotionPass#aboveKthView}), so it
   * must keep its snapshot order: selection runs on a compact copy in {@link #selectValues}.
   */
  int[] aboveKthIdx = new int[SCAN_ARRAY_INITIAL_CAPACITY];

  /**
   * Incumbent/newcomer split for the renewal-first promotion pass (deliverer-only, reused like
   * {@link #candidateIdx}): snapshot indices of the keys at or above the exact cutoff, partitioned
   * against the PRE-decay beacon membership — the only memory of who was hot last tide, since the
   * decay zeroes every member's evidence on a saturated set's decay tide.
   *
   * <p>
   * One array, two fronts: incumbents are written from index {@code 0} upward and newcomers from
   * {@code viewSize - 1} downward, and the two fronts cannot cross because every qualifying key
   * lands on exactly one side. {@code PromotionPass} carries the three cursors ({@code incSize},
   * {@code newStart}, {@code newEnd}); the promotion pass walks incumbents forward and newcomers
   * in reverse, so both sides keep their snapshot order and the capacity break stays deterministic.
   * The indices reference the delivered snapshot — no extra key retention beyond the tide.
   */
  int[] splitIdx = new int[SCAN_ARRAY_INITIAL_CAPACITY];

  /**
   * The split's avalanched hashes, parallel to {@link #splitIdx} (deliverer-only). The split is the
   * one phase that must hash a candidate to test its PRE-decay membership; caching that hash here
   * lets the promotion pass re-read it instead of avalanching the same key twice on an overflow
   * tide — the only reason the pass ever needed a whole-snapshot hash array.
   */
  int[] splitHashes = new int[SCAN_ARRAY_INITIAL_CAPACITY];

  /**
   * Tides until the next beacon decay sweep (design decisions: counting engine): the sweep clock
   * counts down from {@link #DECAY_PERIOD}; the tide on which it reads
   * {@code 1} runs the halving decay and the clock restarts at
   * {@link #DECAY_PERIOD}, and each intervening tide freezes the evidence
   * and only counts the active size ({@code countActive()}). The
   * clock is advanced by the deliverer once per promoted tide, exactly
   * where the decay gate chooses {@link #decayCounts(PromotionPass)} vs
   * {@code countActive()} — tides that skip the scan (empty,
   * sub-minimum) freeze the evidence AND do not advance the clock (the
   * decay-gate freeze extends to the sweep clock; design decisions: counting engine). Starts at
   * {@code 1} so the first promoted tide after construction runs the decay.
   */
  private int sweepCountdown = 1;

  /**
   * Previous tide's exact promotion boundary ({@code kth}) expressed in the
   * {@link MoonsTidalForce#REF_WINDOW_MS} reference window — the kth-shortcut filter seed
   * (design decisions: counting engine): the sweep scales it into the window it actually measured,
   * collects every key at or above that value into {@link #aboveKthIdx}, and
   * {@link #selectBoundary} takes the exact selection over that list when
   * it provably holds this cycle's k-th largest — stable workloads skip
   * the in-bucket quickselect entirely. A raw per-window count would be priced against the
   * previous cadence: after the pacer drops 500 ms to 50 ms, the remembered cutoff is ten times
   * this window's counts, the list empties and the shortcut silently never fires. {@code -1} = no
   * previous boundary yet (the first scan tide pays the full path; a stale value never
   * affects correctness — it merely widens or narrows the filter, see the
   * method's Javadoc). Deliverer-only; retained across tides like the
   * governor floor (an adaptive reference, never correctness).
   */
  long lastKth = -1;

  /**
   * Receives one tide snapshot. The snapshot carries the measured window it accumulated over
   * (previous rotation → this rotation; the base cadence before the first) — not the scheduled
   * delay, because backlog pressure and the empty-tide ladder make the actual cadence differ from
   * the base, and the window is the denominator an arrival-rate controller needs.
   */
  @FunctionalInterface
  public interface BatchConsumer {
    /**
     * @param snapshot the counted keys of this window (never {@code null}; empty for an idle
     *                 window; borrowed, must not be mutated or retained)
     */
    void accept(TideSnapshot snapshot);
  }

  public WaveCounter(BatchConsumer batchConsumer) {
    this(
      batchConsumer,
      DEFAULT_MAX_OPCOUNT,
      DEFAULT_DELIVER_INTERVAL_MS,
      DEFAULT_HOT_LIMIT,
      true,
      null,
      0,
      System::nanoTime
    );
  }

  public WaveCounter(BatchConsumer batchConsumer, ScheduledExecutorService scheduler) {
    this(
      batchConsumer,
      DEFAULT_MAX_OPCOUNT,
      DEFAULT_DELIVER_INTERVAL_MS,
      DEFAULT_HOT_LIMIT,
      false,
      scheduler,
      0,
      System::nanoTime
    );
  }

  /**
   * Constructor that additionally wires the delivery cadence and a soft
   * capacity cap on the cold-path reservoir.
   *
   * <p>
   * {@code deliverIntervalMs} is passed through to the tide loop, so callers
   * such as {@code KeyReporter} can honor their configured report interval
   * ({@code zeta.local.report-interval-ms}, default 50ms) instead of the
   * 500ms adaptive default. A non-empty cycle stays at
   * {@code deliverIntervalMs} unless backlog pressure shortens it; the
   * empty-tide ladder may stretch it up to 2x. Values below
   * {@link #EARLY_TIDE_MIN_INTERVAL_MS} are clamped up to it — the scheduler
   * enforces the floor on every fire regardless, so a smaller setting would
   * only desynchronize the interval the governor's rate normalization sees
   * from the cadence actually scheduled.
   *
   * <p>
   * The capacity is wired as a <em>soft</em> cap on the cold-path
   * reservoir: once the shared table reaches it (plus a 10% overshoot
   * headroom, see {@code capacityLimit}), <b>new cold</b> keys are dropped
   * — their counts are lost for this cycle — while already-tracked keys
   * keep counting. The cap is approximate (racy size check) — it bounds
   * memory, not exactness.
   *
   * @param batchConsumer     downstream consumer of merged snapshots
   * @param capacity          soft cap on distinct keys in the shared table per
   *                          delivery cycle; {@code <= 0} means unbounded
   * @param scheduler         scheduler for the periodic flusher (not shut down by
   *                          this instance)
   * @param deliverIntervalMs base delivery cadence of the tide loop
   */
  public WaveCounter(
    BatchConsumer batchConsumer,
    int capacity,
    ScheduledExecutorService scheduler,
    long deliverIntervalMs
  ) {
    this(batchConsumer, capacity, scheduler, deliverIntervalMs, System::nanoTime);
  }

  /**
   * Constructor variant driven by an explicit monotonic nanosecond {@code nanoSource}.
   *
   * @param batchConsumer     downstream consumer of merged snapshots
   * @param capacity          soft cap on distinct keys in the shared table per delivery cycle
   * @param scheduler         scheduler for the periodic flusher (not shut down by this instance)
   * @param deliverIntervalMs base delivery cadence of the tide loop
   * @param nanoSource        monotonic nanosecond clock source
   */
  public WaveCounter(
    BatchConsumer batchConsumer,
    int capacity,
    ScheduledExecutorService scheduler,
    long deliverIntervalMs,
    LongSupplier nanoSource
  ) {
    this(
      batchConsumer,
      DEFAULT_MAX_OPCOUNT,
      deliverIntervalMs,
      DEFAULT_HOT_LIMIT,
      false,
      scheduler,
      capacity,
      nanoSource
    );
  }

  @SuppressWarnings("java:S107")
  // 8 constructor params: batch geometry + delivery + lifecycle + clock, all required
  private WaveCounter(
    BatchConsumer batchConsumer,
    int opMaxCount,
    long deliverIntervalMs,
    int hotLimit,
    boolean ownsScheduler,
    @Nullable ScheduledExecutorService scheduler,
    int capacity,
    LongSupplier nanoSource
  ) {
    super(
      hotLimit,
      new long[beaconLongsOf(hotLimit)],
      beaconMaskOf(hotLimit),
      opMaxCount,
      capacityLimitOf(capacity),
      approxSampleMaskOf(capacity),
      approxSampleStepOf(capacity)
    );
    // (parameter validation): the local map's open-addressing probe must
    // never fill — at most opMaxCount slots are ever claimed, and
    // LOCAL_CAPACITY / 2 keeps the probe distance bounded at a full map (a
    // claim for a new key past that point would loop over occupied slots).
    // hotLimit is capped so
    // the beacon room space (hotLimit * 32) stays at or below 2^30 rooms:
    // MAX_HOT_LIMIT and the sizing helpers both clamp there, so the mask
    // stays a positive int.
    Assert.isTrue(
      opMaxCount > 0 && opMaxCount <= LOCAL_CAPACITY / 2,
      "opMaxCount must be in (0, " +
        (LOCAL_CAPACITY / 2) +
        "] so the open-addressing probe can never fill the local map"
    );
    Assert.isTrue(hotLimit >= 0 && hotLimit <= MAX_HOT_LIMIT, "hotLimit must be in [0, " + MAX_HOT_LIMIT + "]");
    this.batchConsumer = batchConsumer;
    // deliverIntervalMs is clamped UP to the adaptive floor: scheduleTide
    // enforces that floor on every fire regardless, and an unclamped <= 0
    // value reaches the governor's rate normalization as a division by zero
    // (see the field doc).
    this.deliverIntervalMs = Math.max(EARLY_TIDE_MIN_INTERVAL_MS, deliverIntervalMs);
    this.ownsScheduler = ownsScheduler;
    this.nanoSource = Objects.requireNonNull(nanoSource, "nanoSource");
    this.selectPrngState = (int) (this.nanoSource.getAsLong() ^ System.identityHashCode(this)) | 1;
    // Note: a null external scheduler is allowed at construction (a counter
    // that never starts delivery legitimately uses this shape) — the
    // lifecycle contract is enforced in afterPropertiesSet(), which is the
    // single delivery-arming entry point.
    this.scheduler = ownsScheduler
      ? new PeriodicScheduler(1, new ZetaThreadFactory("zeta-hot-route-counter-flusher"))
      : scheduler;
  }

  /**
   * Admission ceiling for the configured capacity: the capacity plus 10% overshoot headroom, or
   * {@link Long#MAX_VALUE} when unbounded. Pre-computed so the miss path pays no branch and
   * addition, and so {@link Reservoir#bounded()} can skip the guard entirely.
   *
   * @param capacity the configured soft cap ({@code <= 0} means unbounded)
   * @return the admission ceiling
   */
  private static long capacityLimitOf(int capacity) {
    return capacity > 0 ? capacity + (capacity / 10L) : Long.MAX_VALUE;
  }

  /**
   * Sampling mask of the distinct-key estimate: 1 in {@code mask + 1} first inserts updates the
   * estimate by {@code mask + 1}, so the atomically-credited average stays exact while the shared
   * atomic sees 32x (or 8x) fewer writes. The sample is paid only by a counter that DECLARED a
   * capacity: the guard is the estimate's only correctness consumer, and a small capacity keeps an
   * exact count because its absolute error budget is tiny. An unbounded counter has no guard to
   * feed, so it keeps NO counter at all — its estimate is the table's own size. For a capacity of
   * 32k and above, the sampled half-width ({@code 2.576 * sqrt(step / n)}) stays inside the 10%
   * admission headroom.
   *
   * @param capacity the configured soft cap
   * @return the mask ({@code 31}, {@code 7} or {@code 0})
   */
  private static int approxSampleMaskOf(int capacity) {
    if (capacity >= 32_768) {
      return 31;
    }
    return capacity >= 8_192 ? 7 : 0;
  }

  /**
   * Add credited per sampled first insert: {@code mask + 1}, so the estimate is unbiased.
   *
   * @param capacity the configured soft cap
   * @return the step ({@code 32}, {@code 8} or {@code 1})
   */
  private static long approxSampleStepOf(int capacity) {
    return approxSampleMaskOf(capacity) + 1L;
  }

  /**
   * Beacon mask for a hot limit: {@code hotLimit * 32} rooms rounded up to a power of two, capped
   * at 2^30 rooms so the mask stays a positive int.
   *
   * @param hotLimit the configured hot-set capacity (clamped here, validated by the caller)
   * @return the room mask
   */
  private static int beaconMaskOf(int hotLimit) {
    long wantBits = Math.max(1L, Math.min(hotLimit, MAX_HOT_LIMIT) * 32L);
    if (wantBits <= 1L) {
      return 0;
    }
    long bits = Long.highestOneBit(wantBits - 1) << 1;
    return (int) (bits - 1);
  }

  /**
   * Beacon array length: 16 rooms per long (4 bits per room, 2+2 roles). At least one long, so
   * {@code hotLimit == 0} still yields an addressable array in which every room reads 0 — every key
   * routes cold, the exact semantics of "no hot set".
   *
   * @param hotLimit the configured hot-set capacity
   * @return the array length
   */
  private static int beaconLongsOf(int hotLimit) {
    return (int) Math.max(1L, (beaconMaskOf(hotLimit) + 1L) >>> 4);
  }

  /**
   * Record one or more accesses for the given key.
   *
   * <p>
   * <b>Routing:</b> the writer's last-key cache (a thread-private
   * pointer test, see {@link Ceils#tryFastAdd}) is consulted first — a
   * repeated add of the same key instance is fully handled without the
   * beacon — and only a miss falls through to the
   * {@link #isBeaconMember(int, int)} membership test (~3-10ns) that picks the
   * path.
   * <ul>
   * <li><b>Hot path</b> — add into the thread-local map (zero shared
   * access); each tide bulk-adds the residuals, and a key the map has no
   * slot for bypasses to the shared table once instead of clearing the map
   * on the counted op. Hot keys see the shared table once per tide instead
   * of once per increment.</li>
   * <li><b>Cold path</b> — direct lock-free {@code ConcurrentHashMap}
   * write: the cheapest possible path, no local layer, no per-op
   * protection (design decisions: counting engine).</li>
   * </ul>
   *
   * @param key   the accessed key ({@code null} and empty keys are
   *              silently ignored)
   * @param delta the number of accesses (positive; non-positive deltas
   *              and empty keys are silently ignored)
   */
  public void count(String key, long delta) {
    if (key == null || delta <= 0L) {
      return;
    }
    // (last-key cache first): the thread-private MRU add precedes the beacon
    // routing — a repeated add of one of the writer's two most recent keys
    // (the common hot-key pattern, see {@link Ceils#tryFastAdd}) is handled
    // here without paying the beacon's two array loads and rehash (~3-5ns).
    // A slot never changes keys except through a claim by this same writer,
    // and every claim records the cache, so a hit can only target the key's
    // own live slot. A key whose beacon evidence decayed out of the hot set
    // still lands its counts in the shared table exactly on the next drain,
    // so the stale route is bounded by that drain and never loses or
    // double-counts. Cold-only workloads pay one ThreadLocalMap miss-get
    // instead of the beacon test (a wash); hot workloads save the beacon
    // read on every repeated-key op.
    Ceils m = hotLocals.get();
    if (m != null) {
      // The deliverer only raises the flag; the reclamation is the owner's own batch, off the
      // shared table. Checked before the MRU and direct probes: traffic that never misses those two
      // paths would otherwise never observe the request, and a writer whose keys narrowed to a
      // handful would pin every slot it ever claimed — up to a full local table of dead keys — for
      // the life of the thread.
      if (m.isResetRequested()) {
        discharge(m);
      }
      if (m.tryFastAdd(key, delta)) {
        return;
      }
    }
    countSlow(key, delta, m);
  }

  /**
   * Everything the fast path does not cover: the empty-key and lifecycle checks, the writer-local
   * direct probe, beacon routing and the shared-table fallback. Split out so {@link #count(String,
   * long)} stays small enough for C2 to inline at every call site — the slow body carries the CHM
   * lookup and the {@link ColdAdder} allocation that would otherwise consume the caller's inlining
   * budget.
   *
   * @param key   the accessed key
   * @param delta the number of accesses (positive)
   * @param m     the writer's local map, or {@code null} when it has none yet
   */
  private void countSlow(String key, long delta, Ceils m) {
    if (key.isEmpty() || (boolean) SHUTDOWN.getOpaque(this)) {
      // destroyed: drop silently (all counts were already drained)
      return;
    }
    // The avalanched key hash is computed once and shared by the direct probe,
    // the beacon routing check and the hot local map — one mixHash per add.
    int h = mixHash(key.hashCode());
    // (writer-local direct probe): one L1 array test covers every key this
    // writer has claimed, so a 2-key ping-pong or a freshly built String for
    // the same logical key never reaches the shared beacon. The probe returns
    // where it stopped — an empty slot, or the first slot past its bounded walk
    // — so the claim below resumes there instead of re-walking the same chain.
    int probeStart = -1;
    if (m != null) {
      int probe = m.tryDirectHit(key, delta, h);
      if (probe == Ceils.DIRECT_HIT) {
        return;
      }
      probeStart = probe & ~Ceils.PROBE_CONT_BIT;
    }
    // A hot key is accumulated in this writer's private map; the shared
    // table sees it once per batch instead of once per increment, so N
    // writers never contend on the same shared entry.
    // {@code acquireLocal()} returns null when the writer registry is at
    // its cap (short-lived/virtual threads — see
    // {@link #MAX_HOT_WRITERS}); the key then takes the cold path, which
    // is what a thread that counts a handful of times would have cost
    // anyway (its local data has to wait for a tide regardless).
    // A writer that had no map during the probe passes -1: the map it may
    // acquire here has never seen this key, so the walk starts at its home slot.
    if (
      isBeaconMember(h, 1) &&
      (m != null || (m = acquireLocal()) != null) &&
      m.addOrBypass(this, key, delta, h, probeStart)
    ) {
      return;
    }
    // The cheapest possible path (plain CHM increment). A cold writer
    // that captured the table reference just before the rotation may
    // write into the old table after the snapshot; the rotation's 1ms
    // quiescence window bounds this to a preemption > 1ms (design decisions: counting engine).
    // The reservoir is captured once into a local: the miss branch's merge
    // must target the SAME table the get() probed, and a second volatile
    // read of the field could observe the rotation in between — landing the
    // insert in a different table than the one the membership check ran
    // against. One volatile read instead of two also drops a per-miss
    // acquire on weak memory models (AArch64: ldar → ldr for the cached
    // local); a no-op on x86 (TSO).
    for (;;) {
      Reservoir res = reservoir;
      ConcurrentHashMap<String, ColdAdder> table = res.map;
      ColdAdder cell = table.get(key);
      if (cell != null) {
        cell.add(delta);
        return;
      }
      if (coldInsert(res, table, key, delta, h)) {
        return;
      }
      // The reservoir retired between the read and the insert: the rotation has already snapshotted
      // that table, so this count would be lost. Retry against the fresh one instead.
    }
  }

  /**
   * First insert of a cold key into the current table: the soft capacity guard, the quiescence
   * mark and the sampled distinct-key estimate. The caller already knows the key is absent (its
   * {@code get} returned {@code null}), so the insert goes straight to {@code putIfAbsent}.
   *
   * @param res   the reservoir the caller probed
   * @param table {@code res.map}
   * @param key   the absent key
   * @param delta the count to insert
   * @param h     the avalanched key hash
   * @return {@code true} when the record is settled (inserted or dropped at capacity),
   *         {@code false} when the reservoir retired first and the caller must retry
   */
  private boolean coldInsert(Reservoir res, ConcurrentHashMap<String, ColdAdder> table, String key, long delta, int h) {
    // Soft capacity guard: only NEW keys at capacity are dropped — keys
    // already tracked keep counting, so the bound limits memory (key
    // cardinality) without biasing established counters. The guard is paid
    // only on the miss branch (get() returned null), so the steady-state hit
    // path is a single table lookup plus a striped add. The capacity test
    // uses the O(1) sampled size instead of ConcurrentHashMap.size()
    // (O(cores) counter-cell reads per miss); the get() at the call site
    // doubles as the membership check — a key inserted by another thread
    // between the two reads at the capacity boundary is inside the
    // documented "approximate (racy size check)" semantics. Keeping the
    // guard BEFORE the flag/insert keeps the dominant drop path at one get
    // plus one atomic read, and the unbounded case skips it entirely: the
    // mode lives on the reservoir, so this is its own field, already warm.
    if (res.bounded() && res.approxSize() >= capacityLimit) {
      coldCapacityDrops.increment();
      return true;
    }
    // (quiescence-gate): only a real insert marks the flag — the capacity
    // drop above returns first. The mark and the retirement share one word, so a rotation that
    // retired this reservoir first is reported here instead of letting the insert land in a table
    // that has already been snapshotted.
    if (!res.markColdWriteIfActive()) {
      return false;
    }
    insertOrAdd(res, table, key, delta, h);
    return true;
  }

  /**
   * Claim (or allocate) this writer's hot local map, registering it so the
   * deliverer can merge the residual of a thread that dies.
   *
   * <p>
   * The map is taken from the dead-writer pool when available (see
   * {@link #ceilPool}) instead of allocated — per-request-thread deployments
   * would otherwise allocate a ~12.8 KB map per request.
   *
   * <p>
   * <b>Registry cap.</b> The pool is bounded at {@link #CEIL_POOL_CAP} and
   * dead writers are only reaped once per tide, so a deployment that churns
   * platform writers at request rate would register tens of thousands of
   * live {@code Thread} keys and 12.8 KB maps inside a single tide
   * interval, none of which can ever reach the batch that justifies a
   * private map. A virtual thread is refused before it registers
   * ({@link #isVirtualThread(Thread)}). Past {@link #MAX_HOT_WRITERS} the
   * new writer gets nothing and its counts go straight down the cold path:
   * a thread that is about to die would have had its local data flushed by
   * the tide anyway, so the lost aggregation is nil while the memory bound
   * becomes O(MAX_HOT_WRITERS) instead of O(requests per tide).
   *
   * @return the writer's local map, or {@code null} if the registry is at
   *         its cap (the caller then takes the cold path)
   */
  @Nullable
  Ceils acquireLocal() {
    // A virtual thread is refused before the registry is touched: it would claim a map, count into
    // it a handful of times and die, and the map plus its Thread key would stay resident until the
    // next tide. The cold path it falls back to is exact for its traffic.
    if (isVirtualThread(Thread.currentThread())) {
      return null;
    }
    // Check the registry cap before polling: a pooled map must not let the registry exceed
    // MAX_HOT_WRITERS by the pool's capacity. The count is approximate at the boundary by
    // design (two writers may both pass it); it exists to bound memory, not to be exact.
    if (hotWriterCount.getOpaque() >= MAX_HOT_WRITERS) {
      return null;
    }
    Ceils m = ceilPool.poll();
    if (m == null) {
      m = new Ceils();
    } else {
      ceilPoolSize.decrementAndGet();
    }

    Thread writer = Thread.currentThread();
    Ceils prev = hotRegistry.putIfAbsent(writer, m);
    if (prev == null) {
      hotWriterCount.incrementAndGet();
    } else {
      // The thread already owns a map (its ThreadLocal was cleared by a racing destroy):
      // reuse the registered map and drop the polled one.
      m = prev;
    }
    hotLocals.set(m);
    // count() passed its shutdown check before this registration. If destroy() cleared the
    // registry in between, this entry would pin the writer thread and its map after teardown;
    // remove it here and fall back to the cold path (counts racing destroy may be dropped).
    if ((boolean) SHUTDOWN.getVolatile(this)) {
      if (hotRegistry.remove(writer, m)) {
        hotWriterCount.decrementAndGet();
      }
      hotLocals.remove();
      return null;
    }
    return m;
  }

  /**
   * Caffeine's {@code FrequencySketch.spread} — hash-prospector's {@code triple32} first
   * two rounds. Spreads keys whose {@link String#hashCode()} clusters on the low bits
   * across the local map's open-addressing slots. {@link #rehash(int)} is the third
   * round, so the pair is the complete triple32.
   *
   * @param h the raw {@code String.hashCode()} value
   * @return the avalanched hash
   */
  @SuppressWarnings("java:S3398")
  static int mixHash(int h) {
    h ^= h >>> 17;
    h *= 0xed5ad4bb;
    h ^= h >>> 11;
    h *= 0xac4c1b51;
    h ^= h >>> 15;
    return h;
  }

  /**
   * Second hash for the k=2 routing beacon: triple32's third round, applied to the
   * same avalanched hash. The multiply is a bijection and the xor-shift mixes the high
   * bits, so the derived room is independent of the first.
   *
   * @param x the avalanched key hash ({@code mixHash(key.hashCode())})
   * @return the second independent hash for the trace room
   */
  static int rehash(int x) {
    x *= 0x31848bab;
    x ^= x >>> 14;
    return x;
  }

  // The compact beacon packs 4-bit rooms into 64-bit longs (16 rooms per
  // long): low 2 bits = bit1 role evidence, high 2 bits = bit2 role
  // evidence. Each role needs only 2 bits (saturating at 3): the
  // first-promotion seed of 2 plus the halving decay (swept on every
  // other promoted tide, design decisions: counting engine) yields the 4-tide memory. The
  // deliverer is the only writer, so the read-modify-write helpers below
  // need no CAS.

  /**
   * SWAR decay mask: the high bit of every 2-bit field
   * (positions {@code 4r+1} / {@code 4r+3}). A halving decay of a
   * 2-bit lane is exactly "move the high bit to the low position", so
   * {@code (word & this) >>> DECAY_SHIFT} decays the whole word
   * bit-parallel. Tied to {@link #DECAY_SHIFT} == 1 — the mask must
   * select the bit that lands at each lane's low position after the
   * shift.
   */
  private static final long DECAY_HIGH_BITS_MASK = 0xAAAAAAAAAAAAAAAAL;

  /**
   * SWAR active mask: the count-evidence lanes of the
   * DECAYED word (positions {@code 4r}). A room is active after decay
   * iff its original count evidence was ≥ 2 (high bit set), which lands
   * on bit {@code 4r} of {@code (word & DECAY_HIGH_BITS_MASK) >>> DECAY_SHIFT}.
   * Trace lanes (positions {@code 4r+2}) are excluded — active counts
   * rooms, not fields.
   */
  private static final long ACTIVE_LANE_MASK = 0x1111111111111111L;

  /** Field offset of the bit1-role evidence within a room (low 2 bits). */
  private static final int BIT1_OFFSET = 0;

  /** Field offset of the bit2-role evidence within a room (high 2 bits). */
  private static final int BIT2_OFFSET = 2;

  /**
   * Halving-decay shift for a 2-bit role evidence. In this
   * encoding only 1 is meaningful: a shift of 2 or more zeroes every lane
   * (values 0-3 right-shifted by >= 2), and the SWAR identity in
   * {@link #decayCounts(PromotionPass)} — a lane's high bit moved to its low position —
   * holds exactly for shift 1, because the shifted bit must land within
   * its own 2-bit lane. A different effective decay RATE is the sweep
   * cadence, not this shift: the sweep runs on every
   * {@link #DECAY_PERIOD}-th promoted tide instead (see
   * {@link #sweepCountdown}, design decisions: counting engine), keeping this shift and its SWAR
   * identity untouched.
   */
  private static final int DECAY_SHIFT = 1;

  /**
   * Initial evidence value when a key is first promoted into the routing beacon.
   *
   * <p>
   * A seed of {@code 2} (not {@code 1}) together with the halving decay,
   * swept on every other promoted tide (design decisions: counting engine), yields a <em>four-tide</em>
   * memory window: a freshly promoted hot key is written as {@code 2}, survives
   * two quiet tides unchanged, decays to {@code 1} (still satisfies the
   * membership test), survives one more quiet tide, and decays to {@code 0} on
   * the following sweep, automatically leaving the beacon. The hysteresis
   * prevents ping-pong eviction/re-promotion across quiet cycles — up to three
   * of them — while the 4-tide bound keeps the hot set responsive to workload
   * shifts.
   *
   * <p>
   * This value is used only for path‑routing decisions; it is never added to
   * the actual per‑key counter.
   */
  private static final int INIT_COUNT = 2;

  /**
   * Read the 2-bit role evidence at the given offset of the room.
   *
   * <p>
   * A plain array load (see the field doc — best-effort visibility,
   * routing-only; never correctness).
   *
   * @param bit    the global room index (0‑based, masked by {@link #beaconMask})
   * @param offset the role field offset within the room ({@link #BIT1_OFFSET}
   *               or {@link #BIT2_OFFSET})
   * @return the evidence value (0-3)
   */
  private int roleGet(int bit, int offset) {
    int idx = bit >>> 4;
    int shift = ((bit & 15) << 2) + offset;
    return (int) ((beacon[idx] >>> shift) & 0x3);
  }

  /**
   * Whether the key is a promoted hot key (hot-path routing check) at the
   * given evidence floor.
   *
   * <p>
   * Two independent role evidences, both required: the bit1-role
   * evidence at the first hash room AND the bit2-role evidence at the
   * second hash room, each {@code >= minEvidence}. A promoted key always
   * writes both (no false negatives); false positives need both a
   * polluted add room AND a polluted trace room (the k=2 point), and are
   * routing-only.
   *
   * <p>
   * The floor is {@code 1} on the routing path and in the promotion
   * split (any live evidence makes a member). The phase-normalized governor reading
   * (design decisions: counting engine) raises it to {@code 2} — the
   * decay-equivalent membership, exactly the set a halving decay would
   * leave behind (post-decay evidence {@code >= 1} {@code <=>} pre-decay
   * evidence {@code >= 2}) — so on a sweep SKIP tide the saturated
   * enumeration reads the same membership the adjacent decay tide's
   * post-decay beacon would have shown, instead of including the
   * evidence-1 lanes the frozen evidence still reports.
   *
   * @param h           the avalanched key hash ({@code mixHash(key.hashCode())}),
   *                    computed once by the caller and shared with
   *                    {@code Ceils#addOrBypass}
   * @param minEvidence the minimum role evidence (1 = routing member,
   *                    2 = decay-equivalent member, design decisions: counting engine)
   */
  private boolean isBeaconMember(int h, int minEvidence) {
    int bit1 = h & beaconMask;
    if (roleGet(bit1, BIT1_OFFSET) < minEvidence) {
      return false;
    }

    int bit2 = rehash(h) & beaconMask;
    return roleGet(bit2, BIT2_OFFSET) >= minEvidence;
  }

  /**
   * Evidence increment for one 2-bit role lane: seed {@link #INIT_COUNT} on first activation,
   * advance {@code 1} while unsaturated, or {@code 0} when saturated at {@code 3}.
   */
  private static int roleDelta(int evidence) {
    if (evidence == 0) {
      return INIT_COUNT;
    }
    return evidence < 3 ? 1 : 0;
  }

  /**
   * Promote a key into the routing beacon (deliverer thread only).
   *
   * <p>
   * The ACTIVE hot set (rooms whose bit1-role evidence transitions
   * 0 → 2) gates the promotion scan, refreshed by the tide's halving
   * sweep — a decayed-away key frees its slot, so the hot set never
   * freezes at capacity. The deliverer is the only writer, so the
   * read-modify-write needs no CAS.
   *
   * <p>
   * Both roles are loaded, adjusted and stored back in one fused step. A saturated role
   * ({@code delta == 0}) contributes no write at all: an unconditional {@code += 0} store would
   * take the cache line exclusive on the deliverer and invalidate it for the routing readers, for
   * no state change.
   *
   * @param h the avalanched key hash ({@code mixHash(key.hashCode())}),
   *          computed once by the promotion sweep and cached — the caller
   *          never recomputes it
   * @return {@code true} if the key became newly active (add room
   *         evidence 0 → 2)
   */
  boolean promoteToBeacon(int h) {
    int bit1 = h & beaconMask;
    int bit2 = rehash(h) & beaconMask;
    int idx1 = bit1 >>> 4;
    int idx2 = bit2 >>> 4;
    int shift1 = ((bit1 & 15) << 2) + BIT1_OFFSET;
    int shift2 = ((bit2 & 15) << 2) + BIT2_OFFSET;

    // When both evidences fall in the same room (1/32768 collision), the two 2-bit fields are
    // still independent — each is written to its own half of the 4-bit room, so a member's own
    // promotion always satisfies both (no false negatives).
    long w1 = beacon[idx1];
    int c = (int) ((w1 >>> shift1) & 0x3);
    // Per-field saturation guard: each role evidence is refreshed independently — a room
    // saturated (3) by OTHER keys' evidence must not block this key's own field. First promotion
    // seeds 2 (not 1): with the every-other-tide sweep (design decisions: counting engine), a
    // seed of 1 would leave the hot set after a single quiet tide; seeding 2 gives the 4-tide
    // memory (tolerates up to three quiet cycles without ping-pong).
    int delta1 = roleDelta(c);

    if (idx1 == idx2) {
      int delta2 = roleDelta((int) ((w1 >>> shift2) & 0x3));
      if ((delta1 | delta2) != 0) {
        beacon[idx1] = w1 + (((long) delta1 << shift1) | ((long) delta2 << shift2));
      }
    } else {
      if (delta1 != 0) {
        beacon[idx1] = w1 + ((long) delta1 << shift1);
      }
      long w2 = beacon[idx2];
      int delta2 = roleDelta((int) ((w2 >>> shift2) & 0x3));
      if (delta2 != 0) {
        beacon[idx2] = w2 + ((long) delta2 << shift2);
      }
    }
    return c == 0;
  }

  /**
   * Halving decay for the role evidences, run once per
   * {@link #DECAY_PERIOD}-th promoted tide (snapshot with
   * {@code distinctKeys >= MIN_PROMOTION_KEYS}) before the promotion
   * scan — on the intervening tides the evidence freezes and only the
   * active size is counted (see {@link #countActive()}, design decisions: counting engine).
   * Tides without a scan skip the decay entirely —
   * empty tides never reach this method ({@link #tide()} calls
   * {@link #promote(TideSnapshot)} only with a non-empty snapshot) and sub-minimum
   * snapshots freeze it via the decay gate in {@code promote} — because
   * halving without the re-seeding scan would strip the whole hot set
   * within two tides (evidence 2→1→0) on small workloads (design decisions: counting engine):
   * every 2-bit field {@code >> DECAY_SHIFT}, and fields
   * that decay to zero free their slot. Both roles decay on the same
   * ladder ({@link #DECAY_SHIFT} — the per-lane halving), so a member's
   * two evidences expire in lockstep (no false negatives from one
   * outliving the other). Also returns the active hot-set size (the
   * hotLimit gate for the promotion scan).
   *
   * <p>
   * <b>SWAR.</b> In a 2-bit lane the decayed value is exactly the
   * lane's high bit moved to the low position, so the whole word decays
   * with one mask-and-shift (bit-parallel, no per-room loop), and the
   * post-decay active add is the same shifted value's lane popcount.
   * See
   * {@link #DECAY_HIGH_BITS_MASK} / {@link #ACTIVE_LANE_MASK} for the
   * lane layout.
   *
   * <p>
   * Active is counted POST-decay: a room whose add evidence was 1
   * (decaying to 0) is free for the promotion scan this tide — counting
   * pre-decay values would over-report the active set and starve the
   * freed slot. The PRE-decay count is captured into the pass in the same
   * sweep: the governor's renewal denominator needs the incumbent slots
   * the decay is about to clear, and a second scan would pay for the same
   * popcounts twice.
   *
   * @param pass the promotion pass receiving the pre-decay active count
   * @return the number of rooms with a live bit1-role evidence (>= 1)
   *         after decay
   */
  int decayCounts(PromotionPass pass) {
    int preActive = 0;
    int postActive = 0;
    for (int i = 0; i < beacon.length; i++) {
      long word = beacon[i];
      if (word == 0) {
        continue;
      }
      preActive += Long.bitCount((word | (word >>> 1)) & ACTIVE_LANE_MASK);
      long decayed = (word & DECAY_HIGH_BITS_MASK) >>> DECAY_SHIFT;
      postActive += Long.bitCount(decayed & ACTIVE_LANE_MASK);
      beacon[i] = decayed;
    }
    pass.preDecayRemain = preActive;
    return postActive;
  }

  /**
   * Count the active rooms at evidence {@code >= 1}, WITHOUT decaying (the sweep-period skip tide):
   * the evidence stays frozen for this tide — exactly like the decay gate's freeze on
   * empty/sub-minimum tides — and only the active hot-set size is reported (the {@code hotLimit}
   * gate and the governor's occupancy denominator, same consumers as {@link #decayCounts(PromotionPass)}'s
   * return).
   *
   * <p>
   * <b>SWAR, branch-free.</b> A room's add lane is active iff its 2-bit evidence is non-zero —
   * moving the lane's bit1 down to bit0 ({@code word >>> 1}) and OR-ing it back makes the lane's
   * bit0 exactly the "evidence >= 1" test. Trace lanes shift into positions the
   * {@link #ACTIVE_LANE_MASK} masks out, so the add is one or-shift plus a popcount per word.
   * There is deliberately no per-word {@code word != 0} shortcut: at the default hot limit roughly
   * two thirds of the words are non-zero and the rate drifts with occupancy, which is the branch
   * predictor's worst band.
   *
   * @return the number of rooms with a live bit1-role evidence, undecayed
   */
  int countActive() {
    int active = 0;
    for (long word : beacon) {
      active += Long.bitCount((word | (word >>> 1)) & ACTIVE_LANE_MASK);
    }
    return active;
  }

  /**
   * Return a dead writer's fully-drained local map to the pool for reuse
   * (see {@link #ceilPool}). The map is {@link Ceils#tryReset() reset} first,
   * clearing any phantom claim slots a mid-claim death left behind; a map whose
   * lock is still held (the writer died between the lock acquisition and the
   * protected block, so the finally never ran) is discarded instead of blocking
   * the deliverer forever. Only the deliverer pushes, and the size slot is
   * reserved before the offer so a concurrent {@link #acquireLocal()} poll cannot
   * drive the counter negative (or let the pool grow past its cap).
   *
   * @param m the dead writer's local map (drained and reaped)
   */
  private void recycleCeils(Ceils m) {
    if (!m.tryReset()) {
      return;
    }
    if (ceilPoolSize.incrementAndGet() > CEIL_POOL_CAP) {
      ceilPoolSize.decrementAndGet();
      return;
    }

    ceilPool.offer(m);
  }

  /**
   * Merge a positive count into the shared table, allocating the key's accumulator only on a real
   * first insert.
   *
   * <p>
   * The hot-path hit check is a plain {@link ConcurrentHashMap#get} before the insert: dozens of
   * writers draining the same hot key into the fresh table would otherwise each allocate a
   * {@link ColdAdder}, race {@code putIfAbsent}, and pay the bin lock — the common case after a
   * swap is that the first drainer inserted the cell and every later one only adds to it. The
   * cold path performs the same {@code get} itself and therefore calls {@code putIfAbsent} directly
   * (it already knows the key is absent), so this method's pre-check costs nothing there.
   *
   * <p>
   * Not {@code computeIfAbsent}: its mapping closure would allocate on every real first insert —
   * exactly the churn-heavy case this store exists to make cheap.
   *
   * <p>
   * The caller owns the quiescence mark for an insert: the cold path marks before this call and
   * {@link Ceils#waveDeltaTo} marks once per sweep, so this primitive stays a pure merge.
   *
   * @param res       the reservoir the caller reserved
   * @param table     {@code res.map}
   * @param key       the merged key
   * @param value     the count to merge (positive)
   * @param hashHint  the key's cached hash, used for the sampled distinct-key estimate
   */
  private void mergeHotKey(
    Reservoir res,
    ConcurrentHashMap<String, ColdAdder> table,
    String key,
    long value,
    int hashHint
  ) {
    ColdAdder cell = table.get(key);
    if (cell != null) {
      cell.add(value);
      return;
    }
    insertOrAdd(res, table, key, value, hashHint);
  }

  /**
   * Inserts a fresh {@link ColdAdder} seeded with {@code delta} so a concurrent snapshot never
   * observes a zero count, or adds to the winning accumulator if another thread inserted first.
   */
  private void insertOrAdd(
    Reservoir res,
    ConcurrentHashMap<String, ColdAdder> table,
    String key,
    long delta,
    int hashHint
  ) {
    // Seeded in the constructor: a snapshot that walks the table between the insert and the add
    // therefore never publishes this key with a zero count, and the seed is an ordinary store
    // instead of the constructor-time CAS a fresh LongAdder + add would execute.
    ColdAdder prev = table.putIfAbsent(key, new ColdAdder(delta));
    if (prev == null) {
      res.countInsert(hashHint, approxSampleMask, approxSampleStep);
    } else {
      prev.add(delta);
    }
  }

  /**
   * Capture the current reservoir and reserve an in-flight merge slot on it — the lock-free
   * rotation protocol.
   *
   * <p>
   * A successful {@code tryReserve} CAS is ordered before the deliverer's retire on the same state
   * word, so the rotation's {@code hasInFlight} wait necessarily observes this reservation; a
   * writer that read the retired reference fails the CAS and retries on the fresh table. The
   * quiescence mark rides on the reservation, so a merge that inserts after the rotation still
   * arms this cycle's window for cold hit-writers on its entries.
   *
   * @return the current reservoir, reserved for one in-flight merge
   */
  private Reservoir captureAndReserve() {
    for (;;) {
      Reservoir current = reservoir;
      // A reservation implies an in-flight merge that may insert, so tryReserve arms the
      // quiescence mark in the same CAS: the rotation can never retire the table after seeing the
      // mark clear and before the insert lands.
      if (current.tryReserve()) {
        return current;
      }
    }
  }

  /**
   * Bulk-add a writer's hot local map into the shared table and reset it.
   *
   * <p>
   * The per-writer mutex lives inside {@link Ceils#dischargeInto} (the per-map
   * {@link ReentrantLock} — never a parameter), serializing this writer's add against the
   * deliverer's drain of the same map. The reservation keeps the merge's target table alive until
   * it settles: the rotation waits for the retired reservoir's in-flight add to reach zero before
   * it snapshots.
   */
  private void discharge(Ceils m) {
    Reservoir captured = captureAndReserve();
    try {
      m.dischargeInto(this, captured);
    } finally {
      captured.release();
    }
  }

  /**
   * Rotate the shared table and snapshot it: replace the reference, retire the outgoing reservoir
   * (setting its sign bit), wait for its in-flight hot merges, pay the cold-write quiescence window
   * when a cold insert happened, then drain the outgoing table into a flat snapshot.
   *
   * <p>
   * Called only under {@link #tideExecutionLock} — by {@link #tide()} and {@link #destroy()} — so
   * the reference replacement, the window measurement and the snapshot are one serialized step.
   * The fresh table is allocated BEFORE the reference replacement, so no writer waits on the
   * allocation of a large table.
   *
   * @return the snapshot and its measured window; the snapshot is empty when the
   *         old table held no counts (an idle window)
   */
  @GuardedBy("tideExecutionLock")
  private TideSnapshot tideWatcher(boolean forceRotate) {
    Reservoir current = reservoir;
    // (measure-window): the delta is the exact accumulation window of the snapshot being rotated
    // out — not the delay the loop slept (pressure and the empty ladder change that) and not the
    // previous cadence decision.
    long now = TimeSource.monotonicMillis();
    long windowMs = lastSnapshotAtMs == 0L ? deliverIntervalMs : Math.max(1L, now - lastSnapshotAtMs);
    lastSnapshotAtMs = now;

    // An idle live reservoir stays active instead of rotating into a fresh ConcurrentHashMap. Any
    // writer arriving after this check lands in the live current reservoir and is collected on the
    // next tide; destroy() passes forceRotate=true so teardown always drains and quiesces.
    if (
      !forceRotate &&
      !((boolean) SHUTDOWN.getVolatile(this)) &&
      current.map.isEmpty() &&
      !current.isColdWriteSeen() &&
      !current.hasInFlight()
    ) {
      return TideSnapshot.empty(windowMs);
    }

    // (pre-allocate): size the fresh table from the outgoing cycle's estimate and allocate it
    // before the swap. A high-cardinality burst therefore never blocks a discharging writer on a
    // large map allocation; the new reservoir owns its estimate, which starts at zero. The mode
    // travels with the table, so a bounded counter never publishes an unbounded cycle.
    int nextCapacity = (int) Math.min(current.approxSize(), MAX_RESERVOIR_PREALLOC);
    Reservoir next = new Reservoir(nextCapacity > 16 ? nextCapacity : 0, current.bounded());

    // (rotate-table): the fresh table is live; the retired reservoir accepts no new reservation.
    reservoir = next;
    current.retire();

    // (settle-writes): hot merges first (exact). A reservation that succeeded before the retire is
    // counted in the low 31 bits and settles here; one that arrives after sees the sign bit and
    // retries on the fresh table.
    int spin = SETTLE_SPIN_ITERATIONS;
    while (current.hasInFlight()) {
      if (--spin >= 0) {
        Thread.onSpinWait();
      } else {
        LockSupport.parkNanos(1_000L);
      }
    }

    // (quiescence-gate): a cold writer that marked before the rotation may still be between its
    // reference capture and its store; the window bounds that gap. It is paid ONLY when a cold
    // insert happened this cycle (the retired reservoir's own flag, stored before its reservation
    // released). The window precedes the emptiness check so a writer that recovers during it can
    // still land in the snapshot.
    if (current.isColdWriteSeen()) {
      // (time source): uses the nanosecond monotonic source because the 1ms bound needs
      // nanosecond precision; millisecond quantization would widen it to 1-2ms and make
      // `remaining >> 1` degenerate into parkNanos(0).
      long qDeadline = nanoSource.getAsLong() + SNAPSHOT_QUIESCENCE_NANOS;
      long t = nanoSource.getAsLong();
      while (t < qDeadline) {
        long remaining = qDeadline - t;
        if (remaining > 100_000) {
          // > 100µs: yield the core
          LockSupport.parkNanos(remaining >> 1);
        } else {
          Thread.onSpinWait();
        }
        t = nanoSource.getAsLong();
      }
    }

    ConcurrentHashMap<String, ColdAdder> old = current.map;
    if (old.isEmpty()) {
      // Nothing to snapshot (idle cycle, or all traffic still resident in
      // writers' local maps): the quiescence window above was still paid —
      // an empty old table cannot be told apart from "no writer in flight"
      // (the information gap), and the parked wait costs no CPU. Only the
      // snapshot build is skipped; the empty window is still delivered so a
      // rate controller can observe zero arrivals and back the cadence off.
      return TideSnapshot.empty(windowMs);
    }
    // (snapshot-promote): the old table is now quiescent — drain it into two flat arrays through
    // ConcurrentHashMap.forEach, which walks the bins directly. The entry-set iterator allocates a
    // 24B MapEntry per entry (2.4MB per 100k-key tide, 48MB/s at a 50ms cadence) and its
    // Traverser-driven next() is too irregular for C2 to scalar-replace. The map's size() is a
    // hint, not a bound — a writer preempted past the quiescence window can still insert — so the
    // collector grows if the walk turns out longer.
    collector.reset(old.size());
    old.forEach(collector);
    return collector.finish(windowMs);
  }

  /**
   * Distinct-key count below which a bounded table's estimate stays EXACT. The sampled tail is
   * unbiased from here on (the exact prefix is counted 1:1, the sampled tail's expectation is one
   * per key), while a small table — the pending-keys metric, a freshly started cycle — reports the
   * true count instead of the sampling quantum. 4096 is far below every capacity that samples, so
   * the guard's steady state still pays one atomic per 32 inserts.
   */
  private static final long EXACT_ESTIMATE_LIMIT = 4096;

  /**
   * Cold-key accumulator: a plain {@code long} that spills into a {@link LongAdder} only when two
   * writers really contend for the same key. The shape it replaces was
   * {@code new LongAdder(); fresh.add(delta)}, whose constructor-time {@code add} executes
   * {@code casBase(0, delta)} — a full {@code LOCK CMPXCHG} on an object that has not been
   * published yet — for every first insert, i.e. for the 80-90% of cold-tail keys a Zipfian tide
   * writes exactly once. Seeding the count in the constructor makes that first add an ordinary
   * store, and the object is 24B against {@link LongAdder}'s 32B.
   *
   * <p>
   * <b>Publication.</b> {@code this.base = initial} is a plain store; the
   * {@link ConcurrentHashMap#putIfAbsent} that publishes this value supplies the happens-before
   * edge every reader of the entry relies on.
   *
   * <p>
   * <b>Contention.</b> A failed CAS means another writer is adding to the same key, so this
   * accumulator spills into a striped {@link LongAdder} and every later add routes there.
   * {@code overflow} is monotonic ({@code null} → non-null) and volatile, so the spill is visible
   * to the deliverer on weak memory models; each delta lands in exactly one of the two counters
   * and {@link #sum()} adds them, so no increment is lost or counted twice.
   */
  static final class ColdAdder {

    private static final VarHandle BASE = varHandle(ColdAdder.class, "base", long.class);
    private static final VarHandle OVERFLOW = varHandle(ColdAdder.class, "overflow", LongAdder.class);

    /** The uncontended count. */
    @SuppressWarnings("unused")
    private volatile long base;

    /** The contended spill; {@code null} until two writers race on one key. */
    @SuppressWarnings("unused")
    private volatile @Nullable LongAdder overflow;

    /**
     * @param initial the count this key already earned (a first insert's delta)
     */
    ColdAdder(long initial) {
      this.base = initial;
    }

    /**
     * Add one delta to this key: a CAS on the plain count, or a striped add once it has spilled.
     *
     * @param delta the count to add (positive)
     */
    void add(long delta) {
      LongAdder spill = (LongAdder) OVERFLOW.getAcquire(this);
      if (spill != null) {
        spill.add(delta);
        return;
      }
      long b = (long) BASE.getOpaque(this);
      if (BASE.compareAndSet(this, b, b + delta)) {
        return;
      }
      // Contended: publish the spill once, then every writer routes through it.
      LongAdder created = new LongAdder();
      @Nullable
      LongAdder existing = (LongAdder) OVERFLOW.compareAndExchange(this, null, created);
      (existing != null ? existing : created).add(delta);
    }

    /** @return this key's accumulated count */
    long sum() {
      for (;;) {
        LongAdder spill = (LongAdder) OVERFLOW.getAcquire(this);
        long b = (long) BASE.getAcquire(this);
        if (spill == null) {
          // A writer that failed its base CAS installs the spill before adding its delta there; if
          // the spill appeared while base was being read, re-read and account for it.
          if (OVERFLOW.getAcquire(this) == null) {
            return b;
          }
          continue;
        }
        return b + spill.sum();
      }
    }
  }

  /**
   * Leading isolation for a {@link Reservoir}: {@link #p00} consumes the 4B hole after the 12B
   * header, and {@code p01..p15} place {@link ReservoirTable#map} a full line-pair into the object
   * so it does not share a cache line with the preceding allocation.
   *
   * <p>
   * <b>Why a superclass.</b> HotSpot lays out one class in width groups (8-byte primitives, then
   * 4-byte, then oops), so padding declared in the same class as the field it protects is
   * re-grouped away. Across an inheritance boundary the superclass fields are laid out first, so
   * pads in a parent push child fields down.
   *
   * <p>
   * <b>Why the {@code int}.</b> JDK 15+ backfills empty slots left by a superclass; without
   * {@link #p00}, a subclass field takes offset 12 and shares the previous allocation's line.
   */
  abstract static class ReservoirPad0 {

    /** Consumes the 4B hole after the 12B header, which a subclass field would otherwise fill. */
    @SuppressWarnings("unused")
    int p00;

    /** 120B of the leading line-pair: with {@link #p00} the table reference lands at offset 136 (compressed oops) or 144 (uncompressed). */
    @SuppressWarnings("unused")
    long p01, p02, p03, p04, p05, p06, p07, p08;

    @SuppressWarnings("unused")
    long p09, p10, p11, p12, p13, p14, p15;
  }

  /**
   * The table reference every writer reads on the miss path, on a line of its own: nothing on that
   * line is ever written, so the reservation CAS below cannot invalidate it on another core.
   */
  abstract static class ReservoirTable extends ReservoirPad0 {

    /** The shared accumulation map for one delivery cycle. */
    final ConcurrentHashMap<String, ColdAdder> map;

    /**
     * @param map the cycle's table
     */
    ReservoirTable(ConcurrentHashMap<String, ColdAdder> map) {
      this.map = map;
    }
  }

  /**
   * 128B between the read-only table reference and the cycle's mutable words. {@link #t00} fills
   * {@link ReservoirTable}'s 4B tail gap under compressed oops so no {@link ReservoirCycle} field
   * can backfill ahead of {@code t01..t16}; under uncompressed oops {@link ReservoirTable} has no
   * gap and {@link #t00} sits after {@code t01..t16}, leaving the full 128B pad between
   * {@link ReservoirTable#map} and {@link ReservoirCycle}.
   */
  abstract static class ReservoirTablePad extends ReservoirTable {

    @SuppressWarnings("unused")
    int t00;

    @SuppressWarnings("unused")
    long t01, t02, t03, t04, t05, t06, t07, t08;

    @SuppressWarnings("unused")
    long t09, t10, t11, t12, t13, t14, t15, t16;

    /**
     * @param map the cycle's table
     */
    ReservoirTablePad(ConcurrentHashMap<String, ColdAdder> map) {
      super(map);
    }
  }

  /**
   * The cycle's mutable words, which are all touched by the same cold-miss path: the
   * reservation/quiescence word, and — for a bounded counter only — the sampled distinct-key
   * estimate it feeds.
   */
  abstract static class ReservoirCycle extends ReservoirTablePad {

    /**
     * Sampled distinct-key estimate of this cycle's table (bounded mode). The unbounded mode never
     * touches it: nothing on the write path reads that estimate, so it would be a shared atomic
     * paid for by every first insert and consumed by nobody.
     */
    @SuppressWarnings("unused")
    long approximateSize;

    /**
     * Packed cycle state: {@code [sign bit | cold-write flag | reservation count]}. Every field of
     * the rotation protocol lives in this word so a reservation, a quiescence mark and a
     * retirement are ordered against each other by one CAS instead of three variables.
     */
    @SuppressWarnings("unused")
    volatile int state;

    /** Whether this cycle's counter enforces a capacity, and therefore samples its insert add. */
    private final boolean bounded;

    /**
     * @param map     the cycle's table
     * @param bounded whether the capacity guard is on
     */
    ReservoirCycle(ConcurrentHashMap<String, ColdAdder> map, boolean bounded) {
      super(map);
      this.bounded = bounded;
    }

    /** @return whether the capacity guard is on for this cycle */
    boolean bounded() {
      return bounded;
    }
  }

  /**
   * One delivery cycle's accumulation table plus the writers that captured it. The state word is
   * a 32-bit reservation count whose sign bit marks retirement, so a rotation can wait for exactly
   * the merges that captured this table while the fresh table accepts reservations concurrently;
   * the quiescence flag and the distinct-key estimate travel with the table, so a rotation starts
   * both at zero without touching the counter's own cache lines.
   *
   * <p>
   * The field blocks live across four parents (see {@link ReservoirPad0}, {@link ReservoirTable},
   * {@link ReservoirTablePad} and {@link ReservoirCycle}) so HotSpot lays out the 128B pad between
   * the read-only {@code map} reference and {@link ReservoirCycle}'s mutable words in both
   * compressed and uncompressed oops modes.
   */
  static final class Reservoir extends ReservoirCycle {

    /**
     * Quiescence flag inside {@link #state}: a shared-table insert happened this cycle, so the
     * rotation must wait out its window before snapshotting.
     */
    private static final int COLD_WRITE_MASK = 1 << 30;

    /** Sign bit of {@link #state}: no new reservation is accepted. */
    private static final int RETIRED_MASK = Integer.MIN_VALUE;

    /** Live reservation count inside {@link #state}. */
    private static final int IN_FLIGHT_MASK = COLD_WRITE_MASK - 1;

    private static final VarHandle STATE = varHandle(ReservoirCycle.class, "state", int.class);
    private static final VarHandle APPROX_SIZE = varHandle(ReservoirCycle.class, "approximateSize", long.class);

    /**
     * Sentinel key of the table pre-touch. {@link WaveCounter#count(String, long)} rejects an empty
     * key, so it can never collide with a counted key, and it is removed before the reservoir is
     * published.
     */
    private static final String PRETOUCH_KEY = "";

    /** Tail isolation from whatever the allocator places after this object. */
    @SuppressWarnings("unused")
    int r00;

    @SuppressWarnings("unused")
    long r01, r02, r03, r04, r05, r06, r07, r08;

    @SuppressWarnings("unused")
    long r09, r10, r11, r12, r13, r14, r15, r16;

    /** Creates an empty unbounded reservoir with the default table capacity. */
    Reservoir() {
      this(0, false);
    }

    /**
     * Creates an empty reservoir with the default table capacity.
     *
     * @param bounded whether the capacity guard is on (and the estimate sampled)
     */
    Reservoir(boolean bounded) {
      this(0, bounded);
    }

    /**
     * Creates an empty reservoir with a pre-sized table.
     *
     * <p>
     * The pre-touch is deliberate: {@code new ConcurrentHashMap<>(n)} only sets {@code sizeCtl} and
     * allocates the {@code Node[]} on the first {@code put}, under {@code initTable}'s
     * {@code sizeCtl} CAS, while every other writer that arrives inside that window spins on
     * {@code Thread.yield()}. Paying it here — on the deliverer's thread, before this reservoir is
     * published — keeps a 1-4MB allocation and its zero-fill off every business writer's first
     * miss after a rotation.
     *
     * @param initialCapacity the expected distinct-key count ({@code <= 0} = the default table)
     * @param bounded         whether the capacity guard is on (and the estimate sampled)
     */
    Reservoir(int initialCapacity, boolean bounded) {
      super(initialCapacity > 0 ? new ConcurrentHashMap<>(initialCapacity) : new ConcurrentHashMap<>(), bounded);
      if (initialCapacity > 0) {
        map.put(PRETOUCH_KEY, new ColdAdder(0L));
        map.remove(PRETOUCH_KEY);
      }
    }

    /**
     * Reserve one in-flight merge slot unless the reservoir is retired.
     *
     * @return {@code true} when this reservation is counted and must be released
     */
    boolean tryReserve() {
      int s;
      while ((s = (int) STATE.getOpaque(this)) >= 0) {
        // A reserved merge may insert into this table, so the reservation arms the quiescence
        // mark: one CAS decides both, and a later retirement observes it.
        if (STATE.compareAndSet(this, s, (s + 1) | COLD_WRITE_MASK)) {
          return true;
        }
      }
      return false;
    }

    /** Release one reservation. */
    void release() {
      STATE.getAndAdd(this, -1);
    }

    /** Refuse new reservations; the count of outstanding ones is preserved. */
    void retire() {
      STATE.getAndBitwiseOr(this, RETIRED_MASK);
    }

    /** @return whether any reserved merge has not settled yet */
    boolean hasInFlight() {
      return ((int) STATE.getAcquire(this) & IN_FLIGHT_MASK) != 0;
    }

    /** Mark the quiescence gate (read-gated: only the first mark of a cycle pays a store). */
    void markColdWrite() {
      if (((int) STATE.getOpaque(this) & COLD_WRITE_MASK) == 0) {
        STATE.getAndBitwiseOr(this, COLD_WRITE_MASK);
      }
    }

    /**
     * Mark the quiescence gate only if this table still accepts inserts.
     *
     * <p>The mark and the retirement are the same word, so this either publishes the mark before
     * the rotation can read it, or reports that the rotation already snapshotted this table.
     *
     * @return {@code true} when the caller may insert into this table
     */
    boolean markColdWriteIfActive() {
      int s = (int) STATE.getOpaque(this);
      if ((s & COLD_WRITE_MASK) != 0) {
        return (s & RETIRED_MASK) == 0;
      }
      return ((int) STATE.getAndBitwiseOr(this, COLD_WRITE_MASK) & RETIRED_MASK) == 0;
    }

    /** @return whether a shared-table insert happened this cycle */
    boolean isColdWriteSeen() {
      return ((int) STATE.getAcquire(this) & COLD_WRITE_MASK) != 0;
    }

    /**
     * This cycle's distinct-key count.
     *
     * <p>
     * Bounded mode reads the sampled estimate — the capacity guard is its only consumer, and it
     * carries the 10% admission headroom for the sampling error. Unbounded mode has no guard to
     * feed, so it keeps no counter at all and reads the table's own size: a per-insert atomic that
     * nothing on the write path ever reads is pure contention on the shared line (with the
     * sampling mask degenerate to 0, every first insert charged the same word).
     *
     * @return the distinct-key count of this cycle's table
     */
    long approxSize() {
      return bounded() ? (long) APPROX_SIZE.getOpaque(this) : map.size();
    }

    /** @param delta the sampled add to credit */
    void addApproxSize(long delta) {
      APPROX_SIZE.getAndAdd(this, delta);
    }

    /**
     * Credit one first insert into this cycle's table: exact while the estimate is below
     * {@link #EXACT_ESTIMATE_LIMIT}, then sampled 1-in-{@code mask + 1} by the key's hash. The
     * transition is unbiased (the exact prefix is 1:1, the sampled tail's expectation is 1 per
     * key), and it keeps a small table's count — the one a metric or a fresh cycle reports — exact.
     *
     * <p>
     * Unbounded mode returns immediately: its estimate is {@link #approxSize()}'s table size.
     *
     * @param hash the key's avalanched hash
     * @param mask the sampling mask
     * @param step the sample's credit ({@code mask + 1})
     */
    void countInsert(int hash, int mask, long step) {
      if (!bounded()) {
        return;
      }
      if (approxSize() < EXACT_ESTIMATE_LIMIT) {
        addApproxSize(1L);
      } else if ((hash & mask) == 0) {
        addApproxSize(step);
      }
    }
  }

  /**
   * Return the distinct-key count of the current table.
   *
   * @return distinct key add: exact when the counter is unbounded (the table's own size), a sampled
   *         estimate with the 10% admission headroom behind it when a capacity is configured. Data
   *         still resident in writers' hot local maps is excluded, and the rotation race is the
   *         documented approximation of both modes.
   */
  public long estimatedSizeOfKeysCount() {
    return reservoir.approxSize();
  }

  /**
   * Cumulative new cold keys dropped by the soft capacity guard. A growing value with a stable
   * workload means {@code capacity} is too small; the count is separate from the reporter's
   * dead-worker, unroutable, routing-queue and dispatcher counters.
   *
   * @return cumulative cold-key capacity drops
   */
  public long coldCapacityDrops() {
    return coldCapacityDrops.sum();
  }

  /** Returns the current base delivery cadence in milliseconds. */
  long deliverIntervalMs() {
    return deliverIntervalMs;
  }

  /** Cancels any pending scheduled tide without changing lifecycle state. */
  void clearPendingTide() {
    synchronized (tideScheduleGate) {
      if (pendingTide != null) {
        pendingTide.cancel(false);
        pendingTide = null;
      }
    }
  }

  /**
   * Periodic delivery. Phases: drain every registered writer's hot map (live writers
   * non-blocking, dead writers lock-free), reap dead writers, rotate and settle the shared table
   * including the cold-write quiescence window ({@link #tideWatcher(boolean)}), then deliver the snapshot
   * before the O(n) promotion pass so promotion never adds to consumer latency.
   *
   * <p>A failure anywhere — including an {@link Error} from the consumer — is logged
   * and the chain re-arms in a {@code finally}, so a throwing consumer cannot kill
   * delivery.
   */
  void tide() {
    tideExecutionLock.lock();
    try {
      if ((boolean) SHUTDOWN.getVolatile(this)) {
        return;
      }
      // A tide clears its own future before the body: the running future is still the pending one
      // until run() returns, so leaving it in place would make the finally re-arm over a slot that
      // still names the running task. From here on, scheduleTide() is the only writer of the field.
      synchronized (tideScheduleGate) {
        pendingTide = null;
      }
      long nextDelayMs = deliverIntervalMs;
      try {
        // (add-locals): every writer's hot local map enters the
        // shared table. Per-writer mutex (ReentrantLock): a live writer
        // mid-claim is tried non-blockingly — if the lock is held, this
        // writer's residual is SKIPPED for this cycle (it is delivered by
        // the writer's own batch discharge or the next tide's tryDrainInto;
        // never lost). A dead writer is drained lock-free (it can never write
        // again — see drainDead). The reservoir is read once: the tide
        // holds {@code tideExecutionLock}, the only lock under which the
        // reservoir reference is replaced, so it cannot change mid-loop.
        Reservoir res = reservoir;
        for (Map.Entry<Thread, Ceils> entry : hotRegistry.entrySet()) {
          Thread writer = entry.getKey();
          Ceils local = entry.getValue();

          if (!writer.isAlive()) {
            // Dead writer: quiescent map, no lock needed. Reap after.
            // (dead-writer drain before reap): a residual may be published
            // after the last tide saw the writer alive; drainDead sweeps the
            // occupied bitmap, which is the truth, so draining
            // unconditionally is free at tide frequency and closes the
            // death-race window.
            drainDeadAndRemove(writer, local, res);
            // (recycle-ceils): the drained map is dead-writer-owned and
            // empty — return it to the pool for the next writer instead
            // of letting it become garbage with the thread (see
            // {@link #ceilPool}).
            recycleCeils(local);
            continue;
          }

          if (!local.hasAnyOccupied()) {
            // Nothing published since the last drain: skip the lock and the
            // bitmap scan. The sequence read is acquire and the writer
            // publishes every increment, so a claim racing this check is
            // either seen or picked up by the next tide instead of being
            // hidden behind a stale size read.
            continue;
          }

          if (!local.tryDrainInto(this, res)) {
            // Writer holds the map mid-claim: skip this cycle — its own
            // batch discharge (or the next tide's tryDrainInto) moves the
            // data into the shared table, so a later tide's snapshot
            // includes it.
            continue;
          }
          // (reap-dead): reclaim dead writers' entries — their
          // residuals were just merged, so the registry cannot leak.
          if (!writer.isAlive()) {
            // A writer that died after the liveness check above may have added a final batch
            // between the drain and this re-check; drain it again before pooling the map.
            drainDeadAndRemove(writer, local, res);
            // (recycle-ceils): tryDrainInto just emptied the map and the
            // writer died before the re-check — pool it like the other
            // dead-writer paths (see {@link #ceilPool}).
            recycleCeils(local);
          }
        }

        TideSnapshot snapshot = tideWatcher(false);
        if (snapshot.isEmpty()) {
          // An empty window is a zero-arrival observation for consumers that
          // drive a cadence controller, but it is not a promotion input: no
          // decay/histogram pass, and the empty-tide ladder still owns the
          // delay. A consumer failure must not skip the ladder.
          try {
            batchConsumer.accept(snapshot);
          } finally {
            nextDelayMs = pacer.emptyDelay(deliverIntervalMs);
          }
        } else {
          // (deliver-before-promote): the consumer receives the snapshot
          // BEFORE the promotion pass — the O(n) promotion work (hash
          // sweep, histogram, beacon decay, governor) must not add to the
          // delivery latency the consumer sees; the beacon state it
          // produces only affects the NEXT cycle's routing. The promote
          // still runs when the consumer throws (the batch is lost either
          // way — see the tide catch), so a failing consumer cannot also
          // freeze the routing. The consumer must not mutate the
          // delivered arrays.
          //
          // Delivery also comes before the next-delay computation: in apply
          // mode the consumer moves the base, and the delay this tide arms must
          // be the one the loop just chose — computing it first left a whole
          // extra window running at the superseded cadence.
          try {
            batchConsumer.accept(snapshot);
          } finally {
            promote(snapshot);
          }
          // Adaptive cadence (pacer path only): the raw backlog is folded into
          // a smoothed reference — a burst beyond the still band attacks
          // instantly, quiet tides release at the EMA rate, in-band jitter moves
          // nothing. An external cadence owner skips the pressure ramp entirely
          // and uses its base verbatim.
          nextDelayMs = nextTideDelayMs(snapshot.size());
        }
      } catch (Throwable t) {
        // Throwable, not Exception: the tide is a ONE-SHOT schedule(), so an uncaught Error would land
        // in a Future nobody reads and the self-reschedule below would never run, killing delivery for
        // the process lifetime.
        log.error("Scheduled delivery failed", t);
      } finally {
        // Self-rescheduling chain (one-shot schedule → tide → re-schedule).
        // Guarded by deliveryStarted so reflection-driven tides in tests never
        // arm a background chain, and by shutdown so destroy() stops it.
        // Re-armed in a finally so a failed tide (including an Error) cannot
        // end the chain.
        if (deliveryStarted && !((boolean) SHUTDOWN.getVolatile(this))) {
          scheduleTide(nextDelayMs);
        }
      }
    } finally {
      tideExecutionLock.unlock();
    }
  }

  /** Drain a dead writer's residual counts and remove its map from {@link #hotRegistry}. */
  private void drainDeadAndRemove(Thread writer, Ceils local, Reservoir res) {
    local.drainDead(this, res);
    if (hotRegistry.remove(writer, local)) {
      hotWriterCount.decrementAndGet();
    }
  }

  /**
   * Promotion pass of a delivered snapshot: locate the boundary bucket, select the exact
   * {@code hotLimit}-th largest add, then promote the keys at or above the threshold —
   * renewals before newcomers when the tie band exceeds the remaining slots. The same
   * sweep packs every entry's (value, hash) into reused arrays for the saturated branch
   * and the index views.
   *
   * <p>The histogram/candidate pass, boundary estimation and incumbent capture run
   * BEFORE {@link #decayCounts(PromotionPass)}: the pre-decay beacon is the only memory of last
   * tide's membership. A snapshot below {@link #MIN_PROMOTION_KEYS} is skipped unless
   * the quiet regime lifts the gate.
   *
   * <p>Deliverer-only, called once per non-empty tide.
   *
   * @param snapshot the just-delivered per-key counts (non-null, non-empty)
   */
  private void promote(TideSnapshot snapshot) {
    if (hotLimit == 0) {
      // No hot set to govern: skip the O(n) sweep, the scan arrays and the governor entirely.
      return;
    }
    int distinctKeys = snapshot.size();
    long windowMs = snapshot.windowMs();
    // The volume signal was accumulated during the snapshot build and rides in the record — no
    // second O(n) pass over the delivered entries here.
    long snapshotSum = snapshot.totalSum();
    moonsTidalForce.onVolume(snapshotSum, windowMs);
    // (quiet scan gate, design decisions: counting engine): the MIN_PROMOTION_KEYS gate is lifted
    // while the quiet regime holds (volumeRate < QUIET_RATE_PER_SEC): a sub-minimum
    // quiet snapshot still promotes — the gate's noise protection is
    // vacuous with no traffic, and the decay must run so a stale member
    // set can reach remain == 0 and trigger the bypass (the decay freeze
    // would otherwise strand a stale floor behind a frozen set; design decisions: counting engine).
    // A sub-minimum snapshot is only noise when it is also thin: a handful of keys carrying many
    // adds per window is the canonical hot set, and skipping the scan there leaves the beacon empty,
    // so every add of those keys would route through the shared table instead of the local map.
    int effectiveFloor = moonsTidalForce.effectiveFloor(windowMs);
    boolean scan =
      distinctKeys >= MIN_PROMOTION_KEYS ||
      moonsTidalForce.quietVolume() ||
      snapshotSum >= (long) MIN_PROMOTION_KEYS * effectiveFloor;
    if (scan) {
      // (pass state): the phase outputs thread through the reused holder —
      // each phase fills the fields the next phase reads (see
      // {@link PromotionPass}), and no per-tide object is allocated.
      pass.reset(effectiveFloor);
      // The histogram/candidate sweep, the boundary estimation and the
      // exact selection all run BEFORE decayCounts() — the pre-decay
      // beacon state is the only memory of last tide's membership (see
      // the method Javadoc's ordering contract).
      sweepHistogram(snapshot, pass, windowMs);
      estimateBoundary(pass);
      selectBoundary(pass, snapshot, windowMs);
      decay(pass);
      computeReading(pass, snapshot);
    }
  }

  /**
   * Opportunistic shrink of the reused scan arrays (the index views, their split hashes and the
   * selection buffer), run at the start of every scan tide's sweep: an array holding at least
   * {@link #SCAN_ARRAY_SHRINK_FACTOR}x the current tide's need is
   * downsized to {@code max(distinctKeys, SCAN_ARRAY_INITIAL_CAPACITY)}.
   *
   * <p>
   * <b>Why.</b> The arrays grow by doubling/pre-sizing, so without a
   * shrink one cardinality spike (a flood of distinct keys) would pin the
   * peak footprint for the process lifetime — megabytes of dead tail at the
   * reporter's 100k-key capacity. The shrink hands that tail back while
   * keeping the reuse discipline intact.
   *
   * <p>
   * <b>Hysteresis.</b> The 4x band and the floor keep resize churn
   * bounded: a workload must drift to 4x its working set before a copy is
   * paid (oscillating cardinality regrows into the retained slack for
   * free instead of bouncing the arrays), and a steady state at or below
   * the initial capacity never resizes at all.
   * Worst case the shrink adds one O(need) copy per scan tide on the
   * deliverer, the same cost shape as the sweep itself.
   *
   * <p>
   * <b>Safety.</b> Deliverer-only (the arrays are the promotion pass's
   * exclusive state), and every consumer re-grows on demand: each pass
   * reads only its own size prefix (stale tails are never read), and the
   * sweep's growth checks run after this pass, so a shrunken array that
   * under-covers the snapshot is re-grown immediately.
   *
   * <p>
   * Only the delivered snapshot's own arrays are always full; the filtered views
   * ({@link #candidateIdx}, {@link #aboveKthIdx}) stay demand-grown on
   * purpose. Pre-sizing them to {@code distinctKeys} would commit the whole
   * snapshot's worth of memory for lists that hold ~{@code hotLimit}
   * entries in steady state, and it would defeat the 4x hysteresis the
   * shrink depends on.
   *
   * @param distinctKeys the current tide's distinct-key add — the need
   *                     every array must cover this tide
   */
  private void shrinkScanArrays(int distinctKeys) {
    int target = Math.max(distinctKeys, SCAN_ARRAY_INITIAL_CAPACITY);
    candidateIdx = shrinkScanView(candidateIdx, target);
    aboveKthIdx = shrinkScanView(aboveKthIdx, target);
    splitIdx = shrinkScanView(splitIdx, target);
    splitHashes = shrinkScanView(splitHashes, target);
    if (shouldShrink(selectValues.length, target)) {
      // The buffer is rewritten from index 0 before it is read, so a copy of the old prefix is
      // wasted memory bandwidth; allocate the new length directly.
      selectValues = new long[target];
    }
  }

  private static boolean shouldShrink(int length, int target) {
    return length >= (long) SCAN_ARRAY_SHRINK_FACTOR * target;
  }

  /**
   * Shrink one index view when it holds at least
   * {@link #SCAN_ARRAY_SHRINK_FACTOR}x the target, else return it as-is.
   * The comparison is long arithmetic — 4x a huge target would overflow an
   * int multiply (a math guard; the arrays cannot reach it in practice).
   *
   * @param view   the reused index view (deliverer-only)
   * @param target the current tide's need (see {@link #shrinkScanArrays(int)})
   * @return the shrunken view, or the same array when within the band
   */
  private static int[] shrinkScanView(int[] view, int target) {
    return shouldShrink(view.length, target) ? new int[target] : view;
  }

  /**
   * One pass over the snapshot: the log2-bucket location histogram AND the promotion
   * candidates (keys at or above the floor — the promote condition
   * {@code v >= max(floor, boundary)} always implies {@code v >= floor}). The same sweep
   * collects the kth-shortcut list. Runs BEFORE
   * {@link #decayCounts(PromotionPass)} because the incumbent capture needs the pre-decay beacon
   * state.
   *
   * <p>
   * <b>Only {@code counts[]} is read.</b> The delivered snapshot is already a flat
   * structure-of-arrays, so the values need no second copy: packing them into a
   * deliverer-side {@code long[]} wrote 800KB per 100k-key tide and read it back from three
   * phases for a value that was already at {@code counts[i]}. The avalanched hashes are derived
   * on demand instead ({@link #splitIncumbents}, {@link #computeReading}) from the few keys that
   * survive a view's threshold filter: at 100k keys and {@code hotLimit} 1024 that is ~1k
   * {@code String} dereferences instead of 100k, plus the 400KB hash array.
   */
  @SuppressWarnings("all")
  void sweepHistogram(TideSnapshot snapshot, PromotionPass pass, long windowMs) {
    int distinctKeys = snapshot.size();
    long[] counts = snapshot.counts();
    Arrays.fill(histogram, 0);

    // (array shrink): reclaim a past cardinality spike's overshoot before
    // the growth checks — the floor + 4x hysteresis band keep steady-state
    // workloads copy-free (see shrinkScanArrays).
    shrinkScanArrays(distinctKeys);

    long prevKth = lastKth < 0L ? -1L : MoonsTidalForce.scaleBoundary(lastKth, windowMs);
    // A previous boundary of 1 admits almost the whole snapshot, so the list would be as large
    // as the bucket path it replaces: below 2 the filter buys nothing and is skipped.
    boolean collectAboveKth = prevKth > 1;
    int floor = pass.floor;
    int candSize = 0;
    int aboveKthSize = 0;

    // (branch nesting): in the steady state the previous boundary is at or above the floor, so a
    // cold-tail key (80-90% of a Zipfian snapshot) fails one comparison and skips both views
    // instead of being tested twice.
    if (collectAboveKth && prevKth >= floor) {
      for (int i = 0; i < distinctKeys; i++) {
        long v = counts[i];
        if (v <= 0) {
          continue;
        }
        // 63 - numberOfLeadingZeros(v) is floor(log2(v)) for a positive long and stays in [0, 62].
        histogram[63 - Long.numberOfLeadingZeros(v)]++;
        if (v >= floor) {
          if (candidateIdx.length == candSize) {
            candidateIdx = Arrays.copyOf(candidateIdx, candidateIdx.length << 1);
          }
          candidateIdx[candSize++] = i;
          // (kth-shortcut filter, design decisions: counting engine): collect every key at or
          // above the previous tide's exact boundary — the list {@link #selectBoundary} selects
          // over when it provably holds this cycle's k-th largest (see the method's Javadoc).
          // Paid on every scan tide; the first tide (lastKth = -1) skips the list entirely.
          if (v >= prevKth) {
            if (aboveKthIdx.length == aboveKthSize) {
              aboveKthIdx = Arrays.copyOf(aboveKthIdx, aboveKthIdx.length << 1);
            }
            aboveKthIdx[aboveKthSize++] = i;
          }
        }
      }
    } else {
      for (int i = 0; i < distinctKeys; i++) {
        long v = counts[i];
        if (v <= 0) {
          continue;
        }
        histogram[63 - Long.numberOfLeadingZeros(v)]++;
        if (collectAboveKth && v >= prevKth) {
          if (aboveKthIdx.length == aboveKthSize) {
            aboveKthIdx = Arrays.copyOf(aboveKthIdx, aboveKthIdx.length << 1);
          }
          aboveKthIdx[aboveKthSize++] = i;
        }
        if (v >= floor) {
          if (candidateIdx.length == candSize) {
            candidateIdx = Arrays.copyOf(candidateIdx, candidateIdx.length << 1);
          }
          candidateIdx[candSize++] = i;
        }
      }
    }
    pass.distinctKeys = distinctKeys;
    pass.aboveKthSize = aboveKthSize;
    pass.candSize = candSize;
  }

  /**
   * Top-down boundary LOCATION: the highest non-empty histogram bucket is
   * the boundary bucket, and the boundary PROVISIONALLY lands on its
   * power-of-two floor ({@code 2^b}) — scale-free by construction (a
   * relative hot spot qualifies at ANY traffic volume).
   * {@link #selectBoundary} immediately replaces the boundary value with
   * the exact k-th largest add (design decisions: counting engine); this method only locates the
   * bucket and computes {@code above} (the keys in higher buckets), the
   * remaining-slot basis of the selection.
   */
  void estimateBoundary(PromotionPass pass) {
    long accumulated = 0;
    long above = 0;
    for (int i = HISTOGRAM_BUCKETS - 1; i >= 0 && accumulated < hotLimit; i--) {
      int cnt = histogram[i];
      if (cnt > 0) {
        above = accumulated;
        accumulated += cnt;
        pass.boundaryBucket = i;
        pass.boundary = 1L << i;
        pass.threshold = Math.max(pass.floor, pass.boundary);
      }
    }
    pass.above = above;
  }

  /**
   * Exact selection of the promotion boundary: the boundary VALUE is the exact
   * {@code hotLimit}-th largest add of the snapshot — selected over the compact value buffer from
   * the log2-located boundary bucket, or over the kth-shortcut list when that list provably
   * contains the cutoff and is not materially larger than the view the bucket path would scan.
   * The threshold becomes {@code max(floor, kth)}; the blocked band and the
   * incumbent/newcomer overflow gate derive from the same exact cutoff.
   * design decisions: counting engine.
   *
   * @param pass     the pass state (the views and the located bucket)
   * @param snapshot the tide's delivered counts and keys
   * @param windowMs the measured window, for the shortcut seed
   */
  void selectBoundary(PromotionPass pass, TideSnapshot snapshot, long windowMs) {
    long[] counts = snapshot.counts();
    int b = pass.boundaryBucket;
    if (b < 0) {
      return;
    }

    int need = (int) (hotLimit - pass.above);
    int bucketCount = histogram[b];
    long qualifying;
    long kth;

    if (b == 0) {
      // Bucket 0 is exactly the count 1: every key in it is a 1, so the cutoff and the
      // qualifying count are known without touching the buffer.
      kth = 1L;
      qualifying = pass.above + bucketCount;
    } else {
      boolean floorBelowBucketEdge = pass.floor <= pass.boundary;
      int scanLimit = floorBelowBucketEdge ? pass.candSize : pass.distinctKeys;
      // (cost gate): the shortcut spends O(list) where the bucket path spends O(bucket + list), so
      // it only pays when the list is not materially larger than what the bucket path scans. A
      // stale low lastKth makes the list the whole snapshot; the gate then keeps the bucket path.
      if (pass.aboveKthSize >= hotLimit && pass.aboveKthSize <= (scanLimit >>> 1) + bucketCount) {
        int n = pass.aboveKthSize;
        ensureSelectValues(n);
        for (int i = 0; i < n; i++) {
          selectValues[i] = counts[aboveKthIdx[i]];
        }
        // The three-way post-condition yields the cutoff AND its qualifying count: everything
        // before lt is strictly below kth, everything from lt on is at or above it.
        int lt = selectKthPartition(selectValues, n, hotLimit);
        kth = selectValues[lt];
        qualifying = n - lt;
      } else if (bucketCount <= need) {
        // The bucket fits in the remaining slots: the cutoff is its minimum and every bucket key
        // qualifies. Non-positive counts cannot match: their unsigned shift is never 1.
        kth = minInBucket(counts, b, scanLimit, floorBelowBucketEdge);
        qualifying = pass.above + bucketCount;
      } else {
        // (exact selection): the need-th largest within the bucket IS the k-th largest of the
        // snapshot — the `above` keys in higher buckets all qualify. Selecting over the values
        // (not an index view) keeps the scan sequential and leaves the snapshot untouched.
        ensureSelectValues(bucketCount);
        int n = collectBucketValues(counts, b, scanLimit, floorBelowBucketEdge);
        int lt = selectKthPartition(selectValues, n, need);
        kth = selectValues[lt];
        qualifying = pass.above + (n - lt);
      }
      pass.aboveKthView = pass.aboveKthSize >= hotLimit;
    }

    pass.boundary = kth;
    pass.threshold = Math.max(pass.floor, kth);
    // (kth-shortcut seed): the exact boundary of THIS tide becomes the next
    // tide's filter — the pass's output is the only memory the shortcut
    // needs (a skipped tide leaves the previous seed in place; stale seeds
    // only widen or narrow the filter, never break the lemma). Stored in the
    // governor's reference window: the next tide scales it into whatever
    // window it actually measured, so a cadence change cannot price the
    // filter against the wrong denominator.
    lastKth = MoonsTidalForce.normalizeBoundary(kth, windowMs);
    if (kth >= pass.floor) {
      // the boundary dominates: the threshold is the exact k-th largest,
      // the blocked band is empty, and the incumbent-first gate is the
      // tie band wider than the capacity.
      pass.overflow = qualifying > hotLimit;
      pass.blockedKeys = 0;
      if (pass.overflow) {
        splitIncumbents(pass, kth, snapshot.keys(), counts);
      }
    } else {
      // the floor dominates: the threshold is the floor; the blocked band
      // is the keys the floor excludes that WOULD qualify at the top-k
      // cutoff — add(v >= kth) - add(v >= floor) = qualifying -
      // candSize (cand = v >= floor, exact by construction).
      pass.overflow = false;
      pass.blockedKeys = (int) (qualifying - pass.candSize);
    }
  }

  /**
   * The minimum value inside the boundary bucket, scanned over the candidate view (when the floor
   * sits at or below the bucket's edge) or over the whole snapshot.
   *
   * @param counts               the delivered snapshot's flat counts
   * @param bucket               the boundary bucket
   * @param scanLimit            the view size to scan
   * @param floorBelowBucketEdge whether the scan goes through {@link #candidateIdx}
   * @return the bucket's smallest value
   */
  private long minInBucket(long[] counts, int bucket, int scanLimit, boolean floorBelowBucketEdge) {
    long minVal = Long.MAX_VALUE;
    if (floorBelowBucketEdge) {
      for (int i = 0; i < scanLimit; i++) {
        long v = counts[candidateIdx[i]];
        if ((v >>> bucket) == 1 && v < minVal) {
          minVal = v;
        }
      }
    } else {
      for (int i = 0; i < scanLimit; i++) {
        long v = counts[i];
        if ((v >>> bucket) == 1 && v < minVal) {
          minVal = v;
        }
      }
    }
    return minVal;
  }

  /**
   * Copy the boundary bucket's values into {@link #selectValues} for the in-bucket selection.
   *
   * @param counts               the delivered snapshot's flat counts
   * @param bucket               the boundary bucket
   * @param scanLimit            the view size to scan
   * @param floorBelowBucketEdge whether the scan goes through {@link #candidateIdx}
   * @return the number of values copied
   */
  private int collectBucketValues(long[] counts, int bucket, int scanLimit, boolean floorBelowBucketEdge) {
    int n = 0;
    if (floorBelowBucketEdge) {
      for (int i = 0; i < scanLimit; i++) {
        long v = counts[candidateIdx[i]];
        if ((v >>> bucket) == 1) {
          selectValues[n++] = v;
        }
      }
    } else {
      for (int i = 0; i < scanLimit; i++) {
        long v = counts[i];
        if ((v >>> bucket) == 1) {
          selectValues[n++] = v;
        }
      }
    }
    return n;
  }

  private static boolean useAboveKthView(PromotionPass pass) {
    return pass.aboveKthView && pass.aboveKthSize < pass.candSize;
  }

  /** Grow the selection buffer to hold at least {@code needed} values. */
  private void ensureSelectValues(int needed) {
    if (selectValues.length < needed) {
      selectValues = new long[Math.max(selectValues.length << 1, needed)];
    }
  }

  /**
   * Pre-decay incumbent/newcomer split: the candidates at or above {@code kth}, split by
   * last-tide membership, so the capacity break never cuts a renewing key. Runs BEFORE
   * the halving decay — the pre-decay beacon state is the only memory of last tide's
   * membership. Pass 1 re-promotes every qualifying incumbent, so the fill pass never
   * re-tests membership.
   *
   * <p>
   * One array, two fronts: incumbents fill from index 0 upward, newcomers from
   * {@code viewSize - 1} downward. The fronts cannot cross — every qualifying key lands on
   * exactly one side — and each side keeps its snapshot order, so the capacity break is
   * deterministic.
   *
   * <p>
   * This is the only phase that hashes a candidate, because it is the only one that must test
   * PRE-decay membership; the hash it derives is cached in {@link #splitHashes} so the promotion
   * pass re-reads it instead of avalanching the same key again on an overflow tide.
   *
   * @param pass   the pass state (its views and the split cursors)
   * @param kth    the exact cutoff of this tide
   * @param keys   the delivered snapshot's keys
   * @param counts the delivered snapshot's flat counts
   */
  private void splitIncumbents(PromotionPass pass, long kth, String[] keys, long[] counts) {
    // (shortcut view): on the kth-shortcut path every key at or above kth
    // is inside aboveKthIdx, so the split walks that view (~hotLimit
    // entries) instead of every candidate at or above the floor — under a
    // high-cardinality load (100k keys above the floor, hotLimit 1024) the
    // split would otherwise dominate the tide with an O(snapshot) scan the
    // shortcut had just eliminated from the selection.
    boolean useAbove = useAboveKthView(pass);
    int[] view = useAbove ? aboveKthIdx : candidateIdx;
    int viewSize = useAbove ? pass.aboveKthSize : pass.candSize;
    if (splitIdx.length < viewSize) {
      splitIdx = new int[viewSize];
    }
    if (splitHashes.length < viewSize) {
      splitHashes = new int[viewSize];
    }

    int inc = 0;
    int newStart = viewSize;
    for (int cIdx = 0; cIdx < viewSize; cIdx++) {
      int snapshotIdx = view[cIdx];
      if (counts[snapshotIdx] >= kth) {
        int h = mixHash(keys[snapshotIdx].hashCode());
        if (isBeaconMember(h, 1)) {
          splitIdx[inc] = snapshotIdx;
          splitHashes[inc] = h;
          inc++;
        } else {
          newStart--;
          splitIdx[newStart] = snapshotIdx;
          splitHashes[newStart] = h;
        }
      }
    }
    pass.incSize = inc;
    pass.newStart = newStart;
    pass.newEnd = viewSize;
  }

  /**
   * In-place selection of the k-th LARGEST value (1-based) of {@code a[0..n)} by three-way
   * quickselect: O(n) expected comparisons, and no O(n^2) input — a pseudo-random median of three,
   * drawn from this counter's own generator, blunts adversarial orderings that defeat a fixed
   * middle pivot.
   *
   * <p>
   * The three-way partition is what makes the tie bands cheap and the second pass unnecessary: on
   * return {@code a[0..lt)} is strictly below the cutoff and {@code a[lt..n)} is at or above it,
   * so {@code a[lt]} is the k-th largest and {@code n - lt} is the exact qualifying count. Only the
   * caller's scratch copy is permuted; the packed snapshot keeps its order.
   *
   * @param a the value buffer (permuted)
   * @param n the number of valid entries
   * @param k the 1-based rank from the top; must satisfy {@code 1 <= k <= n}
   * @return the index where the cutoff begins (the k-th largest value lives at {@code a[return]})
   */
  private int selectKthPartition(long[] a, int n, int k) {
    int lo = 0;
    int hi = n - 1;
    int target = n - k;
    int seed = (selectPrngState = selectPrngState * 1664525 + 1013904223) ^ (n * 0x9E3779B9);
    if (seed == 0) {
      seed = 0x9E3779B9;
    }
    while (lo < hi) {
      int span = hi - lo + 1;
      long pivot;
      if (span >= 32) {
        seed ^= seed << 13;
        seed ^= seed >>> 17;
        seed ^= seed << 5;
        long x = a[lo + (int) (((seed & 0xFFFFFFFFL) * span) >>> 32)];
        seed = seed * 1664525 + 1013904223;
        long y = a[lo + (int) (((seed & 0xFFFFFFFFL) * span) >>> 32)];
        seed = seed * 1664525 + 1013904223;
        long z = a[lo + (int) (((seed & 0xFFFFFFFFL) * span) >>> 32)];
        pivot = (x <= y) ? (y <= z ? y : Math.max(x, z)) : (x <= z ? x : Math.max(y, z));
      } else {
        pivot = a[(lo + hi) >>> 1];
      }

      int i = lo;
      int lt = lo;
      int gt = hi;
      while (i <= gt) {
        long v = a[i];
        if (v < pivot) {
          a[i] = a[lt];
          a[lt] = v;
          lt++;
          i++;
        } else if (v > pivot) {
          a[i] = a[gt];
          a[gt] = v;
          gt--;
        } else {
          i++;
        }
      }
      if (target < lt) {
        hi = lt - 1;
      } else if (target > gt) {
        lo = gt + 1;
      } else {
        return lt;
      }
    }
    return lo;
  }

  /**
   * Beacon decay gate: the halving decay runs only when the promotion scan that
   * re-seeds evidence also runs. A sub-minimum snapshot would otherwise strip the whole
   * hot set with nothing to renew it; the decay also runs only every
   * {@link #DECAY_PERIOD}-th promoted tide, so periodic earners survive their quiet
   * tides. On intervening tides only the active size is counted and the evidence
   * freezes; a skipped scan freezes the sweep clock too. Both branches record the
   * pre-decay active count in the pass: the governor's renewal denominator is the
   * incumbent slots, and a second full scan of the beacon would pay for the same
   * popcounts twice.
   */
  private void decay(PromotionPass pass) {
    pass.sweepDecay = sweepCountdown == 1;
    if (pass.sweepDecay) {
      pass.remain = decayCounts(pass);
      sweepCountdown = DECAY_PERIOD;
    } else {
      int active = countActive();
      pass.preDecayRemain = active;
      pass.remain = active;
      sweepCountdown--;
    }
  }

  /**
   * The governor reading of the pass: the renewal numerator, hot-set earnings and the
   * promoted-key add are computed on EVERY promoted tide — including the saturated state
   * ({@code remain >= hotLimit}), where a full hot set whose members stopped earning is the
   * governor's squatting distress signal.
   *
   * <p>
   * <b>In-place renewal.</b> The saturated branch re-promotes every live member that still earns
   * the threshold. A member add consumes no new slot (its rooms are already active), so a steady
   * full set keeps its evidence at 2-3 indefinitely (design decisions: counting engine). Deadbeat
   * members still decay out on the normal four-tide schedule, so a stale set heals.
   *
   * <p>
   * <b>Incumbent renewal.</b> The renewal numerator counts only slots that were already members
   * before this tide's scan (pre-decay evidence, or the split's incumbent side), over
   * {@code preDecayRemain} — the set inherited for renewal (design decisions: counting engine). A
   * cold start ({@code preDecayRemain == 0}) falls back to the promoted share, which reads 1.0 on
   * the very tide that fills an empty set.
   *
   * @param pass     the pass state (the split view or the threshold band, and the outputs)
   * @param snapshot the tide's delivered counts and keys
   */
  private void computeReading(PromotionPass pass, TideSnapshot snapshot) {
    String[] keys = snapshot.keys();
    long[] counts = snapshot.counts();
    int distinctKeys = snapshot.size();
    long snapshotSum = snapshot.totalSum();
    long windowMs = snapshot.windowMs();
    int memberKeys = 0;
    long memberEarnings = 0L;
    int activeMemberCount = 0;
    int incumbentRenewals = 0;
    // Two hot-side counters — exactly one is populated, because the saturated branch excludes the
    // scan branches: the scan branches add keys PROMOTED THIS TIDE, the saturated branch counts
    // beacon MEMBERS (no scan ran). Both are the "hot-side" key add the density signal subtracts
    // from distinctKeys, so they fold back into one value after the branches.
    int promotedThisTideCount = 0;
    // (blocked signal): the blocked band [boundary, threshold) is non-empty only when the floor
    // sits above the exact k-th largest (noise traffic — the floor does the selection). The band
    // is the keys the floor excludes that WOULD qualify at the top-k cutoff, computed exactly in
    // selectBoundary (add(v >= kth) - candSize).
    int blockedKeys = pass.blockedKeys;

    if (pass.remain < hotLimit) {
      if (pass.overflow) {
        // (renew-first): pass 1 — every captured incumbent is re-promoted before any newcomer, so
        // the capacity break in pass 2 can never evict a renewing key. Activations (rooms zeroed
        // by the decay) consume the hotLimit budget exactly like the single pass; a saturated set
        // renews fully and leaves pass 2 nothing to promote (stable freeze, not rotation). The
        // split already filtered at the exact cutoff, so no threshold test is repeated here.
        for (int iIdx = 0; iIdx < pass.incSize; iIdx++) {
          int snapshotIdx = splitIdx[iIdx];
          long v = counts[snapshotIdx];
          incumbentRenewals++;
          memberKeys++;
          memberEarnings += v;
          promotedThisTideCount++;
          if (promoteToBeacon(splitHashes[iIdx])) {
            pass.remain++;
          }
        }
        // (fill): pass 2 — newcomers take the remaining capacity; the
        // capacity check precedes the promotion, so a set that pass 1
        // refilled cannot grow past hotLimit. No membership re-test: the
        // newcomer split was decided pre-decay in the merged sweep, and
        // pass 1 re-promotes every qualifying incumbent, so no key here
        // can already be a member. Newcomers were written from the top
        // down, so walking them in reverse restores snapshot order.
        for (int nIdx = pass.newEnd - 1; nIdx >= pass.newStart; nIdx--) {
          // The capacity check PRECEDES everything, including memberKeys++: pass 1 may have
          // already refilled the budget, so an after-the-fact break would still promote one
          // newcomer per scan tide — a key that then renews forever and ratchets the hot set past
          // hotLimit. Counting the key that triggered the break inflates the numerator too.
          if (pass.remain >= hotLimit) {
            break;
          }
          int snapshotIdx = splitIdx[nIdx];
          long v = counts[snapshotIdx];
          memberKeys++;
          memberEarnings += v;
          promotedThisTideCount++;
          if (promoteToBeacon(splitHashes[nIdx])) {
            pass.remain++;
          }
        }
      } else {
        // (shortcut view): the smaller of the two views that provably contain the threshold band.
        // On the shortcut path every key at or above the cutoff is inside aboveKthIdx; otherwise
        // candidateIdx holds every key at or above the floor, and the threshold is at least that.
        // The hash is derived here, for the keys that clear the threshold only — the sweep no
        // longer avalanches a key it is about to discard.
        boolean useAbove = useAboveKthView(pass);
        int[] view = useAbove ? aboveKthIdx : candidateIdx;
        int viewSize = useAbove ? pass.aboveKthSize : pass.candSize;
        long threshold = pass.threshold;
        for (int cIdx = 0; cIdx < viewSize; cIdx++) {
          int snapshotIdx = view[cIdx];
          long v = counts[snapshotIdx];
          if (v >= threshold) {
            int h = mixHash(keys[snapshotIdx].hashCode());
            boolean wasMember = isBeaconMember(h, 1);
            // A non-overflow selection only bounds the CURRENT tide's qualifying set; it does not
            // account for the active slots that survived the decay. Once those fill the hot set,
            // only an existing member may renew — activating a newcomer here would push `remain`
            // past hotLimit.
            if (pass.remain >= hotLimit && !wasMember) {
              continue;
            }
            if (wasMember) {
              incumbentRenewals++;
            }
            memberKeys++;
            memberEarnings += v;
            promotedThisTideCount++;
            if (promoteToBeacon(h)) {
              pass.remain++;
            }
          }
        }
      }
    } else {
      // (saturated): every slot is occupied, so no promotion scan runs; the renewal and earnings
      // signals are enumerated over the delivered arrays (one mixHash per key per tide, and only
      // for the keys still tracked in the beacon). A live member that still earns the threshold is
      // renewed IN PLACE: its rooms are already active, so the renewal consumes no slot (design
      // decisions: counting engine). A member that does not earn is counted as an
      // occupied slot with its residual earnings — the squatting signal — and decays out on the
      // normal schedule. Snapshot keys that are not members are cold keys waiting for a slot and
      // must not enter the numerator.
      long threshold = pass.threshold;
      for (int i = 0; i < pass.distinctKeys; i++) {
        int h = mixHash(keys[i].hashCode());
        if (isBeaconMember(h, 1)) {
          long v = counts[i];
          memberEarnings += v;
          activeMemberCount++;
          if (v >= threshold) {
            promoteToBeacon(h);
            incumbentRenewals++;
            memberKeys++;
          }
        }
      }
    }

    int remainReading = pass.remain;
    double renewal;
    if (pass.preDecayRemain == 0) {
      // Cold start: nothing was occupied before the scan, so the promoted share is the only
      // available reading (1.0 on the tide that fills an empty set).
      renewal = Math.min(1.0, memberKeys / (double) Math.max(1, remainReading));
    } else {
      // The denominator is the PRE-decay occupancy: that is the set the tide was asked to renew
      // (design decisions: counting engine).
      renewal = Math.min(1.0, incumbentRenewals / (double) Math.max(1, pass.preDecayRemain));
    }

    // (density signal, DensityClimber-style): the hot set's earnings per
    // occupied slot vs the cold reservoir's earnings per key, computed
    // within this single sample — immune to workload phases. A ratio
    // below 1 means the occupied hot slots earn less per slot than cold
    // keys earn per key (a frozen or stale-squatting set); the governor
    // prices its raise-walk arm on it.
    int hotSideCount = Math.min(distinctKeys, promotedThisTideCount + activeMemberCount);
    long coldKeys = distinctKeys - hotSideCount;
    double hotColdRatio;
    if (coldKeys <= 0L || hotSideCount == 0) {
      // No cold base or no members to measure — no under-earning signal.
      hotColdRatio = Double.MAX_VALUE;
    } else {
      double hotDensity = (double) memberEarnings / Math.max(1L, remainReading);
      double coldDensity = (double) (snapshotSum - memberEarnings) / coldKeys;
      hotColdRatio = coldDensity > 0.0 ? hotDensity / coldDensity : Double.MAX_VALUE;
    }

    moonsTidalForce.onTide(
      new TideReading(
        renewal,
        remainReading,
        hotLimit,
        blockedKeys,
        MoonsTidalForce.normalizeBoundary(pass.boundary, windowMs),
        hotColdRatio,
        distinctKeys,
        windowMs
      )
    );
  }

  /**
   * Adaptive delay until the next tide, scaled by the backlog delivered this
   * cycle — the wave pacer path, used only while no external controller owns
   * the cadence.
   *
   * <p>
   * Borrows the JVM monitor feedback idea: delivery frequency adapts to
   * pressure instead of paying a fixed cadence. A burst (many distinct keys)
   * shortens the cycle toward {@link #EARLY_TIDE_MIN_INTERVAL_MS}, bounding
   * detection latency and keeping the reporter's reservoir away from its
   * capacity cap; idle cycles stay at {@code deliverIntervalMs}. The loop is
   * self-damping: faster delivery drains the reservoir, which shrinks the
   * backlog signal and lengthens the cycle again.
   *
   * @param deliveredKeys distinct keys delivered by the just-completed tide
   * @return the delay in milliseconds, in
   *         [{@link #EARLY_TIDE_MIN_INTERVAL_MS}, {@code deliverIntervalMs}]
   */
  long computeNextTideDelayMs(int deliveredKeys) {
    if (deliveredKeys <= 0) {
      return deliverIntervalMs;
    }

    long pressure = Math.min(deliveredKeys, EARLY_TIDE_THRESHOLD_KEYS);
    long delay =
      deliverIntervalMs - ((deliverIntervalMs - EARLY_TIDE_MIN_INTERVAL_MS) * pressure) / EARLY_TIDE_THRESHOLD_KEYS;
    return Math.max(delay, EARLY_TIDE_MIN_INTERVAL_MS);
  }

  /**
   * Next delay for a non-empty tide: the external controller's base verbatim,
   * or the wave pacer's pressure-compressed delay.
   *
   * <p>
   * While an external controller owns the cadence, its base <em>is</em> the
   * delay. Compressing it from the backlog would make the applied window differ
   * from the input the controller scored, i.e. a second controller on the same
   * actuator. The empty-tide ladder is not affected (it is chosen in the
   * empty-snapshot branch and only fires when there is no sample).
   */
  private long nextTideDelayMs(int deliveredKeys) {
    if (externalCadence) {
      pacer.resetEmptyStreak();
      return deliverIntervalMs;
    }
    return computeNextTideDelayMs(pacer.pressure(deliveredKeys));
  }

  /**
   * Arm the next tide as a one-shot task.
   *
   * <p>
   * A tide clears {@link #pendingTide} under the schedule gate before its body and re-arms from
   * the {@code finally}, so at most one future exists at a time and the arm always replaces a
   * spent slot. Degenerate delays are clamped up to {@link #EARLY_TIDE_MIN_INTERVAL_MS}. Safe to
   * call after {@link #destroy()} — the shutdown flag short-circuits, and scheduler rejections
   * are logged.
   *
   * @param delayMs requested delay until the next tide (clamped up)
   */
  void scheduleTide(long delayMs) {
    if ((boolean) SHUTDOWN.getVolatile(this)) {
      return;
    }

    long effectiveDelay = Math.max(delayMs, EARLY_TIDE_MIN_INTERVAL_MS);
    synchronized (tideScheduleGate) {
      // destroy() sets the flag before taking this gate. Re-check under the gate: a reschedule
      // racing destroy could otherwise pass the outer check, wait here, and arm a fresh future
      // after destroy canceled the pending one.
      if ((boolean) SHUTDOWN.getVolatile(this)) {
        return;
      }
      try {
        ScheduledExecutorService executor = Objects.requireNonNull(
          scheduler,
          "delivery is armed only after afterPropertiesSet()"
        );
        pendingTide = executor.schedule(tideTask, effectiveDelay, TimeUnit.MILLISECONDS);
      } catch (Exception e) {
        // Scheduling failed (e.g. the executor is shutting down): report once, not per request.
        pendingTide = null;
        log.error("Failed to schedule WaveCounter delivery; buffered counts will be delayed.", e);
      }
    }
  }

  /**
   * Adjust the base delivery cadence used by the tide loop from the next fire
   * onward (design decisions: reporting feed-loop interval tuner; report path
   * only).
   *
   * <p>
   * The <b>first</b> call transfers cadence ownership from the wave pacer to
   * the caller: from then on a non-empty tide's delay is exactly this base (the
   * empty-tide ladder still stretches an idle cycle up to
   * {@link #EMPTY_TIDE_STRETCH_CAP_MULTIPLE}x it). Backlog pressure no longer
   * compresses the delay — a controller that scores a rate onto its own input
   * needs the window it measures to be the input it applied, and two
   * controllers cannot both own the same actuator. Ownership is never returned;
   * the tuner is configured once at startup.
   *
   * <p>
   * Callers own the [floor, ceiling] policy; this method only clamps up to the
   * floor so the construction-time invariant (see the {@code deliverIntervalMs}
   * Javadoc — the governor's flood-rate normalization divides by the cadence)
   * is never broken by a later adjustment.
   *
   * <p>
   * Visibility: the fields are volatile and the tide loop re-reads them on
   * every fire, so an adjustment takes effect at the next scheduled tide. The
   * currently armed delay is intentionally left alone.
   *
   * <p>
   * Safe to call from any thread after {@link #afterPropertiesSet()};
   * no-op after {@link #destroy()}.
   *
   * @param newIntervalMs requested base cadence (clamped up to the floor)
   */
  public void adjustDeliverIntervalMs(long newIntervalMs) {
    if ((boolean) SHUTDOWN.getVolatile(this)) {
      return;
    }
    this.deliverIntervalMs = Math.max(EARLY_TIDE_MIN_INTERVAL_MS, newIntervalMs);
    this.externalCadence = true;
  }

  @Override
  public void afterPropertiesSet() {
    // A second afterPropertiesSet() must not arm a second independent chain beside the live one.
    if (deliveryStarted) {
      return;
    }
    // Fail fast before arming delivery: a null external scheduler would
    // otherwise NPE inside scheduleTide, be caught by its guard, and log
    // "buffered counts will be delayed" while delivery would in fact never
    // start. A counter that never calls this method legitimately may still
    // be constructed with a null scheduler (pure buffered counting).
    Assert.notNull(
      scheduler,
      "scheduler must not be null when starting delivery " +
        "(construct with ownsScheduler=true or inject a real executor)"
    );
    // Seed the window clock before the first fire: an adjustDeliverIntervalMs() between startup
    // and the first tide must not make that tide report the new base as elapsed time.
    tideExecutionLock.lock();
    try {
      if (lastSnapshotAtMs == 0L) {
        lastSnapshotAtMs = TimeSource.monotonicMillis();
      }
    } finally {
      tideExecutionLock.unlock();
    }
    deliveryStarted = true;
    scheduleTide(deliverIntervalMs);
  }

  /**
   * Final delivery of all merged counts and scheduler shutdown.
   *
   * <p>
   * Sets {@code shutdown} first (new {@code count()} calls no-op), merges
   * every registered writer's hot local map (mutex-serialized against any
   * in-flight claim via the per-map lock), then performs the same
   * swap-and-snapshot as {@link #tide()}.
   *
   * <p>
   * <b>Approximate final add.</b> The registry sweep
   * cannot enumerate a writer that is racing its FIRST hot registration
   * (or was preempted between registration and its first add), so at
   * most a few residual counts from such a writer can be left undelivered
   * — the information gap a per-op in-flight counter would close at
   * ~15ns/op on the hot path; the ns-scale window is the accepted price.
   * For a registered writer the drain merges every published delta: the
   * writer's sequence is read before the slot scan, and a last-moment add
   * either lands before that read (merged now) or after it, in which case
   * it is the same ns-scale shutdown race as the registration gap.
   *
   * <p>
   * A live writer's map is not wiped after its drain: the writer may still be
   * mid-claim on the lock-free path, and a cross-thread wipe would race that
   * claim. Its slots are released with the writer thread's ThreadLocal — at
   * most {@code opMaxCount} key references, none of the counter's own state.
   */
  @Override
  public boolean isDestroyed() {
    return (boolean) SHUTDOWN.getVolatile(this);
  }

  @Override
  public void destroy() {
    // Stop accepting new counts first — everything counted before this
    // moment must be delivered; everything after is dropped by design.
    SHUTDOWN.setVolatile(this, true);
    // Cancel any pending tide (never interrupt a running one): without
    // this an injected scheduler's pending tide would still fire after
    // destroy(). A concurrently RUNNING tide is not affected — its own
    // reschedule guard (the shutdown flag) stops the chain.
    synchronized (tideScheduleGate) {
      if (pendingTide != null) {
        pendingTide.cancel(false);
        pendingTide = null;
      }
    }
    if (ownsScheduler) {
      ScheduledExecutorService owned = Objects.requireNonNull(scheduler, "an owning counter created its scheduler");
      owned.shutdown();
      try {
        if (!owned.awaitTermination(1, TimeUnit.SECONDS)) {
          owned.shutdownNow();
        }
      } catch (InterruptedException e) {
        owned.shutdownNow();
        Thread.currentThread().interrupt();
      }
    }
    // Merge all hot local maps, then rotate-and-snapshot exactly like tide() —
    // including the cold-write quiescence window.
    tideExecutionLock.lock();
    try {
      // The lock is the only context in which the reservoir reference is replaced, so one read
      // covers the whole sweep: no per-writer reservation and no in-flight churn on teardown.
      Reservoir res = reservoir;
      for (Map.Entry<Thread, Ceils> entry : hotRegistry.entrySet()) {
        Thread writer = entry.getKey();
        Ceils local = entry.getValue();
        if (writer.isAlive()) {
          // Blocking drain: the map lock serializes a live writer's in-flight capacity reset, and
          // the delta baseline makes the merge exact.
          local.drainFinal(this, res);
        } else {
          // A dead writer can never touch its map again, so a lock-free drain
          // is exact; blocking on Ceils.lock here could hang forever because
          // Java locks are not released on thread death (tide() has the same
          // rule via drainDead()).
          drainDeadAndRemove(writer, local, res);
          // No recycle: destroy() clears the pool in the finally below, so a full reset here
          // would only write a map that becomes garbage immediately.
        }
      }
      TideSnapshot snapshot = tideWatcher(true);
      try {
        // Shutdown delivers only real counts: an empty final window carries no data,
        // and a consumer must not see a synthetic batch on close.
        if (!snapshot.isEmpty()) {
          batchConsumer.accept(snapshot);
        }
      } finally {
        // Drop the per-writer state: every residual was merged above, so
        // the registry's {@code Thread} keys and the pooled maps are pure
        // ballast — and a destroyed counter that is still referenced (a bean
        // registry, a leaked context) would otherwise keep dead threads and up
        // to {@link #CEIL_POOL_CAP} ~12.8 KB maps alive until the process ends.
        // {@code Ceils} is static and holds no back-reference, so live writers'
        // ThreadLocal entries are reclaimed by GC once this counter is itself
        // unreachable — this only releases what THIS object owns.
        hotRegistry.clear();
        hotWriterCount.set(0);
        ceilPool.clear();
        ceilPoolSize.set(0);
      }
    } finally {
      tideExecutionLock.unlock();
    }
  }

  /**
   * Cache-line isolation, lead pad: 124 bytes before the writer-owned block. Together with the
   * object header this lands the writer's fields on their own line, away from whatever the
   * allocator placed before the instance.
   *
   * <p>
   * The {@code int} is not decoration: JDK 15+ reuses the empty slots a superclass leaves, so a
   * leading pad made only of {@code long}s would let a subclass field backfill its 4B header hole.
   * Declaring the {@code int} here consumes the hole, keeping the first {@code long} at offset 16
   * and preventing a writer field from sharing the previous allocation's cache line.
   */
  @SuppressWarnings("unused")
  abstract static class CeilsPad0 {

    /** Consumes the 4B hole after the 12B header, which a subclass field would otherwise fill. */
    int p00;

    long p01, p02, p03, p04, p05, p06, p07, p08;
    long p09, p10, p11, p12, p13, p14, p15;
  }

  /**
   * Writer-owned zone: the only fields a counting thread writes on the add path. Its own class
   * block, so the pad classes separate it from the object header and the deliverer zone. Four
   * {@code int} fields keep the class body an exact 8B multiple in both compressed and uncompressed
   * oops modes, eliminating interior and tail gaps that a {@link Ceils} field could backfill ahead
   * of {@link CeilsPad1}.
   */
  abstract static class CeilsWriterFields extends CeilsPad0 {

    /** Occupancy bitmap: bit {@code i} set = slot {@code i} claimed. */
    final long[] occupied = new long[LOCAL_CAPACITY >>> 6];

    /** Keys by slot; written only by the owner, cleared in bulk by {@link Ceils#tryReset()}. */
    final @Nullable String[] keys = new String[LOCAL_CAPACITY];

    /** Per-slot counts: a plain read-modify-write on the owner's add path. */
    final long[] counts = new long[LOCAL_CAPACITY];

    /** Per-slot claim tags (the avalanched hash, 0 = empty). Owner-only. */
    final int[] tags = new int[LOCAL_CAPACITY];

    /** Most recently used key (pointer identity is the fast-path test) and its slot. */
    @Nullable
    String lastKey;

    int lastSlot;

    /** Second most recently used key and its slot (the 2-slot MRU). */
    @Nullable
    String prevKey;

    int prevSlot;

    /** Number of claimed slots, at most {@code opMaxCount} until the deliverer reclaims the set. */
    int size;

    /** Rounds the four {@code int} fields to 16B so no subclass field backfills this block. */
    @SuppressWarnings("unused")
    int w00;
  }

  /**
   * Cache-line isolation: 128 bytes between the 8B-aligned writer zone and the deliverer's
   * {@code resetRequested}/{@code lock}/{@code drained} zone in {@link Ceils}.
   */
  @SuppressWarnings("unused")
  abstract static class CeilsPad1 extends CeilsWriterFields {

    long q01, q02, q03, q04, q05, q06, q07, q08;
    long q09, q10, q11, q12, q13, q14, q15, q16;
  }

  /**
   * Writer-private open-addressing map for hot keys. Accessed only by its
   * owning thread, except for the deliverer's drains, which never write a slot's key or count.
   *
   * <p>
   * The capacity is fixed at {@link #LOCAL_CAPACITY}; the claim bound
   * ({@code opMaxCount}) is at most half of it, so probing never runs out of
   * empty slots.
   *
   * <p>
   * <b>Single-writer publication.</b> The owner owns {@link #keys}, {@link #tags},
   * {@link #counts}, {@link #occupied}, {@code size} and the last-key cache; the deliverer only
   * reads them and maintains its own {@link #drained} baseline. A fresh claim writes the key, the
   * tag and the initial count, then publishes the occupancy bit with one release store, and the
   * drain's acquire read of that bitmap orders the whole entry. An existing slot is a plain opaque
   * add on the owner's own count: the drain compares it against its baseline, so an add racing the
   * scan is either seen now or merged by the next drain, and one already covered by the baseline
   * reads zero. Slots are recycled in bulk only in {@link #dischargeInto}, which runs on the
   * owner's own thread under the map lock.
   *
   * <p>
   * <b>Static, and the owner is never stored.</b> Instances are the values of
   * {@link #hotLocals}, a {@link ThreadLocal} the writer deliberately never
   * removes (a pooled writer keeps reusing its map). A non-static inner class
   * would hold {@code WaveCounter.this}, closing a strong reference cycle
   * {@code Thread -> ThreadLocalMap.Entry.value -> Ceils -> WaveCounter ->
   * hotLocals}: the {@code ThreadLocal} key would stay strongly reachable
   * through the value, so the map's {@code WeakReference} key could never be
   * cleared and a {@link #destroy()}'d counter would stay pinned for the
   * lifetime of every writer thread (beacon, scan arrays, registry, pool).
   * The owner is therefore passed as a PARAMETER to the few methods that
   * reach the shared table and never kept in a field — the cycle is cut and a
   * retired counter's entry is expunged like any other stale
   * {@code ThreadLocal} value.
   */
  static final class Ceils extends CeilsPad1 {

    private static final VarHandle COUNTS = MethodHandles.arrayElementVarHandle(long[].class);
    private static final VarHandle OCCUPIED = MethodHandles.arrayElementVarHandle(long[].class);
    private static final VarHandle RESET_REQUESTED = varHandle(Ceils.class, "resetRequested", boolean.class);

    /** {@link #tryDirectHit}'s "applied here" state (no slot index can be negative). */
    static final int DIRECT_HIT = -1;

    /**
     * {@link #tryDirectHit}'s flag that its bounded walk ran out on an occupied slot: the low bits
     * are then the next slot to probe, not an empty slot found. Cleared by {@code & ~} — the slot
     * space is {@link #LOCAL_CAPACITY}, far below the flag.
     */
    static final int PROBE_CONT_BIT = 1 << 30;

    /**
     * The deliverer's request to reclaim this map, set when the claimed slots stopped earning and
     * cleared by the owner's own discharge. Read once per add before the MRU probe: a check behind
     * the probe would never run for a writer whose traffic stayed on the two cached keys, and that
     * writer's dead slots would never be released.
     */
    @SuppressWarnings("unused")
    private boolean resetRequested;

    /** @return {@code true} when the deliverer asked this map to be reclaimed */
    boolean isResetRequested() {
      return (boolean) RESET_REQUESTED.getOpaque(this);
    }

    /**
     * The drainer's per-slot baseline: the share of {@link #counts} already merged into the shared
     * table. Written only by the drainer (under {@link #lock}) and reset by the owner's discharge,
     * so the merge difference {@code counts[i] - drained[i]} is the un-merged residual. The
     * baseline is what lets a drain run without clearing slots.
     */
    final long[] drained = new long[LOCAL_CAPACITY];

    /**
     * Slow-path mutex. A {@link ReentrantLock} instead of a monitor so the deliverer can
     * {@link ReentrantLock#tryLock()}: a busy writer never blocks the tide — its residual is
     * skipped for the cycle and delivered by the writer's own batch discharge or the next tide's
     * drain, or by {@link #drainDead} once the writer is observed dead. The lock serializes the
     * drain against the owner's capacity reset ({@link #dischargeInto}); it is not on the add path.
     */
    final ReentrantLock lock = new ReentrantLock();

    /**
     * Whether any slot is claimed — the deliverer's skip test. A cleared bitmap means the previous
     * drain (or the owner's own discharge) already merged everything the map held, so the scan can
     * be skipped without reading a single count.
     *
     * @return {@code true} when the map holds claimed slots
     */
    boolean hasAnyOccupied() {
      for (int w = 0; w < occupied.length; w++) {
        if ((long) OCCUPIED.getOpaque(occupied, w) != 0L) {
          return true;
        }
      }
      return false;
    }

    /**
     * Fast add for the writer's two most recent keys, callable BEFORE the beacon routing test in
     * {@link WaveCounter#count(String, long)}: a repeat of either key (the common hot-key pattern,
     * including a 2-key ping-pong and a freshly built {@link String} for the same logical key)
     * skips the probe, the {@code equals} AND the routing beacon.
     *
     * <p>
     * The cache can only reference a key that previously took the hot path, and a slot's key
     * never changes except through a claim by this writer — which always re-records the cache —
     * so a hit is a hot-key add by construction. A drain may have merged the slot's count since;
     * the opaque add is compared against that drain's baseline, so the residual stays exact.
     *
     * <p>
     * The store is opaque: the slot was published by its occupancy bit and one writer owns its
     * count, so no release fence is needed on the add path.
     *
     * @param key   the accessed key
     * @param delta the number of accesses
     * @return {@code true} if the increment was fully handled here
     */
    @SuppressWarnings("all")
    boolean tryFastAdd(String key, long delta) {
      int slot;
      if (key == lastKey) {
        slot = lastSlot;
      } else if (key == prevKey) {
        slot = prevSlot;
        prevKey = lastKey;
        prevSlot = lastSlot;
        lastKey = key;
        lastSlot = slot;
      } else {
        return false;
      }
      COUNTS.setOpaque(counts, slot, counts[slot] + delta);
      return true;
    }

    /**
     * Writer-local direct probe: one L1 array test on the key's own slot, covering every key this
     * writer has already claimed rather than only the two most recent. A hit never consults the
     * shared beacon, so a cross-core invalidation of the beacon cannot tax the steady state; a
     * miss is one plain load and falls through to the beacon route.
     *
     * <p>
     * The return value is a probe state, not a boolean: the walk already knows where the key's
     * chain ended, and the caller's claim ({@link #addOrBypass}) would otherwise restart at
     * {@code indexOf(h)} and compare the same tags again — at a 0.5 load factor an unsuccessful
     * linear probe averages 2.5 slots, so a bypassing hot key paid that walk twice.
     *
     * @param key   the accessed key
     * @param delta the number of accesses
     * @param h     the avalanched key hash
     * @return {@link #DIRECT_HIT} when the increment was applied here; otherwise the slot a claim
     *         may resume at, ORed with {@link #PROBE_CONT_BIT} when the walk stopped on a full
     *         window rather than on an empty tag
     */
    @SuppressWarnings("all")
    int tryDirectHit(String key, long delta, int h) {
      int tag = tagOf(h);
      int mask = LOCAL_CAPACITY - 1;
      int i = indexOf(h);
      // Bounded probe of the key's own chain: the start slot plus the run a colliding claim left
      // behind. An empty tag ends the chain, so a cold key costs one compare and an occupied hot
      // key is caught here instead of falling through to the shared beacon.
      for (int probe = 0; probe < DIRECT_PROBE_LIMIT; probe++) {
        int curTag = tags[i];
        if (curTag == 0) {
          return i;
        }
        if (curTag == tag) {
          String k = keys[i];
          if (k == key || key.equals(k)) {
            COUNTS.setOpaque(counts, i, counts[i] + delta);
            recordMru(key, i);
            return DIRECT_HIT;
          }
        }
        i = (i + 1) & mask;
      }
      return i | PROBE_CONT_BIT;
    }

    /**
     * Routed add of one increment into the local map (beacon membership already decided by the
     * caller): open addressing with linear probing.
     *
     * <p>
     * A fresh claim writes the key, the count and the tag, then publishes the occupancy bit with a
     * release store — a drain that sees the bit observes a complete entry. An existing slot is a
     * plain opaque count add.
     *
     * <p>
     * A full map is sticky: the claim is refused and the caller merges the increment into the
     * shared table once (design decisions: counting engine); a stale set is reclaimed by the
     * deliverer's {@link #resetRequested} flag off the write path.
     *
     * @param owner      the owning counter (passed per call, never stored — see the class note)
     * @param key        the accessed key
     * @param delta      the number of accesses
     * @param h          the avalanched key hash ({@code mixHash(key.hashCode())})
     * @param startProbe the slot {@link #tryDirectHit} stopped at ({@code -1} = start at the key's
     *                   home slot)
     * @return {@code true} when the increment landed locally, {@code false} when the map is full
     *         and the caller must bypass to the shared table
     */
    @SuppressWarnings("all")
    boolean addOrBypass(WaveCounter owner, String key, long delta, int h, int startProbe) {
      int tag = tagOf(h);
      int i = startProbe >= 0 ? startProbe : indexOf(h);
      int mask = LOCAL_CAPACITY - 1;
      for (;;) {
        int curTag = tags[i];
        if (curTag == 0) {
          if (size >= owner.opMaxCount) {
            return false;
          }
          keys[i] = key;
          COUNTS.setOpaque(counts, i, delta);
          tags[i] = tag;
          int w = i >>> 6;
          OCCUPIED.setRelease(occupied, w, occupied[w] | (1L << (i & 63)));
          size++;
          recordMru(key, i);
          return true;
        }
        if (curTag == tag) {
          String k = keys[i];
          if (k == key || key.equals(k)) {
            COUNTS.setOpaque(counts, i, counts[i] + delta);
            recordMru(key, i);
            return true;
          }
        }
        i = (i + 1) & mask;
      }
    }

    /**
     * Record a successful add in the 2-slot MRU: the newest key moves to the front, the previous
     * front becomes the fallback. Both slots reference keys this writer has claimed, so a later
     * identity hit can only target a live slot.
     *
     * @param key  the key just added
     * @param slot its slot
     */
    @SuppressWarnings("all")
    private void recordMru(String key, int slot) {
      if (lastKey != null && slot == lastSlot) {
        lastKey = key;
        return;
      }
      prevKey = lastKey;
      prevSlot = lastSlot;
      lastKey = key;
      lastSlot = slot;
    }

    /**
     * Merge every un-merged slot into the shared table and reclaim the whole map. Runs on the
     * owner's own thread when the deliverer asked for it, so no writer can race the wipe; the lock
     * only excludes the deliverer's concurrent drain.
     *
     * <p>
     * The counts, the keys and the baseline are zeroed together, so a drain that runs immediately
     * afterwards reads a zero difference for every slot.
     *
     * @param owner the owning counter (passed per call, never stored — see the class note)
     * @param res   the reserved reservoir to merge into
     */
    void dischargeInto(WaveCounter owner, Reservoir res) {
      ConcurrentHashMap<String, ColdAdder> table = res.map;
      lock.lock();
      try {
        for (int w = 0; w < occupied.length; w++) {
          long bits = occupied[w];
          if (bits == 0L) {
            continue;
          }
          while (bits != 0L) {
            int i = (w << 6) + Long.numberOfTrailingZeros(bits);
            long diff = counts[i] - drained[i];
            if (diff != 0L) {
              owner.mergeHotKey(res, table, Objects.requireNonNull(keys[i]), diff, tags[i]);
            }
            keys[i] = null;
            tags[i] = 0;
            counts[i] = 0L;
            drained[i] = 0L;
            bits &= bits - 1;
          }
          OCCUPIED.setRelease(occupied, w, 0L);
        }
        size = 0;
        lastKey = null;
        prevKey = null;
        resetRequested = false;
      } finally {
        lock.unlock();
      }
    }

    /**
     * Non-blocking drain for the periodic tide: {@link ReentrantLock#tryLock()} — if the writer
     * holds the map mid-discharge, the tide skips this writer's residual for this cycle instead of
     * blocking. Skipped data is not lost: the writer's own batch discharge (or the next tide's
     * drain) moves it into the shared table.
     *
     * @param owner the owning counter (passed per call, never stored — see the class note)
     * @param res   the reserved reservoir to drain into
     * @return {@code true} if the drain ran (or there was nothing to merge), {@code false} if the
     *         map was locked
     */
    boolean tryDrainInto(WaveCounter owner, Reservoir res) {
      if (!lock.tryLock()) {
        return false;
      }
      try {
        waveDeltaTo(owner, res, true);
        return true;
      } finally {
        lock.unlock();
      }
    }

    /**
     * Blocking final drain for {@link WaveCounter#destroy()}: a live writer's in-flight capacity
     * reset is serialized by the map lock, and every published delta is merged before the counter
     * shuts down.
     *
     * @param owner the owning counter (passed per call, never stored — see the class note)
     * @param res   the reserved reservoir to drain into
     */
    void drainFinal(WaveCounter owner, Reservoir res) {
      lock.lock();
      try {
        waveDeltaTo(owner, res, false);
      } finally {
        lock.unlock();
      }
    }

    /**
     * Lock-free drain for a DEAD writer (called only after {@link Thread#isAlive()} returned
     * {@code false}): a dead thread can never write again, so the map is quiescent — no lock, no
     * reservoir reservation. Without this, a writer that died while holding the lock would stall
     * every tide forever (Java locks are not released on thread death).
     *
     * @param owner the owning counter (passed per call, never stored — see the class note)
     * @param res   the reserved reservoir to drain into
     */
    void drainDead(WaveCounter owner, Reservoir res) {
      waveDeltaTo(owner, res, false);
    }

    /**
     * Merge the difference between every marked slot and the drain's baseline, advancing the
     * baseline to the observed value, and — on the periodic tide — price the set's staleness.
     *
     * <p>
     * The writer's slots are never touched, so a claim racing this scan is either seen (its bit and
     * count were published before the bitmap read) or leaves its add above the baseline for the
     * next drain — never lost, never double-counted. The staleness counts decide whether the owner
     * should drop the set: more than a quarter of the claimed slots decayed out of the beacon, or
     * fewer than half of them earned anything this window, means the map is pinning keys the router
     * no longer sends here, and every one of them lengthens the probe for the keys it does.
     *
     * @param owner          the owning counter
     * @param res            the reservoir to merge into
     * @param checkStaleness {@code true} on the periodic tide, {@code false} for a final or
     *                       dead-writer drain
     */
    private void waveDeltaTo(WaveCounter owner, Reservoir res, boolean checkStaleness) {
      ConcurrentHashMap<String, ColdAdder> table = res.map;
      boolean markedQuiescence = false;
      int occupiedCount = 0;
      int decayedOut = 0;
      int touched = 0;
      for (int w = 0; w < occupied.length; w++) {
        long bits = (long) OCCUPIED.getAcquire(occupied, w);
        while (bits != 0L) {
          int i = (w << 6) + Long.numberOfTrailingZeros(bits);
          long cur = (long) COUNTS.getOpaque(counts, i);
          long diff = cur - drained[i];
          occupiedCount++;
          if (diff != 0L) {
            if (!markedQuiescence) {
              res.markColdWrite();
              markedQuiescence = true;
            }
            owner.mergeHotKey(res, table, Objects.requireNonNull(keys[i]), diff, tags[i]);
            drained[i] = cur;
            touched++;
          } else if (checkStaleness && !owner.isBeaconMember(tags[i], 1)) {
            decayedOut++;
          }
          bits &= bits - 1;
        }
      }
      if (checkStaleness && occupiedCount > 0 && (decayedOut * 4 >= occupiedCount || touched * 2 < occupiedCount)) {
        RESET_REQUESTED.setOpaque(this, true);
      }
    }

    /** Map the sentinel hash 0 away — 0 marks an empty tag slot. */
    private static int tagOf(int h) {
      return h == 0 ? Integer.MIN_VALUE : h;
    }

    /** Return the index of the given hash in the local table. */
    private static int indexOf(int h) {
      return h & (LOCAL_CAPACITY - 1);
    }

    /**
     * Reset every slot (used when a dead writer's map is pooled). The per-map lock is probed, not
     * blocked: a map whose owner died between the lock acquisition and the protected block can
     * never release it, and {@link WaveCounter#recycleCeils} discards such a map instead of
     * blocking the deliverer forever.
     *
     * @return {@code true} if the map was reset and can be reused
     */
    boolean tryReset() {
      if (!lock.tryLock()) {
        return false;
      }
      try {
        Arrays.fill(keys, null);
        Arrays.fill(counts, 0L);
        Arrays.fill(drained, 0L);
        Arrays.fill(tags, 0);
        Arrays.fill(occupied, 0L);
        size = 0;
        lastKey = null;
        prevKey = null;
        // A pooled map keeps its deliverer request unless it is cleared here: the next owner would
        // pay a discharge on its very first hot add and lose the map's accumulation every cycle.
        RESET_REQUESTED.setVolatile(this, false);
        return true;
      } finally {
        lock.unlock();
      }
    }
  }

  /**
   * Pacing state for the adaptive tide cadence: an EWMA-smoothed backlog with fast
   * attack, slow release and a still band, plus the empty-tide stretch ladder. Written
   * only by the deliverer. The attack folds a burst in fully so detection latency does
   * not grow; the release EMA drains it over several tides instead of ping-ponging; the
   * still band ignores jitter. An empty tide never touches the reference; each
   * consecutive one stretches the next cadence, capped at
   * {@link #EMPTY_TIDE_STRETCH_CAP_MULTIPLE}x the base.
   */
  static final class TidePacer {

    double smoothed = -1;
    int emptyStreak;

    /**
     * Fold this tide's raw backlog into the smoothed reference and return
     * the pressure value for the ramp. Resets the empty-tide ladder.
     *
     * @param deliveredKeys distinct keys delivered by this tide
     * @return the smoothed backlog (fast attack, slow release, still band)
     */
    int pressure(int deliveredKeys) {
      resetEmptyStreak();
      if (smoothed < 0) {
        smoothed = deliveredKeys;
      } else if (deliveredKeys > smoothed + PACER_STILL_BAND_KEYS) {
        smoothed = deliveredKeys;
      } else if (smoothed > deliveredKeys + PACER_STILL_BAND_KEYS) {
        smoothed += PACER_RELEASE_RATE * (deliveredKeys - smoothed);
      }
      return (int) smoothed;
    }

    /**
     * Reset the empty-tide ladder: a non-empty tide is the ladder's confirm.
     * {@link #pressure(int)} does this implicitly; the external-cadence path
     * skips the pressure fold but must still break an empty streak.
     */
    void resetEmptyStreak() {
      emptyStreak = 0;
    }

    /**
     * Stretched delay after an empty tide: the ladder doubles per
     * consecutive empty tide, capped at
     * {@link #EMPTY_TIDE_STRETCH_CAP_MULTIPLE} x the base.
     *
     * @param baseMs the base delivery interval
     * @return the delay until the next tide
     */
    long emptyDelay(long baseMs) {
      emptyStreak++;
      long stretched = baseMs << Math.min(emptyStreak - 1, EMPTY_TIDE_STRETCH_MAX_SHIFT);
      return Math.min(stretched, EMPTY_TIDE_STRETCH_CAP_MULTIPLE * baseMs);
    }
  }

  /**
   * The immutable derived view of one promoted tide (WindowClimber's
   * {@code Reading}): the goal-metric signals {@link #promote(TideSnapshot)}
   * computes from the snapshot, bundled so the governor's input contract
   * is a single typed carrier instead of eight positional primitives. The
   * record is the seam between the promotion pass and the governor: the
   * same object the deliverer constructs is the object {@code onTide}
   * consumes, so the two sides cannot drift apart (a signal added here
   * is visible in the governor's Javadoc, a signal dropped here fails
   * the compile).
   *
   * @param renewal      share of INCUMBENT hot slots whose key earned at
   *                     least the threshold this tide (see {@link #computeReading}:
   *                     incumbents over {@code preDecayRemain})
   * @param remain       active hot slots after this tide's promotion scan
   * @param hotLimit     the hot-set capacity (saturation signal)
   * @param blockedKeys  keys the floor currently excludes from the
   *                     histogram boundary (the case where the floor is
   *                     over-filtering — admitted by dropping the floor)
   * @param boundary     the pure histogram boundary (top-{@code hotLimit}
   *                     add level, before the floor), expressed per
   *                     {@link MoonsTidalForce#REF_WINDOW_MS}
   * @param hotColdRatio the hot set's earnings per occupied slot divided
   *                     by the cold reservoir's earnings per key, this tide
   * @param distinct     distinct keys of this tide's snapshot — the flood
   *                     signature's scale gate
   * @param intervalMs   the measured accumulation window this tide's snapshot
   *                     was rotated over (previous swap → this swap) — the
   *                     wall-clock debounce interval for the regime switches;
   *                     volume is already normalized to counts/sec when folded
   */
  record TideReading(
    double renewal,
    int remain,
    int hotLimit,
    int blockedKeys,
    long boundary,
    double hotColdRatio,
    int distinct,
    long intervalMs
  ) {}

  /**
   * Reused collector for one tide's snapshot (deliverer-only, under {@link #tideExecutionLock}).
   *
   * <p>
   * {@link ConcurrentHashMap#forEach} hands each entry to a {@link BiConsumer} directly from the
   * bin node, so a walk allocates no {@code MapEntry} — the entry-set iterator allocates one (24B)
   * per entry and its {@code Traverser}-driven {@code next()} is too irregular for C2 to
   * scalar-replace. The arrays are still allocated per tide: the delivered {@link TideSnapshot}
   * owns them, so {@link #finish(long)} drops this holder's references and a retained collector can
   * never pin (or alias) a delivered window.
   */
  private static final class SnapshotCollector implements BiConsumer<String, ColdAdder> {

    /** Parked values between tides: a delivered window's arrays are never retained here. */
    private static final String[] NO_KEYS = new String[0];
    private static final long[] NO_COUNTS = new long[0];

    private String[] keys = NO_KEYS;
    private long[] counts = NO_COUNTS;
    private int size;
    private long sum;

    /**
     * Start a walk expected to hold {@code capacity} entries.
     *
     * @param capacity the table's size (a hint: the walk grows the arrays if it turns out longer)
     */
    void reset(int capacity) {
      int cap = Math.max(16, capacity);
      this.keys = new String[cap];
      this.counts = new long[cap];
      this.size = 0;
      this.sum = 0L;
    }

    /**
     * @param key   a delivered key
     * @param adder its accumulator
     */
    @Override
    public void accept(String key, ColdAdder adder) {
      long s = adder.sum();
      String[] k = keys;
      if (size == k.length) {
        int grown = k.length + (k.length >>> 1);
        k = keys = Arrays.copyOf(k, grown);
        counts = Arrays.copyOf(counts, grown);
      }
      k[size] = key;
      counts[size] = s;
      size++;
      if (s > 0L) {
        sum += s;
      }
    }

    /**
     * Hand the collected window to a snapshot and release this holder's arrays.
     *
     * @param windowMs the measured accumulation window
     * @return the delivered snapshot
     */
    TideSnapshot finish(long windowMs) {
      TideSnapshot snapshot = new TideSnapshot(keys, counts, size, sum, windowMs);
      this.keys = NO_KEYS;
      this.counts = NO_COUNTS;
      this.size = 0;
      this.sum = 0L;
      return snapshot;
    }
  }

  /**
   * Mutable per-tide state of one promotion pass (deliverer-only, reused across tides): the phase
   * outputs thread through the pass methods (sweepHistogram, estimateBoundary, selectBoundary,
   * decay, computeReading) instead of nine positional primitives — each phase fills the fields the
   * next phase reads. {@link #reset(int)} establishes the invariants a fresh pass would have.
   */
  static final class PromotionPass {

    /**
     * The promotion floor of this pass, captured once (the governor only moves it
     * in the reading).
     */
    int floor;
    /** One past the last newcomer slot (the view size the split walked). */
    int newEnd;
    /**
     * Active hot-set size after this tide's halving decay (0 on sub-minimum tides).
     */
    int remain;
    /**
     * Distinct keys accumulated above the boundary bucket (the remaining-slot
     * basis).
     */
    long above;
    /** Incumbent count in splitIdx, written from index 0 upward. */
    int incSize;
    /** Candidate index-view size, parallel to candidateIdx. */
    int candSize;
    /** First newcomer slot in splitIdx (newcomers fill from newEnd - 1 downward). */
    int newStart;
    /** Distinct keys the histogram sweep scanned (the saturated branch's iteration bound). */
    int distinctKeys;
    /** The promotion threshold: max of the floor and the (refined) boundary. */
    long threshold;
    /**
     * Keys the floor excludes that WOULD qualify at the top-k cutoff (computed by
     * selectBoundary).
     */
    int blockedKeys;
    /** Kth-shortcut view size, parallel to aboveKthIdx (0 while lastKth < 0). */
    int aboveKthSize;
    /**
     * Whether the exact cutoff's tie band exceeded the remaining slots (the
     * incumbent-first gate).
     */
    boolean overflow;
    /**
     * The pure promotion boundary, before the floor (the exact k-th largest since
     * design decisions: counting engine).
     */
    long boundary = 1;
    /**
     * Active hot-set size BEFORE the decay, captured in the same SWAR sweep — the incumbent
     * occupancy the renewal denominator is priced against.
     */
    int preDecayRemain;
    /**
     * Whether THIS tide ran the halving decay (vs a sweep skip tide) — the counting-engine
     * phase.
     */
    boolean sweepDecay;
    /**
     * Whether the kth-shortcut list provably contains this tide's threshold band
     * ({@code aboveKthSize >= hotLimit}). When it does, the exact k-th largest is
     * {@code >= lastKth}, so EVERY key at or above this tide's threshold is already inside
     * {@code aboveKthIdx} — the incumbent split and the promotion scan can walk that view
     * (~hotLimit entries) instead of {@code candidateIdx} (every key at or above the floor,
     * which under a high-cardinality load is the whole snapshot). False on the bucket path,
     * where the boundary was selected from a bucket that is not a superset of the threshold
     * band.
     */
    boolean aboveKthView;
    /**
     * The histogram's highest non-empty bucket (the boundary bucket); -1 when the
     * pass was skipped.
     */
    int boundaryBucket = -1;

    /**
     * Reset the pass to the state a fresh instance would have, with the given floor.
     *
     * @param floor the promotion floor this pass evaluates against
     */
    void reset(int floor) {
      this.floor = floor;
      this.threshold = floor;
      this.distinctKeys = 0;
      this.candSize = 0;
      this.aboveKthSize = 0;
      this.aboveKthView = false;
      this.incSize = 0;
      this.newStart = 0;
      this.newEnd = 0;
      this.above = 0;
      this.boundary = 1;
      this.boundaryBucket = -1;
      this.overflow = false;
      this.blockedKeys = 0;
      this.remain = 0;
      this.preDecayRemain = 0;
      this.sweepDecay = true;
    }
  }

  /**
   * Adaptive promotion floor: a noise filter seeded at {@link #PROMOTION_FLOOR} whose only signal is
   * the health of the hot set it admits. The loop is Caffeine's WindowClimber shape — a goal metric
   * (renewal: the share of incumbent hot slots whose key earned the threshold) drives bounded
   * raise probes, anchor-vetoed retreats and noise-priced release walks — with the constants
   * repriced for a per-tide ratio instead of a request-aggregated hit rate.
   *
   * <p>Written only by the deliverer; all references (anchor, renewal EMA, ladder) are per-instance
   * state. design decisions: counting engine.
   */
  static final class MoonsTidalForce {

    /**
     * Window the governor's numbers are expressed in, in milliseconds: {@code positions.floor} and
     * {@link TideReading#boundary()} are counts per this window, and the scan converts them into and
     * out of the tide's actual window. Without the conversion a cadence change re-prices a learned
     * floor by the ratio of the intervals — a 500 ms floor of 50 becomes a 1000/s gate at 50 ms.
     */
    static final double REF_WINDOW_MS = 500.0;

    /**
     * The floor expressed in the tide's actual window.
     *
     * @param windowMs the tide's measured window in milliseconds
     * @return the minimum add count a key must earn this window
     */
    int effectiveFloor(long windowMs) {
      return effectiveFloorFor(positions.floor, windowMs);
    }

    /**
     * The gate one floor position produces in a tide window of {@code windowMs}. The rounding is
     * what makes a short tide insensitive to small floor moves: several positions collapse onto the
     * same gate, so a walk must clear the quantization to be observable.
     *
     * @param floor    the floor position in {@link #REF_WINDOW_MS} units
     * @param windowMs the tide's measured window in milliseconds
     * @return the minimum add count a key must earn this window
     */
    private static int effectiveFloorFor(int floor, long windowMs) {
      if (floor == QUIET_FLOOR) {
        return QUIET_FLOOR;
      }
      return Math.max(2, (int) Math.round(floor * (windowMs / REF_WINDOW_MS)));
    }

    /**
     * A tide's exact cutoff re-expressed in {@link #REF_WINDOW_MS}.
     *
     * @param boundary the selected k-th add count of this window
     * @param windowMs the tide's measured window in milliseconds
     * @return the equivalent count per reference window
     */
    static long normalizeBoundary(long boundary, long windowMs) {
      return Math.max(1L, Math.round(boundary * (REF_WINDOW_MS / Math.max(1L, windowMs))));
    }

    /**
     * A stored reference-window cutoff re-expressed in the tide's actual window — the inverse of
     * {@link #normalizeBoundary(long, long)}, for the kth-shortcut filter that compares a remembered
     * cutoff against this window's counts.
     *
     * @param boundary the cutoff held in {@link #REF_WINDOW_MS} units
     * @param windowMs the tide's measured window in milliseconds
     * @return the equivalent count in this window
     */
    static long scaleBoundary(long boundary, long windowMs) {
      return Math.max(1L, Math.round(boundary * (Math.max(1L, windowMs) / REF_WINDOW_MS)));
    }

    /** Distress tides before a raise-walk may arm, so one noisy tide cannot arm it. */
    private static final int RAISE_ARM_DELAY = 2;

    /**
     * Tides a walk may take before it is confirmed (Caffeine's {@code PROBE_WALK_BUDGET}).
     */
    private static final int TIDAL_WALK_BUDGET = 16;

    /** Longest retry wait between walks after repeated crashes. */
    private static final int TIDAL_BACKOFF_MAX = 32;

    /** The veto return descends toward the target. */
    private static final int RETREAT_STAGE_DOING = 0;

    /** Tides a veto return holds its position and re-samples the renewal before descending. */
    private static final int RETEST_SETTLE_TIDES = 2;

    /**
     * Seed of the renewal-deviation EMA (Caffeine's {@code Rates.DEVIATION_SEED}): with the
     * {@link #MIN_TIDAL_EVIDENCE} floor the seeded margin reads exactly the floor, so a cold state
     * cannot veto early or return a zero margin before any scatter exists.
     */
    private static final double DEVIATION_SEED = 0.05;

    /**
     * Retreat stage: the veto return landed and is re-testing the position for
     * {@link #RETEST_SETTLE_TIDES} tides before trusting the anchor again.
     */
    private static final int RETREAT_STAGE_RETEST = -2;

    /** Retry wait after a crashed walk, in tides; doubles on repeated crashes. */
    private static final int TIDAL_BACKOFF_INITIAL = 4;

    /** No retreat in progress. */
    static final int RETREAT_STAGE_STOPPED = -1;

    /**
     * Consecutive crash endings at which a crash stops being priced as exogenous (Caffeine's
     * {@code PROBE_CRASH_ESCALATION}): only a consecutive crash run doubles the ladder rung — probe
     * damage and an exogenous workload shift are indistinguishable on a single crash.
     */
    private static final int PROBE_CRASH_ESCALATION = 2;

    /**
     * Improvement that resets the retreat's worsening streak: a recovering stride (a higher
     * renewal than the previous one) is not evidence against the descent, so it must not accumulate
     * toward the falsification.
     */
    private static final double RECOVERING_DELTA = 0.05;

    /**
     * EMA weight of the per-tide renewal deviation (Caffeine's {@code Rates.RATE_SMOOTHING}, ~5-tide
     * memory): the noise-adaptive margin is priced from a smoothed mean absolute deviation instead
     * of a ring population std — O(1) per tide and less outlier-sensitive.
     */
    private static final double RENEWAL_SMOOTHING = 0.2;

    /** Minimum renewal at which a raise may arm or step. */
    private static final double RAISE_MIN_RENEWAL = 0.05;

    /**
     * Fixed floor of the workload-shift bar. The bar is
     * {@code max(RESTART_SHIFT_MIN, 3 * renewalDeviation)}: a single-tide move of the goal metric
     * this large announces a regime change and the parked machine re-learns its references instead
     * of smoothing across the shift. A fixed 0.05 (Caffeine's value for a 4x-cache hit rate) is far
     * below this signal's per-tide variance and made the governors stand down on ordinary jitter.
     */
    private static final double RESTART_SHIFT_MIN = 0.20;

    /**
     * The evidence gap on the renewal goal metric before a veto or an undo may fire (Caffeine's
     * {@code VETO_MARGIN_MIN} analog): the current position must earn at least this much less than
     * the frozen reference before the machine distrusts it. The effective margin is the max of this
     * and three times the measured renewal scatter (see {@link #vetoMargin()}).
     */
    private static final double MIN_TIDAL_EVIDENCE = 0.10;

    /** Ceiling of the noise-priced veto margin (Caffeine's frozen-margin clamp). */
    private static final double MAX_TIDAL_EVIDENCE = 0.30;

    /** Below-bar persistence that ends a release walk as CRASHED. */
    private static final int RELEASE_CRASH_PERSISTENCE = 3;

    /** At-target persistence that confirms a raise walk. */
    private static final int TIDAL_CONFIRM_PERSISTENCE = 3;

    /** {@code 1 / ln 2}, so the density-priced raise stride is a multiply, not a divide. */
    private static final double INV_LN_2 = 1.0 / Math.log(2.0);

    /** The veto return holds the position and samples the renewal. */
    private static final int RETREAT_STAGE_PROBE = PROBE_STREAK;

    private static final Ladder.Direction RAISE = Ladder.Direction.RAISE;

    /**
     * Tides of beacon memory: a member seeded at {@link #INIT_COUNT} survives
     * {@code DECAY_PERIOD * INIT_COUNT} tides of silence. A raise that keeps failing for that long
     * has outlived every hint of the set it was probing, so its crash verdict waits exactly this
     * long instead of the 3-tide release persistence.
     */
    private static final int BEACON_MEMORY_TIDES = DECAY_PERIOD * INIT_COUNT;

    private static final Ladder.Direction RELEASE = Ladder.Direction.RELEASE;

    /** Below-target persistence that ends a raise walk as CRASHED (the full beacon memory). */
    private static final int RAISE_CRASH_PERSISTENCE = MoonsTidalForce.BEACON_MEMORY_TIDES;

    /**
     * Raise-ladder coverage planted by a release undo: the abandoned release test's residual noise
     * needs the full beacon memory to decay out, plus the return budget for the ladder to become
     * armable again. Without it the next raise arms into that noise and ratchets the floor.
     */
    private static final int RELEASE_UNDO_RAISE_COVER = BEACON_MEMORY_TIDES + RETURN_BUDGET;

    /** Position-domain state (floor, retreat target, anchors). */
    final Positions positions = new Positions(PROMOTION_FLOOR);

    /** Regime-switch debounce accumulators (wall-clock ms). */
    private final Regime debounce = new Regime();

    /** The raise and release retry ledgers. */
    final Ladder ladder = new Ladder();

    /** Smoothed-renewal EMA pair (mean + deviation). */
    final Rates rates = new Rates();

    /** Retreat-probe and persistence state. */
    final State state = new State();

    /**
     * The window the current tide was measured over, in milliseconds; sampled once per
     * {@link #onTide(TideReading)} so every step prices the gate on the same axis as
     * {@link #effectiveFloor(long)}.
     */
    private long tideWindowMs = Math.round(REF_WINDOW_MS);

    /**
     * The previous tide's raw renewal, the shift test's comparison point. {@code NaN} = unseeded;
     * survives collapse and the stand-down itself — only the tide flow updates it.
     */
    private double lastRenewal = Double.NaN;

    /** A walk in flight ({@code up} = raise), or {@code null} when parked. */
    @Nullable
    Walk walk;

    /**
     * EWMA of the per-tide snapshot volume in counts per second, folded by
     * {@link #onVolume(long, long)} on every non-empty tide — 0 is the unseeded marker. The quiet
     * bypass and the flood collapse are rate-gated: the floor's absolute position must match the
     * regime's scale.
     */
    private double volumeRate;

    /**
     * Advance the governor by one promoted tide.
     *
     * <p>
     * Order: the regime switches (empty-set collapse, quiet bypass, quiet exit, flood collapse)
     * first — they move the floor wholesale and own the tide; then the renewal fold (the shift
     * stand-down and the EMA pair); then the running experiments (retreat, walk); then the parked
     * decision (distress or healthy).
     *
     * @param reading the tide's derived view (see {@link TideReading})
     */
    void onTide(TideReading reading) {
      int remain = reading.remain();
      int hotLimit = reading.hotLimit();
      int distinct = reading.distinct();
      long boundary = reading.boundary();
      double renewal = reading.renewal();
      long intervalMs = reading.intervalMs();
      int blockedKeys = reading.blockedKeys();
      double hotColdRatio = reading.hotColdRatio();
      tideWindowMs = Math.max(1L, intervalMs);

      ladder.tick(RAISE); // each ladder serves one backoff tide
      ladder.tick(RELEASE);

      // The volume EWMA is folded in promote() before onTide() is reached; folding the same
      // sample again here would apply ~0.75 weight instead of the designed 0.5.
      if (emptyCollapse(remain) || enterQuietBypass(remain, intervalMs)) {
        return;
      }

      exitQuietBypass(intervalMs);
      double rate = volumeRate;
      boolean floodSig = floodSignature(rate, distinct, boundary, renewal, blockedKeys);
      if (floodCollapse(rate, floodSig)) {
        return;
      }

      foldRenewal(renewal);
      if (retreat(renewal)) {
        return;
      }
      if (advanceWalk(remain, hotLimit, boundary, renewal, hotColdRatio)) {
        return;
      }

      if (belowHealthyRenewal(renewal)) {
        distress(remain, hotLimit, boundary, renewal, floodSig, hotColdRatio);
      } else {
        healthy(remain, hotLimit, renewal);
      }
    }

    /**
     * Regime-change collapse: the empty-set collapse and the flood collapse share one full reset
     * with the same ladder pricing. An empty hot set above the seed, or a raised floor blocking the
     * whole high-volume distribution, proves the floor is stale — reset to the seed immediately
     * instead of walking back through the slow audit.
     *
     * <p>In-flight walks and retreats are cancelled so they cannot drag the floor back; the
     * distress/veto history, the audit clock, the anchors and the renewal references belong to the
     * old regime and are reset. A walk killed by the collapse is priced FAILED before the wipe, and
     * any already-priced ladder state survives. {@code floodLock} deliberately survives (planted
     * after this call by the flood site): clearing it would re-arm into the same flood.
     */
    private void collapse() {
      // A collapse that kills an in-flight walk is the walk's own fault — priced as a failed
      // experiment. The fail() leaves left = rung >= TIDAL_BACKOFF_INITIAL, so the isInflight()
      // snapshot below is guaranteed to see it after a just-killed walk.
      if (walk != null) {
        ladder.fail(walk.up ? RAISE : RELEASE);
      }
      boolean keepLadder = isInflight();

      resetRegime();
      ladder.raise.crashStreak = 0;
      ladder.release.crashStreak = 0;
      // An un-priced ladder (no walk killed, no earlier price) starts clean: deepFail is a
      // release-only audit reschedule and must not outlive the regime that earned it.
      if (!keepLadder) {
        ladder.deepFail = false;
      }
      volumeRate = 0.0;
      debounce.noiseMs = debounce.quietMs = 0;
    }

    /** Reset all walk, retreat, position and renewal-reference state on a regime transition. */
    private void resetRegime() {
      endWalk();
      state.reset();
      positions.reset();
      rates.reset();
    }

    /**
     * The flood signature: a high-volume snapshot on which NO key earns the threshold while the
     * floor does the selection. Used both as the collapse trigger and to suppress the arm — a raise
     * and a flood collapse are contradictory responses to the same state; at high volume the
     * stale-floor interpretation wins.
     *
     * <p>An in-flight walk does not suppress it: a floor that blocks the whole high-volume
     * distribution is stale regardless of what the probe intended, and the collapse prices the
     * killed walk as a failed experiment — the regime change is the evidence, not the probe.
     */
    private boolean floodSignature(double rate, int distinct, long boundary, double renewal, int blockedKeys) {
      return (
        renewal <= 0.0 &&
        blockedKeys > 0 &&
        positions.floor > boundary &&
        distinct >= FLOOD_MIN_DISTINCT &&
        rate >= FLOOD_RATE_PER_SEC
      );
    }

    /**
     * Reference re-learn after a workload shift (Caffeine's {@code Anchor.standDown} +
     * {@code Rates.reset}): the renewal references and the renewal EMA are discarded — the machine
     * re-learns from here instead of smoothing across the shift. The FLOOR is untouched (the
     * position was earned; only the references are stale). The veto anchor is discarded only when
     * the shift happened AT the anchor position (within {@link #ANCHOR_BAND}): a claim tested at its
     * own position and found wrong is discarded, but a shift far from the anchor is typically the
     * controller's own retreat crossing a band edge — the reference survives there.
     *
     * @param preserveDistress whether both sides of the shift are distressed (a regime change
     *                         within the distressed band must not reset the distress history)
     */
    private void standDown(boolean preserveDistress) {
      if (Math.abs(positions.floor - positions.anchorD) <= ANCHOR_BAND) {
        positions.anchorD = 0;
        positions.anchorD_Renewal = 0.0;
      }
      if (!preserveDistress) {
        state.distressTides = 0;
      }
      rates.reset();
    }

    /**
     * Empty-set collapse: an empty hot set while the floor still sits above the seed means the
     * floor overshot the whole distribution. Reset immediately instead of drifting down through the
     * slow audit.
     *
     * @return true when the collapse ran and the tide is handled
     */
    private boolean emptyCollapse(int remain) {
      if (remain == 0 && isAbovePromoteFloor()) {
        collapse();
        return true;
      }
      return false;
    }

    /**
     * Quiet bypass entry: a volume-quiet regime with an empty hot set drops the floor to
     * {@link #QUIET_FLOOR}, so any key routes hot and sub-minimum snapshots promote. Debounced by
     * accumulated wall time.
     *
     * @return true when the bypass engaged and the tide is handled
     */
    private boolean enterQuietBypass(int remain, long intervalMs) {
      boolean quietCond = remain == 0 && positions.floor != QUIET_FLOOR && volumeRate < QUIET_RATE_PER_SEC;
      debounce.quietMs = quietCond ? (int) Math.min(QUIET_CONFIRM_MS, debounce.quietMs + intervalMs) : 0;
      if (debounce.quietMs >= QUIET_CONFIRM_MS) {
        // A complete regime switch: the walk/retreat, the anchors, the distress history and the
        // renewal references were all measured against the old volume regime.
        resetRegime();
        positions.floor = QUIET_FLOOR;
        debounce.quietMs = 0;
        return true;
      }
      return false;
    }

    /**
     * Quiet bypass exit: the floor returns to the seed once the volume EWMA crosses
     * {@link #QUIET_REENGAGE_RATE_PER_SEC}, debounced by {@link #NOISE_CONFIRM_MS}. A flood-level
     * sample skips the debounce entirely — a 100k/s flood must not spend nine tides under the
     * quiet floor waiting for a confirm that the volume already proves.
     */
    private void exitQuietBypass(long intervalMs) {
      if (positions.floor != QUIET_FLOOR || volumeRate < QUIET_REENGAGE_RATE_PER_SEC) {
        debounce.noiseMs = 0;
        return;
      }
      debounce.noiseMs =
        volumeRate >= FLOOD_RATE_PER_SEC
          ? (int) NOISE_CONFIRM_MS
          : (int) Math.min(NOISE_CONFIRM_MS, debounce.noiseMs + intervalMs);
      if (debounce.noiseMs >= NOISE_CONFIRM_MS) {
        resetRegime();
        debounce.noiseMs = 0;
      }
    }

    /**
     * Flood collapse: a raised floor on which no key of a high-volume snapshot earns the threshold
     * is stale from another regime. Reset in one tide and plant {@link State#floodLock} so the arm
     * stays suppressed until the volume drops.
     *
     * @return true when the collapse ran and the tide is handled
     */
    private boolean floodCollapse(double rate, boolean floodSig) {
      if (rate < FLOOD_RATE_PER_SEC) {
        state.floodLock = false;
      } else if (isAbovePromoteFloor() && floodSig) {
        collapse();
        state.floodLock = true;
        return true;
      }
      return false;
    }

    /**
     * Renewal fold with the workload-shift stand-down: a single-tide move of the goal metric at or
     * above the noise-adaptive bar announces a regime change — the parked machine discards its
     * references and re-learns from here instead of smoothing across the shift. The walk and
     * retreat machinery — which EXPECTS renewal swings — is untouched. The stand-down runs BEFORE
     * the fold (Caffeine's reset-then-update ordering): the shift tide's sample is the first sample
     * of the new regime.
     */
    private void foldRenewal(double renewal) {
      double ref = Double.isNaN(rates.smoothedRenewal) ? lastRenewal : rates.smoothedRenewal;
      double shiftBar = Math.max(RESTART_SHIFT_MIN, 3.0 * rates.renewalDeviation);
      boolean workloadShift = !Double.isNaN(ref) && Math.abs(renewal - ref) >= shiftBar;
      boolean previouslyDistressed = !Double.isNaN(ref) && ref < RENEWAL_TARGET;
      lastRenewal = renewal;

      if (workloadShift && walk == null && state.retreatStage == RETREAT_STAGE_STOPPED) {
        // A shift that stays inside the distressed band keeps the distress history: a pathological
        // renewal jittering between 0.20 and 0.26 is not a regime change the veto should forget.
        standDown(previouslyDistressed && renewal < RENEWAL_TARGET);
      }
      if (Double.isNaN(rates.smoothedRenewal)) {
        rates.smoothedRenewal = renewal;
      } else {
        rates.renewalDeviation +=
          RENEWAL_SMOOTHING * (Math.abs(renewal - rates.smoothedRenewal) - rates.renewalDeviation);
        rates.smoothedRenewal += RENEWAL_SMOOTHING * (renewal - rates.smoothedRenewal);
      }
    }

    /**
     * One budgeted retreat tide.
     *
     * <p>A veto-armed retreat first HOLDS for {@link #PROBE_STREAK} tides and samples the live
     * renewal: a recovery re-plants the anchor at the held position; a persistent shortfall
     * deepens to the anchor. The descent reads the live renewal on every stride — a rung that
     * earns the target parks there and re-plants the anchor; a descent that keeps under-earning its
     * own start is falsified and pivots. The stride is pure geometric halving, so any target in
     * {@code [10, 256]} lands in at most eight steps with no cliff. Landing enters
     * {@link #RETREAT_STAGE_RETEST}: the anchor is re-validated before it is trusted again.
     *
     * @param renewal the tide's live renewal — the probe's verdict signal
     * @return true when a retreat was in flight and the tide is handled
     */
    private boolean retreat(double renewal) {
      int stage = state.retreatStage;
      if (stage == RETREAT_STAGE_STOPPED) {
        return false;
      }
      if (stage == RETREAT_STAGE_RETEST) {
        state.retreatSettleLeft--;
        if (renewal >= RENEWAL_TARGET) {
          plantAnchor(Math.max(renewal, rates.smoothedRenewal));
        } else if (state.retreatSettleLeft <= 0) {
          if (renewal < positions.anchorD_Renewal - vetoMargin()) {
            // The landing position does not earn what the anchor claimed: discard it. The parked
            // distress re-arms from here with a clean claim.
            discardAnchor();
          } else {
            stopRetreat();
          }
        }
        return true;
      }
      if (stage > RETREAT_STAGE_DOING) {
        state.retreatStage--;
        if (renewal >= RENEWAL_TARGET) {
          positions.floor = positions.retreatTarget;
          plantAnchor(renewal);
        } else if (state.retreatStage == RETREAT_STAGE_DOING) {
          // The hold kept under-earning: the veto's direction holds. Deepen to the anchor.
          positions.retreatTarget = positions.anchorD;
          state.retreatStartRenewal = renewal;
          state.retreatPrevRenewal = renewal;
        }
        return true;
      }
      if (state.retreatFromVeto) {
        if (renewal >= RENEWAL_TARGET) {
          plantAnchor(renewal);
          return true;
        }
        if (renewal > state.retreatPrevRenewal + RECOVERING_DELTA) {
          // A recovering stride is not evidence against the descent.
          state.retreatWorseCount = 0;
        } else if (renewal < state.retreatStartRenewal - vetoMargin()) {
          if (++state.retreatWorseCount >= SLOPE_STREAK) {
            // The descent keeps under-earning the retreat's own start — the down direction is
            // falsified. Stop and discard the stale claim.
            discardAnchor();
            state.distressTides = 0;
            return true;
          }
        } else {
          state.retreatWorseCount = 0;
        }
        state.retreatPrevRenewal = renewal;
      }

      int stride = Math.abs(positions.floor - positions.retreatTarget);
      if (stride <= 1 || state.retreatStepsLeft <= 0) {
        positions.floor = positions.retreatTarget;
        state.retreatStepsLeft = 0;
        state.retreatWorseCount = 0;
        if (state.retreatFromVeto) {
          state.retreatStage = RETREAT_STAGE_RETEST;
          state.retreatSettleLeft = RETEST_SETTLE_TIDES;
        } else {
          stopRetreat();
        }
      } else {
        positions.floor += direction() * ((stride + 1) >>> 1);
        state.retreatStepsLeft--;
      }
      return true;
    }

    /** Re-plant the veto anchor at the current floor and stop the retreat. */
    private void plantAnchor(double renewal) {
      positions.anchorD = positions.floor;
      positions.anchorD_Renewal = renewal;
      stopRetreat();
    }

    /** Discard the veto anchor and stop the retreat. */
    private void discardAnchor() {
      positions.anchorD = 0;
      positions.anchorD_Renewal = 0.0;
      stopRetreat();
    }

    /** Clear all in-flight retreat state and return to {@link #RETREAT_STAGE_STOPPED}. */
    private void stopRetreat() {
      state.retreatStage = RETREAT_STAGE_STOPPED;
      state.retreatStepsLeft = 0;
      state.retreatSettleLeft = 0;
      positions.retreatTarget = 0;
      state.retreatWorseCount = 0;
      state.retreatFromVeto = false;
      state.retreatStartRenewal = 0.0;
      state.retreatPrevRenewal = 0.0;
    }

    /**
     * One walk tide: the raise or release walk in flight advances one step per tide, judged by the
     * goal metric. A raise confirms only after the set holds the target across
     * {@link #TIDAL_CONFIRM_PERSISTENCE} tides, and crashes after
     * {@link #RAISE_CRASH_PERSISTENCE} below-target tides — the beacon memory, so a correct raise
     * is not aborted before the old noise has decayed out. A release crashes when the renewal stays
     * below the walk's frozen crash bar for {@link #RELEASE_CRASH_PERSISTENCE} tides, and confirms
     * after the full budget if the set ever beat its frozen baseline.
     *
     * @return true when a walk was in flight and the tide is handled
     */
    private boolean advanceWalk(int remain, int hotLimit, long boundary, double renewal, double hotColdRatio) {
      if (walk == null) {
        return false;
      }
      if (walk.up) {
        return switch (raiseEnding(renewal)) {
          case CONFIRMED -> confirmRaiseWalk(renewal);
          case CRASHED -> undoWalk(RAISE, WalkEnding.CRASHED);
          case FAILED -> undoWalk(RAISE, WalkEnding.FAILED);
          case WALKING -> stepRaiseWalk(remain, hotLimit, boundary, renewal, hotColdRatio);
        };
      }
      return switch (releaseEnding(renewal)) {
        case CONFIRMED -> confirmReleaseWalk(renewal);
        case CRASHED -> undoWalk(RELEASE, WalkEnding.CRASHED);
        case FAILED -> undoWalk(RELEASE, WalkEnding.FAILED);
        case WALKING -> stepReleaseWalk();
      };
    }

    /**
     * The parked distress decision (renewal below the target): a position clearly above a confirmed
     * anchor that no longer earns the anchor's reference renewal retreats; otherwise a genuinely
     * under-earning set (density below 1, or a saturated set) arms a bounded raise probe. The
     * blocked band is NOT an admit signal here — under distress it is the stale tail of the beacon
     * memory and must not be re-admitted. Movement DECAYS the audit run instead of zeroing it
     * (Caffeine's AuditClock.tick).
     */
    private void distress(
      int remain,
      int hotLimit,
      long boundary,
      double renewal,
      boolean floodSig,
      double hotColdRatio
    ) {
      state.auditTides = Math.max(0, state.auditTides - 1);
      state.distressTides++;
      if (shouldRetreatToAnchor(renewal)) {
        // A raise above the last confirmed anchor failed to recover the signal — but the retreat's
        // DIRECTION is only a hypothesis: hold the position and sample the live renewal for
        // PROBE_STREAK tides before committing.
        positions.retreatTarget = positions.floor;
        state.retreatStage = RETREAT_STAGE_PROBE;
        state.retreatStepsLeft = RETURN_BUDGET;
        state.distressTides = 0;
        state.retreatFromVeto = true;
        state.retreatStartRenewal = renewal;
        state.retreatPrevRenewal = renewal;
        state.retreatWorseCount = 0;
      } else if (shouldArmRaiseWalk(remain, hotLimit, boundary, renewal, floodSig, hotColdRatio)) {
        // Arm and take the first step in the same tide: the base is frozen at the position the
        // experiment leaves from, and the step crosses the [floor, boundary] dead zone directly.
        walk = new Walk(positions.floor, renewal, rates.smoothedRenewal, vetoMargin(), true);
        stepRaiseFloor(remain, hotLimit, boundary, hotColdRatio);
        state.auditTides = state.distressTides = 0;
      }
    }

    /**
     * The parked healthy decision: a saturated set or a sustained healthy-and-still position (the
     * audit clock) arms the release walk one step at a time. Blocked keys are NOT admitted
     * instantly — an instantaneous admit is indistinguishable from noise, and the audit/release
     * path releases an over-raised floor within a bounded number of tides.
     */
    private void healthy(int remain, int hotLimit, double renewal) {
      state.distressTides = 0;
      boolean saturated = remain >= SATURATION_FRACTION * hotLimit;
      if ((saturated || state.auditTides >= auditWait()) && isAbovePromoteFloor()) {
        if (ladder.isBackingOff(RELEASE)) {
          // Refractory: hold the position after a crashed walk — a fresh release would
          // immediately re-test the just-failed direction.
          state.auditTides++;
          return;
        }
        walk = new Walk(positions.floor, renewal, rates.smoothedRenewal, vetoMargin(), false);
        ladder.deepFail = false;
        positions.floor = computeNextReleaseStep();
        state.auditTides = 0;
      } else {
        state.auditTides++;
      }
    }

    /**
     * One raise step: a boundary strictly above the floor is crossed directly to {@code boundary},
     * which jumps the dead zone in one tide; otherwise the stride is priced by the hot/cold density
     * shortfall — {@code clamp(round(STEP_INITIAL * min(1, -log2(ratio))), 1, STEP_INITIAL)} — so
     * the walk creeps as the ratio approaches the 1.0 gate. A saturated set that is not
     * under-earning by density still creeps one count: the raise's purpose there is to shed the
     * marginal slot, and a walk that can never step would burn a probe and a ladder crash every
     * cycle.
     *
     * <p>A boundary equal to the floor is NOT a step: rewriting the same position would return
     * without consulting the density and saturation fallbacks, so a set sitting exactly on its
     * cutoff could never move again.
     */
    private void stepRaiseFloor(int remain, int hotLimit, long boundary, double hotColdRatio) {
      int curFloor = positions.floor;
      int nextFloor = curFloor;
      if (boundary > curFloor) {
        // Up to the cutoff, never past it: every key tied at the cutoff is a legitimate member the
        // top-k already selected, so excluding the whole tie band would empty the candidate set for
        // one tide (renewal 0, which the flood detector reads as an attack).
        nextFloor = (int) Math.min(FLOOR_MAX, boundary);
      } else if (Double.isFinite(hotColdRatio) && hotColdRatio > 0.0 && hotColdRatio < 1.0) {
        double magnitude = -Math.log1p(hotColdRatio - 1.0) * INV_LN_2;
        int stride = Math.max(1, (int) Math.round(STEP_INITIAL * Math.min(1.0, magnitude)));
        nextFloor = Math.min(FLOOR_MAX, curFloor + stride);
      } else if (remain >= SATURATION_FRACTION * hotLimit) {
        nextFloor = Math.min(FLOOR_MAX, curFloor + 1);
      }
      positions.floor = clearQuantizationDeadZone(curFloor, nextFloor);
    }

    /** The next release position: one noise-priced stride down, clamped at the seed. */
    private int computeNextReleaseStep() {
      int curFloor = positions.floor;
      int nextFloor = Math.max(PROMOTION_FLOOR, curFloor - releaseStride());
      if (nextFloor <= PROMOTION_FLOOR) {
        return nextFloor;
      }
      int curEffective = effectiveFloorFor(curFloor, tideWindowMs);
      if (effectiveFloorFor(nextFloor, tideWindowMs) != curEffective) {
        return nextFloor;
      }
      if (curEffective <= effectiveFloorFor(PROMOTION_FLOOR, tideWindowMs)) {
        // The seed already sits on this gate: no lower position can change it.
        return PROMOTION_FLOOR;
      }
      // Largest position whose gate is strictly below this one: the closed-form inverse of the
      // rounding in effectiveFloorFor.
      int maxPrevious = (int) Math.ceil(((curEffective - 0.5) * REF_WINDOW_MS) / Math.max(1L, tideWindowMs)) - 1;
      if (maxPrevious > PROMOTION_FLOOR && effectiveFloorFor(maxPrevious, tideWindowMs) >= curEffective) {
        maxPrevious--;
      }
      return Math.max(PROMOTION_FLOOR, Math.min(nextFloor, maxPrevious));
    }

    /**
     * Lifts a raised position to the smallest one that actually changes the effective floor.
     *
     * <p>{@link #effectiveFloorFor(int, long)} rounds {@code floor * window / 500}, so on a short
     * tide several positions collapse onto the same gate: a one-count raise leaves the gate where
     * it was, the walk re-tests the identical regime, and the governor reads the raise as a failure
     * (a 500 ms window collapses every position onto itself, so the raise is a no-op there by
     * construction). The closed form inverts the rounding, so one step is always a visible step.
     *
     * @param curFloor  the position the tide started from
     * @param nextFloor the position the stride proposed
     * @return {@code nextFloor}, lifted when it would not move the gate
     */
    private int clearQuantizationDeadZone(int curFloor, int nextFloor) {
      if (nextFloor <= curFloor || nextFloor >= FLOOR_MAX) {
        return nextFloor;
      }
      int curEffective = effectiveFloorFor(curFloor, tideWindowMs);
      if (effectiveFloorFor(nextFloor, tideWindowMs) != curEffective) {
        return nextFloor;
      }
      int minNext = (int) Math.ceil(((curEffective + 0.5) * REF_WINDOW_MS) / Math.max(1L, tideWindowMs));
      if (minNext < FLOOR_MAX && effectiveFloorFor(minNext, tideWindowMs) <= curEffective) {
        minNext++;
      }
      return Math.min(FLOOR_MAX, Math.max(nextFloor, minNext));
    }

    /**
     * The evidence gap required before a veto or an undo fires: the fixed
     * {@link #MIN_TIDAL_EVIDENCE}, widened by three times the smoothed renewal deviation and capped
     * at {@link #MAX_TIDAL_EVIDENCE} (Caffeine's noise band with a frozen-margin ceiling).
     */
    private double vetoMargin() {
      return Math.min(MAX_TIDAL_EVIDENCE, Math.max(MIN_TIDAL_EVIDENCE, 3.0 * rates.renewalDeviation));
    }

    /**
     * The release-walk stride for the current tide, priced by the smoothed renewal against the
     * walk's FROZEN crash bar: comfortable health strides up to {@link #STRIDE_MAX}, the decision
     * zone creeps, a below-bar signal creeps while the verdict accumulates persistence.
     */
    private int releaseStride() {
      Walk active = Objects.requireNonNull(walk, "releaseStride is only priced during a walk");
      double noise = active.frozenMargin;
      double bar = active.crashBar;
      int stride = (int) Math.round((STEP_INITIAL * (rates.smoothedRenewal - bar)) / noise);
      return Math.max(1, Math.min(STRIDE_MAX, stride));
    }

    /** Computes how a raise walk ends this tide. */
    private WalkEnding raiseEnding(double renewal) {
      Walk walk = Objects.requireNonNull(this.walk, "raiseEnding is only called during a raise walk");
      walk.samples++;
      boolean recovering = renewal > walk.prevRenewal + RECOVERING_DELTA;
      walk.prevRenewal = renewal;
      if (!belowHealthyRenewal(renewal)) {
        walk.crashStreak = 0;
        if (++walk.healthyStreak >= TIDAL_CONFIRM_PERSISTENCE) {
          return WalkEnding.CONFIRMED;
        }
      } else {
        walk.healthyStreak = 0;
        // A recovering tide is not a crash sample, even while still below the target.
        walk.crashStreak = recovering ? 0 : walk.crashStreak + 1;
        if (walk.crashStreak >= RAISE_CRASH_PERSISTENCE) {
          return WalkEnding.CRASHED;
        }
      }
      return walk.samples >= TIDAL_WALK_BUDGET ? WalkEnding.FAILED : WalkEnding.WALKING;
    }

    /**
     * Computes how a release walk ends this tide: the renewal is judged against the walk's FROZEN
     * crash bar (the arm's smoothed renewal minus the frozen margin), and the confirm requires the
     * live renewal to have matched the arm's baseline within half the minimum evidence at least
     * once — a budget spent entirely below the arming level is a false confirm.
     *
     * <p>
     * The beat test reads the RAW renewal, not the smoothed one: the smoothed signal starts at the
     * arm's own level, so it satisfies any base-relative test for the first few tides and the FAILED
     * ending would be unreachable — every release that avoids a crash would confirm, and the ladder
     * would never price the direction as a failed experiment.
     */
    private WalkEnding releaseEnding(double renewal) {
      Walk walk = Objects.requireNonNull(this.walk, "releaseEnding is only called during a release walk");
      walk.crashStreak = (renewal < walk.crashBar) ? walk.crashStreak + 1 : 0;
      if (walk.crashStreak >= RELEASE_CRASH_PERSISTENCE) {
        return WalkEnding.CRASHED;
      }
      walk.samples++;
      walk.beatBase |= renewal >= walk.baseSmoothed - (0.5 * MIN_TIDAL_EVIDENCE);
      if (walk.samples >= TIDAL_WALK_BUDGET) {
        return walk.beatBase ? WalkEnding.CONFIRMED : WalkEnding.FAILED;
      }
      return WalkEnding.WALKING;
    }

    /** Undoes a walk to its frozen base: the geometric return plus the ladder pricing. */
    private boolean undoWalk(Ladder.Direction direction, WalkEnding ending) {
      Walk walk = Objects.requireNonNull(this.walk, "undoWalk is only called during a walk");
      // A walk that crashed before moving has nothing to return to; entering the retreat state
      // would spend a tide on a zero-step descent and swallow that tide's decision.
      stopRetreat();
      if (positions.floor != walk.baseFloor) {
        positions.retreatTarget = walk.baseFloor;
        state.retreatStepsLeft = RETURN_BUDGET;
        state.retreatStage = RETREAT_STAGE_DOING;
      }
      endWalk();

      if (direction == RELEASE) {
        // Cover a failed release's residual noise: it needs the full beacon memory to decay, and
        // the raise must not arm into it (a release undo followed by an immediate raise is the
        // ratchet).
        ladder.raise.left = Math.max(ladder.raise.left, RELEASE_UNDO_RAISE_COVER);
      }
      if (ending == WalkEnding.FAILED) {
        ladder.fail(direction);
        // A completed FAILED release at the deepest rung stretches the audit wait: the backoff's
        // own wait covers the rungs below the maximum, so this is the only place the re-test
        // cadence can move past it.
        if (direction == RELEASE && ladder.release.rung >= TIDAL_BACKOFF_MAX) {
          ladder.deepFail = true;
        }
      } else {
        ladder.crash(direction);
      }
      return true;
    }

    /**
     * Completes a confirmed raise walk: ends it, rewards the ladder, plants the confirm shield,
     * resets the audit clock and plants the veto anchor at the base the raise left from with the
     * CONFIRMED renewal as its reference.
     *
     * <p>The anchor reference is the healthy renewal measured at the confirmation, never the arm's
     * distress sample: an arm taken at renewal 0.08 stored as the anchor would put the veto bar at
     * {@code 0.08 - margin < 0}, which no live renewal can undercut — the veto would be
     * permanently disarmed.
     */
    private boolean confirmRaiseWalk(double renewal) {
      Walk walk = Objects.requireNonNull(this.walk, "confirmRaiseWalk is only called during a raise walk");
      int baseFloor = walk.baseFloor;
      double confirmedRenewal = Math.max(renewal, rates.smoothedRenewal);
      endWalk();
      ladder.reward(RAISE);
      ladder.raise.left = CONFIRM_SHIELD;
      state.auditTides = 0;
      positions.anchorD = baseFloor;
      positions.anchorD_Renewal = confirmedRenewal;
      return true;
    }

    /**
     * Advance a raise walk in the WALKING state: the walk steps only while the set is still
     * distressed (some member earns, none of them enough) and the floor has room to climb. An
     * at-target tide holds so the confirmation streak can accumulate without moving.
     */
    private boolean stepRaiseWalk(int remain, int hotLimit, long boundary, double renewal, double hotColdRatio) {
      if (
        renewal >= RAISE_MIN_RENEWAL &&
        belowHealthyRenewal(renewal) &&
        positions.floor < FLOOR_MAX &&
        boundary < FLOOR_MAX
      ) {
        stepRaiseFloor(remain, hotLimit, boundary, hotColdRatio);
      }
      return true;
    }

    /** Completes a confirmed release walk: plants the veto anchor at the descended floor. */
    private boolean confirmReleaseWalk(double renewal) {
      positions.anchorD = positions.floor;
      positions.anchorD_Renewal = Math.max(renewal, rates.smoothedRenewal);
      endWalk();
      ladder.reward(RELEASE);
      return true;
    }

    /** Advances a release walk in the WALKING state: one noise-priced step down. */
    private boolean stepReleaseWalk() {
      if (isAbovePromoteFloor()) {
        positions.floor = computeNextReleaseStep();
      }
      return true;
    }

    /**
     * Whether the parked distress should arm a raise: the floor has room, some renewal evidence
     * exists (at least one member earns, so the set is alive), the slots genuinely under-earn the
     * cold reservoir or the set is saturated (the raise sheds the marginal slot), the raise ladder
     * is not backing off, distress has persisted, and neither the flood lock nor the flood
     * signature is present.
     */
    private boolean shouldArmRaiseWalk(
      int remain,
      int hotLimit,
      long boundary,
      double renewal,
      boolean floodSig,
      double hotColdRatio
    ) {
      return (
        positions.floor >= PROMOTION_FLOOR &&
        positions.floor < FLOOR_MAX &&
        boundary < FLOOR_MAX &&
        renewal >= RAISE_MIN_RENEWAL &&
        (hotColdRatio < 1.0 || remain >= SATURATION_FRACTION * hotLimit) &&
        !ladder.isBackingOff(RAISE) &&
        state.distressTides >= RAISE_ARM_DELAY &&
        !state.floodLock &&
        !floodSig
      );
    }

    /**
     * Whether the current distress vetoes the last confirmed raise: continuous distress exceeds the
     * veto streak, the floor stands clearly above the anchor (outside the jitter band), and the
     * renewal is below the anchor's reference by more than the noise margin.
     */
    private boolean shouldRetreatToAnchor(double renewal) {
      return (
        state.distressTides > VETO_STREAK &&
        positions.floor > positions.anchorD + ANCHOR_BAND &&
        renewal < positions.anchorD_Renewal - vetoMargin()
      );
    }

    /**
     * Folds one tide's total volume into the rate EWMA.
     *
     * @param snapshotSum the tide's total add
     * @param windowMs    the tide's measured accumulation window (positive)
     */
    void onVolume(long snapshotSum, long windowMs) {
      double rate = (snapshotSum * 1000.0) / Math.max(1L, windowMs);
      volumeRate = (volumeRate == 0.0) ? rate : volumeRate + VOLUME_ALPHA * (rate - volumeRate);
    }

    /** @return true when the rate EWMA is below the quiet threshold */
    private boolean quietVolume() {
      return volumeRate < QUIET_RATE_PER_SEC;
    }

    /** @return true if any backoff or ladder pricing state is active */
    private boolean isInflight() {
      return ladder.raise.left > 0 || ladder.raise.rung > 1 || ladder.release.left > 0 || ladder.release.rung > 1;
    }

    /** @return true when the floor is above the absolute seed */
    private boolean isAbovePromoteFloor() {
      return positions.floor > PROMOTION_FLOOR;
    }

    /** @return the retreat direction: +1 up, -1 down */
    private int direction() {
      return positions.retreatTarget > positions.floor ? 1 : -1;
    }

    private void endWalk() {
      walk = null;
    }

    /** @return true when the renewal is below the healthy target (distress) */
    private boolean belowHealthyRenewal(double renewal) {
      return renewal < RENEWAL_TARGET;
    }

    /**
     * The audit due-wait for the release direction (Caffeine's AuditClock reschedule): the standard
     * {@link #AUDIT_WAIT} healthy tides, stretched to {@link #AUDIT_WAIT_MAX} after a completed
     * FAILED release at the deepest ladder rung.
     */
    int auditWait() {
      return ladder.deepFail ? AUDIT_WAIT_MAX : AUDIT_WAIT;
    }

    /** Position-domain state: the adaptive floor, the retreat target and the veto anchor. */
    static final class Positions {

      /** Veto anchor renewal: the renewal reference frozen at the anchor position. */
      double anchorD_Renewal;
      int retreatTarget;
      int anchorD;
      int floor;

      private Positions(int seedFloor) {
        this.floor = seedFloor;
      }

      /** Full wipe: the floor returns to the seed, the anchor and the retreat target clear. */
      void reset() {
        floor = PROMOTION_FLOOR;
        retreatTarget = 0;
        anchorD = 0;
        anchorD_Renewal = 0.0;
      }
    }

    /** Retreat-probe and persistence state. */
    static final class State {

      int retreatStage = RETREAT_STAGE_STOPPED;
      double retreatStartRenewal;
      double retreatPrevRenewal;
      boolean retreatFromVeto;
      int retreatWorseCount;
      int retreatSettleLeft;
      int retreatStepsLeft;
      boolean floodLock;
      int distressTides;
      int auditTides;

      /**
       * Full wipe: the distress/audit streaks, the retreat machinery and the descent slope
       * reference clear. {@code floodLock} deliberately survives — a wipe that cleared it would
       * re-arm into the same flood.
       */
      void reset() {
        auditTides = 0;
        distressTides = 0;
        retreatStepsLeft = 0;
        retreatSettleLeft = 0;
        retreatWorseCount = 0;
        retreatFromVeto = false;
        retreatStartRenewal = 0.0;
        retreatPrevRenewal = 0.0;
        retreatStage = RETREAT_STAGE_STOPPED;
      }
    }

    /** The smoothed-renewal EMA pair: mean and mean absolute deviation, folded together. */
    static final class Rates {

      double smoothedRenewal = Double.NaN;
      double renewalDeviation = DEVIATION_SEED;

      /** The re-seed: unseeded mean, wide deviation. */
      void reset() {
        smoothedRenewal = Double.NaN;
        renewalDeviation = DEVIATION_SEED;
      }
    }

    /** Regime-switch debounce accumulators (wall-clock ms), saturating and deliverer-only. */
    private static final class Regime {

      private int quietMs;
      private int noiseMs;
    }

    /**
     * One independent retry ledger per walk direction. A single crash without escalation does not
     * move the rung, a consecutive crash run of {@link #PROBE_CRASH_ESCALATION} doubles it, a
     * completed FAILED experiment always doubles, a CONFIRMED walk rewards it back to rung 1, and
     * the backoff served by {@code left} gates re-arms.
     */
    static final class Ladder {

      private enum Direction {
        RAISE,
        RELEASE,
      }

      static final class Ledger {

        int left;
        int rung = 1;
        int crashStreak;
      }

      final Ledger raise = new Ledger();

      final Ledger release = new Ledger();

      /** Release-only deep-fail flag: set when a completed FAILED release lands on the deepest rung. */
      boolean deepFail;

      private void crash(Direction direction) {
        Ledger ledger = direction == RAISE ? raise : release;
        if (++ledger.crashStreak >= PROBE_CRASH_ESCALATION) {
          ledger.rung = Math.min(TIDAL_BACKOFF_MAX, Math.max(TIDAL_BACKOFF_INITIAL, ledger.rung * 2));
        }
        ledger.left = Math.max(TIDAL_BACKOFF_INITIAL, ledger.rung);
      }

      private void fail(Direction direction) {
        Ledger ledger = direction == RAISE ? raise : release;
        ledger.crashStreak = 0;
        ledger.left = ledger.rung = Math.min(TIDAL_BACKOFF_MAX, Math.max(TIDAL_BACKOFF_INITIAL, ledger.rung * 2));
      }

      private void reward(Direction direction) {
        Ledger ledger = direction == RAISE ? raise : release;
        ledger.crashStreak = 0;
        ledger.rung = 1;
      }

      private boolean isBackingOff(Direction direction) {
        return (direction == RAISE ? raise : release).left > 0;
      }

      private void tick(Direction direction) {
        Ledger ledger = direction == RAISE ? raise : release;
        if (ledger.left > 0) {
          ledger.left--;
        }
      }
    }

    /** How a walk ends: the verdict methods only DECIDE it, the walk branch acts on it. */
    private enum WalkEnding {
      /** Below-target persistence: undo to the frozen base, deepening the ladder. */
      CRASHED,
      /** Budget spent without a verdict: undo, priced as a completed, failed experiment. */
      FAILED,
      /** The walk validated its position: keep it, plant the anchor, reward the ladder. */
      CONFIRMED,
      /** No ending fired: take the next stride. */
      WALKING,
    }

    /**
     * A walk in flight: the base (position, renewal and smoothed renewal) and the noise margin are
     * frozen at the arm, so every verdict and every stride is judged against the experiment's own
     * starting point rather than a reference that the workload can move under it.
     */
    static final class Walk {

      final double baseSmoothed;
      final double frozenMargin;
      final double crashBar;
      final int baseFloor;
      final boolean up;
      double prevRenewal;
      int healthyStreak;
      boolean beatBase;
      int crashStreak;
      int samples;

      Walk(int baseFloor, double baseRenewal, double baseSmoothed, double frozenMargin, boolean up) {
        this.baseFloor = baseFloor;
        this.baseSmoothed = baseSmoothed;
        this.frozenMargin = frozenMargin;
        this.crashBar = Math.max(0.0, baseSmoothed - frozenMargin);
        this.prevRenewal = baseRenewal;
        this.up = up;
      }
    }
  }
}
