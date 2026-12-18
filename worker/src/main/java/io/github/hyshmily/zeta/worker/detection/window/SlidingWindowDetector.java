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
package io.github.hyshmily.zeta.worker.detection.window;

import io.github.hyshmily.zeta.util.Hashes;
import io.github.hyshmily.zeta.util.TimeSource;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;
import org.jspecify.annotations.Nullable;

/**
 * A sliding-window detector for real-time hot-key identification.
 *
 * <p>
 * Each key owns one {@link KeyWindow}. A window starts <b>single-slot</b>: one word pieces the
 * absolute slice and its count together, no ring. A second write in the same slice accumulates into
 * that word; a write in another slice that is <em>still inside</em> the window expands the window
 * into the doubled {@code long[]} of {@code 2 * windowSize} slots, where each slot packs its
 * absolute slice tag in the high 32 bits and its saturating count in the low 32 bits, so a late
 * write from a previous rotation is skipped instead of being summed as current traffic. A write
 * whose slice already slid out of the window re-tags the single slot instead: a key touched once
 * every ten seconds never allocates a ring.
 *
 * <p>
 * The single slot is written with one {@link VarHandle} CAS; the expansion is a one-shot
 * {@code synchronized} block per window that freezes the slot with {@code getAndSet}, migrates it
 * into the ring and only then publishes the array. A writer that loses the race observes the frozen
 * sentinel, finds the published array and adds into it, so no count is lost and no reader ever sees
 * a half-migrated ring. The expansion is the only place a monitor is taken, and no map operation
 * runs inside it.
 *
 * <p>
 * The slice number is advanced with one {@link VarHandle} CAS loop. Eviction writes the
 * {@code EVICTED} tombstone with a CAS from the last observed slice, and only the winner removes the
 * mapping with an identity-matched {@code windows.remove}; the tombstone is an absorbing state, so
 * the mapping is removed at most once. Creation installs a fresh window with an atomic
 * {@code putIfAbsent} and advances an existing one with the same CAS, so no path touches the map
 * while advancing the slice. The cap-relief path takes the reclaimer lock outside every map lock.
 * The slot add and the window-sum read stay lock-free.
 *
 * <p>
 * A write sums the {@code windowSize} slices ending at the slice it wrote plus one guard slice, so
 * the covered span is {@code [W, W + slice)} and the same traffic crosses a threshold the same way
 * whatever millisecond it is sampled. A read-only sum starts at the key's last write: later slices
 * are empty, and the current ring slot may still hold a write from two windows ago.
 *
 * <p>
 * <b>A single hit is one bit, not one window.</b> With {@link #singleHitGate} configured, a
 * brand-new key whose first report carries exactly one access is recorded in a rotating two-block
 * bit filter instead of the window table; the window is created by the second hit, carrying both
 * accesses. A scanned key space therefore never fills the table, so a real hotspot arriving at the
 * same moment still finds room. Only a report of exactly one access may be absorbed: a batched
 * report of 500 carries 500 accesses and folding it would lose 499 of them.
 *
 * <p>
 * {@link #evictStale(long)} must run periodically (the detection sweep) to bound memory.
 *
 * <p>
 * design decisions: worker detection
 */
public class SlidingWindowDetector {

  /**
   * Element access for every {@link KeyWindow#slices}. One static handle instead of one
   * {@code AtomicLongArray} per key keeps the per-key footprint to the array itself. A slot is one
   * {@code long}: high 32 bits the absolute slice tag, low 32 bits the count, saturating at
   * {@link Integer#MAX_VALUE}. The tag aliases only after {@code 2^32} slices, roughly 49.7 days at
   * a 1 ms slice.
   */
  private static final VarHandle SLICES = MethodHandles.arrayElementVarHandle(long[].class);

  /**
   * CAS access to {@link KeyWindow#lastSlice}: the advance and the tombstone are compare-and-exchange
   * loops so a slice roll-over and an eviction can never interleave into a revived or double-released
   * window.
   */
  private static final VarHandle LAST_SLICE;

  /**
   * CAS access to {@link KeyWindow#singleSlot}: the packed single-slice word of a window that has not
   * expanded, and the point at which {@link #inflate(KeyWindow)} freezes it into the ring.
   */
  private static final VarHandle SINGLE_SLOT;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      LAST_SLICE = lookup.findVarHandle(KeyWindow.class, "lastSlice", long.class);
      SINGLE_SLOT = lookup.findVarHandle(KeyWindow.class, "singleSlot", long.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  /**
   * Number of live entries sampled when a new key arrives at the capacity cap. The relief path is
   * bounded to a handful of hash-bin visits; every eligible entry in the sample is reclaimed, so one
   * walk opens room for the admissions queued behind it.
   */
  private static final int EVICTION_SAMPLE = 32;

  /** {@link #addToSingleSlot} outcome: both writes live inside the window, so the ring is needed. */
  private static final int INFLATE = -1;

  /** {@link #addToSingleSlot} outcome: the write belongs to a rotation older than the window. */
  private static final int DROPPED = -2;

  private final ConcurrentHashMap<String, KeyWindow> windows = new ConcurrentHashMap<>();

  /**
   * Round-robin sampler for the admission bound; sampling happens only at the cap and spans
   * {@link #EVICTION_SAMPLE} entries, so concurrent admissions either reuse the room one walk makes
   * or are refused while that walk is in flight.
   */
  private final SamplingReclaimer<KeyWindow> reclaimer;

  /**
   * The stateless idle test the reclaimer's sampling pass applies. Held as one instance so a
   * new-key admission allocates neither a capturing lambda nor an out-parameter array.
   */
  private final SamplingReclaimer.IdleEvictor<KeyWindow> sampledEvictor = this::evictSampledIfStale;

  /**
   * The two-block filter that absorbs a key's first single-access hit, or {@code null} when the
   * smallest configured threshold makes a one-hit key promotable on its own.
   */
  private final SlidingWindowDetector.@Nullable Gate singleHitGate;

  private final long timeMillisPerSlice;

  /** {@code log2(sliceMs)} when the slice is a power of two, {@code -1} otherwise. */
  private final int sliceShift;

  private final int windowSize;

  /** Bitmask for the circular buffer index ({@code 2 * windowSize - 1}). */
  private final int lengthMask;

  /**
   * One key's window state: the packed single-slice word, or the doubled ring once the key spans
   * slices, plus the absolute slice of its last write.
   */
  static final class KeyWindow {

    /**
     * Tombstone: the entry has been removed from the map and may only be replaced. No timestamp
     * this process can observe divides down to {@link Long#MIN_VALUE}.
     */
    private static final long EVICTED = Long.MIN_VALUE;

    /**
     * Sentinel for {@link #singleSlot}: the counts have moved into {@link #slices}. A live word packs
     * a positive count into the low 32 bits, so its low word is never {@code 0xFFFF_FFFF} and the
     * all-ones word cannot be confused with a count.
     */
    private static final long INFLATED = -1L;

    /**
     * Absolute slice number ({@code floorDiv(monotonicMillis, sliceMs)}) of the last write,
     * advanced by a CAS loop at most once per slice on the fast path. Eviction CASes
     * {@link #EVICTED} from the last observed value; the tombstone is absorbing, so neither a later
     * advance nor a second eviction can revive the entry or remove the mapping twice. The mapping is
     * removed only after the winning CAS.
     */
    volatile long lastSlice;

    /**
     * While the window is single-slice, the packed word of its only slice: high 32 bits the absolute
     * slice tag, low 32 bits the saturating count. {@link #INFLATED} after {@link #inflate(KeyWindow)}
     * froze it into the ring, and never written again. A reader compares the tag against its own slice
     * as a 32-bit difference, which is exact for every slice inside the window.
     */
    volatile long singleSlot;

    /**
     * The doubled ring ({@code 2 * windowSize}) once the key writes in a second live slice,
     * {@code null} while every write still belongs to one slice. A slot is reused only after
     * {@code 2 * windowSize} slices, so the packed tag lets a late write detect the reuse and drop
     * itself instead of replacing the newer count. Published by one volatile write after the array is
     * fully built.
     */
    volatile long@Nullable [] slices;

    /**
     * Creates a single-slice window holding {@code initialCount} at {@code nowSlice}.
     *
     * @param nowSlice     the absolute slice of the initial count
     * @param initialCount the positive count already recorded at {@code nowSlice}
     */
    KeyWindow(long nowSlice, int initialCount) {
      this.lastSlice = nowSlice;
      this.singleSlot = pack(nowSlice, initialCount);
    }
  }

  /**
   * A two-block rotating Bloom filter that absorbs the first hit of a key seen once.
   *
   * <p>A scanned or crawled key space reports millions of distinct keys once each. Every one of them
   * would otherwise become a {@link KeyWindow}, and at the table's cap the reclaimer cannot reclaim
   * any of them: they are all inside the summation window, so a real hotspot arriving at the same
   * moment finds the table full and its report is refused. The door filter makes the first hit of a
   * key cost one bit instead of a window, so the tracker only ever hears about keys that came back.
   *
   * <p>Two fixed blocks rotate by the window length: a key counts as seen when either the current or
   * the previous block holds all of its bits, so the effective memory is between one and two
   * windows. The block that rotates in is cleared in place — no allocation on the rotation path, so a
   * 1 s window never hands the collector a pair of humongous arrays.
   *
   * <p><b>One probe is one word.</b> A key's three bits sit in the same 64-bit word, so recording
   * them and asking whether they were already there is one atomic read-modify-write: the word it
   * returns is both the answer and the evidence that a concurrent report of the same key completed
   * the probe, so two concurrent first hits can never both absorb the key. Two words would make that
   * pair of operations interleavable: each thread would see its own bit set and the other's missing,
   * both would absorb, and the window the key earns later would start one count short.
   *
   * <p>False positives only weaken the filter (a first hit enters the table, which is exactly the
   * behaviour without a filter); they never drop traffic, because a report that is not admitted is
   * still counted through the caller's own floor.
   */
  private static final class Gate {

    /** Minimum bits per block (64 Kbit = 8 KiB) for small key caps. */
    private static final int MIN_BLOCK_BITS = 1 << 16;

    /** Maximum bits per block (8 Mbit = 1 MiB) for large or unlimited key caps. */
    private static final int MAX_BLOCK_BITS = 1 << 23;

    /** Element access for {@link #blocks}; one handle instead of one array wrapper per block. */
    private static final VarHandle WORDS = MethodHandles.arrayElementVarHandle(long[].class);

    /** Sentinel for "this block still holds the rotation two or more windows back". */
    private static final long UNCLEARED = Long.MIN_VALUE;

    /** The window index each block was last cleared for; the volatile write publishes the clear. */
    private final AtomicLongArray clearedFor = new AtomicLongArray(new long[] { UNCLEARED, UNCLEARED });

    private final long[][] blocks;

    private final int wordMask;

    private final Object[] rotationLocks = { new Object(), new Object() };

    /** {@code log2} of the rotation unit: the window length in slices is a power of two. */
    private final int windowShift;

    /**
     * @param windowSlices   the rotation unit in slices: a power of two, at least one
     * @param maxTrackedKeys soft admission cap ({@code <= 0} = unlimited), used to scale block size
     */
    private Gate(int windowSlices, long maxTrackedKeys) {
      int blockWords = blockBitsFor(maxTrackedKeys) >>> 6;
      this.blocks = new long[][] { new long[blockWords], new long[blockWords] };
      this.wordMask = blockWords - 1;
      this.windowShift = Integer.numberOfTrailingZeros(windowSlices);
    }

    private static int blockBitsFor(long maxTrackedKeys) {
      if (maxTrackedKeys <= 0L || maxTrackedKeys >= (MAX_BLOCK_BITS >>> 3)) {
        return MAX_BLOCK_BITS;
      }
      int target = Math.max(MIN_BLOCK_BITS, (int) (maxTrackedKeys << 3));
      return 1 << (Integer.SIZE - Integer.numberOfLeadingZeros(target - 1));
    }

    /**
     * Records one single-access hit and reports whether the key was already seen inside the filter's
     * memory.
     *
     * <p>The previous block is probed only while it still holds this window's predecessor, and only
     * by reading it: a slot cleared for an older window answers for the wrong window, and clearing
     * one that is merely idle for the first time would cost a 1 MiB {@code fill} under its rotation
     * lock to read an all-zero word. A key already seen there is not written into the current block
     * either: it becomes a window on this hit, so the filter's only job for it is done.
     *
     * <p>The hit is recorded in the block of its own window only while that slot has not rotated
     * past it: a batch whose sample predates a boundary the table has already left behind writes
     * nothing (see {@link #block(int, long)}).
     *
     * @param key      the cache key
     * @param nowSlice the hit's absolute slice number
     * @return {@code true} when the key's bits were already set in the current or the previous
     *         block, including by a concurrent report of the same key
     */
    boolean seen(String key, long nowSlice) {
      long hash = Hashes.mix64(key);
      long window = nowSlice >> windowShift;
      int word = (int) hash & wordMask;
      long mask = (1L << (hash >>> 17)) | (1L << (hash >>> 23)) | (1L << (hash >>> 29));
      int prevSlot = (int) ((window - 1L) & 1L);
      if (clearedFor.get(prevSlot) == window - 1L && ((long) WORDS.getOpaque(blocks[prevSlot], word) & mask) == mask) {
        return true;
      }

      long[] current = block((int) (window & 1L), window);
      // The read-modify-write returns the word as this call found it: a set bit there means another
      // report of the key set it first, which is the same linearization point the caller needs.
      return current != null && (((long) WORDS.getAndBitwiseOr(current, word, mask)) & mask) == mask;
    }

    /**
     * The block that owns {@code window}, cleared in place the first time this window uses it.
     *
     * <p>{@link #clearedFor} only ever moves forward. A slot whose marker is already past
     * {@code window} has been taken over by a newer window, so a batch sampled before that boundary
     * gets {@code null} and neither reads nor clears it; clearing anyway would erase the bits the
     * newer window just recorded and roll the marker back, and the two rotations would then wipe each
     * other's block on every boundary.
     *
     * <p>The returned array is the slot, not a private copy: a rotation that wins the slot immediately
     * afterwards shares it, so a write from the older window can only add a stale bit. That direction
     * is a false positive — a key considered seen, hence promoted with a window — never a lost access.
     *
     * @param index  the block slot, {@code window & 1}
     * @param window the rotation index the block must hold
     * @return the block's words, or {@code null} when the slot has already rotated past {@code window}
     */
    private long@Nullable [] block(int index, long window) {
      long[] words = blocks[index];
      long cleared = clearedFor.get(index);
      if (cleared == window) {
        return words;
      }
      if (cleared > window) {
        return null;
      }
      synchronized (rotationLocks[index]) {
        cleared = clearedFor.get(index);
        if (cleared == window) {
          return words;
        }
        if (cleared > window) {
          return null;
        }
        Arrays.fill(words, 0L);
        clearedFor.set(index, window);
      }
      return words;
    }
  }

  /**
   * Constructs a detector without the single-hit gate.
   *
   * @param geometry       the aligned window (slice count, slice length, effective length)
   * @param maxTrackedKeys soft admission cap on tracked keys ({@code <= 0} = unlimited)
   */
  public SlidingWindowDetector(WindowGeometry geometry, long maxTrackedKeys) {
    this(geometry, maxTrackedKeys, false);
  }

  /**
   * Constructs a detector over an already-aligned window geometry.
   *
   * @param geometry       the aligned window (slice count, slice length, effective length)
   * @param maxTrackedKeys soft admission cap on tracked keys ({@code <= 0} = unlimited)
   * @param absorbSingleHits whether a brand-new key's first one-access report may be folded into the
   *                         single-hit gate instead of creating a window; only sound when no rule can
   *                         promote a key from a single access
   */
  public SlidingWindowDetector(WindowGeometry geometry, long maxTrackedKeys, boolean absorbSingleHits) {
    this.windowSize = geometry.alignedSlices();
    this.timeMillisPerSlice = geometry.sliceMs();
    this.sliceShift = Long.bitCount(timeMillisPerSlice) == 1 ? Long.numberOfTrailingZeros(timeMillisPerSlice) : -1;
    this.lengthMask = (geometry.alignedSlices() << 1) - 1;
    this.singleHitGate = absorbSingleHits ? new Gate(this.windowSize, maxTrackedKeys) : null;
    this.reclaimer = new SamplingReclaimer<>("detector", windows, EVICTION_SAMPLE, maxTrackedKeys);
  }

  /**
   * Cumulative new-key admissions rejected by the cap.
   *
   * @return the cumulative rejection counter
   */
  public long rejectedNewKeys() {
    return reclaimer.rejectedNewKeys();
  }

  /**
   * Cumulative idle windows reclaimed to admit a new key at the cap.
   *
   * @return the cumulative relief-eviction counter
   */
  public long capacityEvictions() {
    return reclaimer.capacityEvictions();
  }

  /**
   * Records an access count for the given key at the caller's slice and returns the sum of the
   * current sliding window.
   *
   * <p>
   * A first access creates the window through the admission gate, or — when the single-hit gate is
   * armed, the caller needs a promotion decision, and this report carries exactly one access — marks
   * one bit and returns that access. The slice-gated fast path skips the last-slice CAS when the
   * key's slice is not behind the caller's sample; eviction thresholds are minutes against a slice
   * of tens of milliseconds, so a window old enough for the evictor always takes the
   * slice-refreshing slow path. A first access returns the count that created the window; an
   * existing window walks the ring because concurrent adders share it, so a cached sum would go
   * stale.
   *
   * <p>
   * A brand-new key at the cap asks the reclaimer for one bounded reclaim pass and is dropped
   * (returning {@code 0}) when the admission is refused — while a saturation window is open, while
   * another pass holds the sampler lock, or when the pass finds nothing idle while the table remains
   * at the cap. Callers that do not consume the sum use {@link #recordCountAtSlice(String, long, long)}.
   *
   * @param key      the cache key; must not be {@code null}
   * @param count    the number of accesses to record, positive (the ingest drops non-positive
   *                 reports before they reach the detector)
   * @param nowSlice the batch's absolute slice number, from {@link #sliceIndex(long)}
   * @return the sum of the last {@link #windowSize} slices after adding {@code count}
   * @throws NullPointerException if {@code key} is {@code null}
   */
  public long addCountAtSlice(String key, long count, long nowSlice) {
    return recordCount(count, key, nowSlice, true);
  }

  /**
   * Records an access at the caller's slice without computing the window sum. The already-hot report
   * path needs the count for the cool-down but has no promotion decision pending, so walking the
   * ring only to discard the result would put hot traffic on the most expensive read.
   *
   * <p>A key on this path has already earned a registry seat, so its window bypasses the
   * tracked-key admission cap: refusing it because a cold flood filled the table would record
   * silence for a key that is still being served and cool it under {@code LOW_QPS}. The seat table
   * bounds these windows, not the detector's candidate cap.
   *
   * @param key      the cache key; must not be {@code null}
   * @param count    the number of accesses to record, positive (the ingest drops non-positive
   *                 reports before they reach the detector)
   * @param nowSlice the batch's absolute slice number, from {@link #sliceIndex(long)}
   * @throws NullPointerException if {@code key} is {@code null}
   */
  public void recordCountAtSlice(String key, long count, long nowSlice) {
    recordCount(count, key, nowSlice, false);
  }

  /**
   * Writes the reported count into the key's window and returns the sliding-window sum when
   * requested.
   *
   * <p>A null mapping and a tombstone both need a window. The tombstone is already dead, so it
   * cannot be advanced and both cases enter the admission path.
   *
   * <p>A resident window costs one slice read: a window at or ahead of the caller's sample takes the
   * fast path, and a window behind it advances through the last-slice CAS. The comparison is on SLICE
   * NUMBER, not raw elapsed time: {@code now - lastWrite >= sliceMs} disagrees with the bucket
   * arithmetic around boundaries (lastWrite=90 and now=180 with a 100ms slice are one bucket apart,
   * yet only 90ms elapsed). The add keeps the caller's slice; re-attributing it to a newer slice
   * would inject traffic older than the window into the current one. A batch that fell behind the
   * whole window is dropped by the span test, while one still inside the span keeps its honest slice
   * tag.
   *
   * @param count    the reported access count, positive; a value above {@link Integer#MAX_VALUE}
   *                 saturates to it
   * @param key      the cache key
   * @param nowSlice the caller's absolute slice number
   * @param needSum  whether the caller needs the sliding-window sum
   * @return the sum over the last {@code windowSize} slices, or {@code 0} when the admission was
   *         refused or {@code needSum} is {@code false}
   */
  private long recordCount(long count, String key, long nowSlice, boolean needSum) {
    // A slot holds a 32-bit saturating count, so the batch's long count is clamped once here and
    // every add below takes the int.
    int delta = (int) Math.min(count, Integer.MAX_VALUE);
    KeyWindow window = windows.get(key);
    if (window == null) {
      Gate gate = singleHitGate;
      // Only the promotion path is gated. A record-only report comes from an already-hot key, and
      // absorbing its access would leave the cool-down window empty for a key that is still being
      // read: the next LOW_QPS check would read zero and cool it into an immediate re-promotion.
      if (gate != null && needSum && delta == 1) {
        if (!gate.seen(key, nowSlice)) {
          // The first hit of a key seen once: one bit now, a window only if it comes back.
          return 1L;
        }
        // The gate holds an earlier access of this key. Only the thread that CREATES the window may
        // carry it: the others add their own access alone, or every one of them would replay the
        // same absorbed hit into the shared window.
        return admitAndRecord(2, delta, key, nowSlice, needSum);
      }
      return admitAndRecord(delta, delta, key, nowSlice, needSum);
    }
    long lastSlice = window.lastSlice;
    if (lastSlice < nowSlice && lastSlice != KeyWindow.EVICTED) {
      lastSlice = advance(window, nowSlice);
    }
    if (lastSlice == KeyWindow.EVICTED) {
      return admitAndRecord(delta, delta, key, nowSlice, needSum);
    }
    return addToExisting(delta, nowSlice, lastSlice, needSum, window);
  }

  /**
   * Adds {@code delta} at the caller's slice when it is still inside the window, then sums the range
   * when requested. The span test uses the slice the caller observed; a slot a newer rotation reused
   * is still rejected by its tag inside {@link #addToSlot}.
   *
   * <p>A window that has not expanded takes the add in its single slot while the write lands in the
   * slice already there, re-tags the slot when the resident slice has slid out of the window, and
   * needs the ring only when two live slices must be held at once.
   *
   * @param delta     the positive count to add
   * @param nowSlice  the caller's absolute slice number
   * @param lastSlice the window's last-write slice observed by the caller
   * @param needSum   whether to return the sliding-window sum
   * @param window    the key's live window
   * @return the sum over the last {@code windowSize} slices, or {@code 0} when {@code needSum} is
   *         {@code false}
   */
  private long addToExisting(int delta, long nowSlice, long lastSlice, boolean needSum, KeyWindow window) {
    long[] slots = null;
    if (lastSlice - nowSlice <= windowSize) {
      slots = window.slices;
      if (slots == null) {
        int inlineCount = addToSingleSlot(delta, nowSlice, window);
        if (inlineCount >= 0) {
          return needSum ? inlineCount : 0L;
        }
        if (inlineCount == INFLATE) {
          slots = inflate(window);
          addToSlot(window, slots, delta, nowSlice);
        }
      } else {
        addToSlot(window, slots, delta, nowSlice);
      }
    }

    if (!needSum) {
      return 0L;
    }
    // A concurrent writer may have advanced the window while this add was in flight. Summing to the
    // later slice keeps the returned sum current; an add that lost its slot to a newer rotation is
    // simply not part of it. An eviction that won the race leaves no window this sum may claim.
    long latest = window.lastSlice;
    if (latest == KeyWindow.EVICTED) {
      return 0L;
    }
    return slots != null ? sumRange(slots, latest, windowSize + 1) : sumWindow(window, latest, windowSize + 1);
  }

  /**
   * Adds {@code delta} to a window that may still hold every count in one slice.
   *
   * <p>One CAS decides both the slice and the count, so the two can never disagree. The outcomes are
   * the add itself, an expansion (the new write belongs to another live slice), a drop (the caller's
   * slice is older than the window, so its count would be unreachable), and the saturated count.
   *
   * <p>A slot tagged with a later slice is either a concurrent write that already advanced the
   * window — the acquire fence makes its 64-bit {@code lastSlice} advance visible — or the
   * {@code 2^31}-slice alias of a window long dead. The 64-bit last write tells the two apart: a
   * newer write inside the window means two live slices, a write the window has already left behind
   * means this add is unreachable, and otherwise the tag is an alias and the slot is reusable.
   *
   * @param delta    the positive count to add
   * @param nowSlice the caller's absolute slice number
   * @param window   the key's single-slice window
   * @return the count after the add, or {@link #INFLATE} / {@link #DROPPED}
   */
  private int addToSingleSlot(int delta, long nowSlice, KeyWindow window) {
    long current = (long) SINGLE_SLOT.getOpaque(window);
    for (;;) {
      if (current == KeyWindow.INFLATED) {
        return INFLATE;
      }
      int ahead = tag(current) - (int) nowSlice;
      long next;
      if (ahead == 0) {
        int base = count(current);
        if (base == Integer.MAX_VALUE) {
          // Saturated: the packed word would be identical, and the CAS would only make every adder
          // contend for the same cache line to write it back.
          return Integer.MAX_VALUE;
        }

        next = pack(nowSlice, saturatingAdd(base, delta));
      } else if (ahead < -windowSize) {
        // The resident slice slid out of the window: replace it instead of allocating a ring.
        next = pack(nowSlice, delta);
      } else if (ahead > 0) {
        VarHandle.acquireFence();
        long latest = window.lastSlice;
        if (latest == KeyWindow.EVICTED || latest - nowSlice > windowSize) {
          // This write's slice is already older than the window the newer one opened; expanding here
          // would allocate a ring only for the add to be dropped by its tag.
          return DROPPED;
        }
        if (latest > nowSlice) {
          return INFLATE;
        }

        next = pack(nowSlice, delta);
      } else {
        return INFLATE;
      }

      long witness = (long) SINGLE_SLOT.compareAndExchange(window, current, next);
      if (witness == current) {
        return count(next);
      }
      current = witness;
    }
  }

  /**
   * Expands a single-slice window into its ring, migrating the inline count.
   *
   * <p>The freeze ({@code getAndSet(INFLATED)}) is the linearization point: an adder that wins its
   * CAS before it is part of the migrated count, and an adder that arrives afterwards observes the
   * sentinel and writes into the published ring, so no count is lost and none is counted twice. The
   * array is fully built, including the migrated slot, before the volatile publication, so a reader
   * that sees a non-null {@code slices} sees a complete ring. The monitor is entered at most once per
   * window and no map operation runs inside it.
   *
   * <p>The frozen word is written through unchanged: it is already the packed slot, tag and count
   * together, and the ring slot is chosen by that tag. Resolving the tag against the caller's slice
   * first — and dropping the word when the two disagree — loses the count whenever a concurrent
   * writer re-tagged the slot after the caller decided to expand: that newer tag is then the newest
   * traffic, and the window reading the ring must see it. No stale tag can be summed, because the
   * ring is private until the publication below and every later read matches the tag it expects.
   *
   * <p>A section that finds the array absent always finds a live word: the only writer of the
   * {@code INFLATED} sentinel publishes the array under this same monitor, so the frozen value can
   * never be the sentinel here.
   *
   * @param window the window to expand
   * @return the published ring
   */
  long[] inflate(KeyWindow window) {
    long[] slots = window.slices;
    if (slots != null) {
      return slots;
    }

    synchronized (window) {
      slots = window.slices;
      if (slots != null) {
        return slots;
      }

      slots = new long[windowSize << 1];
      long frozen = (long) SINGLE_SLOT.getAndSet(window, KeyWindow.INFLATED);
      slots[tag(frozen) & lengthMask] = frozen;
      window.slices = slots;
      return slots;
    }
  }

  /**
   * The sum of one window from whichever representation the window holds: the ring when it has one,
   * the single slot while that slot still lies inside the range, otherwise zero.
   *
   * <p>The single-slot branch checks whether the 32-bit unsigned distance from {@code tag(slot)} to
   * {@code endSlice} is strictly less than {@code slotCount}, matching the exact closed slice
   * interval {@code [endSlice - slotCount + 1, endSlice]} that {@link #sumRange} walks.
   *
   * @param window    the key's window
   * @param endSlice  the newest absolute slice of the range
   * @param slotCount the number of slices in the range, at most {@code 2 * windowSize}
   * @return the range's sum
   */
  private long sumWindow(KeyWindow window, long endSlice, int slotCount) {
    long[] slots = window.slices;
    if (slots == null) {
      long slot = window.singleSlot;
      if (slot != KeyWindow.INFLATED) {
        return Integer.compareUnsigned((int) endSlice - tag(slot), slotCount) < 0 ? count(slot) : 0L;
      }
      slots = inflate(window);
    }
    return sumRange(slots, endSlice, slotCount);
  }

  /**
   * Installs a window whose single slot is {@code initialDelta}, or advances the window a concurrent
   * admission published first.
   *
   * <p>The admission gate runs before the mapping is touched, because the sampling pass an at-cap
   * admission triggers removes a different key and must not run inside a mapping replacement. The
   * order stays reclaimer → slice CAS → bin lock, with no object monitor. A fresh window is
   * installed already carrying {@code initialDelta}, so the call returns it directly; a live window
   * found by a lost race receives only this caller's own {@code delta}. The two differ for a key
   * whose single-hit gate absorbed an earlier access: that access belongs in the window exactly
   * once, and handing {@code initialDelta} to every concurrent report would replay it per loser.
   * The advance that found the live window is the value handed on instead of a second read of the
   * window's last write.
   *
   * <p>An empty bin takes {@link ConcurrentHashMap#putIfAbsent}'s lock-free CAS path, so the common
   * first touch allocates neither the map's reservation node nor a capturing lambda, and neither
   * building nor advancing a window ever holds the bin lock. A tombstoned mapping is swapped
   * atomically by {@link ConcurrentHashMap#replace}; once it is gone, the next {@code putIfAbsent}
   * retries as a plain creation.
   *
   * <p>Only a promotion candidate ({@code needSum}) pays the tracked-key admission sample. An
   * already-hot report has a registry seat and must be recorded even at the cap, or the cool-down
   * reads zero for a key that is still being served.
   *
   * @param initialDelta the count a freshly created window starts with, which includes an access the
   *                     single-hit gate already absorbed
   * @param delta    the count this call adds to a window another thread published first
   * @param key      the key being admitted
   * @param nowSlice the caller's absolute slice number
   * @param needSum  whether to return the sliding-window sum
   * @return the sliding-window sum, or {@code 0} when the cap refused the admission or
   *         {@code needSum} is {@code false}
   */
  private long admitAndRecord(int initialDelta, int delta, String key, long nowSlice, boolean needSum) {
    // An already-hot report carries its own seat: its window feeds the LOW_QPS cool-down, and a
    // refused window reads as silence and cools a key that is still being served. The hot set is
    // capped by the registry's seats, so admitting these windows cannot grow the table without
    // bound; only a promotion candidate pays the tracked-key sample.
    if (needSum && !reclaimer.tryAdmit(key, nowSlice, sampledEvictor)) {
      // A sampled tombstone is already gone, so the replacement is a new admission: it passes the
      // same soft-cap sample and saturation gate as a first touch.
      return 0L;
    }

    KeyWindow fresh = new KeyWindow(nowSlice, initialDelta);
    for (;;) {
      KeyWindow existing = windows.putIfAbsent(key, fresh);
      if (existing == null) {
        // The fresh window was installed with `initialDelta` in its single slot; linearizable at
        // publication.
        return needSum ? initialDelta : 0L;
      }

      long lastSlice = advance(existing, nowSlice);
      if (lastSlice != KeyWindow.EVICTED) {
        return addToExisting(delta, nowSlice, lastSlice, needSum, existing);
      }

      if (windows.replace(key, existing, fresh)) {
        // The evictor tombstoned this mapping and is about to remove it; installing the fresh window
        // keeps the key live.
        return needSum ? initialDelta : 0L;
      }
    }
  }

  /**
   * Adds {@code delta} to the slot for {@code addSlice}. The tag and the count change together, so
   * a slot left by a previous rotation is replaced from zero rather than accumulated onto; a
   * {@code getAndAdd} plus MAX repair is not atomic, and a concurrent adder could observe a wrapped
   * negative count before the repair lands. A slot already owned by a newer rotation is left
   * untouched: the add is outside every readable range, while replacing the newer word would erase
   * a write the current window still sums.
   *
   * <p>A positive signed tag difference also matches a tag written between {@code 2^31} and
   * {@code 2^32} slices ago, so the cold path confirms it against the window's 64-bit last write: a
   * newer rotation is at least {@code 2 * windowSize} slices ahead and its writer advanced
   * {@code lastSlice} before the slot CAS, while a last write still within {@code windowSize} of
   * the add proves no newer rotation can have reused the slot. The acquire fence makes the newer
   * writer's {@code lastSlice} advance visible to the slot read that observed the new tag.
   *
   * @param window   the key's window, the source of the 64-bit last write
   * @param slots    the window's published ring
   * @param delta    the positive count to add
   * @param addSlice the absolute slice of this add
   */
  void addToSlot(KeyWindow window, long[] slots, int delta, long addSlice) {
    int index = (int) addSlice & lengthMask;
    long current = (long) SLICES.getOpaque(slots, index);
    for (;;) {
      int base = 0;
      // An all-zero word is an unwritten slot, not a slice-0 write: without this branch a negative
      // add slice would make the empty tag look like a newer rotation.
      if (current != 0L) {
        int ahead = tag(current) - (int) addSlice;
        if (ahead == 0) {
          base = count(current);
          if (base == Integer.MAX_VALUE) {
            // The slice is already saturated: the packed word would be identical, and the CAS would
            // only make every consumer contend for the same cache line to write it back.
            return;
          }
        } else if (ahead > 0) {
          VarHandle.acquireFence();
          long latest = window.lastSlice;
          if (latest == KeyWindow.EVICTED || latest - addSlice > windowSize) {
            return;
          }
        }
      }
      int next = saturatingAdd(base, delta);
      long witness = (long) SLICES.compareAndExchange(slots, index, current, pack(addSlice, next));
      if (witness == current) {
        return;
      }

      current = witness;
    }
  }

  private static int saturatingAdd(int base, int delta) {
    return base >= Integer.MAX_VALUE - delta ? Integer.MAX_VALUE : base + delta;
  }

  /** @return the slice tag stored in a packed slot */
  private static int tag(long packed) {
    return (int) (packed >>> 32);
  }

  /** @return the saturating count stored in a packed slot */
  static int count(long packed) {
    return (int) packed;
  }

  /**
   * Packs one slot. The tag is the absolute slice's low 32 bits; the count occupies the low word so
   * a stale write can be recognized without a parallel array.
   */
  static long pack(long slice, int count) {
    return ((long) (int) slice << 32) | (count & 0xffff_ffffL);
  }

  /**
   * The reclaimer's per-candidate test: reclaim the sampled window when this pass is the one that
   * tombstoned it. The tombstone CAS is authoritative, so a concurrent periodic sweep makes this
   * call return {@code false}; the reclaimer counts only the verdicts this pass owns.
   *
   * @param entry    the sampled entry
   * @param nowSlice the pass's absolute slice number
   * @return {@code true} when this call tombstoned and removed the entry
   */
  private boolean evictSampledIfStale(Map.Entry<String, KeyWindow> entry, long nowSlice) {
    return removeIfStale(entry.getKey(), nowSlice, windowSize, entry.getValue());
  }

  /**
   * Advances a live resident window to the caller's slice with one CAS loop. No map mutation happens,
   * so a slice roll-over costs one CAS and no bin lock. A tombstone seen before or by the CAS ends
   * the call: the entry has been removed and must not be revived. A concurrent writer that
   * already advanced the window past {@code nowSlice} leaves the later value in place, so this add
   * keeps the slice it observed and the window keeps the newest write.
   *
   * @param window   the sampled live window
   * @param nowSlice the caller's absolute slice number
   * @return the window's last-write slice after the call, or {@link KeyWindow#EVICTED} when the
   *         evictor tombstoned the entry
   */
  private static long advance(KeyWindow window, long nowSlice) {
    long lastSlice = window.lastSlice;
    while (lastSlice != KeyWindow.EVICTED && lastSlice < nowSlice) {
      long witness = (long) LAST_SLICE.compareAndExchange(window, lastSlice, nowSlice);
      if (witness == lastSlice) {
        return nowSlice;
      }
      lastSlice = witness;
    }
    return lastSlice;
  }

  /**
   * Tombstones one sampled victim with a CAS from the last observed slice and removes the mapping
   * with an identity-matched remove after the CAS. The idle boundary is the same slice boundary
   * {@link #windowSum(String)} uses, so a capacity reclaim can never remove a guard slice a reader
   * still covers. Only the CAS winner reports {@code true}; the tombstone is absorbing, so the
   * mapping is removed at most once even when the periodic sweep and a capacity sample race.
   *
   * @param key        the candidate key
   * @param nowSlice   current absolute slice number
   * @param idleSlices the idle bound in slices
   * @param window     the candidate window
   * @return {@code true} only when this call tombstoned a live window and removed its mapping
   */
  private boolean removeIfStale(String key, long nowSlice, long idleSlices, KeyWindow window) {
    long lastSlice = window.lastSlice;
    while (lastSlice != KeyWindow.EVICTED && nowSlice - lastSlice > idleSlices) {
      long witness = (long) LAST_SLICE.compareAndExchange(window, lastSlice, KeyWindow.EVICTED);
      if (witness == lastSlice) {
        windows.remove(key, window);
        return true;
      }
      lastSlice = witness;
    }
    return false;
  }

  /**
   * Consume the "an admission at the cap found nothing idle" signal, so the periodic scan can run
   * once with the window-aligned idle boundary and a key is locked out for at most one sweep.
   *
   * @return {@code true} if relief was requested since the previous call
   */
  public boolean consumeReliefRequest() {
    return reclaimer.consumeReliefRequest();
  }

  /**
   * Sums the slots for the absolute slices {@code [endSlice - slotCount + 1, endSlice]}. A slot is
   * included only when its tag equals the slice it would represent, so a late write from a previous
   * rotation is ignored rather than re-attributed. The walk is split at the ring's end into at most
   * two forward runs, which keeps ascending indexes for the hardware prefetcher and lets the JIT
   * prove both indexes inside the array.
   *
   * @param slices    the doubled ring
   * @param endSlice  the newest absolute slice in the range
   * @param slotCount the number of slices in the range, at least one and at most {@code slices.length}
   * @return the range's sum
   */
  static long sumRange(long[] slices, long endSlice, int slotCount) {
    long sum = 0L;
    int capacity = slices.length;
    int sliceTag = (int) (endSlice - slotCount + 1L);
    int start = sliceTag & (capacity - 1);
    int firstRun = Math.min(slotCount, capacity - start);
    for (int i = start, end = start + firstRun; i < end; i++, sliceTag++) {
      long packed = (long) SLICES.getOpaque(slices, i);
      if (tag(packed) == sliceTag) {
        sum += count(packed);
      }
    }

    int remaining = slotCount - firstRun;
    for (int i = 0; i < remaining; i++, sliceTag++) {
      long packed = (long) SLICES.getOpaque(slices, i);
      if (tag(packed) == sliceTag) {
        sum += count(packed);
      }
    }
    return sum;
  }

  /**
   * Read-only window sum for the given key.
   *
   * @param key the cache key
   * @return the sliding-window sum at the current time, or {@code 0}
   */
  public long windowSum(String key) {
    // Sample the clock before reading the window's slice. A write that lands after this sample
    // pushes lastSlice past nowSlice, so the full range ends at that newer write instead of being
    // mistaken for a window of silence; the reverse order could pair an old slice with a new clock
    // reading and return zero for a key that is still receiving traffic.
    return windowSumAt(key, TimeSource.monotonicMillis());
  }

  /**
   * Read-only window sum taken at a caller-supplied monotonic instant. The cool-down path already
   * holds the evaluation instant, so it reads the window without a second clock sample that could
   * land in the next slice.
   *
   * @param key   the cache key
   * @param nowMs the monotonic instant the sum is taken at
   * @return the sliding-window sum at {@code nowMs}, or {@code 0}
   */
  public long windowSumAt(String key, long nowMs) {
    return windowSumAtSlice(key, sliceIndex(nowMs));
  }

  /**
   * The read-only sum behind {@link #windowSum(String)} and {@link #windowSumAt(String, long)}: the
   * last-write-anchored range, taken at the caller's slice without re-sampling the clock.
   *
   * <p>A window that has not expanded contributes its single slot while that slot's slice is still
   * inside the range, and {@code 0} once the silence grew past it.
   *
   * @param key      the cache key
   * @param nowSlice the absolute slice the sum is taken at
   * @return the sliding-window sum at {@code nowSlice}, or {@code 0}
   */
  private long windowSumAtSlice(String key, long nowSlice) {
    KeyWindow window = windows.get(key);
    if (window == null) {
      return 0L;
    }

    long lastSlice = window.lastSlice;
    if (lastSlice == KeyWindow.EVICTED) {
      // The evictor tombstoned the entry before removing the mapping; a reader that raced the
      // removal must not sum a buffer the entry no longer owns.
      return 0L;
    }

    long elapsedSlices = nowSlice - lastSlice;
    if (elapsedSlices > windowSize) {
      return 0L;
    }

    // Slices after the last write are known empty, so the walk starts there rather than at the
    // current slice: the covered range is [nowSlice - windowSize, lastSlice], and its guard slot
    // drops out one slice at a time as the silence grows.
    long silenceSlices = Math.max(0L, elapsedSlices);
    return sumWindow(window, lastSlice, (int) (windowSize + 1 - silenceSlices));
  }

  /**
   * The absolute slice a monotonic timestamp belongs to. {@code floorDiv}, not {@code /}: a negative
   * monotonic axis must not put instants on opposite sides of the epoch into the same slice. A
   * power-of-two slice length takes the equivalent arithmetic right shift, which floors the same way
   * for every sign.
   *
   * @param timestampMillis monotonic milliseconds
   * @return the absolute slice number
   */
  public long sliceIndex(long timestampMillis) {
    return sliceShift >= 0 ? timestampMillis >> sliceShift : Math.floorDiv(timestampMillis, timeMillisPerSlice);
  }

  /**
   * Evicts every window outside the slice-aligned "contributes zero" boundary, the predicate a
   * capacity reclaim and a concurrent read share.
   */
  public void evictIdle() {
    evict(windowSize);
  }

  /**
   * Evicts stale tracking entries for keys idle longer than the given timeout.
   *
   * <p>The retention bound is the caller's explicit memory bound, independent of the summation
   * range. The pass visits every entry; each candidate is tombstoned by a CAS and removed with an
   * identity-matched map removal. A concurrent {@link #addCountAtSlice} that advances the slice
   * first makes the CAS miss, so an idle scan cannot reclaim a mapping a live add just refreshed.
   *
   * <p>The duration is quantized to whole slices once per scan (at most one slice of error) and
   * floored at one slice: the slice a fast-path writer may still be adding to must never be
   * reclaimed as idle.
   *
   * @param staleAfterMs maximum idle time in milliseconds before a key is considered stale and
   *                     evicted, at least one slice in effect
   */
  public void evictStale(long staleAfterMs) {
    evict(Math.max(1L, staleAfterMs / timeMillisPerSlice));
  }

  /**
   * Evicts every window outside the given slice-aligned idle bound. The walk is weakly consistent
   * and takes no sampler lock; each candidate is tombstoned by its own CAS, so a concurrent add
   * that refreshed the slice first keeps its window.
   */
  private void evict(long staleSlices) {
    long nowSlice = sliceIndex(TimeSource.monotonicMillis());

    // forEach walks the table's own traverser: an entry iterator would allocate one MapEntry per
    // entry, which at the default one-million cap is tens of megabytes of young garbage per sweep.
    // The walk is weakly consistent and removes entries through the map, which the tombstone CAS
    // below still guards against a concurrent add refreshing the slice.
    try {
      windows.forEach((key, window) -> removeIfStale(key, nowSlice, staleSlices, window));
    } finally {
      // Drop the hand after the walk, not before: a sample that starts during the sweep can
      // otherwise park a fresh iterator on a table sized for the burst the sweep just drained.
      reclaimer.releaseHand();
    }
  }

  /**
   * @return the number of tracked keys, including entries not yet evicted after going idle
   */
  public int activeWindows() {
    return windows.size();
  }
}
