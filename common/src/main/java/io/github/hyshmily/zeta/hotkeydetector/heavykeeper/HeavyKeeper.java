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
package io.github.hyshmily.zeta.hotkeydetector.heavykeeper;

import io.github.hyshmily.zeta.util.Hashes;
import io.github.hyshmily.zeta.util.Internal;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.*;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.util.Assert;

/**
 * HeavyKeeper — a Count-Min Sketch variant for approximate Top-K tracking of frequently accessed
 * keys.
 *
 * <p>Each key hashes into one bucket per row. A matching fingerprint increments the bucket; a
 * collision is resolved by probabilistic occupant decay with per-unit probability
 * {@code decay^count}, exponentially protecting hot keys from cold churn. A per-slot ring of
 * {@link #windowCount} windows rotates on every {@link #fading()} call so estimates reflect the most
 * recent {@code windowCount * decayInterval}.
 *
 * <p><b>Key hash.</b> The sketch hashes the full key with {@link Hashes#mix64(String)}, using its
 * low half for row-independent bucket indexing and its high half as the slot fingerprint
 * (design decisions: sketch).
 *
 * <p><b>Thread safety.</b> Striped monitors guard compound sketch slot updates; each monitor owns
 * one contiguous block of slots, so neighbouring slots never sit under two different locks on the
 * same cache line. Member counts use lock-free {@link VarHandle} max-raises, and
 * {@link #admissionLock} serializes Top-K admission, eviction, and membership decay. Sketch
 * stripes and {@link #admissionLock} are never held simultaneously, preventing lock-order
 * inversion.
 *
 * @see <a href="https://github.com/Hyshmily/Zeta/blob/master/docs/design-decisions.md">design decisions: sketch</a>
 */
@Slf4j
@Internal
public class HeavyKeeper implements TopK {

  /**
   * Acquire/release {@link VarHandle} over {@link #table} words. Writers publish the slot
   * fingerprint last (after window and running-sum updates); lock-free {@link #probeSketch}
   * reads the fingerprint before and after the sum as a seqlock.
   */
  private static final VarHandle SLOT = MethodHandles.arrayElementVarHandle(int[].class);

  /** CAS {@link VarHandle} over {@link Node#count}. */
  private static final VarHandle MEMBER_COUNT;

  /** Slot word offset of the running window sum relative to a slot base. */
  private static final int SLOT_SUM_OFFSET = 1;

  /** Slot word offset where the per-slot window ring begins relative to a slot base. */
  private static final int SLOT_WINDOWS_OFFSET = 2;

  /** Fixed header words per slot: fingerprint + running sum. */
  private static final int SLOT_HEADER_SIZE = SLOT_WINDOWS_OFFSET;

  /** Number of precomputed {@code decay^count} probabilities for the common small-count path. */
  private static final int DECAY_TABLE_SIZE = 256;

  /** Probabilities below this cutoff are treated as zero (expected decrement < 1 for any int). */
  private static final double MIN_DECAY_PROBABILITY = 1e-12d;

  /** Power-of-two warning rate limit for dropped {@link #expelledQueue} offers. */
  private static final int EXPELLED_LOG_INTERVAL = 1024;

  /** Minimum deadband in {@link #raiseCount} to avoid locked CAS traffic on every hot hit. */
  private static final int RAISE_DEADBAND_FLOOR = 16;

  /** Tombstone written into {@link Node#count} when a member leaves {@link #members}. */
  private static final int DETACHED = -1;

  /** Golden-ratio 64-bit mixing constant that separates the row hashes of one key. */
  private static final long ROW_MIX_CONSTANT_64 = 0x9e3779b97f4a7c15L;

  /** Scan-and-evict attempts per admission before the newcomer waits for the next tide. */
  private static final int ADMIT_ATTEMPTS = 2;

  /** Maximum sketch width that can be rounded up to a power of two without int overflow. */
  private static final int MAX_AUTO_ALIGN_WIDTH = 1 << 30;

  /** Maximum supported per-slot window ring depth. */
  private static final int MAX_WINDOW_COUNT = 1 << 20;

  /** Lower and upper bounds on the number of striped sketch monitors. */
  private static final int MIN_LOCK_STRIPES = 64;
  private static final int MAX_LOCK_STRIPES = 2048;

  /** Thresholds governing direct vs. normal vs. Poisson sampling in {@link #sampleBinomial}. */
  private static final long BINOMIAL_DIRECT_LIMIT = 64L;

  private static final double BINOMIAL_NORMAL_VARIANCE_THRESHOLD = 5.0d;

  static {
    try {
      MEMBER_COUNT = MethodHandles.privateLookupIn(Node.class, MethodHandles.lookup()).findVarHandle(
        Node.class,
        "count",
        int.class
      );
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final int k;
  private final int width;
  private final int depth;
  private final int widthMask;
  private final int totalSlots;
  private final int slotStride;
  private final int windowMask;
  private final int windowCount;
  private final double decayBase;
  private final int expelBelowCount;
  private final boolean widthIsPow2;
  private final double[] decayPowers;
  private final Supplier<RandomGenerator> randomSupplier;

  /** Flattened per-slot state: {@code [fingerprint, slotSum, w0..w(windowCount-1)]}. */
  private final int[] table;

  /**
   * Striped monitors serializing compound updates to sketch slots. A monitor owns the contiguous
   * slot block {@code [stripe << stripeShift, (stripe + 1) << stripeShift)}, so a block's slots
   * never share a cache line with another stripe's.
   */
  private final Object[] lockStripes;

  /** Log2 of the number of consecutive slots one monitor owns; {@code 0} means one slot each. */
  private final int stripeShift;

  /** Authoritative Top-K membership map (size bounded by {@link #k} under {@link #admissionLock}). */
  private final ConcurrentHashMap<String, Node> members;

  /** Non-fair lock guarding compound admission, eviction, and decay sweeps on {@link #members}. */
  private final ReentrantLock admissionLock;

  /** Bounded queue receiving evicted or decay-dropped {@link Item} entries. */
  private final BlockingQueue<Item> expelledQueue;

  /** Decayed running total of recorded increments, exposed by {@link #total()}. */
  private final LongAdder total = new LongAdder();

  /** Cumulative failed {@link #expelledQueue} offers across eviction and decay sites. */
  private final AtomicLong expelledLogCounter = new AtomicLong();

  /** Optional non-blocking observer notified outside {@link #admissionLock} on new admissions. */
  private volatile @Nullable Consumer<String> admissionListener;

  /** O(1) lower-bound fast-reject threshold, zero while the Top-K set is not full. */
  private volatile long minMemberCount;

  /** Currently active window ring index, advanced once per {@link #fading()} cycle. */
  private volatile int activeWindow;

  /**
   * Constructs a {@link HeavyKeeper} sketch with full geometry and decay configuration.
   *
   * @param k                     maximum number of hot keys tracked
   * @param width                 sketch width (buckets per row)
   * @param depth                 sketch depth (number of rows / hash functions)
   * @param decay                 collision-decay base in {@code [0.0, 1.0]}
   * @param minCount              minimum sketch estimate required for Top-K admission; the
   *                              admission and decay gates use {@code max(1, minCount)}
   * @param expelledQueueCapacity capacity of the bounded queue receiving expelled items
   * @param windowCount           time windows per slot (at least 2; rounded up to a power of two)
   * @param autoAlignWidth        {@code true} to round {@code width} up to a power of two for
   *                              bitmask indexing
   * @throws IllegalArgumentException if the sketch geometry overflows or the auto-aligned width
   *                                  exceeds {@link #MAX_AUTO_ALIGN_WIDTH}
   */
  public HeavyKeeper(
    int k,
    int width,
    int depth,
    double decay,
    int minCount,
    int expelledQueueCapacity,
    int windowCount,
    boolean autoAlignWidth
  ) {
    this(
      k,
      width,
      depth,
      decay,
      minCount,
      expelledQueueCapacity,
      windowCount,
      autoAlignWidth,
      ThreadLocalRandom::current
    );
  }

  /**
   * Constructs a {@link HeavyKeeper} with an injectable random source for deterministic decay sampling.
   *
   * @param k                     maximum number of hot keys tracked
   * @param width                 sketch width (buckets per row)
   * @param depth                 sketch depth (number of rows / hash functions)
   * @param decay                 collision-decay base in {@code [0.0, 1.0]}
   * @param minCount              minimum sketch estimate required for Top-K admission
   * @param expelledQueueCapacity capacity of the bounded queue receiving expelled items
   * @param windowCount           time windows per slot (at least 2; rounded up to a power of two)
   * @param autoAlignWidth        {@code true} to round {@code width} up to a power of two
   * @param randomSupplier        supplier of PRNG sources for decay sampling
   */
  public HeavyKeeper(
    int k,
    int width,
    int depth,
    double decay,
    int minCount,
    int expelledQueueCapacity,
    int windowCount,
    boolean autoAlignWidth,
    Supplier<RandomGenerator> randomSupplier
  ) {
    if (autoAlignWidth && !isPowerOfTwo(width)) {
      Assert.isTrue(
        width <= MAX_AUTO_ALIGN_WIDTH,
        "width must be <= 1073741824 when autoAlignWidth is enabled, but got: " + width
      );
      int original = width;
      width = nextPowerOfTwo(width);
      log.info("Auto-aligned width from {} to {} to enable bitmask optimization", original, width);
    }

    Assert.isTrue(windowCount <= MAX_WINDOW_COUNT, "windowCount must be <= 1048576, but got: " + windowCount);
    if (!isPowerOfTwo(windowCount)) {
      int original = windowCount;
      windowCount = nextPowerOfTwo(windowCount);
      log.info("Auto-aligned windowCount from {} to {} to enable bitmask optimization", original, windowCount);
    }

    int computedSlots;
    int tableLength;
    try {
      computedSlots = Math.multiplyExact(depth, width);
      tableLength = Math.multiplyExact(computedSlots, SLOT_HEADER_SIZE + windowCount);
    } catch (ArithmeticException e) {
      throw new IllegalArgumentException(
        "sketch geometry too large: depth=" + depth + ", width=" + width + ", windowCount=" + windowCount,
        e
      );
    }

    this.k = k;
    this.width = width;
    this.depth = depth;
    this.expelBelowCount = Math.max(1, minCount);
    this.windowCount = windowCount;
    this.windowMask = windowCount - 1;
    this.slotStride = SLOT_HEADER_SIZE + windowCount;
    this.totalSlots = computedSlots;
    this.widthIsPow2 = isPowerOfTwo(width);
    this.widthMask = width - 1;
    if (!widthIsPow2) {
      log.warn(
        "Width {} is not a power of two; bucket index will use the FastRange mapping " +
          "(RocksDB fastrange.h). Recommended: use a power of two for bitmask performance.",
        width
      );
    }

    this.decayBase = decay;
    this.decayPowers = buildDecayPowers(decay);
    this.randomSupplier = Objects.requireNonNull(randomSupplier, "randomSupplier");
    this.table = new int[tableLength];
    // Contiguous slot blocks, one monitor each: a monitor's slots cover whole cache lines, so two
    // threads writing neighbouring slots never ping-pong one line under two different locks, and a
    // full sweep of the table walks it once in address order. One block per ~16 slots, clamped to
    // the configured stripe bounds; shift 0 (one slot per monitor) only for the smallest sketches.
    int targetStripes = Math.min(
      computedSlots,
      Math.min(MAX_LOCK_STRIPES, Math.max(MIN_LOCK_STRIPES, computedSlots >> 4))
    );
    int slotsPerStripe = (computedSlots - 1) / targetStripes;
    this.stripeShift = Integer.SIZE - Integer.numberOfLeadingZeros(slotsPerStripe);
    this.lockStripes = createLockStripes(((computedSlots - 1) >>> stripeShift) + 1);
    this.admissionLock = new ReentrantLock();
    this.members = new ConcurrentHashMap<>(k);
    this.expelledQueue = new ArrayBlockingQueue<>(expelledQueueCapacity);
  }

  /**
   * Records {@code delta} accesses for {@code key} and returns the Top-K membership decision.
   * Non-positive increments are ignored and return {@link AddResult#cold()}.
   *
   * @param key   the non-null key to record
   * @param delta the access count to add
   * @return the {@link AddResult} describing hot-key status and any evicted key
   */
  @Override
  public AddResult addDirect(String key, long delta) {
    if (delta <= 0L) {
      return AddResult.cold();
    }
    long increment = saturateIncrement(delta);
    total.add(increment);
    return addOne(key, increment, true);
  }

  /**
   * Ingests a batch of key counts without allocating per-key result lists, folding the batch sum
   * into a single {@link #total} update. Null keys and non-positive deltas are skipped.
   *
   * @param keyCounts map from key to positive access count, or {@code null}
   */
  @Override
  public void ingestBatch(@Nullable Map<String, Long> keyCounts) {
    if (keyCounts == null) {
      return;
    }
    long batchTotal = 0L;
    for (Map.Entry<String, Long> entry : keyCounts.entrySet()) {
      String key = entry.getKey();
      Long delta = entry.getValue();
      if (key == null || delta == null || delta <= 0L) {
        continue;
      }
      long increment = saturateIncrement(delta);
      batchTotal += increment;
      addOne(key, increment, false);
    }
    if (batchTotal > 0L) {
      total.add(batchTotal);
    }
  }

  /**
   * Ingests a batch already in flat structure-of-arrays form, without boxing or a per-key lookup
   * in a hash table. Null keys and non-positive deltas are skipped; the batch sum is folded into
   * one {@link #total} update.
   *
   * <p>The arrays belong to the caller's snapshot and are never {@code null}; an empty batch is a
   * no-op.
   *
   * @param keys   the batch's keys, valid over {@code [0, size)}
   * @param counts the parallel counts, valid over {@code [0, size)}
   * @param size   the number of valid entries
   */
  @Override
  public void ingestBatch(String[] keys, long[] counts, int size) {
    long batchTotal = 0L;
    for (int i = 0; i < size; i++) {
      String key = keys[i];
      long delta = counts[i];
      if (key == null || delta <= 0L) {
        continue;
      }
      long increment = saturateIncrement(delta);
      batchTotal += increment;
      addOne(key, increment, false);
    }
    if (batchTotal > 0L) {
      total.add(batchTotal);
    }
  }

  /**
   * Registers or detaches the observer invoked outside {@link #admissionLock} whenever a key newly
   * enters the Top-K set. The listener must be fast and non-blocking.
   *
   * @param listener the admission listener, or {@code null} to detach
   */
  @Override
  public void setAdmissionListener(@Nullable Consumer<String> listener) {
    this.admissionListener = listener;
  }

  /**
   * Returns all tracked Top-K items sorted by count descending, with ties broken by key ascending.
   *
   * @return sorted list of up to {@link #k} {@link Item} entries
   */
  @Override
  public List<Item> list() {
    return listTopN(k);
  }

  /**
   * Returns up to {@code limit} Top-K items sorted by count descending (ties by key ascending).
   *
   * @param limit maximum number of entries to return; must be non-negative
   * @return detached list of at most {@code limit} {@link Item} entries
   * @throws IllegalArgumentException if {@code limit} is negative
   */
  @Override
  public List<Item> listTopN(int limit) {
    Assert.isTrue(limit >= 0, "limit must be non-negative, but got: " + limit);
    return limit == 0 ? List.of() : snapshotItemsSorted(limit);
  }

  /**
   * Checks in O(1) time whether {@code key} is currently a member of the Top-K set.
   *
   * @param key the key to check
   * @return {@code true} if {@code key} is currently tracked as hot
   */
  @Override
  public boolean contains(String key) {
    return members.containsKey(key);
  }

  /**
   * Returns the bounded queue receiving evicted and decay-dropped {@link Item} entries.
   *
   * @return the expelled-items {@link BlockingQueue}
   */
  @Override
  public BlockingQueue<Item> expelled() {
    return expelledQueue;
  }

  /**
   * Rotates the sliding window ring: zeroes the expiring window across all sketch slots before
   * publishing it as active, re-synchronizes and prunes Top-K membership under
   * {@link #admissionLock}, and halves {@link #total}.
   */
  @Override
  public synchronized void fading() {
    int nextAw = (activeWindow + 1) & windowMask;
    rotateSketchWindows(nextAw);
    activeWindow = nextAw;
    decayMembership();

    long decrement = total.sum();
    if (decrement > 0L) {
      // Difference-decrement instead of sumThenReset: a sumThenReset would wipe concurrent adds
      // that landed between the two steps and briefly publish zero.
      total.add(-(decrement - (decrement >> 1)));
    }
  }

  /**
   * Returns the approximate number of keys currently in the Top-K set (at most {@link #k}).
   *
   * @return current membership size
   */
  @Override
  public int estimatedSize() {
    return members.size();
  }

  /**
   * Returns the decayed running total of recorded increments.
   *
   * @return decayed total count
   */
  @Override
  public long total() {
    return total.sum();
  }

  /**
   * Captures a consistent snapshot of {@link #members}, sorts by count descending and key
   * ascending, and truncates to at most {@code limit} entries.
   *
   * <p>A node below {@link #expelBelowCount} or carrying the {@link #DETACHED} tombstone is
   * skipped: it has already lost its standing in the sketch (taken over, or decayed under the
   * admission floor) and only waits for the next sweep to leave the map, so publishing it would
   * report a key the Top-K no longer holds.
   *
   * @param limit maximum number of entries to return
   * @return sorted, detached list of {@link Item} entries
   */
  List<Item> snapshotItemsSorted(int limit) {
    if (members.isEmpty()) {
      return List.of();
    }
    List<Item> snapshot = new ArrayList<>(members.size());
    for (Node node : members.values()) {
      int count = node.count;
      if (count >= expelBelowCount) {
        snapshot.add(new Item(node.key, count));
      }
    }
    snapshot.sort((a, b) -> {
      int cmp = Long.compare(b.count(), a.count());
      return cmp != 0 ? cmp : a.key().compareTo(b.key());
    });
    if (snapshot.size() > limit) {
      snapshot.subList(limit, snapshot.size()).clear();
    }
    return snapshot;
  }

  /**
   * Updates the sketch for a single validated key/increment pair and executes Top-K admission.
   *
   * @param key   the non-null key
   * @param delta the positive, {@code int}-saturated increment
   * @param needResult {@code false} to skip the {@link AddResult} allocation on a batch ingest
   * @return the membership {@link AddResult}
   */
  private AddResult addOne(String key, long delta, boolean needResult) {
    Node member = members.get(key);
    long hash64 = member != null ? member.hash64 : Hashes.mix64(key);
    long maxCount = addToSketch(hash64, delta);
    return admit(key, maxCount, hash64, member, needResult);
  }

  /**
   * Applies {@code delta} across all {@link #depth} sketch rows under per-slot striped locks and
   * returns the maximum matching slot sum observed.
   *
   * @param hash64 the key's 64-bit hash
   * @param delta  the positive, {@code int}-saturated increment
   * @return the maximum cross-row slot estimate observed for {@code hash64}
   */
  private long addToSketch(long hash64, long delta) {
    int itemFingerprint = fingerprint(hash64);
    long maxCount = 0L;
    for (int row = 0; row < depth; row++) {
      int index = row * width + bucketIndex(hash64, row);
      int base = index * slotStride;
      synchronized (lockStripes[index >>> stripeShift]) {
        int active = activeWindow;
        long cur = table[base + SLOT_SUM_OFFSET];
        if (cur == 0L) {
          maxCount = updateEmptySlot(base, active, itemFingerprint, delta, maxCount);
        } else if (table[base] == itemFingerprint) {
          maxCount = applyIncrement(base, active, delta, maxCount);
        } else {
          // A colliding batch never takes a slot for free, however large it is: takeover still
          // costs the occupant's full count through the same decay draw, or a burst of cold keys
          // would evict a hot slot on volume alone.
          maxCount = decayCollisionSlot(base, active, itemFingerprint, delta, cur, maxCount);
        }
      }
    }
    return maxCount;
  }

  /**
   * Claims an empty sketch slot: clears any stale fingerprint sentinel first, records {@code delta}
   * into the active window and running sum, and publishes {@code itemFingerprint} last with release
   * semantics.
   *
   * @param base            the slot's starting index in {@link #table}
   * @param active          the active window index
   * @param itemFingerprint the incoming key's fingerprint
   * @param delta           the positive increment
   * @param maxCount        the running cross-row maximum
   * @return the updated cross-row maximum
   */
  private long updateEmptySlot(int base, int active, int itemFingerprint, long delta, long maxCount) {
    SLOT.setVolatile(table, base, 0);
    long next = applyIncrement(base, active, delta, maxCount);
    SLOT.setRelease(table, base, itemFingerprint);
    return next;
  }

  /**
   * Adds {@code delta} (saturated at {@link Integer#MAX_VALUE}) to both the active window word and
   * the slot's running sum.
   *
   * @param base     the slot's starting index in {@link #table}
   * @param active   the active window index
   * @param delta    the positive increment
   * @param maxCount the running cross-row maximum
   * @return the updated cross-row maximum
   */
  private long applyIncrement(int base, int active, long delta, long maxCount) {
    int curSum = table[base + SLOT_SUM_OFFSET];
    int actualDelta = (int) Math.min(delta, (long) Integer.MAX_VALUE - curSum);
    int sum = curSum + actualDelta;
    table[base + SLOT_WINDOWS_OFFSET + active] += actualDelta;
    SLOT.setRelease(table, base + SLOT_SUM_OFFSET, sum);
    return Math.max(maxCount, sum);
  }

  /**
   * Transfers ownership of an occupied slot to {@code itemFingerprint}: detaches the prior owner
   * via sentinel {@code 0}, resets all windows, writes {@code delta} into the active window and
   * sum, and publishes the new fingerprint last.
   *
   * @param base            the slot's starting index in {@link #table}
   * @param active          the active window index
   * @param itemFingerprint the incoming key's fingerprint
   * @param delta           the incoming positive increment
   * @param maxCount        the running cross-row maximum
   * @return the updated cross-row maximum
   */
  private long takeoverSlot(int base, int active, int itemFingerprint, long delta, long maxCount) {
    SLOT.setVolatile(table, base, 0);
    int winBase = base + SLOT_WINDOWS_OFFSET;
    Arrays.fill(table, winBase, winBase + windowCount, 0);
    table[winBase + active] = (int) delta;
    SLOT.setRelease(table, base + SLOT_SUM_OFFSET, (int) delta);
    SLOT.setRelease(table, base, itemFingerprint);
    return Math.max(maxCount, delta);
  }

  /**
   * Resolves a fingerprint collision by sampling probabilistic decay units; takes over the slot if
   * the occupant is fully depleted, otherwise proportionally decrements each window using
   * Bresenham remainder carry while contributing nothing to the colliding caller's estimate.
   *
   * <p>A takeover charges the incoming batch for the count it displaced: the slot restarts at
   * {@code delta - cur} (at least one unit) rather than at {@code delta}, so a batch that merely
   * overwhelmed a colder neighbour cannot re-enter the ranking at its full, unspent size.
   *
   * @param base            the slot's starting index in {@link #table}
   * @param active          the active window index
   * @param itemFingerprint the colliding key's fingerprint
   * @param delta           the colliding positive increment
   * @param cur             the occupant's current positive slot sum
   * @param maxCount        the caller's running cross-row maximum
   * @return the updated cross-row maximum
   */
  private long decayCollisionSlot(int base, int active, int itemFingerprint, long delta, long cur, long maxCount) {
    long decays = collisionDecays(cur, delta);
    if (decays == 0L) {
      return maxCount;
    }
    if (decays >= cur) {
      return takeoverSlot(base, active, itemFingerprint, Math.max(1L, delta - cur), maxCount);
    }

    int winBase = base + SLOT_WINDOWS_OFFSET;
    long totalSubtracted = 0L;
    long carry = 0L;

    for (int w = 0; w < windowCount; w++) {
      int off = winBase + w;
      long windowVal = table[off];
      if (windowVal > 0L) {
        long numerator = windowVal * decays + carry;
        long sub = numerator / cur;
        carry = numerator % cur;
        long newVal = Math.max(0L, windowVal - sub);
        totalSubtracted += windowVal - newVal;
        table[off] = (int) newVal;
      }
    }
    SLOT.setRelease(table, base + SLOT_SUM_OFFSET, (int) Math.max(0L, cur - totalSubtracted));
    return maxCount;
  }

  /**
   * Lock-free seqlock probe returning the maximum running slot sum across rows currently owned by
   * {@code hash64}'s fingerprint, or {@code -1} if every row has been taken over by other keys.
   *
   * @param hash64 the member's captured 64-bit hash
   * @return the current non-negative estimate, or {@code -1} when no row carries the fingerprint
   */
  long probeSketch(long hash64) {
    int itemFingerprint = fingerprint(hash64);
    long max = 0L;
    boolean present = false;
    for (int row = 0; row < depth; row++) {
      int base = (row * width + bucketIndex(hash64, row)) * slotStride;
      if ((int) SLOT.getAcquire(table, base) != itemFingerprint) {
        continue;
      }
      long sum = (int) SLOT.getAcquire(table, base + SLOT_SUM_OFFSET);
      if ((int) SLOT.getAcquire(table, base) != itemFingerprint) {
        continue;
      }
      present = true;
      if (sum > max) {
        max = sum;
      }
    }
    return present ? max : -1L;
  }

  /**
   * Zeroes window {@code windowIndex} across every sketch slot, one owning stripe block at a time,
   * and subtracts the expired contribution from each slot's running sum. The walk is a single
   * ascending pass over {@link #table}: each stripe's slots are adjacent, so the whole sweep stays
   * within a few active cache lines and streams forward in hardware-prefetch order.
   *
   * @param windowIndex the expiring window ring index to clear
   */
  private void rotateSketchWindows(int windowIndex) {
    int blockSize = 1 << stripeShift;
    for (int stripe = 0; stripe < lockStripes.length; stripe++) {
      int start = stripe << stripeShift;
      int end = (int) Math.min((long) totalSlots, (long) start + blockSize);
      synchronized (lockStripes[stripe]) {
        for (int slot = start; slot < end; slot++) {
          int base = slot * slotStride;
          int off = base + SLOT_WINDOWS_OFFSET + windowIndex;
          int oldWindow = table[off];
          if (oldWindow != 0) {
            table[off] = 0;
            int sum = Math.max(0, table[base + SLOT_SUM_OFFSET] - oldWindow);
            SLOT.setRelease(table, base + SLOT_SUM_OFFSET, sum);
          }
        }
      }
    }
  }

  /**
   * Samples the number of occupant units removed by a colliding batch of size {@code delta}
   * against an occupant count {@code cur}, capped at {@code min(delta, cur)}.
   *
   * @param cur   the occupant's current positive count
   * @param delta the colliding batch size
   * @return the number of units to decay in {@code [0, min(delta, cur)]}
   */
  @SuppressWarnings("squid:S2245")
  private long collisionDecays(long cur, long delta) {
    double probability = decayProbability(cur);
    if (probability <= 0.0d) {
      return 0L;
    }
    long decays = probability >= 1.0d ? delta : sampleBinomial(delta, probability, randomSupplier.get());
    return Math.min(decays, Math.min(delta, cur));
  }

  /**
   * Returns the per-unit collision-decay probability {@code decayBase^cur}, using the precomputed
   * lookup table for small counts and clamping negligible probabilities to zero.
   *
   * @param cur the occupant's current slot count
   * @return the decay probability in {@code [0.0, 1.0]}
   */
  private double decayProbability(long cur) {
    if (cur < DECAY_TABLE_SIZE) {
      return decayPowers[(int) cur];
    }
    double probability = Math.pow(decayBase, cur);
    return probability < MIN_DECAY_PROBABILITY ? 0.0d : probability;
  }

  /**
   * Computes the column index for {@code hash64} on {@code row}, using bitmasking when
   * {@link #width} is a power of two and FastRange mapping otherwise. Row 0 uses the hash's low
   * half directly; every other row re-mixes it with a distinct constant, so one key's rows are
   * uncorrelated.
   *
   * @param hash64 the key's 64-bit hash
   * @param row    the zero-based row index
   * @return the bucket column index in {@code [0, width)}
   */
  private int bucketIndex(long hash64, int row) {
    long mixed = row == 0 ? hash64 : Hashes.mix64(hash64 + row * ROW_MIX_CONSTANT_64);
    int hash = (int) mixed;
    return widthIsPow2 ? (hash & widthMask) : (int) (((hash & 0xFFFFFFFFL) * width) >>> 32);
  }

  /**
   * Derives the non-zero 32-bit slot fingerprint from a key hash's high half ({@code 0} is reserved
   * as the slot-transition sentinel). The low half drives the bucket index, so a fingerprint match
   * can only happen between keys the hash actually confused.
   *
   * @param hash64 the key's 64-bit hash
   * @return a non-zero 32-bit fingerprint
   */
  private static int fingerprint(long hash64) {
    int fp = (int) (hash64 >>> 32);
    return fp == 0 ? 1 : fp;
  }

  /** Sentinel result for a batch ingest that discards the outcome but must preserve the admission notification. */
  private static final AddResult ADMITTED_SILENT = new AddResult(null, true, "");

  /**
   * Evaluates Top-K membership for {@code key} given its sketch estimate {@code maxCount}: existing
   * members max-raise lock-free, while new candidates or detached nodes take {@link #admissionLock}.
   *
   * @param key             the candidate key
   * @param maxCount        the current sketch estimate
   * @param hash64          the key's 64-bit hash
   * @param resolvedMember  already looked-up {@link Node}, or {@code null}
   * @param needResult      {@code false} for a batch ingest that discards the result
   * @return the {@link AddResult}, or {@link #ADMITTED_SILENT} when the result is not requested
   */
  private AddResult admit(String key, long maxCount, long hash64, @Nullable Node resolvedMember, boolean needResult) {
    if (maxCount < expelBelowCount) {
      return AddResult.cold();
    }
    if (resolvedMember != null && raiseCount(resolvedMember, (int) maxCount)) {
      return needResult ? new AddResult(null, true, key) : ADMITTED_SILENT;
    }
    // Lock-free fast reject: minMemberCount is zero while the set is not full, so this can only
    // refuse a candidate that cannot displace the current minimum.
    if (resolvedMember == null && maxCount <= minMemberCount) {
      return AddResult.cold();
    }

    AddResult result;
    boolean newlyAdmitted;
    admissionLock.lock();
    try {
      Node existing = members.get(key);
      if (existing != null) {
        raiseCount(existing, (int) maxCount);
        return needResult ? new AddResult(null, true, key) : ADMITTED_SILENT;
      }
      if (members.size() >= k && maxCount <= minMemberCount) {
        return AddResult.cold();
      }
      result = admitOrEvict(key, maxCount, hash64, needResult);
      newlyAdmitted = result.isHotKey();
    } finally {
      admissionLock.unlock();
    }
    if (newlyAdmitted) {
      notifyAdmitted(key);
    }
    return result;
  }

  /**
   * Inserts a new member or evicts the minimum member when {@link #members} is full; caller holds
   * {@link #admissionLock}.
   *
   * <p>The scan and the eviction are separate steps, and a member can be raised lock-free between
   * them. The victim is therefore detached with a compare-and-exchange on the exact count the scan
   * read: a failed exchange means the set moved and the newcomer is judged again instead of
   * displacing a member that just became hotter than it.
   *
   * @param key        the incoming key
   * @param maxCount   the incoming key's sketch estimate
   * @param hash64     the incoming key's 64-bit hash
   * @param needResult {@code false} for a batch ingest that discards the result
   * @return the resulting {@link AddResult}, or {@link #ADMITTED_SILENT} when {@code !needResult}
   */
  private AddResult admitOrEvict(String key, long maxCount, long hash64, boolean needResult) {
    if (members.size() < k) {
      members.put(key, new Node(key, maxCount, hash64));
      // Only enforce the fast-reject floor once the insert fills the set.
      minMemberCount = members.size() >= k ? scannedMinCount() : 0L;
      return needResult ? new AddResult(null, true, key) : ADMITTED_SILENT;
    }

    for (int attempt = 0; attempt < ADMIT_ATTEMPTS; attempt++) {
      MinPair pair = findTwoSmallest();
      if (maxCount <= pair.minCount()) {
        minMemberCount = pair.minCount();
        return AddResult.cold();
      }
      Node victim = pair.min();
      if (victim == null) {
        // Only reachable if the set emptied between the size test and the scan.
        members.put(key, new Node(key, maxCount, hash64));
        return needResult ? new AddResult(null, true, key) : ADMITTED_SILENT;
      }
      String expelledKey = tryEvictMinAndPut(key, maxCount, hash64, victim, pair.minCount());
      if (expelledKey != null) {
        minMemberCount = Math.min(maxCount, pair.secondCount());
        return needResult ? new AddResult(expelledKey, true, key) : ADMITTED_SILENT;
      }
    }
    minMemberCount = scannedMinCount();
    return AddResult.cold();
  }

  /**
   * Tombstones {@code min} only if it still holds the count the scan read, offers it to
   * {@link #expelledQueue}, and inserts the newcomer {@code key}. Caller holds
   * {@link #admissionLock}.
   *
   * @param key      the incoming key
   * @param count    the incoming key's count
   * @param hash64   the incoming key's 64-bit hash
   * @param min      the victim node to evict
   * @param scannedCount the count the admission scan observed for {@code min}
   * @return the evicted key, or {@code null} when the victim was raised concurrently
   */
  private @Nullable String tryEvictMinAndPut(String key, long count, long hash64, Node min, long scannedCount) {
    if (scannedCount < 0L || scannedCount > Integer.MAX_VALUE) {
      // Not a count a Node can hold: treat it as a moved set and let the caller rescan rather than
      // exchanging a value that would cast onto the DETACHED tombstone.
      return null;
    }
    // The exchange is against the count the scan read, never against a fresh read: a member can be
    // raised lock-free between the scan and this call, and a fresh read would tombstone the member
    // that just became hotter than the newcomer.
    int scanned = (int) scannedCount;
    if ((int) MEMBER_COUNT.compareAndExchange(min, scanned, DETACHED) != scanned) {
      return null;
    }
    String expelledKey = null;
    if (members.remove(min.key, min)) {
      expelledKey = min.key;
      offerExpelled(expelledKey, scannedCount, "expelled key");
    }
    members.put(key, new Node(key, count, hash64));
    return expelledKey;
  }

  /**
   * Lock-free max-raise of an existing member's count with a deadband of {@code max(16, cur / 32)}
   * for safe interior members while raising eagerly near {@link #minMemberCount} and below
   * {@link #expelBelowCount}.
   *
   * @param node     the member node
   * @param maxCount the new sketch estimate
   * @return {@code true} if {@code node} is still attached; {@code false} if {@link #DETACHED}
   */
  private boolean raiseCount(Node node, int maxCount) {
    int cur = node.count;
    if (cur < 0) {
      return false;
    }
    if (maxCount <= cur) {
      return true;
    }
    int step = Math.max(RAISE_DEADBAND_FLOOR, cur >>> 5);
    // The deadband may only skip a write that leaves the member above the eviction floor: a count
    // below expelBelowCount is what the next decay sweep drops, so a raise that would lift it over
    // the floor has to be written even when the step is small.
    if (maxCount - cur < step && cur > minMemberCount + step && cur >= expelBelowCount) {
      return true;
    }
    for (;;) {
      if (cur < 0) {
        return false;
      }
      if (maxCount <= cur) {
        return true;
      }
      int witness = (int) MEMBER_COUNT.compareAndExchange(node, cur, maxCount);
      if (witness == cur) {
        return true;
      }
      cur = witness;
    }
  }

  /**
   * Re-synchronizes every member's count against the sketch under {@link #admissionLock}, drops
   * members below {@link #expelBelowCount} through the same tombstone protocol as eviction, and
   * refreshes {@link #minMemberCount}.
   */
  private void decayMembership() {
    admissionLock.lock();
    try {
      // The sweep may drop members below k; the fast-reject floor is only meaningful on a full set.
      minMemberCount = 0L;
      long minObserved = Long.MAX_VALUE;
      for (Node node : members.values()) {
        synchronizeMemberCount(node);
        // Tombstone first, then unlink: a lock-free raise that lands in this window observes
        // DETACHED and falls through to admission instead of being discarded with the removal.
        for (;;) {
          int count = node.count;
          if (count >= expelBelowCount) {
            if (count < minObserved) {
              minObserved = count;
            }
            break;
          }
          if ((int) MEMBER_COUNT.compareAndExchange(node, count, DETACHED) == count) {
            members.remove(node.key, node);
            offerExpelled(node.key, count, "decay-dropped key");
            break;
          }
        }
      }
      if (members.size() >= k && minObserved != Long.MAX_VALUE) {
        minMemberCount = minObserved;
      }
    } finally {
      admissionLock.unlock();
    }
  }

  /**
   * Synchronizes one member's count with {@link #probeSketch}: adopts the authoritative sketch
   * estimate when present, or halves the count if all sketch rows were taken over.
   *
   * @param node the member node to synchronize
   */
  private void synchronizeMemberCount(Node node) {
    for (;;) {
      int prev = node.count;
      long observed = probeSketch(node.hash64);
      int next = observed >= 0L ? (int) Math.min(observed, Integer.MAX_VALUE) : prev >> 1;
      if (next == prev) {
        return;
      }
      if ((int) MEMBER_COUNT.compareAndExchange(node, prev, next) != prev) {
        continue;
      }
      if (next < prev) {
        // A lowering write can swallow a raise that landed while the sketch was being read: the
        // writer updates the sketch first and skips its member CAS when the estimate does not beat
        // the member's count, so the ordering the sweep observed is already stale. Re-probe once and
        // lift the member again, or the next decay step tombstones a key the sketch still calls hot.
        long recheck = probeSketch(node.hash64);
        if (recheck > next) {
          raiseCountWithoutDeadband(node, (int) Math.min(recheck, Integer.MAX_VALUE));
        }
      }
      return;
    }
  }

  /**
   * Raises a member's count to {@code target} with no deadband, for a value the sketch has already
   * reported and that must not be skipped by the rate-limiting heuristic.
   *
   * @param node   the member to raise
   * @param target the count to publish
   */
  private static void raiseCountWithoutDeadband(Node node, int target) {
    for (;;) {
      int cur = node.count;
      if (cur < 0 || cur >= target) {
        return;
      }
      if ((int) MEMBER_COUNT.compareAndExchange(node, cur, target) == cur) {
        return;
      }
    }
  }

  /**
   * Returns the smallest count one scan observes, or {@code 0} when the set is empty — the only
   * value the lock-free admission floor may be derived from.
   *
   * <p>Reads the scan's own count rather than re-reading the victim node's live field, which can
   * be raised lock-free between the scan and the read (design decisions: sketch).
   *
   * @return the scanned minimum count, or {@code 0} for an empty set
   */
  private long scannedMinCount() {
    long minVal = Long.MAX_VALUE;
    for (Node node : members.values()) {
      long count = node.count;
      if (count < minVal) {
        minVal = count;
      }
    }
    return minVal == Long.MAX_VALUE ? 0L : minVal;
  }

  /**
   * Scans {@link #members} once to find the smallest member (victim) and the second-smallest count
   * (new floor after eviction).
   *
   * @return {@link MinPair} containing the victim, its scanned count, and the runner-up count
   */
  private MinPair findTwoSmallest() {
    Node min = null;
    String minKey = null;
    long minVal = Long.MAX_VALUE;
    long secondVal = Long.MAX_VALUE;

    for (Node node : members.values()) {
      long count = node.count;
      if (beatsAsMin(count, node.key, minVal, minKey)) {
        secondVal = minVal;
        minVal = count;
        minKey = node.key;
        min = node;
      } else if (count < secondVal) {
        secondVal = count;
      }
    }
    return new MinPair(min, minVal, secondVal);
  }

  /**
   * Compares a candidate {@code (count, key)} against the current minimum under deterministic
   * eviction order: smaller count wins, with ties broken by lexicographically smaller key.
   *
   * @param count    the candidate count
   * @param key      the candidate key
   * @param minCount the current minimum count
   * @param minKey   the current minimum key, or {@code null} before the first element
   * @return {@code true} if the candidate is strictly smaller under eviction order
   */
  private static boolean beatsAsMin(long count, String key, long minCount, @Nullable String minKey) {
    return count < minCount || (count == minCount && (minKey == null || key.compareTo(minKey) < 0));
  }

  /**
   * Offers a departing item to {@link #expelledQueue}, dropping silently when full and
   * rate-limiting warnings to once every {@link #EXPELLED_LOG_INTERVAL} failures.
   *
   * @param key       the departing key
   * @param count     the count at departure
   * @param siteLabel descriptive label identifying eviction vs. decay drop
   */
  private void offerExpelled(String key, long count, String siteLabel) {
    if (expelledQueue.offer(new Item(key, count))) {
      return;
    }
    long failures = expelledLogCounter.getAndIncrement();
    if ((failures & (EXPELLED_LOG_INTERVAL - 1)) == 0L) {
      if (failures == 0L) {
        log.warn("Failed to offer {}: {}", siteLabel, key);
      } else {
        log.warn("Failed to offer {}: {} ({} suppressed since last log)", siteLabel, key, EXPELLED_LOG_INTERVAL - 1L);
      }
    }
  }

  /**
   * Notifies {@link #admissionListener} of a newly admitted hot key, isolating runtime exceptions
   * so listener failures never disrupt Top-K accounting.
   *
   * @param key the newly admitted key
   */
  private void notifyAdmitted(String key) {
    Consumer<String> listener = admissionListener;
    if (listener == null) {
      return;
    }
    try {
      listener.accept(key);
    } catch (RuntimeException e) {
      log.debug("Admission listener failed for key={}: {}", key, e.toString());
    }
  }

  /**
   * Precomputes {@code decay^i} for {@code 0 <= i < DECAY_TABLE_SIZE}.
   *
   * @param decay the collision-decay base
   * @return the lookup table of decay powers
   */
  private static double[] buildDecayPowers(double decay) {
    double[] powers = new double[DECAY_TABLE_SIZE];
    double probability = 1.0d;
    for (int i = 0; i < DECAY_TABLE_SIZE; i++) {
      powers[i] = probability;
      probability *= decay;
    }
    return powers;
  }

  /**
   * Allocates the striped monitor array: one padded monitor per contiguous slot block.
   *
   * @param stripes the number of blocks the sketch geometry resolves to
   * @return the lock-stripe array
   */
  private static Object[] createLockStripes(int stripes) {
    Object[] lockArray = new Object[stripes];
    for (int i = 0; i < stripes; i++) {
      lockArray[i] = new PaddedLock();
    }
    return lockArray;
  }

  /**
   * Cache-line-isolated monitor. A monitor's state lives in the object's mark word, so two monitors
   * allocated back to back would otherwise share one line; the padding fields push the next
   * allocation onto the following line.
   */
  private static final class PaddedLock {

    @SuppressWarnings("unused")
    private long p01, p02, p03, p04, p05, p06, p07;
  }

  /**
   * Returns whether a positive integer {@code value} is a power of two.
   *
   * @param value the value to check
   * @return {@code true} if {@code value > 0} and has a single set bit
   */
  private static boolean isPowerOfTwo(int value) {
    return value > 0 && (value & (value - 1)) == 0;
  }

  /**
   * Rounds a non-power-of-two positive integer up to the next power of two.
   *
   * @param value a positive integer at most {@code 1 << 30}
   * @return the smallest power of two strictly greater than {@code value - 1}
   */
  private static int nextPowerOfTwo(int value) {
    return Integer.highestOneBit(value - 1) << 1;
  }

  /**
   * Clamps a positive external increment to the sketch's {@code int} counter range.
   *
   * @param delta a positive increment
   * @return {@code min(delta, Integer.MAX_VALUE)}
   */
  private static long saturateIncrement(long delta) {
    return Math.min(delta, Integer.MAX_VALUE);
  }

  /**
   * Samples from {@code Binomial(n, p)} in O(1) expected time using direct Bernoulli trials for
   * small {@code n}, normal approximation when variance exceeds 5, and Knuth's Poisson algorithm
   * otherwise. Mirrors {@code p > 0.5} via one complement call.
   *
   * @param n      number of trials
   * @param p      per-trial success probability
   * @param random thread-local PRNG source
   * @return sampled integer in {@code [0, n]}
   */
  private static long sampleBinomial(long n, double p, RandomGenerator random) {
    if (n <= 0L || p <= 0.0d) {
      return 0L;
    }
    if (p >= 1.0d) {
      return n;
    }
    if (p > 0.5d) {
      return n - sampleBinomial(n, 1.0d - p, random);
    }

    double q = 1.0d - p;
    if (n <= BINOMIAL_DIRECT_LIMIT) {
      long successes = 0L;
      for (long i = 0L; i < n; i++) {
        if (random.nextDouble() < p) {
          successes++;
        }
      }
      return successes;
    }

    double np = n * p;
    double npq = np * q;
    if (npq > BINOMIAL_NORMAL_VARIANCE_THRESHOLD) {
      long sampled = Math.round(np + Math.sqrt(npq) * random.nextGaussian());
      return Math.max(0L, Math.min(n, sampled));
    }

    double limit = Math.exp(-np);
    long k = 0L;
    double prod = 1.0d;
    do {
      k++;
      prod *= random.nextDouble();
    } while (prod > limit);
    return Math.min(k - 1L, n);
  }

  /**
   * Mutable Top-K membership entry whose {@link #count} is updated atomically via
   * {@link #MEMBER_COUNT} and set to {@link #DETACHED} upon removal.
   */
  static final class Node {

    /** The tracked cache key. */
    final String key;

    /** Precomputed 64-bit sketch hash for {@link #key}. */
    final long hash64;

    /** Current estimated count, or {@link #DETACHED} once removed from {@link #members}. */
    volatile int count;

    /**
     * Creates an attached membership node.
     *
     * @param key    the tracked key
     * @param count  the initial count (saturated at {@link Integer#MAX_VALUE})
     * @param hash64 the key's 64-bit sketch hash
     */
    private Node(String key, long count, long hash64) {
      this.key = key;
      this.hash64 = hash64;
      this.count = (int) Math.min(count, Integer.MAX_VALUE);
    }
  }

  /**
   * Snapshot of the smallest and second-smallest members produced by {@link #findTwoSmallest()}.
   *
   * @param min         the victim node with the lowest count, or {@code null} when empty
   * @param minCount    the scanned count of {@code min}, or {@link Long#MAX_VALUE} when empty
   * @param secondCount the second-smallest scanned count, or {@link Long#MAX_VALUE} if fewer than 2
   */
  private record MinPair(@Nullable Node min, long minCount, long secondCount) {}
}
