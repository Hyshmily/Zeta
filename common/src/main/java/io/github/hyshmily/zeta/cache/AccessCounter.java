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
package io.github.hyshmily.zeta.cache;

import static io.github.hyshmily.zeta.constants.ZetaConstants.TOPK_INCR;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.counter.WaveCounter;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.ObjIntConsumer;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;

/**
 * Single buffered access counter behind the read path: every served read increments one
 * {@link WaveCounter}, and each delivered tide fans out to both the local {@link HotKeyDetector}
 * and the optional {@link KeyReporter}.
 *
 * <pre>
 *   read ──► AccessCounter WaveCounter (report cadence)
 *              ├─ every tide    ──► reporter.publishBatch (route/publish)
 *              └─ every >=500ms ──► detector.ingest (merged batch)
 * </pre>
 *
 * <p>Sharing one reservoir guarantees both pipelines observe consistent volumes under one capacity
 * bound. The reporter leg tracks its fixed configured cadence, while the detector leg merges tides
 * in a bounded accumulator flushed at {@code detectorIntervalMs}.
 *
 * <p><b>Tag-mode routing.</b> {@link Zeta.TagMode#RECORD} feeds the shared {@link WaveCounter};
 * {@link Zeta.TagMode#DETECT_ONLY} updates the sketch directly via
 * {@link HotKeyDetector#addDirect}; {@link Zeta.TagMode#REPORT_ONLY} publishes directly to the
 * reporter without entering the local sketch.
 *
 * <p><b>Non-reporting reads stay off the read thread's sketch locks.</b> A read whose
 * {@code GetPolicy.report} is {@code false} is batched into the detector leg and drained on the
 * next tide, where it is delivered to the {@link ReadObserver} as its own batch — the read thread
 * itself never resolves a key policy or probes heat.
 *
 * <p><b>Thread safety.</b> {@link #record(String, boolean)} is lock-free via {@link WaveCounter}.
 * Detector accumulation and scheduled flushes serialize on {@code this} so shutdown draining never
 * overlaps an active tide, while remote reporting executes outside the monitor.
 */
@Slf4j
@Internal
public class AccessCounter implements InitializingBean, DisposableBean {

  /**
   * Default cap on distinct keys buffered between two sketch ingests. Overflow flushes early
   * instead of dropping counts so detection quality is preserved under key-churn scans.
   */
  public static final int DEFAULT_MAX_ACCUMULATED_KEYS = 16_384;

  /** Default sketch ingest cadence in milliseconds when no tighter interval is configured. */
  public static final long DEFAULT_DETECTOR_INTERVAL_MS = 500L;

  /** Initial dense capacity of the reused detector accumulator. */
  private static final int ACCUMULATOR_INITIAL_CAPACITY = 1024;

  /**
   * Clock-granularity slack applied to a due check while nothing is buffered. A tide driven by the
   * same detector cadence can land a millisecond or two early; without the slack that tide would be
   * copied into the accumulator and a 1 ms flush armed for it, every cycle.
   */
  private static final long DETECTOR_DUE_TOLERANCE_MS = 2L;

  /**
   * Flushed batch size above which the accumulator is replaced rather than cleared, preventing a
   * single scan burst from pinning peak heap capacity permanently.
   */
  private static final int ACCUMULATOR_SHRINK_THRESHOLD = 4096;

  /** Maximum distinct cold keys buffered per {@link WaveCounter} cycle. */
  private static final int MAX_BUFFER_SIZE = 100_000;

  private final ScheduledExecutorService scheduler;
  private final @Nullable KeyReporter reporter;
  private final HotKeyDetector detector;
  private final long detectorIntervalMs;
  private final int maxAccumulatedKeys;
  private final WaveCounter counter;

  /** Observer notified with the keys read on each tide; defaults to a no-op. */
  private volatile ReadObserver readObserver = ReadObserver.NONE;

  /** Optional observer notified on direct report-only keys. */
  private volatile @Nullable Consumer<String> keyObserver;

  /** Optional batch observer notified once per tide flush. */
  private volatile @Nullable ObjIntConsumer<String[]> keyBatchObserver;

  /**
   * Reads excluded from worker reporting, batched until the next tide drains them into the
   * detector leg. Swapped wholesale on drain so the map never grows with the process's key space.
   *
   * <p>{@link LongAdder}, not {@code AtomicLong}: a single hot key's non-reporting reads are the
   * one place this counter is contended on a cache hit, and a striped adder keeps them off one
   * cache line's CAS while an uncontended key still pays only the adder's base field.
   */
  private volatile ConcurrentHashMap<String, LongAdder> localOnlyReads = new ConcurrentHashMap<>();

  /** Armed one-shot task flushing {@link #detectorAccumulator} even when traffic goes idle. */
  @GuardedBy("this")
  private @Nullable ScheduledFuture<?> pendingDetectorFlush;

  /**
   * Accumulator batching every tide until {@link #detectorIntervalMs} elapses. It is the bridge
   * between the tide pacer (which can compress a burst toward 50 ms) and the sketch's 500 ms
   * ingest, so it exists with or without a reporter.
   */
  @GuardedBy("this")
  private DetectorAccumulator detectorAccumulator;

  /** Monotonic timestamp in milliseconds of the most recent sketch ingest. */
  @GuardedBy("this")
  private long lastDetectorFlushMs;

  /** Monotonic generation token invalidating already-started flush tasks after cancellation. */
  @GuardedBy("this")
  private long detectorFlushGen;

  /**
   * Creates an {@link AccessCounter} feeding {@code detector} and optionally {@code reporter}.
   *
   * @param detector           the local Top-K hot-key detector; must not be {@code null}
   * @param reporter           the worker reporter, or {@code null} when reporting is disabled
   * @param scheduler          the shared scheduler driving tides and deferred detector flushes;
   *                           must not be {@code null}
   * @param reportIntervalMs   base tide interval in milliseconds when {@code reporter} is present
   * @param detectorIntervalMs maximum elapsed time in milliseconds between sketch ingests
   */
  public AccessCounter(
    HotKeyDetector detector,
    @Nullable KeyReporter reporter,
    ScheduledExecutorService scheduler,
    long reportIntervalMs,
    long detectorIntervalMs
  ) {
    this.detector = detector;
    this.scheduler = scheduler;
    this.reporter = reporter;
    this.maxAccumulatedKeys = DEFAULT_MAX_ACCUMULATED_KEYS;
    // Anchor at construction time so the first tide accumulates normally instead of flushing early.
    this.lastDetectorFlushMs = TimeSource.monotonicMillis();
    this.detectorIntervalMs = Math.max(1L, detectorIntervalMs);
    long tideBaseMs = reporter != null ? Math.max(1L, reportIntervalMs) : this.detectorIntervalMs;
    this.detectorAccumulator = new DetectorAccumulator();
    this.counter = new WaveCounter(this::onTide, MAX_BUFFER_SIZE, scheduler, tideBaseMs);
  }

  /**
   * Starts the underlying {@link WaveCounter} tide loop once bean initialization completes. All
   * fields, including the observer and the reporter cadence, are final or set by then, so the first
   * tide can arrive immediately without seeing a partially constructed counter.
   */
  @Override
  public void afterPropertiesSet() {
    counter.afterPropertiesSet();
  }

  /**
   * Stops the tide loop, cancels any pending detector flush task, and drains residual accumulated
   * counts into {@link #detector}.
   */
  @Override
  public void destroy() {
    counter.destroy();
    TideSnapshot residual = drainLocalOnlyReads();
    synchronized (this) {
      cancelPendingDetectorFlush();
      if (!residual.isEmpty()) {
        mergeInto(detectorAccumulator, residual);
      }
      flushBatch();
    }
  }

  /**
   * Records a single read access. A reporting read (or any read when no reporter is wired) enters
   * the merged {@link WaveCounter} pipeline; a non-reporting read is buffered into the detector leg
   * and observed on the next tide like every other read.
   *
   * <p>Buffering non-reporting reads keeps the read path off the sketch's stripe locks and off the
   * warm scheduler: a cache hit pays one map increment, never a task-map walk, a policy lookup and
   * a heat probe.
   *
   * @param cacheKey the accessed business key
   * @param report   {@code true} to include this read in the worker reporting pipeline
   */
  void record(String cacheKey, boolean report) {
    if (report || reporter == null) {
      counter.count(cacheKey, TOPK_INCR);
      return;
    }
    ConcurrentHashMap<String, LongAdder> reads = localOnlyReads;
    LongAdder existing = reads.get(cacheKey);
    if (existing != null) {
      existing.increment();
      return;
    }
    // Drop a brand-new key once the buffer is at its bound: the map is swapped on every tide, so a
    // saturated window only loses keys read for the first time while the tide drains.
    if (reads.size() >= maxAccumulatedKeys) {
      return;
    }
    reads.computeIfAbsent(cacheKey, unused -> new LongAdder()).increment();
  }

  /**
   * Records {@code count} accesses for one key according to an explicit {@link Zeta.TagMode}.
   *
   * @param cacheKey the accessed business key
   * @param count    the positive number of accesses to record
   * @param mode     the pipeline routing mode, as validated by the facade
   */
  public void record(String cacheKey, long count, Zeta.TagMode mode) {
    switch (mode) {
      case RECORD -> counter.count(cacheKey, count);
      case DETECT_ONLY -> detector.addDirect(cacheKey, count);
      case REPORT_ONLY -> addReportOnly(cacheKey, count);
    }
  }

  /**
   * Records weighted accesses for a batch of keys under one shared {@link Zeta.TagMode}.
   *
   * @param keyCounts validated map from business key to positive access count
   * @param mode      the pipeline routing mode, as validated by the facade
   */
  public void recordAll(Map<String, Long> keyCounts, Zeta.TagMode mode) {
    if (keyCounts.isEmpty()) {
      return;
    }
    switch (mode) {
      case RECORD -> keyCounts.forEach(counter::count);
      case DETECT_ONLY -> ingestSafely(keyCounts);
      case REPORT_ONLY -> addReportOnlyBatch(keyCounts);
    }
  }

  /**
   * Installs the observer notified of keys observed on each tide.
   *
   * @param observer the read observer, or {@code null} to reset to {@link ReadObserver#NONE}
   */
  public void setReadObserver(@Nullable ReadObserver observer) {
    this.readObserver = observer != null ? observer : ReadObserver.NONE;
  }

  /** Installs or clears the observers notified on report-only keys and tide flushes. */
  public void setKeyObservers(
    @Nullable Consumer<String> keyObserver,
    @Nullable ObjIntConsumer<String[]> keyBatchObserver
  ) {
    this.keyObserver = keyObserver;
    this.keyBatchObserver = keyBatchObserver;
  }

  /**
   * Returns the approximate number of distinct keys currently buffered in the counting reservoir.
   *
   * @return estimated distinct keys with pending counts
   */
  public long pendingKeyCount() {
    return counter.estimatedSizeOfKeysCount();
  }

  /**
   * Updates the {@link WaveCounter} tide delivery interval in milliseconds.
   *
   * @param intervalMs the new tide interval in milliseconds
   */
  public void adjustDeliverIntervalMs(long intervalMs) {
    counter.adjustDeliverIntervalMs(intervalMs);
  }

  /**
   * Consumes one tide snapshot from {@link WaveCounter}: feeds the local detector leg first
   * (under monitor), delivers both read batches to {@link #readObserver}, and publishes to
   * {@link #reporter} outside the monitor so remote backpressure cannot block detector flushes or
   * shutdown draining.
   *
   * <p>The reads excluded from reporting are their own batch: they never entered the
   * {@link WaveCounter}, and the observer is the only consumer that sees why they were read. Both
   * batches share one clock sample, so a keep-warm cycle's evidence and the tide it arrived with
   * agree.
   *
   * @param snapshot the borrowed flat tide snapshot (may be empty; must not be retained)
   */
  void onTide(TideSnapshot snapshot) {
    TideSnapshot localReads = drainLocalOnlyReads();
    notifyKeyBatch(snapshot, localReads);
    mergeIntoSketches(snapshot, localReads);
    notifyReadObserver(snapshot, localReads);
    if (reporter != null) {
      // Deliver empty snapshots too so the reporter's feed loop observes idle windows.
      reporter.publishBatch(snapshot);
    }
  }

  private void notifyKeyBatch(TideSnapshot reported, TideSnapshot localOnly) {
    ObjIntConsumer<String[]> observer = keyBatchObserver;
    if (observer == null) {
      return;
    }
    if (!reported.isEmpty()) {
      observer.accept(reported.keys(), reported.size());
    }
    if (!localOnly.isEmpty()) {
      observer.accept(localOnly.keys(), localOnly.size());
    }
  }

  /**
   * Hands both read batches of one tide to {@link #readObserver}, each isolated so a failing
   * observer cannot skip the reporter leg. An empty batch is not delivered.
   */
  private void notifyReadObserver(TideSnapshot reported, TideSnapshot localOnly) {
    ReadObserver observer = readObserver;
    if (observer == ReadObserver.NONE || (reported.isEmpty() && localOnly.isEmpty())) {
      return;
    }
    long now = TimeSource.monotonicMillis();
    notifyBatch(observer, reported, now, "keys");
    notifyBatch(observer, localOnly, now, "unreported keys");
  }

  private void notifyBatch(ReadObserver observer, TideSnapshot batch, long now, String label) {
    if (batch.isEmpty()) {
      return;
    }
    try {
      observer.onReads(batch, now);
    } catch (RuntimeException e) {
      log.debug("Read observer failed for a tide of {} {}", batch.size(), label, e);
    }
  }

  /**
   * Publishes a single report-only access directly to {@link #reporter} without updating the local
   * detector sketch.
   *
   * @param cacheKey the accessed business key
   * @param count    the positive access count
   */
  private void addReportOnly(String cacheKey, long count) {
    Consumer<String> observer = keyObserver;
    if (observer != null) {
      observer.accept(cacheKey);
    }
    if (reporter == null) {
      return;
    }
    reporter.publishDirect(Map.of(cacheKey, count));
  }

  /**
   * Publishes a batch of report-only accesses directly to {@link #reporter} without updating the
   * local detector sketch.
   *
   * @param keyCounts validated map of key counts
   */
  private void addReportOnlyBatch(Map<String, Long> keyCounts) {
    Consumer<String> observer = keyObserver;
    if (observer != null) {
      for (String key : keyCounts.keySet()) {
        observer.accept(key);
      }
    }
    if (reporter == null) {
      return;
    }
    reporter.publishDirect(Collections.unmodifiableMap(keyCounts));
  }

  /**
   * Merges a tide snapshot into {@link #detectorAccumulator} and flushes to {@link #detector}
   * whenever {@link #detectorIntervalMs} has elapsed or {@link #maxAccumulatedKeys} is reached.
   *
   * <p>Synchronized so a final drain during {@link #destroy()} never overlaps an in-flight tide on
   * the scheduler thread.
   *
   * @param snapshot the borrowed flat tide snapshot (may be empty)
   */
  private synchronized void mergeIntoSketches(TideSnapshot snapshot, TideSnapshot localReads) {
    DetectorAccumulator accumulator = detectorAccumulator;
    long now = TimeSource.monotonicMillis();
    // With no reporter the tide base IS the detector interval, so a scheduler landing a millisecond
    // early is still the boundary tide. Without the slack it would be copied into the accumulator
    // and a 1 ms flush armed for it on every cycle; with it the steady state stays one zero-copy
    // ingest per interval, while a burst compressed to 50 ms still merges into the accumulator.
    long dueFloorMs = detectorIntervalMs - (accumulator.size() == 0 ? DETECTOR_DUE_TOLERANCE_MS : 0L);
    boolean due = now - lastDetectorFlushMs >= dueFloorMs;

    boolean empty = snapshot.isEmpty() && localReads.isEmpty();
    if (empty) {
      // Empty tides must not advance the cadence anchor, or subsequent traffic after an idle
      // period would wait a full detector interval. Drain any due residual or keep its timer armed.
      if (accumulator.size() > 0) {
        if (due) {
          flushNow(now);
        } else {
          scheduleDetectorFlush(now);
        }
      }
      return;
    }

    boolean oversize = snapshot.size() >= maxAccumulatedKeys || localReads.size() >= maxAccumulatedKeys;
    boolean emptyAtBoundary = due && accumulator.size() == 0;
    if (oversize || emptyAtBoundary) {
      flushNow(now);
      ingestSafely(snapshot);
      ingestSafely(localReads);
      return;
    }

    mergeInto(accumulator, snapshot);
    mergeInto(accumulator, localReads);
    if (due || accumulator.size() >= maxAccumulatedKeys) {
      flushNow(now);
    } else {
      scheduleDetectorFlush(now);
    }
  }

  /**
   * Drains the non-reporting read buffer into one borrowed flat batch.
   *
   * <p>The buffer is swapped for a fresh map so a concurrent read thread can keep appending to the
   * map being drained; that writer may push the drained map past the length captured here, so the
   * arrays grow instead of indexing the tail — a fixed-length copy would throw
   * {@link ArrayIndexOutOfBoundsException} on the tide thread and abort the whole tide.
   */
  private TideSnapshot drainLocalOnlyReads() {
    ConcurrentHashMap<String, LongAdder> drained = localOnlyReads;
    if (drained.isEmpty()) {
      return TideSnapshot.empty(1L);
    }
    int capacity = drained.size();
    localOnlyReads = new ConcurrentHashMap<>(Math.min(maxAccumulatedKeys, Math.max(16, capacity)));
    String[] keys = new String[capacity];
    long[] counts = new long[capacity];
    long sum = 0L;
    int size = 0;
    for (Map.Entry<String, LongAdder> entry : drained.entrySet()) {
      long count = entry.getValue().sum();
      if (count > 0L) {
        if (size == keys.length) {
          int grown = keys.length + Math.max(16, keys.length >>> 1);
          keys = Arrays.copyOf(keys, grown);
          counts = Arrays.copyOf(counts, grown);
        }
        keys[size] = entry.getKey();
        counts[size] = count;
        sum += count;
        size++;
      }
    }
    return size == 0 ? TideSnapshot.empty(1L) : new TideSnapshot(keys, counts, size, sum, 1L);
  }

  /** Merges one flat batch into the dense accumulator. */
  private static void mergeInto(DetectorAccumulator accumulator, TideSnapshot batch) {
    String[] keys = batch.keys();
    long[] counts = batch.counts();
    for (int i = 0, n = batch.size(); i < n; i++) {
      accumulator.merge(keys[i], counts[i]);
    }
  }

  /**
   * Advances the detector flush anchor to {@code now}, cancels any armed flush task, and drains
   * {@link #detectorAccumulator}.
   *
   * @param now the current monotonic timestamp in milliseconds
   */
  @GuardedBy("this")
  private void flushNow(long now) {
    lastDetectorFlushMs = now;
    cancelPendingDetectorFlush();
    flushBatch();
  }

  /**
   * Hands {@link #detectorAccumulator} to {@link #detector} and resets it, replacing the map when
   * it grew past {@link #ACCUMULATOR_SHRINK_THRESHOLD} to release burst memory.
   */
  @GuardedBy("this")
  private void flushBatch() {
    DetectorAccumulator batch = detectorAccumulator;
    int size = batch.size();
    if (size == 0) {
      return;
    }
    ingestSafely(batch.keys(), batch.counts(), size);
    if (batch.keys().length > ACCUMULATOR_SHRINK_THRESHOLD) {
      detectorAccumulator = new DetectorAccumulator();
    } else {
      batch.clear();
    }
  }

  /**
   * Arms a one-shot flush task for the remainder of {@link #detectorIntervalMs} if none is active.
   *
   * @param now the current monotonic timestamp in milliseconds
   */
  @GuardedBy("this")
  private void scheduleDetectorFlush(long now) {
    if (pendingDetectorFlush != null && !pendingDetectorFlush.isDone()) {
      return;
    }
    long gen = ++detectorFlushGen;
    long delayMs = Math.max(1L, detectorIntervalMs - (now - lastDetectorFlushMs));
    try {
      pendingDetectorFlush = scheduler.schedule(() -> flushDetector(gen), delayMs, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      log.debug("Detector flush scheduling rejected; accumulator will drain on a later tide", e);
    }
  }

  /**
   * Executes a scheduled detector flush if its generation token still matches
   * {@link #detectorFlushGen}.
   *
   * @param gen the generation token captured when the task was scheduled
   */
  private synchronized void flushDetector(long gen) {
    if (gen != detectorFlushGen) {
      return;
    }
    pendingDetectorFlush = null;
    DetectorAccumulator batch = detectorAccumulator;
    if (batch.size() == 0) {
      return;
    }
    lastDetectorFlushMs = TimeSource.monotonicMillis();
    flushBatch();
  }

  /**
   * Cancels any armed detector flush task and advances {@link #detectorFlushGen} so an already
   * running callback exits without mutating state.
   */
  @GuardedBy("this")
  private void cancelPendingDetectorFlush() {
    detectorFlushGen++;
    if (pendingDetectorFlush != null) {
      pendingDetectorFlush.cancel(false);
      pendingDetectorFlush = null;
    }
  }

  /**
   * Passes a non-empty tide to {@link HotKeyDetector#ingest(String[], long[], int)}, isolating
   * runtime failures so the tide loop is never disrupted.
   *
   * @param batch the borrowed flat batch to ingest
   */
  private void ingestSafely(TideSnapshot batch) {
    ingestSafely(batch.keys(), batch.counts(), batch.size());
  }

  /**
   * Passes a non-empty flat batch to {@link HotKeyDetector#ingest(String[], long[], int)},
   * isolating runtime failures so the tide loop is never disrupted.
   */
  private void ingestSafely(String[] keys, long[] counts, int size) {
    if (size == 0) {
      return;
    }
    try {
      detector.ingest(keys, counts, size);
    } catch (RuntimeException e) {
      log.debug("Detector ingest failed for a batch of {} keys", size, e);
    }
  }

  /**
   * Passes a non-empty caller-supplied batch to {@link HotKeyDetector#ingest(Map)}, isolating
   * runtime failures so the tide loop is never disrupted.
   *
   * @param batch the batch of key counts to ingest
   */
  private void ingestSafely(Map<String, Long> batch) {
    try {
      detector.ingest(batch);
    } catch (RuntimeException e) {
      log.debug("Detector ingest failed for a batch of {} keys", batch.size(), e);
    }
  }

  /**
   * Bounded key-to-count buffer for the detector leg: a dense pair of arrays over a primitive
   * index, so a merge neither allocates a {@code Long} nor a {@code HashMap} node and the flush
   * hands the arrays to {@link HotKeyDetector#ingest(String[], long[], int)} as they are.
   *
   * <p>Entries occupy {@code [0, size)} in arrival order and the index stores {@code entry + 1},
   * so {@code 0} marks a free slot. The table stays at most half full, which bounds a probe to the
   * first free slot and keeps the merge one hash plus a few compares. Keys must be non-null: the
   * tide snapshot only carries keys the read path accepted.
   */
  private static final class DetectorAccumulator {

    private String[] keys;
    private long[] counts;
    private int[] index;
    private int mask;
    private int size;

    DetectorAccumulator() {
      this.keys = new String[ACCUMULATOR_INITIAL_CAPACITY];
      this.counts = new long[ACCUMULATOR_INITIAL_CAPACITY];
      rehash(ACCUMULATOR_INITIAL_CAPACITY);
    }

    /**
     * Merges one key's count, probing before it grows: the index table is at least twice the dense
     * capacity, so a table that is full of entries still has half its slots free and an existing
     * key within reach of the probe. Growing on {@code size == keys.length} before the probe meant a
     * working set that settles at exactly the current capacity — 1024, 2048, 4096 — doubled again on
     * the first sight of an old key in every burst, then paid a full rehash to get there.
     *
     * @param key   the accessed business key
     * @param count the accesses to add
     */
    void merge(String key, long count) {
      int hash = spread(key.hashCode());
      int slot = hash & mask;
      while (true) {
        int entry = index[slot];
        if (entry == 0) {
          if (size == keys.length) {
            grow();
            slot = hash & mask;
            while (index[slot] != 0) {
              slot = (slot + 1) & mask;
            }
          }
          keys[size] = key;
          counts[size] = count;
          index[slot] = ++size;
          return;
        }
        int at = entry - 1;
        if (keys[at].equals(key)) {
          counts[at] += count;
          return;
        }
        slot = (slot + 1) & mask;
      }
    }

    String[] keys() {
      return keys;
    }

    long[] counts() {
      return counts;
    }

    int size() {
      return size;
    }

    /** Releases the keys and empties the index, keeping the allocated arrays for the next cycle. */
    void clear() {
      Arrays.fill(keys, 0, size, null);
      size = 0;
      Arrays.fill(index, 0);
    }

    private void grow() {
      int next = keys.length << 1;
      keys = Arrays.copyOf(keys, next);
      counts = Arrays.copyOf(counts, next);
      rehash(next);
    }

    private void rehash(int denseCapacity) {
      int table = Integer.highestOneBit(Math.max(32, denseCapacity * 2 - 1)) << 1;
      int[] rebuilt = new int[table];
      int rebuiltMask = table - 1;
      for (int at = 0; at < size; at++) {
        int slot = spread(keys[at].hashCode()) & rebuiltMask;
        while (rebuilt[slot] != 0) {
          slot = (slot + 1) & rebuiltMask;
        }
        rebuilt[slot] = at + 1;
      }
      this.index = rebuilt;
      this.mask = rebuiltMask;
    }

    private static int spread(int hash) {
      return hash ^ (hash >>> 16);
    }
  }
}
