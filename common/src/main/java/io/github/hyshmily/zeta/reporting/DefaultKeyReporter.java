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
package io.github.hyshmily.zeta.reporting;

import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Publishes per-key access-count batches to Workers via {@link ReportSink}.
 *
 * <p>Each reporting cycle executes in three stages:
 * <ol>
 *   <li><b>Admission</b> on the caller thread: validates lifecycle state, reconciles the hash ring
 *       once, and snapshots alive Worker epochs.</li>
 *   <li><b>Routing</b> on the caller thread: shards counts per target Worker and offers batches
 *       under a single shared queue-offer budget.</li>
 *   <li><b>Publishing</b> on dedicated consumer threads: sends one shard batch at a time through the
 *       non-blocking {@link ReportSink}; a refused send is counted, never retried.</li>
 * </ol>
 */
@Slf4j
@Internal
public class DefaultKeyReporter implements KeyReporter {

  private final String appName;
  private final int consumerCount;
  private final int queueCapacity;
  private final HealthView healthView;
  private final ReportSink reportSink;
  private final ConsistentHashRing ring;
  private final int queueOfferTimeoutMs;

  /** Keys dropped because no routable target with a captured epoch remained. */
  private final AtomicLong unroutableDropCounter = new AtomicLong();

  /** Keys dropped because no alive Worker with a valid epoch was available. */
  private final AtomicLong workerDeadDropCounter = new AtomicLong();

  /** Keys dropped because the dispatcher queue was full or shutting down. */
  private final AtomicLong droppedCounter = new AtomicLong();

  /** Keys duplicated to a warming shadow Worker alongside an active primary. */
  private final AtomicLong dualReportedCounter = new AtomicLong();

  private final AtomicReference<State> state = new AtomicReference<>(State.NEW);

  /** Active dispatcher instance created on {@link #start()} and shut down on {@link #stop()}. */
  private volatile @Nullable Dispatcher dispatcher;

  /**
   * Creates a reporter with a fixed flush cadence.
   *
   * @param reportSink          channel used to send report messages
   * @param appName             application instance name stamped on every message
   * @param queueCapacity       bounded dispatcher work-queue capacity (positive; validated at {@code ZetaReportProperties})
   * @param queueOfferTimeoutMs shared whole-flush offer timeout budget in milliseconds (non-negative)
   * @param consumerCount       number of consumer threads draining the dispatcher queue (positive)
   * @param ring                consistent-hash ring for Worker target routing (non-null)
   * @param healthView          cluster health view supplying liveness and Worker epochs (non-null)
   */
  public DefaultKeyReporter(
    ReportSink reportSink,
    String appName,
    int queueCapacity,
    int queueOfferTimeoutMs,
    int consumerCount,
    ConsistentHashRing ring,
    HealthView healthView
  ) {
    this.ring = ring;
    this.appName = appName;
    this.healthView = healthView;
    this.reportSink = reportSink;
    this.consumerCount = consumerCount;
    this.queueCapacity = queueCapacity;
    this.queueOfferTimeoutMs = queueOfferTimeoutMs;
  }

  /**
   * Starts the reporter and its background {@link Dispatcher}. Safe to invoke repeatedly; a
   * previously failed start may be retried, while a stopped reporter ignores subsequent starts.
   */
  @Override
  public void start() {
    for (;;) {
      State current = state.get();
      if (current == State.RUNNING || current == State.STARTING) {
        log.debug("DefaultKeyReporter already started, skip");
        return;
      }
      if (current == State.STOPPED) {
        log.debug("DefaultKeyReporter is stopped; start() ignored");
        return;
      }
      if (state.compareAndSet(current, State.STARTING)) {
        break;
      }
    }

    Dispatcher created = null;
    try {
      created = new Dispatcher();
      created.start();
      // Publish before transitioning to RUNNING so a concurrent stop() can observe and close it.
      dispatcher = created;
      if (!state.compareAndSet(State.STARTING, State.RUNNING)) {
        dispatcher = null;
        created.shutdown();
        return;
      }
      log.info(
        "DefaultKeyReporter started: appName={}, queueCapacity={}, consumers={}",
        appName,
        queueCapacity,
        consumerCount
      );
    } catch (Throwable t) {
      dispatcher = null;
      if (created != null) {
        created.shutdown();
      }
      // Preserve STOPPED if stop() raced ahead of this failure.
      state.compareAndSet(State.STARTING, State.FAILED);
      log.error(
        "Failed to start DefaultKeyReporter; per-key counts will not be flushed to Worker. " +
          "Application continues but Worker hot-key detection will be blind to this instance. " +
          "start() may be retried.",
        t
      );
    }
  }

  /**
   * Permanently stops the reporter and shuts down its active {@link Dispatcher}.
   */
  @Override
  public void stop() {
    State previous = state.getAndSet(State.STOPPED);
    if (previous == State.STOPPED) {
      return;
    }
    Dispatcher dispatcherToStop = dispatcher;
    if (dispatcherToStop != null) {
      dispatcherToStop.shutdown();
    }
  }

  /**
   * Publishes one tide batch of key counts by routing non-empty windows to Workers.
   *
   * @param batch the tide's counted keys and its measured accumulation window (may be empty)
   */
  @Override
  public void publishBatch(TideSnapshot batch) {
    if (state.get() != State.RUNNING) {
      return;
    }
    try {
      int keyCount = batch.size();
      if (keyCount == 0) {
        return;
      }
      Admission admission = admit(keyCount);
      if (admission == null) {
        return;
      }
      if (admission.count() == 1) {
        enqueueSingleTarget(batch, admission);
      } else {
        enqueueShards(shardCounts(batch, admission), admission);
      }
    } catch (Exception e) {
      log.error("Flush callback failed", e);
    }
  }

  /**
   * Publishes an out-of-band batch directly.
   *
   * @param counts map of key counts to route and enqueue
   */
  @Override
  public void publishDirect(Map<String, Long> counts) {
    try {
      Admission admission = admit(counts.size());
      if (admission != null) {
        enqueueShards(shardCounts(counts, admission), admission);
      }
    } catch (Exception e) {
      log.error("Direct report failed", e);
    }
  }

  /**
   * Returns a snapshot of dispatcher queue and consumer metrics, or {@code null} before start.
   *
   * @return current {@link DispatcherStats}, or {@code null} if not started
   */
  @Override
  public @Nullable DispatcherStats dispatcherStats() {
    Dispatcher current = dispatcher;
    return current == null
      ? null
      : new DispatcherStats(
          current.depth(),
          current.expiredDeadTarget(),
          current.expiredStale(),
          current.publishFailed(),
          current.dropped()
        );
  }

  /**
   * Returns a snapshot of routing-stage drop counters, or {@code null} before start.
   *
   * @return current {@link RoutingStats}, or {@code null} if not started
   */
  @Override
  public @Nullable RoutingStats routingStats() {
    if (dispatcher == null) {
      return null;
    }
    return new RoutingStats(
      unroutableDropCounter.get(),
      workerDeadDropCounter.get(),
      droppedCounter.get(),
      dualReportedCounter.get()
    );
  }

  /**
   * Performs per-flush admission: validates non-empty running state, reconciles the hash ring once
   * into an immutable {@link ConsistentHashRing.RingSnapshot}, and captures current epochs for all
   * routable Workers (placing {@code ACTIVE} targets ahead of {@code WARMING} targets).
   *
   * @param keyCount the flush's key count
   * @return the captured {@link Admission}, or {@code null} if the flush must be dropped
   */
  private @Nullable Admission admit(int keyCount) {
    Dispatcher current = dispatcher;
    if (keyCount <= 0 || state.get() != State.RUNNING || current == null) {
      return null;
    }

    ConsistentHashRing.RingSnapshot snapshot = ring.reconcile(healthView);
    if (snapshot.isEmpty()) {
      dropWithoutWorker(keyCount, "No alive Worker nodes for routing");
      return null;
    }

    Set<String> activeNodes = snapshot.activeNodes();
    Set<String> warmingNodes = snapshot.warmingNodes();
    int capacity = activeNodes.size() + warmingNodes.size();
    String[] targets = new String[capacity];
    boolean[] warming = new boolean[capacity];
    long[] epochs = new long[capacity];
    long now = TimeSource.monotonicMillis();
    int activeCount = collectTargets(activeNodes, false, now, targets, epochs, warming, 0);
    int totalCount = collectTargets(warmingNodes, true, now, targets, epochs, warming, activeCount);
    if (totalCount == 0) {
      dropWithoutWorker(keyCount, "No Worker node has a routable epoch");
      return null;
    }
    int warmingCount = totalCount - activeCount;
    boolean dualReport = activeCount > 0 && warmingCount > 0;
    return new Admission(
      current,
      snapshot,
      TimeSource.currentTimeMillis(),
      targets,
      epochs,
      warming,
      totalCount,
      dualReport
    );
  }

  private int collectTargets(
    Set<String> nodes,
    boolean isWarming,
    long now,
    String[] targets,
    long[] epochs,
    boolean[] warming,
    int offset
  ) {
    int count = offset;
    for (String node : nodes) {
      long epoch = healthView.routableEpochOf(node, now);
      if (epoch != HealthView.UNKNOWN_EPOCH) {
        targets[count] = node;
        epochs[count] = epoch;
        warming[count] = isWarming;
        count++;
      }
    }
    return count;
  }

  /**
   * Accounts for a dropped flush when no routable Worker exists and logs at DEBUG level.
   *
   * @param keyCount the number of dropped keys
   * @param reason   operator-facing drop reason
   */
  private void dropWithoutWorker(int keyCount, String reason) {
    long total = workerDeadDropCounter.addAndGet(keyCount);
    log.debug("{}; dropping {} keys in this flush (cumulative: {})", reason, keyCount, total);
  }

  /**
   * Shards a map of counts across the admitted targets. The map form is the direct-publish path;
   * {@link #shardCounts(TideSnapshot, Admission)} is the counts path. Both land in the same
   * structure-of-arrays bucket, so the dispatcher and the wire never reintroduce a boxed entry.
   */
  private Shards shardCounts(Map<String, Long> counts, Admission admission) {
    Shards shards = new Shards(admission, counts.size());
    for (Map.Entry<String, Long> entry : counts.entrySet()) {
      Long count = entry.getValue();
      if (count == null) {
        continue;
      }
      shards.add(entry.getKey(), count);
    }
    return shards;
  }

  /**
   * Shards a flat tide snapshot across multiple admitted targets without boxing a single count.
   */
  private Shards shardCounts(TideSnapshot batch, Admission admission) {
    String[] keys = batch.keys();
    long[] counts = batch.counts();
    Shards shards = new Shards(admission, batch.size());
    for (int i = 0, n = batch.size(); i < n; i++) {
      shards.add(keys[i], counts[i]);
    }
    return shards;
  }

  /**
   * One flush's shards, ordered with {@code ACTIVE} buckets before {@code WARMING} buckets so
   * enqueue order always favors active traffic. Every key routes against the admission's captured
   * {@link ConsistentHashRing.RingSnapshot}, preventing mid-flush ring tearing.
   */
  private final class Shards implements ConsistentHashRing.TargetConsumer {

    private final ConsistentHashRing.RingSnapshot snapshot;
    private final Map<String, Integer> bucketIndex;
    private final ShardBucket[] orderedBuckets;
    private final Predicate<String> admitted;
    private final @Nullable ShardBucket sole;
    private final boolean dualReport;

    private @Nullable String currentKey;
    private long currentCount;

    Shards(Admission admission, int keyCount) {
      int targetCount = admission.count();
      int perShard = Math.max(1, keyCount / Math.max(1, targetCount));
      this.snapshot = admission.snapshot();
      this.dualReport = admission.dualReport();
      this.orderedBuckets = new ShardBucket[targetCount];
      this.bucketIndex = new HashMap<>(CollectionSizing.capacity(targetCount));
      for (int i = 0; i < targetCount; i++) {
        orderedBuckets[i] = new ShardBucket(perShard);
        bucketIndex.put(admission.targets()[i], i);
      }
      this.admitted = bucketIndex::containsKey;
      this.sole = targetCount == 1 ? orderedBuckets[0] : null;
    }

    ShardBucket[] orderedBuckets() {
      return orderedBuckets;
    }

    void add(String key, long count) {
      if (key == null || count <= 0L) {
        return;
      }
      ShardBucket bucket = sole;
      if (bucket != null) {
        bucket.add(key, count);
        return;
      }
      if (dualReport) {
        routeDual(key, count);
      } else {
        ShardBucket primary = routePrimary(key);
        if (primary != null) {
          primary.add(key, count);
        }
      }
    }

    private void routeDual(String key, long count) {
      currentKey = key;
      currentCount = count;
      try {
        snapshot.locateTargets(key, this);
      } catch (RuntimeException e) {
        noteUnroutable(key, "locateTargets failed: " + e.getMessage());
      } finally {
        currentKey = null;
      }
    }

    @Override
    public void accept(String primary, @Nullable String warming) {
      String key = currentKey;
      if (key == null) {
        return;
      }
      Integer primaryIdx = bucketIndex.get(primary);
      if (primaryIdx == null) {
        ShardBucket fallback = routePrimaryFallback(key);
        if (fallback != null) {
          fallback.add(key, currentCount);
        }
      } else {
        orderedBuckets[primaryIdx].add(key, currentCount);
      }
      if (warming != null) {
        Integer warmingIdx = bucketIndex.get(warming);
        // An unadmitted newly joined warming node is skipped until the next tide.
        if (warmingIdx != null && !warmingIdx.equals(primaryIdx)) {
          orderedBuckets[warmingIdx].add(key, currentCount);
        }
      }
    }

    private @Nullable ShardBucket routePrimary(String key) {
      try {
        String primary = snapshot.locatePrimary(key);
        Integer index = primary == null ? null : bucketIndex.get(primary);
        if (index != null) {
          return orderedBuckets[index];
        }
        return routePrimaryFallback(key);
      } catch (RuntimeException e) {
        noteUnroutable(key, "locatePrimary failed: " + e.getMessage());
        return null;
      }
    }

    private @Nullable ShardBucket routePrimaryFallback(String key) {
      String fallback = snapshot.locatePrimary(key, admitted);
      if (fallback == null) {
        noteUnroutable(key, "locatePrimary returned null");
        return null;
      }
      Integer index = bucketIndex.get(fallback);
      if (index == null) {
        noteUnroutable(key, "locatePrimary returned unadmitted node: " + fallback);
        return null;
      }
      return orderedBuckets[index];
    }
  }

  /**
   * Enqueues a single-target tide snapshot without allocating {@link Shards}, {@link HashMap},
   * {@link Predicate}, or {@link ShardBucket}. Compacts into fresh arrays only if any entry carries
   * a {@code null} key or non-positive count.
   */
  private void enqueueSingleTarget(TideSnapshot batch, Admission admission) {
    int n = batch.size();
    String[] keys = batch.keys();
    long[] counts = batch.counts();
    for (int i = 0; i < n; i++) {
      if (keys[i] == null || counts[i] <= 0L) {
        enqueueFilteredSingleTarget(keys, counts, n, i, admission);
        return;
      }
    }
    long deadlineNanos =
      queueOfferTimeoutMs > 0 ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(queueOfferTimeoutMs) : 0L;
    enqueueTarget(
      admission.targets()[0],
      admission.epochs()[0],
      admission.timestamp(),
      admission.dispatcher(),
      keys,
      counts,
      n,
      TimeSource.monotonicMillis(),
      deadlineNanos,
      false
    );
  }

  private void enqueueFilteredSingleTarget(String[] keys, long[] counts, int n, int firstInvalid, Admission admission) {
    int size = firstInvalid;
    long[] validCounts = new long[n - 1];
    String[] validKeys = new String[n - 1];
    if (firstInvalid > 0) {
      System.arraycopy(keys, 0, validKeys, 0, firstInvalid);
      System.arraycopy(counts, 0, validCounts, 0, firstInvalid);
    }
    for (int i = firstInvalid + 1; i < n; i++) {
      String key = keys[i];
      long count = counts[i];
      if (key != null && count > 0L) {
        validKeys[size] = key;
        validCounts[size] = count;
        size++;
      }
    }
    if (size == 0) {
      return;
    }
    long deadlineNanos =
      queueOfferTimeoutMs > 0 ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(queueOfferTimeoutMs) : 0L;
    enqueueTarget(
      admission.targets()[0],
      admission.epochs()[0],
      admission.timestamp(),
      admission.dispatcher(),
      validKeys,
      validCounts,
      size,
      TimeSource.monotonicMillis(),
      deadlineNanos,
      false
    );
  }

  /**
   * Offers all sharded batches to the admitted {@link Dispatcher}: {@code ACTIVE} buckets enqueue
   * first under the shared whole-flush timeout budget, then {@code WARMING} dual-report buckets
   * enqueue non-blocking ({@code offer(batch, 0)}) so a slow warming Worker never stalls active
   * traffic. During cold bootstrap ({@code !admission.dualReport()}), warming buckets are the
   * primary targets and share the full offer budget with zero dual-report count.
   *
   * @param shards    per-target shard buckets ordered active-first
   * @param admission the admitted dispatcher, ring snapshot, flush timestamp and Worker epochs
   */
  private void enqueueShards(Shards shards, Admission admission) {
    long timestamp = admission.timestamp();
    Dispatcher current = admission.dispatcher();
    long enqueuedAt = TimeSource.monotonicMillis();
    ShardBucket[] buckets = shards.orderedBuckets();
    long deadlineNanos =
      queueOfferTimeoutMs > 0 ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(queueOfferTimeoutMs) : 0L;

    for (int i = 0, n = admission.count(); i < n; i++) {
      ShardBucket bucket = buckets[i];
      if (bucket.size == 0) {
        continue;
      }
      boolean nonBlockingWarming = admission.dualReport() && admission.warming()[i];
      enqueueTarget(
        admission.targets()[i],
        admission.epochs()[i],
        timestamp,
        current,
        bucket.keys,
        bucket.counts,
        bucket.size,
        enqueuedAt,
        nonBlockingWarming ? 0L : deadlineNanos,
        nonBlockingWarming
      );
    }
  }

  private void enqueueTarget(
    String target,
    long targetEpoch,
    long timestamp,
    Dispatcher current,
    String[] keys,
    long[] counts,
    int totalSize,
    long enqueuedAt,
    long deadlineNanos,
    boolean dualReport
  ) {
    boolean hasBudget = deadlineNanos != 0L;
    // A frame may declare neither more entries than the wire's decoder accepts nor more bytes
    // than the transport will carry. Splitting here, where the arrays are still local, keeps a
    // long-keyed shard from becoming one oversized frame the transport drops whole. A shard that
    // already fits is handed over without a copy.
    for (int offset = 0; offset < totalSize; ) {
      int size = frameSize(keys, offset, totalSize - offset, appName.length());
      boolean whole = offset == 0 && size == totalSize;
      ShardBatch batch = new ShardBatch(
        target,
        targetEpoch,
        timestamp,
        whole ? keys : Arrays.copyOfRange(keys, offset, offset + size),
        whole ? counts : Arrays.copyOfRange(counts, offset, offset + size),
        size,
        enqueuedAt
      );
      offset += size;
      long remainingNanos = hasBudget ? Math.max(0L, deadlineNanos - System.nanoTime()) : 0L;
      if (current.enqueue(batch, remainingNanos)) {
        if (dualReport) {
          dualReportedCounter.addAndGet(size);
        }
      } else {
        long dropped = droppedCounter.addAndGet(size);
        log.debug(
          "report queue full, dropped target={} keys={}, depth={}/{}, cumulativeDrops={}",
          target,
          size,
          current.depth(),
          queueCapacity,
          dropped
        );
      }
    }
  }

  /**
   * Returns how many entries, starting at {@code offset}, fit one report frame: at most
   * {@link ReportMessage#MAX_ENTRIES} and at most {@link ReportMessage#MAX_FRAME_BYTES} of encoded
   * frame — header included.
   *
   * <p>The header is part of the budget, not slack outside it: a frame carries a tag, the
   * application name, three fixed-width longs and the declared entry count before its first entry,
   * and a frame one byte over {@code MAX_FRAME_BYTES} is refused whole by the transport. Sizing the
   * entries alone let a shard fill the budget exactly and then push the header past it, so several
   * hundred healthy keys disappeared with the one overlong key that completed the frame.
   *
   * <p>Always at least one entry. A single key larger than the whole budget must reach the
   * transport, whose size guard reports it once and costs only that key; returning zero would leave
   * this loop on the same offset forever.
   *
   * @param keys          the shard's key array
   * @param offset        the first entry of the frame
   * @param remaining     entries left in the shard
   * @param appNameLength the reporting application name's length, which the header bound scales with
   * @return the entry count of the frame, at least {@code 1} when an entry remains
   */
  static int frameSize(String[] keys, int offset, int remaining, int appNameLength) {
    int limit = Math.min(remaining, ReportMessage.MAX_ENTRIES);
    long budget = ReportMessage.MAX_FRAME_BYTES - headerBytes(appNameLength);
    long bytes = 0L;
    int count = 0;
    while (count < limit) {
      long entryBytes = encodedEntryBytes(keys[offset + count]);
      if (count > 0 && bytes + entryBytes > budget) {
        break;
      }
      bytes += entryBytes;
      count++;
    }
    return count;
  }

  /**
   * Upper bound on the bytes one frame spends before its first entry: the tag, the application
   * name's length varint and UTF-8 bytes, {@code id}/{@code timestamp}/{@code targetEpoch}, and the
   * declared entry count.
   *
   * @param appNameLength the application name's length
   * @return the worst-case header size in bytes
   */
  private static long headerBytes(int appNameLength) {
    return 35L + 3L * appNameLength;
  }

  /**
   * Upper bound on one encoded entry: a varint byte length, the UTF-8 bytes of the key, and a
   * varint count. Three bytes per char covers every BMP character, and a surrogate pair spends four
   * bytes on two chars, so {@code 3 * length} holds for all valid strings; the addend covers the
   * widest key-length varint (5) and the widest positive count varint (9).
   *
   * @param key the entry's key
   * @return the entry's worst-case encoded size
   */
  private static long encodedEntryBytes(String key) {
    return 3L * key.length() + 14L;
  }

  /**
   * Increments {@link #unroutableDropCounter} and logs the unroutable key or target at DEBUG level.
   *
   * @param key    the key or target identifier
   * @param reason diagnostic reason
   */
  private void noteUnroutable(String key, String reason) {
    long total = unroutableDropCounter.incrementAndGet();
    log.debug("{} for key={}, cumulativeUnroutable={}", reason, key, total);
  }

  /**
   * Reporter lifecycle state; {@link #FAILED} may retry {@link #start()}, whereas {@link #STOPPED}
   * is terminal.
   */
  private enum State {
    NEW,
    STARTING,
    RUNNING,
    FAILED,
    STOPPED,
  }

  /**
   * Per-flush admission snapshot capturing the active dispatcher, wire wall-clock timestamp and
   * parallel arrays of admitted Worker node IDs and epochs.
   *
   * @param dispatcher active dispatcher captured at admission
   * @param timestamp  wall-clock milliseconds stamped on every shard batch
   * @param targets    admitted Worker node IDs, valid over {@code [0, count)}
   * @param epochs     captured epochs parallel to {@code targets}, valid over {@code [0, count)}
   * @param count      number of admitted Workers (positive)
   */
  private record Admission(
    Dispatcher dispatcher,
    ConsistentHashRing.RingSnapshot snapshot,
    long timestamp,
    String[] targets,
    long[] epochs,
    boolean[] warming,
    int count,
    boolean dualReport
  ) {}

  /**
   * One target Worker's shard while it is being assembled: parallel arrays that grow by doubling.
   *
   * <p>The bucket is confined to one routing pass and is never mutated after its batch is offered,
   * so the dispatcher and the wire can read the arrays without a copy.
   */
  private static final class ShardBucket {

    String[] keys;
    long[] counts;
    int size;

    ShardBucket(int initialCapacity) {
      this.keys = new String[Math.max(1, initialCapacity)];
      this.counts = new long[Math.max(1, initialCapacity)];
    }

    void add(String key, long count) {
      if (size == keys.length) {
        int next = keys.length << 1;
        keys = Arrays.copyOf(keys, next);
        counts = Arrays.copyOf(counts, next);
      }
      keys[size] = key;
      counts[size] = count;
      size++;
    }
  }

  /**
   * Batch of per-key counts destined for one Worker target.
   *
   * @param target      the target Worker node ID
   * @param targetEpoch the target Worker's epoch captured at routing time
   * @param timestamp   wall-clock milliseconds when the batch was assembled (sent on the wire)
   * @param keys        per-key names, valid over {@code [0, size)}
   * @param counts      positive counts parallel to {@code keys}
   * @param size        number of valid entries
   * @param enqueuedAt  monotonic milliseconds at enqueue time for staleness checks
   */
  record ShardBatch(
    String target,
    long targetEpoch,
    long timestamp,
    String[] keys,
    long[] counts,
    int size,
    long enqueuedAt
  ) {}

  /**
   * Bounded work queue and consumer pool executing non-blocking report publishes.
   *
   * <p>Every {@link ReportSink#publish} call is a non-blocking hand-off to a stream or another
   * non-blocking sink, so this dispatcher owns no publish timer or per-batch interrupt deadline
   * (design decisions: reporting). A blocking sink is outside this contract.
   */
  final class Dispatcher {

    private static final long STALE_BATCH_MS = 5_000L;
    private static final long SHUTDOWN_AWAIT_SECONDS = 2L;

    private final ExecutorService consumers;
    private final AtomicLong droppedCount = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong expiredStaleCount = new AtomicLong();
    private final AtomicLong publishFailedCount = new AtomicLong();
    private final AtomicLong expiredDeadTargetCount = new AtomicLong();
    private final BlockingQueue<ShardBatch> queue = new LinkedBlockingQueue<>(queueCapacity);
    private volatile boolean running;

    /** Allocates the fixed consumer pool. */
    Dispatcher() {
      this.consumers = Executors.newFixedThreadPool(consumerCount, new ZetaThreadFactory("zeta-report-consumer"));
    }

    /**
     * Starts one consumer per slot. Each consumer owns a queue {@code take()}, so the pool's size is
     * the maximum number of publishes in flight and the queue is the only backpressure.
     */
    void start() {
      running = true;
      for (int i = 0; i < consumerCount; i++) {
        // execute(), not submit(): the discarded Future of submit() captures any Error the loop
        // throws and swallows it, so an OOM or linkage failure killed one consumer thread silently
        // and permanently halved the publish capacity.
        consumers.execute(this::consumeLoop);
      }
    }

    /**
     * Offers {@code batch} to the bounded work queue, waiting up to {@code timeoutNanos} for space.
     *
     * @param batch        the shard batch to enqueue
     * @param timeoutNanos remaining shared offer budget in nanoseconds ({@code <= 0} for non-blocking)
     * @return {@code true} if the batch was accepted
     */
    boolean enqueue(ShardBatch batch, long timeoutNanos) {
      if (!running) {
        droppedCount.incrementAndGet();
        return false;
      }
      try {
        boolean accepted =
          timeoutNanos > 0L ? queue.offer(batch, timeoutNanos, TimeUnit.NANOSECONDS) : queue.offer(batch);
        // Withdraw if shutdown flipped running concurrently after offer succeeded.
        if (!accepted || (!running && queue.remove(batch))) {
          droppedCount.incrementAndGet();
          return false;
        }
        return true;
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        droppedCount.incrementAndGet();
        return false;
      }
    }

    /**
     * Stops the consumer pool idempotently, waiting briefly for termination and clearing any
     * abandoned queued batches.
     */
    void shutdown() {
      if (!closed.compareAndSet(false, true)) {
        return;
      }
      running = false;
      consumers.shutdownNow();
      try {
        if (!consumers.awaitTermination(SHUTDOWN_AWAIT_SECONDS, TimeUnit.SECONDS)) {
          log.debug("ReportDispatcher consumers did not terminate within {}s", SHUTDOWN_AWAIT_SECONDS);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        log.warn("ReportDispatcher shutdown interrupted while waiting for consumers to terminate");
      }

      int abandoned = queue.size();
      queue.clear();
      log.info(
        "ReportDispatcher stopped, abandonedQueue={}, expiredDeadTarget={}, expiredStale={}, dropped={}",
        abandoned,
        expiredDeadTargetCount.get(),
        expiredStaleCount.get(),
        droppedCount.get()
      );
    }

    /**
     * Returns the current number of queued shard batches.
     *
     * @return queue depth
     */
    int depth() {
      return queue.size();
    }

    /**
     * Returns the count of batches discarded because their target Worker incarnation died.
     *
     * @return dead-target expiry count
     */
    long expiredDeadTarget() {
      return expiredDeadTargetCount.get();
    }

    /**
     * Returns the count of batches discarded after exceeding {@link #STALE_BATCH_MS} in the queue.
     *
     * @return stale-batch expiry count
     */
    long expiredStale() {
      return expiredStaleCount.get();
    }

    /**
     * Returns the count of batches dropped due to queue saturation, interruption, or shutdown.
     *
     * @return dropped batch count
     */
    long dropped() {
      return droppedCount.get();
    }

    /**
     * Returns the count of batches refused by {@link ReportSink#publish}.
     *
     * @return publish failure count
     */
    long publishFailed() {
      return publishFailedCount.get();
    }

    /**
     * Main consumer loop draining {@link #queue} until {@link #running} becomes {@code false}.
     *
     * <p>A {@code take()} interrupted while still running is a stray interrupt from the pool's
     * shutdown handshake rather than a publish deadline; it is cleared and the loop continues.
     */
    private void consumeLoop() {
      while (running) {
        ShardBatch batch;
        try {
          batch = queue.take();
        } catch (InterruptedException e) {
          if (running) {
            continue;
          }
          log.debug("Report consumer interrupted, shutting down");
          Thread.currentThread().interrupt();
          break;
        }
        processBatch(batch);
      }
    }

    /**
     * Validates target incarnation and staleness for one {@link ShardBatch}, then publishes it.
     *
     * <p>The health probe can throw; the batch is then counted as dropped and the consumer survives.
     * The publish itself is a non-blocking hand-off returning {@code false} on refusal, so no
     * watchdog or interrupt cleanup exists: a refused send is counted and the loop continues.
     *
     * @param batch the dequeued shard batch
     */
    private void processBatch(ShardBatch batch) {
      boolean deadTarget;
      try {
        deadTarget = !healthView.isCurrentIncarnation(batch.target(), batch.targetEpoch());
      } catch (RuntimeException e) {
        droppedCount.incrementAndGet();
        log.warn("Health check failed for target={}, dropping report batch", batch.target(), e);
        return;
      }

      boolean stale = TimeSource.monotonicMillis() - batch.enqueuedAt() > STALE_BATCH_MS;
      if (deadTarget || stale) {
        (deadTarget ? expiredDeadTargetCount : expiredStaleCount).incrementAndGet();
        return;
      }

      boolean sent;
      try {
        sent = reportSink.publish(
          batch.target(),
          new ReportMessage(
            TimeSource.currentTimeMillis(),
            appName,
            batch.timestamp(),
            batch.targetEpoch(),
            batch.keys(),
            batch.counts(),
            batch.size()
          )
        );
      } catch (RuntimeException e) {
        publishFailedCount.incrementAndGet();
        log.warn("Report sink threw while publishing batch for target={}, keys={}", batch.target(), batch.size(), e);
        return;
      }
      if (!sent) {
        publishFailedCount.incrementAndGet();
        log.debug("Report sink refused batch for target={}, keys={}", batch.target(), batch.size());
      }
    }
  }
}
