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
package io.github.hyshmily.zeta.reporting.impl;

import io.github.hyshmily.zeta.counter.TideSnapshot;
import io.github.hyshmily.zeta.reporting.CadenceTunable;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.reporting.ReportMessage;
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
import java.util.function.Consumer;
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
public class KeyReporterImpl implements KeyReporter, CadenceTunable {

  private final String appName;
  private final int consumerCount;
  private final int queueCapacity;
  private final HealthView healthView;
  private final ReportSink reportSink;
  private final ConsistentHashRing ring;
  private final int queueOfferTimeoutMs;

  /** Optional flush-cadence tuner; {@code null} keeps a fixed reporting interval. */
  private final @Nullable ReportFeedLoop intervalFeedLoop;

  /** Callback through which the cadence tuner updates the upstream tide interval. */
  private volatile @Nullable Consumer<Long> cadenceAdjuster;

  /** Keys dropped because no routable target with a captured epoch remained. */
  private final AtomicLong unroutableDropCounter = new AtomicLong();

  /** Keys dropped because no alive Worker with a valid epoch was available. */
  private final AtomicLong workerDeadDropCounter = new AtomicLong();

  /** Keys dropped because the dispatcher queue was full or shutting down. */
  private final AtomicLong droppedCounter = new AtomicLong();

  private final AtomicReference<State> state = new AtomicReference<>(State.NEW);

  /** Active dispatcher instance created on {@link #start()} and shut down on {@link #stop()}. */
  private volatile @Nullable Dispatcher dispatcher;

  /**
   * Creates a reporter with a fixed flush cadence.
   *
   * @param reportSink          channel used to send report messages
   * @param appName             application instance name stamped on every message
   * @param queueCapacity       bounded dispatcher work-queue capacity (positive; validated at {@code ZetaProperties})
   * @param queueOfferTimeoutMs shared whole-flush offer timeout budget in milliseconds (non-negative)
   * @param consumerCount       number of consumer threads draining the dispatcher queue (positive)
   * @param ring                consistent-hash ring for Worker target routing (non-null)
   * @param healthView          cluster health view supplying liveness and Worker epochs (non-null)
   */
  public KeyReporterImpl(
    ReportSink reportSink,
    String appName,
    int queueCapacity,
    int queueOfferTimeoutMs,
    int consumerCount,
    ConsistentHashRing ring,
    HealthView healthView
  ) {
    this(reportSink, appName, queueCapacity, queueOfferTimeoutMs, consumerCount, ring, healthView, null);
  }

  /**
   * Creates a reporter with an optional adaptive flush-cadence tuner.
   *
   * @param reportSink          channel used to send report messages
   * @param appName             application instance name stamped on every message
   * @param queueCapacity       bounded dispatcher work-queue capacity (positive; validated at {@code ZetaProperties})
   * @param queueOfferTimeoutMs shared whole-flush offer timeout budget in milliseconds (non-negative)
   * @param consumerCount       number of consumer threads draining the dispatcher queue (positive)
   * @param ring                consistent-hash ring for Worker target routing (non-null)
   * @param healthView          cluster health view supplying liveness and Worker epochs (non-null)
   * @param intervalFeedLoop    optional flush-cadence tuner, or {@code null} for fixed cadence
   */
  public KeyReporterImpl(
    ReportSink reportSink,
    String appName,
    int queueCapacity,
    int queueOfferTimeoutMs,
    int consumerCount,
    ConsistentHashRing ring,
    HealthView healthView,
    @Nullable ReportFeedLoop intervalFeedLoop
  ) {
    this.reportSink = reportSink;
    this.appName = appName;
    this.ring = ring;
    this.healthView = healthView;
    this.queueCapacity = queueCapacity;
    this.queueOfferTimeoutMs = queueOfferTimeoutMs;
    this.consumerCount = consumerCount;
    this.intervalFeedLoop = intervalFeedLoop;
  }

  /**
   * Registers the callback used by {@link #intervalFeedLoop} to adjust the tide interval.
   *
   * @param adjuster callback accepting the computed interval in milliseconds, or {@code null}
   */
  @Override
  public void setCadenceAdjuster(@Nullable Consumer<Long> adjuster) {
    this.cadenceAdjuster = adjuster;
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
        log.debug("KeyReporterImpl already started, skip");
        return;
      }
      if (current == State.STOPPED) {
        log.debug("KeyReporterImpl is stopped; start() ignored");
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
      ReportFeedLoop feedLoop = intervalFeedLoop;
      log.info(
        "KeyReporterImpl started: appName={}, cadence={}, queueCapacity={}, consumers={}",
        appName,
        feedLoop == null ? "fixed" : "feed-loop/" + feedLoop.mode() + " seed=" + feedLoop.intervalMs() + "ms",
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
        "Failed to start KeyReporterImpl; per-key counts will not be flushed to Worker. " +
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
   * Publishes one tide batch of key counts, feeding both empty and admitted non-empty windows into
   * the optional cadence tuner before routing to Workers.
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
        // Sample idle windows at rate zero so the cadence tuner can back off.
        sampleFeedLoop(0, batch.windowMs());
        return;
      }
      Admission admission = admit(keyCount);
      if (admission == null) {
        return;
      }
      sampleFeedLoop(keyCount, batch.windowMs());
      enqueueShards(shardCounts(batch, admission.epochs()), admission);
    } catch (Exception e) {
      log.error("Flush callback failed", e);
    }
  }

  /**
   * Publishes a batch directly without sampling the cadence tuner.
   *
   * @param counts map of key counts to route and enqueue
   */
  @Override
  public void publishDirect(Map<String, Long> counts) {
    try {
      Admission admission = admit(counts.size());
      if (admission != null) {
        enqueueShards(shardCounts(counts, admission.epochs()), admission);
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
    return new RoutingStats(unroutableDropCounter.get(), workerDeadDropCounter.get(), droppedCounter.get());
  }

  /**
   * Returns the configured adaptive cadence tuner, or {@code null} if fixed cadence is used.
   *
   * @return the {@link ReportFeedLoop}, or {@code null}
   */
  @Override
  public @Nullable ReportFeedLoop feedLoop() {
    return intervalFeedLoop;
  }

  /**
   * Performs per-flush admission: validates non-empty running state, reconciles the hash ring once,
   * and captures current epochs for all alive Workers.
   *
   * @param keyCount the flush's key count
   * @return the captured {@link Admission}, or {@code null} if the flush must be dropped
   */
  private @Nullable Admission admit(int keyCount) {
    Dispatcher current = dispatcher;
    if (keyCount <= 0 || state.get() != State.RUNNING || current == null) {
      return null;
    }

    Set<String> aliveNodes = ring.rebuildIfPossible(healthView);
    if (aliveNodes.isEmpty()) {
      dropWithoutWorker(keyCount, "No alive Worker nodes for routing");
      return null;
    }

    Map<String, Long> epochs = new HashMap<>(CollectionSizing.capacity(aliveNodes.size()));
    // One clock sample for the whole admission: the two-argument form samples the clock again for
    // every node, so a handful of Workers cost a handful of clock reads per flush for one answer.
    long now = TimeSource.monotonicMillis();
    for (String node : aliveNodes) {
      long epoch = healthView.epochOf(node);
      if (epoch != HealthView.UNKNOWN_EPOCH && healthView.isCurrentIncarnation(node, epoch, now)) {
        epochs.put(node, epoch);
      }
    }
    if (epochs.isEmpty()) {
      dropWithoutWorker(keyCount, "No Worker node has a routable epoch");
      return null;
    }
    // The map is local to this admission and only read by enqueueShards; no defensive copy is
    // needed, and the immutable-record field keeps it from being published to another writer.
    return new Admission(current, TimeSource.currentTimeMillis(), epochs);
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
   * Samples one completed flush into {@link #intervalFeedLoop} and applies the adjusted tide
   * interval when operating in {@link ReportFeedLoop.Mode#ON}.
   *
   * @param batchSize number of distinct keys in the flush
   * @param windowMs  measured monotonic window in milliseconds
   */
  private void sampleFeedLoop(int batchSize, long windowMs) {
    ReportFeedLoop feedLoop = intervalFeedLoop;
    if (feedLoop == null || windowMs <= 0L) {
      return;
    }
    try {
      ReportFeedLoop.State feedState = feedLoop.onFlushCompleted(batchSize, windowMs);
      Consumer<Long> adjuster = cadenceAdjuster;
      if (feedLoop.mode() == ReportFeedLoop.Mode.ON && adjuster != null) {
        adjuster.accept(feedState.intervalMs());
      }
    } catch (RuntimeException e) {
      log.debug("feed-loop sample failed; flush proceeds at the unchanged cadence", e);
    }
  }

  /**
   * Shards a map of counts across the admitted targets. The map form is the direct-publish path;
   * {@link #shardCounts(TideSnapshot, Map)} is the counts path. Both land in the same
   * structure-of-arrays bucket, so the dispatcher and the wire never reintroduce a boxed entry.
   */
  private Map<String, ShardBucket> shardCounts(Map<String, Long> counts, Map<String, Long> epochs) {
    Shards shards = new Shards(epochs, counts.size());
    for (Map.Entry<String, Long> entry : counts.entrySet()) {
      Long count = entry.getValue();
      if (count == null) {
        continue;
      }
      shards.add(entry.getKey(), count);
    }
    return shards.buckets();
  }

  /**
   * Shards a flat tide snapshot across the admitted targets without boxing a single count.
   */
  private Map<String, ShardBucket> shardCounts(TideSnapshot batch, Map<String, Long> epochs) {
    String[] keys = batch.keys();
    long[] counts = batch.counts();
    Shards shards = new Shards(epochs, batch.size());
    for (int i = 0, n = batch.size(); i < n; i++) {
      shards.add(keys[i], counts[i]);
    }
    return shards.buckets();
  }

  /**
   * One flush's shards: a bucket prebuilt for every admitted target, so routing a key is one map
   * read of the ring's answer instead of a membership test plus a lookup. A flush with a single
   * admitted target skips the ring entirely — FNV-1a, the virtual-node walk and the map read all
   * answer the same target.
   */
  private final class Shards {

    private final Map<String, ShardBucket> buckets;
    private final Predicate<String> admitted;
    private final @Nullable ShardBucket sole;

    Shards(Map<String, Long> epochs, int keyCount) {
      int perShard = Math.max(1, keyCount / Math.max(1, epochs.size()));
      this.buckets = new HashMap<>(CollectionSizing.capacity(epochs.size()));
      for (String target : epochs.keySet()) {
        buckets.put(target, new ShardBucket(perShard));
      }
      this.admitted = epochs::containsKey;
      this.sole = epochs.size() == 1 ? buckets.get(epochs.keySet().iterator().next()) : null;
    }

    Map<String, ShardBucket> buckets() {
      return buckets;
    }

    void add(String key, long count) {
      if (key == null || count <= 0L) {
        return;
      }
      ShardBucket bucket = sole;
      if (bucket == null) {
        bucket = route(key);
      }
      if (bucket != null) {
        bucket.add(key, count);
      }
    }

    private @Nullable ShardBucket route(String key) {
      try {
        // The prebuilt table is the admission test: a miss means the fast answer is not an admitted
        // target, so walk the ring again for a live admitted node.
        ShardBucket bucket = buckets.get(ring.locateNode(key));
        if (bucket != null) {
          return bucket;
        }
        String fallback = ring.locateNode(key, admitted);
        if (fallback == null) {
          noteUnroutable(key, 1, "locateNode returned null");
          return null;
        }
        ShardBucket fallbackBucket = buckets.get(fallback);
        if (fallbackBucket == null) {
          // A custom ring can name a node this flush did not admit into the prebuilt table. Dropping
          // silently would leave RoutingStats claiming the key was routed.
          noteUnroutable(key, 1, "locateNode returned unadmitted node: " + fallback);
        }
        return fallbackBucket;
      } catch (RuntimeException e) {
        noteUnroutable(key, 1, "locateNode failed: " + e.getMessage());
        return null;
      }
    }
  }

  /**
   * Offers all sharded batches to the admitted {@link Dispatcher} under one shared whole-flush
   * timeout budget, degrading to non-blocking offers once the budget is exhausted.
   *
   * @param sharded   per-target key arrays
   * @param admission the admitted dispatcher, flush timestamp and Worker epochs
   */
  private void enqueueShards(Map<String, ShardBucket> sharded, Admission admission) {
    long timestamp = admission.timestamp();
    boolean hasBudget = queueOfferTimeoutMs > 0;
    Dispatcher current = admission.dispatcher();
    long enqueuedAt = TimeSource.monotonicMillis();
    long deadlineNanos = hasBudget ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(queueOfferTimeoutMs) : 0L;

    for (Map.Entry<String, ShardBucket> entry : sharded.entrySet()) {
      String target = entry.getKey();
      ShardBucket bucket = entry.getValue();
      Long targetEpoch = admission.epochs().get(target);
      if (targetEpoch == null || bucket.size == 0) {
        continue;
      }

      // A frame may declare neither more entries than the wire's decoder accepts nor more bytes
      // than the transport will carry. Splitting here, where the arrays are still local, keeps a
      // long-keyed shard from becoming one oversized frame the transport drops whole. A shard that
      // already fits is handed over without a copy.
      for (int offset = 0; offset < bucket.size; ) {
        int size = frameSize(bucket.keys, offset, bucket.size - offset, appName.length());
        ShardBatch batch = new ShardBatch(
          target,
          targetEpoch,
          timestamp,
          offset == 0 && size == bucket.size ? bucket.keys : Arrays.copyOfRange(bucket.keys, offset, offset + size),
          offset == 0 && size == bucket.size ? bucket.counts : Arrays.copyOfRange(bucket.counts, offset, offset + size),
          size,
          enqueuedAt
        );
        offset += size;
        long remainingNanos = hasBudget ? Math.max(0L, deadlineNanos - System.nanoTime()) : 0L;
        if (!current.enqueue(batch, remainingNanos)) {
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
   * @param count  number of keys dropped
   * @param reason diagnostic reason
   */
  private void noteUnroutable(String key, int count, String reason) {
    long total = unroutableDropCounter.addAndGet(count);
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
   * target Worker epochs.
   *
   * @param dispatcher active dispatcher captured at admission
   * @param timestamp  wall-clock milliseconds stamped on every shard batch
   * @param epochs     map from admitted Worker node ID to captured epoch, owned by this admission
   *                   and never mutated after it is published
   */
  private record Admission(Dispatcher dispatcher, long timestamp, Map<String, Long> epochs) {}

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
     * Returns the count of batches whose {@link ReportSink#publish} call threw an exception.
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
     * The publish itself is a non-blocking hand-off, so no watchdog or interrupt cleanup exists: a
     * throwing sink is counted and the loop continues with the next batch.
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

      try {
        reportSink.publish(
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
        log.warn("Failed to publish report batch for target={}, keys={}", batch.target(), batch.size(), e);
      }
    }
  }
}
