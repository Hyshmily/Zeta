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

import static io.github.hyshmily.zeta.constants.ZetaConstants.NO_SYNC_PUBLISHER_MESSAGE;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncEntry;
import io.github.hyshmily.zeta.util.Internal;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BooleanSupplier;
import java.util.function.LongPredicate;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.DisposableBean;

/**
 * Single send outlet of the sync plane: a lossy deferred buffer for REFRESH broadcasts and an
 * immediate dispatch path for the INVALIDATE family.
 *
 * <p><b>Causal cancellation.</b> Every INVALIDATE operation cancels buffered REFRESH records for
 * affected keys at or below the invalidation version before publishing, ensuring a superseded
 * reload request never ships after an invalidation and re-warms deleted data on peers.
 *
 * <p><b>Version-ordered merging and deferral.</b> Concurrent records for the same key merge so the
 * strictly newest version always wins. The first record after an idle period schedules one one-shot
 * flush after {@code flushDelayMs}; the window never slides, so a record waits at most that delay.
 * Reaching {@value #MAX_PENDING_ENTRIES} entries expedites the armed flush, and a further new key is
 * refused instead of buffered, so a stalled flush cannot grow the buffer without bound.
 *
 * <p><b>Invalidations do not drop.</b> An INVALIDATE-family message whose send executor is saturated
 * is published from the caller's thread instead of being discarded: a lost invalidation leaves
 * peers serving a removed value until their hard TTL, which a refresh hint may afford and an
 * invalidation may not.
 *
 * <p><b>Isolation and shutdown.</b> When a dedicated {@code sendExecutor} is wired, flushed chunks
 * and invalidations run off the shared scheduler thread; without one, sends run inline. On
 * {@link #destroy()}, the final window drains synchronously on the closing thread before Spring
 * shuts down the send executor.
 */
@Slf4j
@Internal
public class BroadcastBuffer implements DisposableBean {

  /** Hard cap on pending entries: past it a new key's record is dropped and an immediate flush is forced. */
  static final int MAX_PENDING_ENTRIES = 100_000;

  /** Upper bound of detached entries submitted to the send executor per chunk. */
  private static final int SEND_CHUNK_SIZE = 1024;

  private final @Nullable CacheSyncPublisher publisher;
  private final ScheduledExecutorService scheduler;
  private final @Nullable Executor sendExecutor;
  private final long flushDelayMs;

  /**
   * Guards the {@link #pending} map reference swap: records and cancellations hold the read lock
   * concurrently, while {@link #drain} acquires the write lock solely to swap in a fresh map and
   * publish {@link #closed}.
   */
  private final ReentrantReadWriteLock swapLock = new ReentrantReadWriteLock();

  /** Cumulative REFRESH broadcasts this buffer never buffered: send-executor rejection or entry cap. */
  private final AtomicLong saturationDropCounter = new AtomicLong();

  /** Cumulative REFRESH broadcasts that failed at the publisher layer. */
  private final AtomicLong sendFailureCounter = new AtomicLong();

  /** Cumulative INVALIDATE-family messages that never reached the publisher. */
  private final AtomicLong invalidatesDropped = new AtomicLong();

  /** Guards the {@link #pendingInvalidates} map reference swap during opportunistic batching. */
  private final ReentrantReadWriteLock invalidateSwapLock = new ReentrantReadWriteLock();

  /** Single-drainer claim for {@link #pendingInvalidates}. */
  private final AtomicBoolean invalidateDraining = new AtomicBoolean();

  /** Approximate entry count of {@link #pendingInvalidates} to avoid map size scans. */
  private final AtomicLong pendingInvalidateSize = new AtomicLong();

  /** Cached drain task avoiding one lambda allocation per kicked batch. */
  private final Runnable invalidateDrainTask = this::drainInvalidates;

  /** Approximate entry count of {@link #pending} to avoid {@code ConcurrentHashMap.size()} scans. */
  private final AtomicLong pendingSizeApprox = new AtomicLong();

  /** Serializes flush scheduling and cancellation. */
  private final Object scheduleLock = new Object();

  /** Published under {@link #swapLock} and {@link #invalidateSwapLock} write locks during {@link #destroy()}. */
  private volatile boolean closed;

  /** Armed deferred flush future, or {@code null} when idle; mutated only under {@link #scheduleLock}. */
  private volatile @Nullable ScheduledFuture<?> scheduledFlush;

  @GuardedBy("swapLock")
  private ConcurrentHashMap<String, Long> pending = new ConcurrentHashMap<>();

  @GuardedBy("invalidateSwapLock")
  private ConcurrentHashMap<String, Long> pendingInvalidates = new ConcurrentHashMap<>();

  /**
   * Creates a {@link BroadcastBuffer}.
   *
   * @param scheduler    the shared scheduler driving deferred flushes; must not be {@code null}
   * @param publisher    the optional sync publisher, or {@code null} in local-only mode
   * @param flushDelayMs deferral delay in milliseconds before a scheduled flush fires
   * @param sendExecutor optional dedicated executor for transport sends, or {@code null} for inline sends
   */
  public BroadcastBuffer(
    ScheduledExecutorService scheduler,
    @Nullable CacheSyncPublisher publisher,
    long flushDelayMs,
    @Nullable Executor sendExecutor
  ) {
    this.scheduler = scheduler;
    this.publisher = publisher;
    this.flushDelayMs = flushDelayMs;
    this.sendExecutor = sendExecutor;
    if (publisher != null && sendExecutor == null) {
      log.warn(
        "BroadcastBuffer created without a send executor while a sync publisher is present: " +
          "refresh sends run synchronously on the calling thread (design decisions: buffering and ordering). " +
          "Supply an executor to isolate transport sends from the shared scheduler."
      );
    }
  }

  /**
   * Buffers a REFRESH record, merging by strictly newest version per key and scheduling (or
   * forcing) a deferred flush.
   *
   * <p>When {@code stillCurrent} is provided, it is checked under the swap read lock both before
   * and after merging to close the record-then-cancel race against concurrent invalidations.
   *
   * @param key          the business key
   * @param version      the data version stamp to broadcast
   * @param stillCurrent predicate verifying {@code version} has not been superseded, or {@code null}
   */
  public void record(String key, long version, @Nullable LongPredicate stillCurrent) {
    if (publisher == null || closed) {
      return;
    }

    boolean immediate;
    swapLock.readLock().lock();
    try {
      if (closed) {
        return;
      }
      if (stillCurrent != null && !stillCurrent.test(version)) {
        return;
      }
      boolean accepted = mergeInto(key, version);
      // Re-check after publishing into pending to pair with invalidation's tombstone-then-cancel order.
      if (accepted && stillCurrent != null && !stillCurrent.test(version)) {
        cancelInBin(key, version);
        return;
      }
      // A dropped record reports below capacity too: the buffer is full by definition, so the
      // flush is expedited instead of the hint simply vanishing while the buffer stays full.
      immediate = !accepted || pendingSizeApprox.get() >= MAX_PENDING_ENTRIES;
    } finally {
      swapLock.readLock().unlock();
    }

    try {
      ensureFlushScheduled(immediate);
    } catch (RejectedExecutionException ignored) {
      log.debug("Scheduler rejected flush scheduling, flushing synchronously (key={})", key);
      flush();
    }
  }

  /**
   * Cancels any buffered REFRESH for {@code key} at or below {@code version} and dispatches a
   * single-key INVALIDATE message, micro-batching concurrent async calls into batched frames when
   * {@link #sendExecutor} is configured.
   *
   * @param key     the affected business key
   * @param version the invalidation's data version stamp
   */
  public void invalidate(String key, long version) {
    CacheSyncPublisher pub = publisherFor("INVALIDATE");
    if (pub == null) {
      return;
    }
    cancel(key, version);
    Executor executor = sendExecutor;
    if (executor == null) {
      publishInvalidate("INVALIDATE", () -> pub.broadcastInvalidate(key, version));
      return;
    }
    boolean buffered;
    invalidateSwapLock.readLock().lock();
    try {
      buffered = !closed && mergeInto(pendingInvalidates, pendingInvalidateSize, key, version, false);
    } finally {
      invalidateSwapLock.readLock().unlock();
    }
    if (!buffered) {
      // Cap exceeded or closing: publish inline so no invalidation is dropped.
      publishInvalidate("INVALIDATE", () -> pub.broadcastInvalidate(key, version));
      return;
    }
    kickInvalidateDrain(executor);
  }

  /**
   * Cancels any buffered REFRESH records superseded by {@code entries} and broadcasts one batched
   * invalidation message.
   *
   * @param entries non-null key/version pairs to invalidate
   */
  public void invalidateBatch(List<SyncEntry> entries) {
    if (entries.isEmpty()) {
      return;
    }
    CacheSyncPublisher pub = publisherFor("INVALIDATE_BATCH");
    if (pub == null) {
      return;
    }
    cancelBatch(entries);
    sendInvalidate("INVALIDATE_BATCH", () -> pub.broadcastInvalidateBatch(entries));
  }

  /**
   * Cancels buffered REFRESH records under {@code prefix} at or below {@code clearStamp} and
   * broadcasts a prefix-scoped invalidation message. Callers validate {@code prefix} at the public
   * boundary.
   *
   * @param prefix     the validated business key prefix
   * @param clearStamp the clear's data version stamp
   */
  public void invalidatePrefix(String prefix, long clearStamp) {
    CacheSyncPublisher pub = publisherFor("INVALIDATE_PREFIX");
    if (pub == null) {
      return;
    }
    cancelMatching(prefix, clearStamp);
    sendInvalidate("INVALIDATE_PREFIX", () -> pub.broadcastInvalidatePrefix(prefix, clearStamp));
  }

  /**
   * Cancels all buffered REFRESH records at or below {@code clearStamp} and broadcasts a
   * table-wide invalidation message.
   *
   * @param clearStamp the clear's data version stamp
   */
  public void invalidateAll(long clearStamp) {
    CacheSyncPublisher pub = publisherFor("INVALIDATE_ALL");
    if (pub == null) {
      return;
    }
    cancelMatching(null, clearStamp);
    sendInvalidate("INVALIDATE_ALL", () -> pub.broadcastInvalidateAll(clearStamp));
  }

  /**
   * Swaps out and flushes all pending REFRESH records, handing chunks off to {@link #sendExecutor}
   * when configured or sending inline otherwise.
   */
  public void flush() {
    drain(true, false);
  }

  /**
   * Marks the buffer closed atomically with the final map swaps and drains pending INVALIDATE and
   * REFRESH records synchronously on the closing thread.
   */
  @Override
  public void destroy() {
    drainPendingInvalidates(true);
    drain(false, true);
  }

  /**
   * Returns the cumulative count of REFRESH broadcasts that failed at the publisher since startup.
   *
   * @return total publisher send failures
   */
  public long sendFailures() {
    return sendFailureCounter.get();
  }

  /**
   * Returns the cumulative count of REFRESH broadcasts this buffer never buffered since startup:
   * send-executor rejections plus records the entry cap dropped.
   *
   * @return total refresh drops
   */
  public long saturationDrops() {
    return saturationDropCounter.get();
  }

  /**
   * Returns the cumulative count of INVALIDATE-family messages that never reached the publisher
   * since startup — the publisher reported failure, threw, or the caller path could not run.
   *
   * @return total undelivered invalidation messages
   */
  public long invalidatesDropped() {
    return invalidatesDropped.get();
  }

  /**
   * Returns the wired {@link CacheSyncPublisher} or logs a uniform debug message and returns
   * {@code null} when running without a sync publisher.
   *
   * @param op the operation name for debug logging
   * @return the publisher, or {@code null} when disabled
   */
  private @Nullable CacheSyncPublisher publisherFor(String op) {
    CacheSyncPublisher current = publisher;
    if (current != null) {
      return current;
    }
    if (log.isDebugEnabled()) {
      log.debug("send {}: {}", op, NO_SYNC_PUBLISHER_MESSAGE);
    }
    return null;
  }

  /**
   * Dispatches one immediate INVALIDATE-family publish via {@link #sendExecutor}, or inline when no
   * executor is configured or the executor refuses the task.
   *
   * <p>Saturation falls back to the caller's thread rather than dropping the message: unlike a
   * REFRESH hint, an undelivered invalidation leaves peers serving a removed value until their hard
   * TTL. Messages that still never reach the publisher — a {@code false} return or a throwing
   * publisher — are counted in {@link #invalidatesDropped}.
   *
   * @param op   the message type name for diagnostics
   * @param send the publisher invocation returning {@code true} on success
   */
  private void sendInvalidate(String op, BooleanSupplier send) {
    Executor executor = sendExecutor;
    if (executor == null) {
      publishInvalidate(op, send);
      return;
    }
    try {
      executor.execute(() -> publishInvalidate(op, send));
    } catch (RuntimeException e) {
      log.debug("Send executor rejected {}, publishing on the caller thread: {}", op, e.toString());
      publishInvalidate(op, send);
    }
  }

  private void publishInvalidate(String op, BooleanSupplier send) {
    boolean delivered;
    try {
      delivered = send.getAsBoolean();
    } catch (RuntimeException e) {
      delivered = false;
      log.warn("Failed to send {} sync message: {}", op, e.toString());
    }
    if (!delivered) {
      long total = invalidatesDropped.incrementAndGet();
      log.debug(
        "Undelivered {} sync message (cumulativeDrops={}; peers converge via the next write or hard TTL)",
        op,
        total
      );
    }
  }

  /**
   * Cancels any pending REFRESH for {@code key} whose version is at or below {@code version}.
   *
   * @param key     the business key
   * @param version the invalidation version stamp
   */
  private void cancel(String key, long version) {
    swapLock.readLock().lock();
    try {
      if (!pending.isEmpty()) {
        cancelEntry(key, version);
      }
    } finally {
      swapLock.readLock().unlock();
    }
  }

  /**
   * Cancels all pending REFRESH entries superseded by a batch of invalidation entries under a
   * single swap read-lock acquisition.
   *
   * @param entries the invalidation entries
   */
  private void cancelBatch(List<SyncEntry> entries) {
    swapLock.readLock().lock();
    try {
      if (pending.isEmpty()) {
        return;
      }
      for (SyncEntry entry : entries) {
        cancelEntry(entry.key(), entry.version());
      }
    } finally {
      swapLock.readLock().unlock();
    }
  }

  /**
   * Cancels all pending REFRESH entries matching {@code prefix} (or all entries when
   * {@code prefix} is {@code null}) at or below {@code clearStamp}.
   *
   * @param prefix     the business key prefix, or {@code null} for the entire buffer
   * @param clearStamp the clear's version stamp
   */
  private void cancelMatching(@Nullable String prefix, long clearStamp) {
    swapLock.readLock().lock();
    try {
      if (!pending.isEmpty()) {
        cancelWhere(prefix, clearStamp);
      }
    } finally {
      swapLock.readLock().unlock();
    }
  }

  /**
   * Performs a lock-free version pre-check before taking the map bin lock to cancel {@code key}.
   *
   * @param key     the business key
   * @param version the invalidation version stamp
   */
  private void cancelEntry(String key, long version) {
    Long current = pending.get(key);
    if (current == null || current > version) {
      return;
    }
    cancelInBin(key, version);
  }

  /**
   * Removes {@code key} from {@link #pending} inside the bin lock if its live version is at or
   * below {@code version}, updating the approximate entry counter atomically with removal.
   *
   * @param key     the business key
   * @param version the invalidation version stamp
   */
  private void cancelInBin(String key, long version) {
    pending.computeIfPresent(key, (k, old) -> {
      if (old > version) {
        return old;
      }
      pendingSizeApprox.decrementAndGet();
      return null;
    });
  }

  /**
   * Scans {@link #pending} and cancels every entry whose version is at or below {@code version}
   * and whose key matches {@code prefix} (if non-null).
   *
   * @param prefix  the business key prefix, or {@code null} for all keys
   * @param version the clear's version stamp
   */
  private void cancelWhere(@Nullable String prefix, long version) {
    for (Map.Entry<String, Long> entry : pending.entrySet()) {
      if (entry.getValue() <= version && (prefix == null || entry.getKey().startsWith(prefix))) {
        cancelInBin(entry.getKey(), version);
      }
    }
  }

  private void kickInvalidateDrain(Executor executor) {
    if (!invalidateDraining.compareAndSet(false, true)) {
      return;
    }
    try {
      executor.execute(invalidateDrainTask);
    } catch (RuntimeException e) {
      log.debug("Send executor rejected initial INVALIDATE drain, publishing on caller thread: {}", e.toString());
      drainInvalidatesLoop(true);
    }
  }

  private void drainInvalidates() {
    drainInvalidatesLoop(false);
  }

  /**
   * Drains pending invalidations; switches to an iterative inline loop after executor rejection
   * instead of recursing through {@link #kickInvalidateDrain}.
   */
  private void drainInvalidatesLoop(boolean inlineOnly) {
    boolean inline = inlineOnly;
    for (;;) {
      try {
        drainPendingInvalidates(false);
      } finally {
        invalidateDraining.set(false);
      }
      if (pendingInvalidateSize.get() <= 0L || closed) {
        return;
      }
      Executor executor = sendExecutor;
      if (executor == null || !invalidateDraining.compareAndSet(false, true)) {
        return;
      }
      if (inline) {
        continue;
      }
      try {
        executor.execute(invalidateDrainTask);
        return;
      } catch (RuntimeException e) {
        log.debug("Send executor rejected follow-up INVALIDATE drain, publishing on caller thread: {}", e.toString());
        inline = true;
      }
    }
  }

  private void drainPendingInvalidates(boolean close) {
    ConcurrentHashMap<String, Long> toFlush = swapBuffer(true, close);
    if (toFlush == null) {
      return;
    }
    CacheSyncPublisher pub = publisher;
    if (pub == null) {
      return;
    }
    int remaining = toFlush.size();
    if (remaining == 1) {
      Map.Entry<String, Long> only = toFlush.entrySet().iterator().next();
      publishInvalidate("INVALIDATE", () -> pub.broadcastInvalidate(only.getKey(), only.getValue()));
      return;
    }
    List<SyncEntry> chunk = new ArrayList<>(Math.min(remaining, SyncEntry.MAX_BATCH_ENTRIES));
    for (Map.Entry<String, Long> entry : toFlush.entrySet()) {
      chunk.add(new SyncEntry(entry.getKey(), entry.getValue()));
      if (chunk.size() == SyncEntry.MAX_BATCH_ENTRIES) {
        sendInvalidateChunk(pub, chunk);
        chunk.clear();
      }
    }
    if (!chunk.isEmpty()) {
      sendInvalidateChunk(pub, chunk);
    }
  }

  private void sendInvalidateChunk(CacheSyncPublisher pub, List<SyncEntry> chunk) {
    if (chunk.size() == 1) {
      SyncEntry only = chunk.get(0);
      publishInvalidate("INVALIDATE", () -> pub.broadcastInvalidate(only.key(), only.version()));
    } else {
      publishInvalidate("INVALIDATE_BATCH", () -> pub.broadcastInvalidateBatch(chunk));
    }
  }

  private boolean mergeInto(String key, long version) {
    return mergeInto(pending, pendingSizeApprox, key, version, true);
  }

  /**
   * Merges a single {@code (key, version)} record into {@code map} under the bin lock and updates
   * {@code sizeApprox}.
   *
   * <p>The entry cap bounds the map, not just the flush cadence: a record for a key that is not yet
   * buffered is refused once the cap is reached (and counted in {@link #saturationDropCounter} when
   * {@code countDrops} is set). A record for an already buffered key still merges — it adds no
   * entry.
   *
   * @param map        target buffer map guarded by its swap read lock
   * @param sizeApprox approximate entry counter paired with {@code map}
   * @param key        the business key
   * @param version    the data version stamp
   * @param countDrops whether cap refusals increment {@link #saturationDropCounter}
   * @return {@code true} when the record is buffered, {@code false} when the entry cap refused it
   */
  private boolean mergeInto(
    ConcurrentHashMap<String, Long> map,
    AtomicLong sizeApprox,
    String key,
    long version,
    boolean countDrops
  ) {
    Long existing = map.get(key);
    if (existing != null && existing >= version) {
      return true;
    }
    if (existing == null && sizeApprox.get() >= MAX_PENDING_ENTRIES) {
      if (countDrops) {
        saturationDropCounter.incrementAndGet();
      }
      return false;
    }
    return (
      map.compute(key, (k, old) -> {
        if (old == null) {
          if (sizeApprox.incrementAndGet() > MAX_PENDING_ENTRIES) {
            // Concurrent inserts in other bins can overshoot the cap by one each; undo this one.
            sizeApprox.decrementAndGet();
            if (countDrops) {
              saturationDropCounter.incrementAndGet();
            }
            return null;
          }
          return version;
        }
        return Math.max(version, old);
      }) !=
      null
    );
  }

  /**
   * Ensures a flush task is armed on {@link #scheduler}. An armed task is reused as-is, because the
   * deferral window is measured from the record that armed it; {@code immediate} cancels and replaces
   * it with a zero-delay task only when it has not fired yet.
   *
   * @param immediate {@code true} when the pending entry cap was crossed
   * @throws RejectedExecutionException if {@link #scheduler} rejects the flush task
   */
  private void ensureFlushScheduled(boolean immediate) {
    if (keepsArmedFlush(scheduledFlush, immediate)) {
      return;
    }

    synchronized (scheduleLock) {
      if (pendingSizeApprox.get() == 0L) {
        return;
      }
      if (keepsArmedFlush(scheduledFlush, immediate)) {
        return;
      }
      // Clears the field even for a fired task, where cancel(false) is a no-op.
      cancelScheduledFlush();
      scheduledFlush = scheduler.schedule(this::flush, immediate ? 0L : flushDelayMs, TimeUnit.MILLISECONDS);
    }
  }

  private static boolean keepsArmedFlush(@Nullable ScheduledFuture<?> future, boolean immediate) {
    return future != null && !future.isDone() && (!immediate || future.getDelay(TimeUnit.MILLISECONDS) <= 0L);
  }

  /**
   * Cancels and clears any armed deferred flush future. The caller must hold {@link #scheduleLock}:
   * cancellation and the {@link #scheduledFlush} write are one critical section, so a concurrent
   * {@code ensureFlushScheduled} cannot re-arm a task that this method just retired. Non-blocking
   * cancel leaves an already-running flush to finish against its swapped snapshot.
   */
  private void cancelScheduledFlush() {
    ScheduledFuture<?> current = scheduledFlush;
    if (current != null) {
      if (!current.isDone()) {
        current.cancel(false);
      }
      scheduledFlush = null;
    }
  }

  /**
   * Atomically marks the buffer closed when {@code close} is set, swaps out {@link #pending}, and
   * dispatches the swapped snapshot asynchronously or synchronously.
   *
   * @param async {@code true} to offload chunked sends to {@link #sendExecutor} when available;
   *              {@code false} to send inline on the calling thread
   * @param close {@code true} to set {@link #closed} under {@link #swapLock}'s write lock
   */
  private void drain(boolean async, boolean close) {
    ConcurrentHashMap<String, Long> toFlush;
    synchronized (scheduleLock) {
      // Cancel before swapping so any record landing in the fresh map arms a successor flush.
      cancelScheduledFlush();

      toFlush = swapBuffer(false, close);
      if (toFlush == null) {
        return;
      }
    }

    Executor executor = sendExecutor;
    if (async && executor != null) {
      submitSendChunks(toFlush, executor);
    } else {
      sendMap(toFlush);
    }
  }

  private @Nullable ConcurrentHashMap<String, Long> swapBuffer(boolean invalidates, boolean close) {
    ReentrantReadWriteLock lock = invalidates ? invalidateSwapLock : swapLock;
    AtomicLong size = invalidates ? pendingInvalidateSize : pendingSizeApprox;
    lock.writeLock().lock();
    try {
      if (close) {
        closed = true;
      }
      size.set(0L);
      ConcurrentHashMap<String, Long> current = invalidates ? pendingInvalidates : pending;
      if (current.isEmpty()) {
        return null;
      }
      if (invalidates) {
        pendingInvalidates = new ConcurrentHashMap<>();
      } else {
        pending = new ConcurrentHashMap<>();
      }
      return current;
    } finally {
      lock.writeLock().unlock();
    }
  }

  /**
   * Splits a swapped snapshot into detached chunks of at most {@value #SEND_CHUNK_SIZE} entries
   * and submits each chunk independently to {@code executor} so no chunk pins the swapped map and
   * partial rejections affect only the rejected chunk.
   *
   * @param toFlush  the quiescent swapped map
   * @param executor the dedicated send executor
   */
  private void submitSendChunks(Map<String, Long> toFlush, Executor executor) {
    int remaining = toFlush.size();
    List<SyncEntry> chunk = new ArrayList<>(Math.min(SEND_CHUNK_SIZE, remaining));
    for (Map.Entry<String, Long> entry : toFlush.entrySet()) {
      chunk.add(new SyncEntry(entry.getKey(), entry.getValue()));
      remaining--;
      if (chunk.size() == SEND_CHUNK_SIZE) {
        submitSendChunk(chunk, executor);
        if (remaining == 0) {
          return;
        }
        chunk = new ArrayList<>(Math.min(SEND_CHUNK_SIZE, remaining));
      }
    }
    if (!chunk.isEmpty()) {
      submitSendChunk(chunk, executor);
    }
  }

  /**
   * Submits a single detached chunk to {@code executor}, accounting for any submission failure in
   * {@link #saturationDropCounter} instead of propagating into caller write paths.
   *
   * @param chunk    the detached items to broadcast
   * @param executor the dedicated send executor
   */
  private void submitSendChunk(Collection<SyncEntry> chunk, Executor executor) {
    try {
      executor.execute(() -> send(chunk));
    } catch (RuntimeException e) {
      int dropped = chunk.size();
      saturationDropCounter.addAndGet(dropped);
      log.debug("Send executor refused the batch, dropping {} refresh broadcasts", dropped, e);
    }
  }

  /**
   * Sends every entry of an already-detached snapshot map on the calling thread in bounded refresh
   * batches.
   *
   * @param toFlush the quiescent swapped map, owned by this call
   */
  private void sendMap(Map<String, Long> toFlush) {
    CacheSyncPublisher pub = publisher;
    if (pub == null || toFlush.isEmpty()) {
      return;
    }
    int total = toFlush.size();
    int remaining = total;
    long failed = 0L;
    RuntimeException firstError = null;
    List<SyncEntry> chunk = new ArrayList<>(Math.min(total, SyncEntry.MAX_BATCH_ENTRIES));
    for (Map.Entry<String, Long> entry : toFlush.entrySet()) {
      chunk.add(new SyncEntry(entry.getKey(), entry.getValue()));
      remaining--;
      if (chunk.size() == SyncEntry.MAX_BATCH_ENTRIES || remaining == 0) {
        try {
          failed += pub.broadcastRefreshBatch(chunk);
        } catch (RuntimeException e) {
          failed += chunk.size();
          if (firstError == null) {
            firstError = e;
          }
        }
        chunk.clear();
      }
    }
    reportSendFailures(failed, total, firstError);
  }

  /**
   * Sends every item in {@code toFlush} to {@link #publisher} via {@code broadcastRefreshBatch}
   * and aggregates failures into one warning per chunk.
   *
   * @param toFlush the detached items to broadcast
   */
  private void send(Collection<SyncEntry> toFlush) {
    CacheSyncPublisher pub = publisher;
    if (pub == null || toFlush.isEmpty()) {
      return;
    }
    List<SyncEntry> entries = toFlush instanceof List<SyncEntry> list ? list : new ArrayList<>(toFlush);
    long failed;
    RuntimeException firstError = null;
    try {
      failed = pub.broadcastRefreshBatch(entries);
    } catch (RuntimeException e) {
      failed = entries.size();
      firstError = e;
    }
    reportSendFailures(failed, entries.size(), firstError);
  }

  /**
   * Accounts a chunk's failed REFRESH broadcasts and logs one aggregated warning for it.
   *
   * @param failed     the number of broadcasts that did not reach the publisher
   * @param total      the chunk size the failures came from
   * @param firstError the first thrown failure of the chunk, or {@code null} for plain refusals
   */
  private void reportSendFailures(long failed, int total, @Nullable RuntimeException firstError) {
    if (failed > 0L) {
      sendFailureCounter.addAndGet(failed);
      log.warn(
        "Failed to send {} of {} refresh broadcasts: {}",
        failed,
        total,
        firstError != null ? firstError.toString() : "transport send failed"
      );
    }
  }
}
