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
package io.github.hyshmily.zeta.sync.local;

import io.github.hyshmily.zeta.sync.dispatcher.KeyDispatcher;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.AppIsolationFilter;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.StampClock;
import jakarta.annotation.PreDestroy;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Inbound listener for peer cache synchronization messages (INVALIDATE, REFRESH and the clear
 * family).
 *
 * <p>Messages are filtered for app isolation and self-origin rules while being decoded, merged into
 * the node-local {@link StampClock}, and dispatched to a per-key FIFO {@link KeyDispatcher} (with a
 * dedicated shared channel for clear sweeps). Accepted mutations run asynchronously through
 * {@link DefaultSyncContext} and {@link SyncPolicy}; refused submissions fall back inline to
 * non-blocking local invalidation before the delivery is acknowledged.
 *
 * @see CacheSyncPublisher
 * @see SyncEvent
 * @see SyncPolicy
 * @see WorkerListener
 */
@Slf4j
@Internal
public class CacheSyncListener {

  /**
   * Dedicated dispatch key shared by {@code INVALIDATE_ALL} and {@code INVALIDATE_PREFIX} so
   * sweeps serialize and coalesce without colliding with any application cache key.
   */
  private static final Object CLEAR_DISPATCH_KEY = new Object() {
    @Override
    public String toString() {
      return "__zeta_clear__";
    }
  };

  /** Bit shift converting frame byte length into ~1 KB dispatcher budget weight units. */
  private static final int KB_SHIFT = 10;

  private final KeyDispatcher<SyncEvent> dispatcher;
  private final SyncPolicy policy;
  private final DefaultSyncContext context;
  private final NodeIdentity identity;
  private final AppIsolationFilter isolation;
  private final @Nullable StampClock stampClock;

  private final AtomicBoolean nodeIdCollisionWarned = new AtomicBoolean();
  private final LongAdder nodeIdCollisions = new LongAdder();
  private final LongAdder syncDispatchRejections = new LongAdder();

  /**
   * Creates a sync listener and eagerly initializes its per-key ordered {@link KeyDispatcher}.
   *
   * @param properties sync configuration providing dispatcher capacity and start-jitter bounds
   * @param scheduler  scheduler driving ordered dispatch cycles and start-jitter parks
   * @param policy     strategy governing how decoded sync messages are applied
   * @param context    framework-owned guarded write path for sync mutations
   * @param appName    application name for tenant isolation; {@code null}/blank disables it
   * @param stampClock node-local data-stamp clock, or {@code null} to skip stamp observation
   * @param identity   this instance's identity for self-filtering and node-id collision diagnostics
   */
  public CacheSyncListener(
    CacheSyncProperties properties,
    ScheduledExecutorService scheduler,
    SyncPolicy policy,
    DefaultSyncContext context,
    @Nullable String appName,
    @Nullable StampClock stampClock,
    NodeIdentity identity
  ) {
    this.policy = policy;
    this.context = context;
    this.identity = identity;
    this.stampClock = stampClock;
    this.isolation = new AppIsolationFilter(appName);
    this.dispatcher = new KeyDispatcher<>(
      scheduler,
      "cache-sync",
      this::dispatchBatch,
      properties.getMaxPendingUnits(),
      properties.getJitterMs()
    );
  }

  /**
   * Closes the ordered dispatcher on shutdown, dropping queued tasks and cancelling parked jitter
   * cycles (intentionally lossy under the at-most-once sync contract).
   */
  @PreDestroy
  public void destroy() {
    dispatcher.close();
  }

  /**
   * Entry point for one inbound peer sync frame.
   *
   * <p>The decoder applies the tenant gate and drops every echo of this instance's own fan-out
   * before the operation is read; the decoded operation then reaches the node-id collision probe
   * and the ordered dispatcher. The transport owns acknowledgement, and an unusable frame is
   * dropped rather than thrown: one bad frame must not close a stream that carries every other
   * key's traffic.
   *
   * @param frame the received frame, never {@code null}
   */
  public void onFrame(WireFrame frame) {
    WireCodec.DecodedSync decoded = WireCodec.decodeSync(
      frame,
      app -> !isolation.dropIfForeign(app, log, "sync message"),
      identity.instanceId()
    );
    if (decoded == null) {
      return;
    }
    detectNodeIdCollision(decoded.originNodeId(), decoded.originInstance());
    if (decoded.batch() != null) {
      processBatchInvalidate(decoded.batch());
      return;
    }
    SyncEvent event = Objects.requireNonNull(
      decoded.single(),
      "a decoded sync frame carries either a batch or a single event"
    );
    // Merge the peer stamp on the consumer thread; a stamp rejected by anti-drift is
    // re-allocated later on the ordered dispatcher instead of here.
    if (stampClock != null) {
      stampClock.observe(event.version());
    }
    submit(event, frame.size());
  }

  /** Returns the cumulative count of foreign-application sync messages dropped since startup. */
  public long foreignAppDrops() {
    return isolation.drops();
  }

  /** Returns the most recently dropped foreign sender app name, or {@code null} if none. */
  public @Nullable String lastForeignApp() {
    return isolation.lastForeignApp();
  }

  /** Returns the cumulative count of peer messages sharing this instance's 10-bit node id. */
  public long nodeIdCollisions() {
    return nodeIdCollisions.sum();
  }

  /** Returns the cumulative count of sync messages refused by the dispatcher and handled inline. */
  public long syncDispatchRejections() {
    return syncDispatchRejections.sum();
  }

  /**
   * Decomposes a multi-key invalidation into per-key tasks so each entry preserves per-key FIFO
   * ordering against REFRESH messages.
   *
   * @param batch the decoded batch, never {@code null}
   */
  private void processBatchInvalidate(WireCodec.ParsedSyncBatch batch) {
    if (stampClock != null && !stampClock.observe(batch.maxVersion())) {
      // Frame max was rejected by anti-drift and does not cover individual entries; probe each one.
      for (SyncEvent entry : batch.entries()) {
        stampClock.observe(entry.version());
      }
    }
    // Each entry carries only key + version, so its dispatcher budget weight stays at the 1 floor.
    for (SyncEvent entry : batch.entries()) {
      submit(entry, 0);
    }
  }

  /**
   * Submits a decoded sync event to {@link #dispatcher}, invoking {@link #onDispatchRejected}
   * inline if the dispatcher refuses admission.
   *
   * @param event     the decoded sync event
   * @param frameSize the received frame length, used for global budget weighting (~1 unit per KB)
   */
  private void submit(SyncEvent event, int frameSize) {
    // Clears share CLEAR_DISPATCH_KEY; anti-resurrection against per-key work is enforced by
    // EntryLifecycle watermarks rather than dispatcher serialization.
    Object key = event.isClear() ? CLEAR_DISPATCH_KEY : Objects.requireNonNull(event.key());
    boolean accepted = event.type().isControl()
      ? dispatcher.submitControl(key, event)
      : dispatcher.submit(key, event, 1 + (frameSize >> KB_SHIFT), event.type().needsJitter());
    if (!accepted) {
      onDispatchRejected(event);
    }
  }

  /**
   * Reduces and applies one granted dispatcher batch through {@link #context} and {@link #policy}.
   *
   * @param events non-empty batch in submission order
   */
  private void dispatchBatch(List<SyncEvent> events) {
    try {
      context.apply(Batch.reduce(events), policy);
    } catch (Exception e) {
      SyncEvent first = events.get(0);
      log.error(
        "Sync batch failed: type={}, key={}, version={}, batchSize={}",
        first.type(),
        first.key(),
        first.version(),
        events.size(),
        e
      );
    }
  }

  /**
   * No-hook fallback applied on the consumer thread when {@link #dispatcher} refuses a message,
   * converting it to an O(1) local invalidation or clear so L1 is not left stale for its hard TTL.
   *
   * @param event the refused sync event
   */
  private void onDispatchRejected(SyncEvent event) {
    syncDispatchRejections.increment();
    try {
      // Never fire user hooks on the dispatcher consumer thread so the next delivery is never stalled.
      context.fallbackEvict(event);
    } catch (Exception e) {
      log.warn("Sync drop fallback failed: type={}, key={}", event.type(), event.key(), e);
    }
  }

  /** Logs a one-shot warning when a non-self peer shares this instance's 10-bit node id. */
  private void detectNodeIdCollision(long peerNodeId, @Nullable String origin) {
    if (peerNodeId != identity.nodeId()) {
      return;
    }
    nodeIdCollisions.increment();
    if (nodeIdCollisionWarned.compareAndSet(false, true)) {
      log.warn(
        "dataVersion node id {} is shared with peer instance '{}': equal stamps from these instances are skipped in " +
          "both directions. Set a unique zeta.local.node-id (0..1023) per instance.",
        peerNodeId,
        origin
      );
    }
  }
}
