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

import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.sync.SyncEvent;
import io.github.hyshmily.zeta.sync.SyncPolicy;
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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Inbound receiver for peer cache synchronization messages (INVALIDATE, REFRESH and the clear
 * family).
 *
 * <p>Messages are filtered for app isolation and self-origin rules while being decoded, merged into
 * the node-local {@link StampClock}, and dispatched to a per-key FIFO {@link KeyDispatcher} (with a
 * dedicated shared channel for clear sweeps). Accepted mutations run asynchronously through
 * {@link SyncContext} and {@link SyncPolicy}; refused submissions fall back inline to
 * non-blocking local invalidation before the delivery is acknowledged.
 *
 * @see CacheSyncPublisher
 * @see SyncEvent
 * @see SyncPolicy
 * @see WorkerListener
 */
@Slf4j
@Internal
public class SyncReceiver {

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

  private final SyncPolicy policy;
  private final SyncContext context;
  private final NodeIdentity identity;
  private final AppIsolationFilter isolation;
  private final @Nullable StampClock stampClock;
  private final Supplier<RandomGenerator> randomSource;
  private final KeyDispatcher<SyncEvent> dispatcher;
  private final Predicate<@Nullable String> syncTenant;

  private final LongAdder nodeIdCollisions = new LongAdder();
  private final LongAdder syncDispatchRejections = new LongAdder();
  private volatile boolean closed;

  /**
   * One bit per 10-bit node id observed on the wire, so a heal picks an id no peer is using. The
   * words are only ever set, so a steady state costs one volatile read and no atomic RMW.
   */
  private final AtomicLongArray observedPeerNodes = new AtomicLongArray(1 << (NodeIdentity.NODE_BITS - 6));

  /** Serializes the two-step reassignment of the identity and the stamp clock. */
  private final Object nodeIdHealLock = new Object();

  /**
   * Creates a sync receiver and eagerly initializes its per-key ordered {@link KeyDispatcher}.
   *
   * @param properties sync configuration providing dispatcher capacity and start-jitter bounds
   * @param scheduler  scheduler driving ordered dispatch cycles and start-jitter parks
   * @param policy     strategy governing how decoded sync messages are applied
   * @param context    framework-owned guarded write path for sync mutations
   * @param appName    application name for tenant isolation; {@code null}/blank disables it
   * @param stampClock node-local data-stamp clock, or {@code null} to skip stamp observation
   * @param identity   this instance's identity for self-filtering and node-id collision diagnostics
   */
  public SyncReceiver(
    CacheSyncProperties properties,
    ScheduledExecutorService scheduler,
    SyncPolicy policy,
    SyncContext context,
    @Nullable String appName,
    @Nullable StampClock stampClock,
    NodeIdentity identity
  ) {
    this(properties, scheduler, policy, context, appName, stampClock, identity, ThreadLocalRandom::current);
  }

  /**
   * Creates a sync receiver with an injectable random source for node-id collision healing.
   *
   * @param properties   sync configuration providing dispatcher capacity and start-jitter bounds
   * @param scheduler    scheduler driving ordered dispatch cycles and start-jitter parks
   * @param policy       strategy governing how decoded sync messages are applied
   * @param context      framework-owned guarded write path for sync mutations
   * @param appName      application name for tenant isolation; {@code null}/blank disables it
   * @param stampClock   node-local data-stamp clock, or {@code null} to skip stamp observation
   * @param identity     this instance's identity for self-filtering and collision diagnostics
   * @param randomSource supplier of PRNG sources used when healing a node-id collision
   */
  public SyncReceiver(
    CacheSyncProperties properties,
    ScheduledExecutorService scheduler,
    SyncPolicy policy,
    SyncContext context,
    @Nullable String appName,
    @Nullable StampClock stampClock,
    NodeIdentity identity,
    Supplier<RandomGenerator> randomSource
  ) {
    this(properties, scheduler, policy, context, appName, stampClock, identity, randomSource, null);
  }

  public SyncReceiver(
    CacheSyncProperties properties,
    ScheduledExecutorService scheduler,
    SyncPolicy policy,
    SyncContext context,
    @Nullable String appName,
    @Nullable StampClock stampClock,
    NodeIdentity identity,
    @Nullable ZetaErrorListener errorListener
  ) {
    this(
      properties,
      scheduler,
      policy,
      context,
      appName,
      stampClock,
      identity,
      ThreadLocalRandom::current,
      errorListener
    );
  }

  public SyncReceiver(
    CacheSyncProperties properties,
    ScheduledExecutorService scheduler,
    SyncPolicy policy,
    SyncContext context,
    @Nullable String appName,
    @Nullable StampClock stampClock,
    NodeIdentity identity,
    Supplier<RandomGenerator> randomSource,
    @Nullable ZetaErrorListener errorListener
  ) {
    this.policy = policy;
    this.context = context;
    this.identity = identity;
    this.stampClock = stampClock;
    this.randomSource = Objects.requireNonNull(randomSource, "randomSource");
    this.isolation = new AppIsolationFilter(appName);
    this.syncTenant = isolation.acceptor(log, "sync message");
    this.dispatcher = new KeyDispatcher<>(
      scheduler,
      "cache-sync",
      this::dispatchBatch,
      CacheSyncProperties.MAX_PENDING_UNITS,
      properties.jitterMillis(),
      errorListener
    );
  }

  /**
   * Closes the ordered dispatcher on shutdown, dropping queued tasks and cancelling parked jitter
   * cycles (intentionally lossy under the at-most-once sync contract).
   */
  @PreDestroy
  public void destroy() {
    closed = true;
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
    if (closed) {
      return;
    }
    WireCodec.DecodedSync decoded;
    try {
      decoded = WireCodec.decodeSync(frame, syncTenant, identity.instanceId());
    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
      log.debug("Dropping malformed sync frame: {}", e.toString());
      return;
    }
    if (decoded == null) {
      return;
    }
    detectNodeIdCollision(decoded.originNodeId(), decoded.originInstance());
    if (decoded instanceof WireCodec.BatchSync batch) {
      processBatch(batch);
    } else {
      SyncEvent event = ((WireCodec.SingleSync) decoded).event();
      // Merge the peer stamp on the consumer thread; a stamp rejected by anti-drift is
      // re-allocated later on the ordered dispatcher instead of here.
      if (stampClock != null) {
        stampClock.observe(event.version());
      }
      submit(event, frame.size());
    }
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
   * Decomposes a multi-key INVALIDATE or REFRESH batch into per-key tasks so each entry preserves
   * per-key FIFO ordering; {@link #submit} routes REFRESH entries through the budget and jitter
   * park and INVALIDATE entries through the control lane.
   *
   * @param batch the decoded batch, never {@code null}
   */
  private void processBatch(WireCodec.BatchSync batch) {
    StampClock clock = this.stampClock;
    if (clock != null && !clock.observe(batch.maxVersion())) {
      // Frame max was rejected by anti-drift and does not cover individual entries; probe each one.
      for (SyncEvent entry : batch.entries()) {
        clock.observe(entry.version());
        submit(entry, 0);
      }
      return;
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
    // Control operations (INVALIDATE and clears) bypass the global budget; REFRESH values carry a
    // budget weight and start-jitter park to spread peer source reloads.
    boolean accepted = event.isRefresh()
      ? dispatcher.submit(key, event, 1 + (frameSize >> KB_SHIFT), true)
      : dispatcher.submitControl(key, event);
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
    context.apply(Batch.reduce(events), policy);
  }

  /**
   * No-hook fallback applied on the consumer thread when {@link #dispatcher} refuses a message,
   * converting it to an O(1) local invalidation or clear so L1 is not left stale for its hard TTL.
   *
   * @param event the refused sync event
   */
  private void onDispatchRejected(SyncEvent event) {
    if (closed) {
      return;
    }
    syncDispatchRejections.increment();
    try {
      // Never fire user hooks on the dispatcher consumer thread so the next delivery is never stalled.
      context.fallbackEvict(event);
    } catch (Exception e) {
      log.warn("Sync drop fallback failed: type={}, key={}", event.type(), event.key(), e);
    }
  }

  /**
   * Records one peer's node id and heals a collision with this instance's own id.
   *
   * <p>Two instances with the same node id mint stamps that compare equal, so each side's version
   * guard skips the other's writes and the pair silently stops converging.
   *
   * <p>Every observing instance heals itself unconditionally on collision, picking an independent
   * random free id; any residual collision is observed on the next frame and heals again
   * (design decisions: version stamps).
   *
   * @param peerNodeId the id carried by the decoded frame
   * @param origin     the publishing instance, or {@code null} when the frame declared none
   */
  private void detectNodeIdCollision(long peerNodeId, @Nullable String origin) {
    observeNodeId(peerNodeId);
    if (peerNodeId != identity.nodeId()) {
      return;
    }
    nodeIdCollisions.increment();

    long replacement;
    synchronized (nodeIdHealLock) {
      // Re-check under the lock: a concurrent frame may have healed this instance already.
      if (peerNodeId != identity.nodeId()) {
        return;
      }
      replacement = pickUnoccupiedNodeId(peerNodeId);
      if (stampClock != null) {
        stampClock.reassignNodeId(replacement);
      }
      identity.reassignNodeId(replacement);
    }
    // Logged outside the lock: a blocking appender must not hold up another frame's heal.
    log.warn(
      "dataVersion node id {} collided with peer '{}'; self-healed local nodeId -> {}",
      peerNodeId,
      origin,
      replacement
    );
  }

  /**
   * Records a peer node id in the observed bitmap. The plain read is the steady state: a word that
   * already holds the bit has nothing to publish, and only the first sighting of an id pays the
   * atomic OR.
   *
   * @param peerNodeId the id to record; ids outside the 10-bit range are ignored
   */
  private void observeNodeId(long peerNodeId) {
    if (peerNodeId < 0L || peerNodeId > NodeIdentity.MAX_NODE_ID) {
      return;
    }
    int id = (int) peerNodeId;
    int word = id >>> 6;
    long bit = 1L << (id & 63);
    if ((observedPeerNodes.get(word) & bit) != 0L) {
      return;
    }
    observedPeerNodes.getAndUpdate(word, current -> current | bit);
  }

  /**
   * Picks a node id no observed peer holds, starting at a random slot so two instances healing at
   * once do not scan in lockstep.
   *
   * @param current this instance's current id, never returned
   * @return an unoccupied id, or the next id when every id has been observed
   */
  private long pickUnoccupiedNodeId(long current) {
    int total = 1 << NodeIdentity.NODE_BITS;
    RandomGenerator random = randomSource.get();
    int start = random.nextInt(total);
    for (int i = 0; i < total; i++) {
      int candidate = (start + i) & (total - 1);
      if (candidate != current && (observedPeerNodes.get(candidate >>> 6) & (1L << (candidate & 63))) == 0L) {
        return candidate;
      }
    }
    // Both bitmaps can be saturated on a long-lived cluster (they are never cleared), and a
    // deterministic step would make every colliding instance advance in lockstep — the collision the
    // random scan exists to break would simply repeat one id later. Stay off `current`, but pick the
    // offset at random.
    int offset = 1 + random.nextInt(total - 1);
    return (current + offset) & NodeIdentity.MAX_NODE_ID;
  }
}
