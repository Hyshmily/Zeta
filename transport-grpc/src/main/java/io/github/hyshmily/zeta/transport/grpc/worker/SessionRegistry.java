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
package io.github.hyshmily.zeta.transport.grpc.worker;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.SessionTarget;
import io.github.hyshmily.zeta.transport.wire.ByteWriter;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Hashes;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Per-tenant Worker fan-out registry routing frames through a two-stage pipeline:
 * {@link SubscriptionBucket} (coalescing linger and single {@link WireFrame#TAG_BATCH} encode per
 * canonical subscription) into permanent {@link DeliveryShard}s (parallel per-session writes).
 *
 * <p>Lock order is strictly {@code registryLock -> bucketLock (at most one bucket) -> shardLock}.
 * {@link Session} monitors are never acquired inside {@code bucketLock} or {@code shardLock}, and
 * direct single-session sends (such as connect-time snapshots) bypass buckets straight into the
 * session's permanent shard to preserve strict FIFO ordering across subscription changes.
 */
@Internal
@Slf4j
public final class SessionRegistry implements FrameSender {

  private static final long BUCKET_SYNC_BYTE_CAPACITY = 16L * 1024L * 1024L;
  private static final long SHARD_SYNC_BYTE_CAPACITY = 16L * 1024L * 1024L;
  private static final int BUCKET_CONTROL_CAPACITY = 4_096;
  private static final int SHARD_CONTROL_CAPACITY = 4_096;
  private static final int DEFAULT_MAX_BATCH_BYTES = 64 * 1024;
  private static final int SHARD_DISPATCHES_PER_TURN = 64;
  private static final int BUCKET_SYNC_CAPACITY = 4_096;
  private static final int SHARD_SYNC_CAPACITY = 4_096;
  private static final int BUCKET_BATCHES_PER_TURN = 8;
  private static final int EXACT_EXCLUDE_THRESHOLD = 4;
  private static final int FANOUT_BATCH_FRAMES = 32;
  private static final int INITIAL_QUEUE_CAPACITY = 4;
  private static final int MAX_DELIVERY_SHARDS = 64;
  private static final Session[] EMPTY_SESSIONS = new Session[0];

  private final ReentrantLock registryLock = new ReentrantLock();

  @GuardedBy("registryLock")
  private final Map<String, Session> sessionsByInstance = new HashMap<>();

  @GuardedBy("registryLock")
  private final Map<PrefixSubscription, SubscriptionBucket> bucketsBySub = new HashMap<>();

  private final AtomicInteger liveCount = new AtomicInteger();
  private final AtomicLong dropped = new AtomicLong();
  private final AtomicLong opened = new AtomicLong();
  private final DeliveryShard[] shards;
  private final long batchLingerMillis;
  private final int maxBatchBytes;
  private final int shardMask;

  /** Immutable routing snapshot published under {@link #registryLock} for lock-free reads. */
  private volatile RoutingSnapshot routing = RoutingSnapshot.EMPTY;

  /** Executor draining buckets and delivery shards; {@code null} runs drains inline. */
  private volatile @Nullable Executor fanoutExecutor;

  /** Scheduler arming linger timers when {@link #batchLingerMillis} is positive. */
  private volatile @Nullable ScheduledExecutorService lingerScheduler;

  /** Set by {@link #closeAll()}; later registrations are refused or completed immediately. */
  private volatile boolean registryClosed;

  /** Snapshot of live bucket and session-subscription counts for observability. */
  public record SubscriptionStats(int buckets, int wildcardSessions, int prefixSessions) {
    static final SubscriptionStats EMPTY = new SubscriptionStats(0, 0, 0);
  }

  /**
   * Creates a thread-free inline registry (1 shard, 64 KiB batch ceiling, 0 ms linger).
   */
  public SessionRegistry() {
    this(1, DEFAULT_MAX_BATCH_BYTES, 0L, null, null);
  }

  /**
   * Creates a registry with {@code deliveryShards} shards and {@code maxBatchBytes} ceiling; call
   * {@link #attachExecutors(Executor, ScheduledExecutorService)} before serving live traffic.
   */
  public SessionRegistry(int deliveryShards, int maxBatchBytes, long batchLingerMillis) {
    this(deliveryShards, maxBatchBytes, batchLingerMillis, null, null);
  }

  /**
   * Creates a registry with explicit shard count, batch byte limit, linger window, and optional
   * fan-out and linger executors. Passing {@code null} for {@code fanoutExecutor} runs drains
   * inline; passing {@code null} or {@code 0} linger disables delayed coalescing.
   */
  public SessionRegistry(
    int deliveryShards,
    int maxBatchBytes,
    long batchLingerMillis,
    @Nullable Executor fanoutExecutor,
    @Nullable ScheduledExecutorService lingerScheduler
  ) {
    if (deliveryShards <= 0) {
      throw new IllegalArgumentException("deliveryShards must be positive");
    }
    if (maxBatchBytes <= 0) {
      throw new IllegalArgumentException("maxBatchBytes must be positive");
    }
    if (batchLingerMillis < 0L) {
      throw new IllegalArgumentException("batchLingerMillis must not be negative");
    }
    int count = 1;
    while (count < deliveryShards && count < MAX_DELIVERY_SHARDS) {
      count <<= 1;
    }
    this.shardMask = count - 1;
    this.maxBatchBytes = maxBatchBytes;
    this.batchLingerMillis = batchLingerMillis;
    this.shards = new DeliveryShard[count];
    for (int i = 0; i < count; i++) {
      this.shards[i] = new DeliveryShard();
    }
    this.fanoutExecutor = fanoutExecutor;
    this.lingerScheduler = lingerScheduler;
  }

  /**
   * Attaches executors for bucket/shard draining and optional linger timers. Both may be
   * {@code null} (for example while a failed {@code start()} rolls a registry back to inline mode).
   */
  public void attachExecutors(@Nullable Executor fanoutExecutor, @Nullable ScheduledExecutorService lingerScheduler) {
    this.fanoutExecutor = fanoutExecutor;
    this.lingerScheduler = lingerScheduler;
  }

  /**
   * Registers a wildcard downlink session with an optional pre-built greeting frame.
   *
   * @return the session, already closed when the registry was closed
   */
  public Session open(
    String instanceId,
    ServerCallStreamObserver<WireFrame> observer,
    @Nullable WireFrame greeting,
    int capacity,
    int byteCapacity,
    Executor drainExecutor
  ) {
    Session session = register(
      instanceId,
      observer,
      PrefixSubscription.WILDCARD,
      greeting == null ? null : () -> greeting,
      capacity,
      byteCapacity,
      drainExecutor,
      null
    );
    return Objects.requireNonNull(session);
  }

  /**
   * Registers a downlink session bound to {@code subscription} with an optional pre-built greeting.
   */
  public Session open(
    String instanceId,
    ServerCallStreamObserver<WireFrame> observer,
    PrefixSubscription subscription,
    @Nullable WireFrame greeting,
    int capacity,
    int byteCapacity,
    Executor drainExecutor
  ) {
    Session session = register(
      instanceId,
      observer,
      subscription,
      greeting == null ? null : () -> greeting,
      capacity,
      byteCapacity,
      drainExecutor,
      null
    );
    return Objects.requireNonNull(session);
  }

  /**
   * Registers a downlink session only when the registry is open and {@code accepting} holds. The
   * {@code greetingSupplier} runs only after admission succeeds, preventing side effects on
   * refused streams while ensuring the greeting precedes every broadcast frame.
   *
   * @return the registered (or concurrently cancelled) session, or {@code null} when refused
   */
  @Nullable
  Session openIfAccepting(
    String instanceId,
    ServerCallStreamObserver<WireFrame> observer,
    PrefixSubscription subscription,
    @Nullable Supplier<WireFrame> greetingSupplier,
    int capacity,
    int byteCapacity,
    Executor drainExecutor,
    BooleanSupplier accepting
  ) {
    return register(
      instanceId,
      observer,
      subscription,
      greetingSupplier,
      capacity,
      byteCapacity,
      drainExecutor,
      accepting
    );
  }

  private @Nullable Session register(
    String instanceId,
    ServerCallStreamObserver<WireFrame> observer,
    PrefixSubscription subscription,
    @Nullable Supplier<WireFrame> greetingSupplier,
    int capacity,
    int byteCapacity,
    Executor drainExecutor,
    @Nullable BooleanSupplier accepting
  ) {
    Objects.requireNonNull(subscription, "subscription must not be null");
    if (accepting != null && (registryClosed || !accepting.getAsBoolean())) {
      return null;
    }
    int shardIndex = shardIndexOf(instanceId);
    Session session = new Session(
      instanceId,
      shardIndex,
      subscription,
      observer,
      capacity,
      byteCapacity,
      maxBatchBytes,
      drainExecutor,
      this::onClosed
    );
    Session displaced = null;
    boolean refused = false;
    registryLock.lock();
    try {
      if (accepting != null && (registryClosed || !accepting.getAsBoolean())) {
        refused = session.suppressClose();
      } else if (!registryClosed && session.markRegistered()) {
        // Greeting runs only after admission succeeds and before the session is visible in any bucket.
        if (greetingSupplier != null) {
          WireFrame greeting = null;
          try {
            greeting = greetingSupplier.get();
          } catch (RuntimeException e) {
            log.warn("Greeting supplier failed for instance '{}'; opening without greeting", session.instanceId(), e);
          }
          if (greeting != null) {
            session.enqueueGreeting(greeting);
          }
        }
        // Publish order matters: move the displaced session out and rebuild the routing snapshot
        // before the new session becomes observable through sessionsByInstance/liveCount, so a
        // concurrent reader that sees the new session also sees its subscription in `routing`.
        displaced = sessionsByInstance.get(session.instanceId());
        if (displaced != null) {
          detachFromBucketLocked(displaced);
        }
        SubscriptionBucket target = getOrCreateBucketLocked(subscription);
        addToBucketLocked(target, session);
        rebuildRoutingLocked();
        sessionsByInstance.put(session.instanceId(), session);
        if (displaced == null) {
          liveCount.incrementAndGet();
        }
        opened.incrementAndGet();
      }
    } finally {
      registryLock.unlock();
    }
    if (refused) {
      return null;
    }
    // Complete displaced streams outside every lock so their cancel callbacks cannot invert locks.
    if (displaced != null) {
      displaced.close();
    }
    if (!session.registered) {
      session.close();
    } else {
      session.resume();
    }
    return session;
  }

  /**
   * Updates the subscription of the live session belonging to {@code instanceId}.
   *
   * @return a direct {@link SessionTarget} for the session when its canonical subscription changed,
   *         or {@code null} otherwise
   */
  public @Nullable SessionTarget updateSubscription(String instanceId, PrefixSubscription incoming, boolean additive) {
    Objects.requireNonNull(instanceId, "instanceId must not be null");
    Objects.requireNonNull(incoming, "incoming must not be null");
    boolean wakeShard = false;
    Session moved = null;
    int shardIndex = -1;
    registryLock.lock();
    try {
      if (registryClosed) {
        return null;
      }
      Session session = sessionsByInstance.get(instanceId);
      if (session == null || session.isClosed() || !session.registered) {
        return null;
      }
      PrefixSubscription current = session.subscription();
      PrefixSubscription next = additive ? current.union(incoming) : incoming;
      if (next.equals(current)) {
        return null;
      }
      SubscriptionBucket from = Objects.requireNonNull(session.bucket, "registered session missing bucket");
      SubscriptionBucket to = getOrCreateBucketLocked(next);
      if (from != to) {
        shardIndex = session.shardIndex;
        wakeShard = moveSessionLocked(session, from, to);
        rebuildRoutingLocked();
        moved = session;
      }
    } finally {
      registryLock.unlock();
    }
    if (wakeShard) {
      shards[shardIndex].scheduleDrain();
    }
    return moved == null ? null : targetFor(moved);
  }

  /** Offers one frame to every connected session. */
  @Override
  public int send(WireFrame frame) {
    return sendAll(frame, null);
  }

  /** Offers one frame to every connected session (alias for {@link #send(WireFrame)}). */
  public int broadcast(WireFrame frame) {
    return sendAll(frame, null);
  }

  /** Offers one frame to every connected session except {@code excludeInstanceId}. */
  public int broadcast(WireFrame frame, @Nullable String excludeInstanceId) {
    return sendAll(frame, excludeInstanceId);
  }

  @Override
  public int sendAll(WireFrame frame, @Nullable String excludeInstanceId) {
    if (liveCount.get() == 0) {
      return 0;
    }
    RoutingSnapshot current = routing;
    boolean sync = frame.tag() == WireFrame.TAG_SYNC;
    int accepted = 0;
    for (SubscriptionBucket bucket : current.allBuckets) {
      accepted += bucket.enqueue(frame, excludeInstanceId, sync);
    }
    return accepted;
  }

  @Override
  public int sendKey(String key, WireFrame frame) {
    return sendKey(key, frame, null);
  }

  @Override
  public int sendKey(String key, WireFrame frame, @Nullable String excludeInstanceId) {
    if (liveCount.get() == 0) {
      return 0;
    }
    boolean sync = frame.tag() == WireFrame.TAG_SYNC;
    return routing.sendKey(key, frame, excludeInstanceId, sync);
  }

  @Override
  public int sendPrefix(String prefix, WireFrame frame, @Nullable String excludeInstanceId) {
    if (liveCount.get() == 0) {
      return 0;
    }
    boolean sync = frame.tag() == WireFrame.TAG_SYNC;
    return routing.sendPrefix(prefix, frame, excludeInstanceId, sync);
  }

  @Override
  public boolean hasSubscriberFor(String key) {
    return liveCount.get() > 0 && routing.hasSubscriberFor(key);
  }

  /**
   * Returns a single-session {@link SessionTarget} whose direct sends bypass
   * {@link SubscriptionBucket} straight into the session's permanent {@link DeliveryShard}.
   */
  public SessionTarget targetFor(Session session) {
    DeliveryShard shard = shards[session.shardIndex];
    return new SessionTarget() {
      @Override
      public PrefixSubscription subscription() {
        return session.subscription();
      }

      @Override
      public int send(WireFrame frame) {
        if (session.isClosed()) {
          return 0;
        }
        int outcome;
        synchronized (shard) {
          outcome = shard.enqueueLocked(ShardDispatch.direct(frame, session, 1, false));
        }
        if (outcome < 0) {
          dropped.incrementAndGet();
          return 0;
        }
        if (outcome > 0) {
          shard.scheduleDrain();
        }
        return 1;
      }
    };
  }

  /** Returns the live session count. */
  public int size() {
    return liveCount.get();
  }

  /** Returns cumulative frames dropped across buckets, delivery shards, and sessions. */
  public long dropped() {
    return dropped.get();
  }

  /** Returns cumulative sessions registered since startup. */
  public long opened() {
    return opened.get();
  }

  /** Returns a lock-free snapshot of active subscription bucket and session counts. */
  public SubscriptionStats subscriptionStats() {
    return routing.stats;
  }

  /**
   * Expedites every lingering bucket and waits up to {@code timeoutMillis} for queued bucket and
   * shard work to drain before closing streams.
   */
  public void drainPending(long timeoutMillis) {
    if (timeoutMillis <= 0L) {
      return;
    }
    long deadline = TimeSource.monotonicMillis() + timeoutMillis;
    SubscriptionBucket[] liveBuckets;
    registryLock.lock();
    try {
      liveBuckets = bucketsBySub.values().toArray(SubscriptionBucket[]::new);
    } finally {
      registryLock.unlock();
    }
    for (SubscriptionBucket bucket : liveBuckets) {
      bucket.expediteLinger();
    }
    boolean interrupted = false;
    for (SubscriptionBucket bucket : liveBuckets) {
      interrupted |= bucket.awaitPending(deadline);
      if (interrupted || TimeSource.monotonicMillis() >= deadline) {
        break;
      }
    }
    if (!interrupted && TimeSource.monotonicMillis() < deadline) {
      for (DeliveryShard shard : shards) {
        interrupted |= shard.awaitPending(deadline);
        if (interrupted || TimeSource.monotonicMillis() >= deadline) {
          break;
        }
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /** Refuses further sessions, closes all buckets and shards, and completes every live session. */
  public void closeAll() {
    List<Session> live;
    registryLock.lock();
    try {
      registryClosed = true;
      liveCount.set(0);
      live = new ArrayList<>(sessionsByInstance.values());
      sessionsByInstance.clear();
      SubscriptionBucket[] buckets = bucketsBySub.values().toArray(SubscriptionBucket[]::new);
      bucketsBySub.clear();
      routing = RoutingSnapshot.EMPTY;
      for (SubscriptionBucket bucket : buckets) {
        bucket.closeQueue();
      }
      for (DeliveryShard shard : shards) {
        shard.closeQueue();
      }
    } finally {
      registryLock.unlock();
    }
    for (Session session : live) {
      session.close();
    }
  }

  private void onClosed(Session session) {
    registryLock.lock();
    try {
      // Reference-identity check prevents a displaced session's late close from removing its replacement.
      if (sessionsByInstance.remove(session.instanceId(), session)) {
        liveCount.decrementAndGet();
        detachFromBucketLocked(session);
        rebuildRoutingLocked();
      }
    } finally {
      registryLock.unlock();
    }
  }

  @GuardedBy("registryLock")
  private SubscriptionBucket getOrCreateBucketLocked(PrefixSubscription subscription) {
    return bucketsBySub.computeIfAbsent(subscription, SubscriptionBucket::new);
  }

  @GuardedBy("registryLock")
  private void addToBucketLocked(SubscriptionBucket bucket, Session session) {
    synchronized (bucket) {
      bucket.addMemberLocked(session);
      session.setBucket(bucket);
    }
  }

  @GuardedBy("registryLock")
  private void detachFromBucketLocked(Session session) {
    SubscriptionBucket bucket = session.bucket;
    if (bucket == null) {
      return;
    }
    boolean empty;
    ScheduledFuture<?> cancel = null;
    synchronized (bucket) {
      empty = bucket.removeMemberLocked(session);
      if (empty) {
        bucketsBySub.remove(bucket.subscription, bucket);
        cancel = bucket.closeQueueLocked();
      }
    }
    if (cancel != null) {
      cancel.cancel(false);
    }
  }

  @GuardedBy("registryLock")
  private boolean moveSessionLocked(Session session, SubscriptionBucket from, SubscriptionBucket to) {
    int shardIndex = session.shardIndex;
    DeliveryShard shard = shards[shardIndex];
    boolean wakeShard = false;
    ScheduledFuture<?> cancel = null;
    synchronized (from) {
      boolean empty = from.removeMemberLocked(session);
      wakeShard = from.copyCarryoverLocked(session, shard);
      if (empty) {
        bucketsBySub.remove(from.subscription, from);
        cancel = from.closeQueueLocked();
      }
    }
    if (cancel != null) {
      cancel.cancel(false);
    }
    synchronized (to) {
      to.addMemberLocked(session);
      session.setBucket(to);
    }
    return wakeShard;
  }

  @GuardedBy("registryLock")
  private void rebuildRoutingLocked() {
    if (bucketsBySub.isEmpty()) {
      routing = RoutingSnapshot.EMPTY;
      return;
    }
    SubscriptionBucket[] all = bucketsBySub.values().toArray(SubscriptionBucket[]::new);
    SubscriptionBucket wildcard = null;
    TrieBuilder builder = null;
    int wildcardSessions = 0;
    int prefixSessions = 0;
    for (int i = 0; i < all.length; i++) {
      SubscriptionBucket bucket = all[i];
      PrefixSubscription sub = bucket.subscription;
      int count = bucket.sessionCount();
      if (sub.isWildcard()) {
        wildcardSessions += count;
        wildcard = bucket;
      } else {
        prefixSessions += count;
        List<String> prefixes = sub.prefixes();
        if (!prefixes.isEmpty()) {
          if (builder == null) {
            builder = new TrieBuilder();
          }
          for (String prefix : prefixes) {
            builder.insert(prefix, bucket, i);
          }
        }
      }
    }
    RadixNode root = builder == null ? null : builder.build();
    SubscriptionStats stats = new SubscriptionStats(all.length, wildcardSessions, prefixSessions);
    routing = new RoutingSnapshot(all, wildcard, root, stats);
  }

  private int shardIndexOf(String instanceId) {
    return (int) (Hashes.mix64(instanceId) & shardMask);
  }

  private record PendingEntry(WireFrame frame, @Nullable String excludeInstanceId, boolean immediate) {}

  private record ShardDispatch(
    WireFrame frame,
    Session @Nullable [] members,
    @Nullable Session directTarget,
    @Nullable String excludeInstanceId,
    int weight,
    boolean sync
  ) {
    static ShardDispatch direct(WireFrame frame, Session target, int weight, boolean sync) {
      return new ShardDispatch(frame, null, target, null, weight, sync);
    }

    static ShardDispatch group(
      WireFrame frame,
      Session[] members,
      @Nullable String excludeInstanceId,
      int weight,
      boolean sync
    ) {
      return new ShardDispatch(frame, members, null, excludeInstanceId, weight, sync);
    }
  }

  /** Immutable routing table pairing all/wildcard bucket arrays with a compressed radix trie. */
  private static final class RoutingSnapshot {

    static final RoutingSnapshot EMPTY = new RoutingSnapshot(
      new SubscriptionBucket[0],
      null,
      null,
      SubscriptionStats.EMPTY
    );

    final SubscriptionBucket[] allBuckets;
    final @Nullable SubscriptionBucket wildcardBucket;
    final @Nullable RadixNode root;
    final SubscriptionStats stats;

    private RoutingSnapshot(
      SubscriptionBucket[] allBuckets,
      @Nullable SubscriptionBucket wildcardBucket,
      @Nullable RadixNode root,
      SubscriptionStats stats
    ) {
      this.allBuckets = allBuckets;
      this.wildcardBucket = wildcardBucket;
      this.root = root;
      this.stats = stats;
    }

    boolean hasSubscriberFor(String key) {
      if (wildcardBucket != null) {
        return true;
      }
      RadixNode node = root;
      int offset = 0;
      int keyLen = key.length();
      while (node != null) {
        if (!edgeMatchesKey(node.edge, key, offset)) {
          return false;
        }
        offset += node.edge.length();
        if (node.buckets.length > 0) {
          return true;
        }
        if (offset >= keyLen) {
          return false;
        }
        node = node.findChild(key.charAt(offset));
      }
      return false;
    }

    int sendKey(String key, WireFrame frame, @Nullable String excludeInstanceId, boolean sync) {
      int accepted = 0;
      if (wildcardBucket != null) {
        accepted += wildcardBucket.enqueue(frame, excludeInstanceId, sync);
      }
      RadixNode node = root;
      int offset = 0;
      int keyLen = key.length();
      while (node != null) {
        if (!edgeMatchesKey(node.edge, key, offset)) {
          break;
        }
        offset += node.edge.length();
        for (SubscriptionBucket bucket : node.buckets) {
          accepted += bucket.enqueue(frame, excludeInstanceId, sync);
        }
        if (offset >= keyLen) {
          break;
        }
        node = node.findChild(key.charAt(offset));
      }
      return accepted;
    }

    int sendPrefix(String prefix, WireFrame frame, @Nullable String excludeInstanceId, boolean sync) {
      int accepted = 0;
      if (wildcardBucket != null) {
        accepted += wildcardBucket.enqueue(frame, excludeInstanceId, sync);
      }
      RadixNode node = root;
      if (node == null) {
        return accepted;
      }
      if (allBuckets.length <= Long.SIZE) {
        long seenMask = 0L;
        int offset = 0;
        int prefixLen = prefix.length();
        while (node != null) {
          int remaining = prefixLen - offset;
          String edge = node.edge;
          int edgeLen = edge.length();
          int compare = Math.min(remaining, edgeLen);
          for (int i = 0; i < compare; i++) {
            if (edge.charAt(i) != prefix.charAt(offset + i)) {
              return accepted;
            }
          }
          if (remaining <= edgeLen) {
            // Walk leaves without allocating seenMask[1] on the common single-branch case.
            if (node.children.length == 0) {
              for (int i = 0; i < node.buckets.length; i++) {
                long bit = 1L << node.bucketIds[i];
                if ((seenMask & bit) == 0L) {
                  seenMask |= bit;
                  accepted += node.buckets[i].enqueue(frame, excludeInstanceId, sync);
                }
              }
              return accepted;
            }
            long[] seenHolder = { seenMask };
            return accepted + collectSubtreeFast(node, frame, excludeInstanceId, sync, seenHolder);
          }
          for (int i = 0; i < node.buckets.length; i++) {
            long bit = 1L << node.bucketIds[i];
            if ((seenMask & bit) == 0L) {
              seenMask |= bit;
              accepted += node.buckets[i].enqueue(frame, excludeInstanceId, sync);
            }
          }
          offset += edgeLen;
          node = node.findChild(prefix.charAt(offset));
        }
        return accepted;
      }
      long[] seenWords = new long[(allBuckets.length + 63) >>> 6];
      return accepted + collectPrefixWide(node, prefix, 0, frame, excludeInstanceId, sync, seenWords);
    }

    private static int collectSubtreeFast(
      RadixNode node,
      WireFrame frame,
      @Nullable String excludeInstanceId,
      boolean sync,
      long[] seenMask
    ) {
      int accepted = emitNodeFast(node, frame, excludeInstanceId, sync, seenMask);
      for (RadixNode child : node.children) {
        accepted += collectSubtreeFast(child, frame, excludeInstanceId, sync, seenMask);
      }
      return accepted;
    }

    private static int emitNodeFast(
      RadixNode node,
      WireFrame frame,
      @Nullable String excludeInstanceId,
      boolean sync,
      long[] seenMask
    ) {
      int accepted = 0;
      SubscriptionBucket[] buckets = node.buckets;
      int[] ids = node.bucketIds;
      long mask = seenMask[0];
      for (int i = 0; i < buckets.length; i++) {
        long bit = 1L << ids[i];
        if ((mask & bit) != 0L) {
          continue;
        }
        mask |= bit;
        accepted += buckets[i].enqueue(frame, excludeInstanceId, sync);
      }
      seenMask[0] = mask;
      return accepted;
    }

    private static int collectPrefixWide(
      RadixNode node,
      String prefix,
      int offset,
      WireFrame frame,
      @Nullable String excludeInstanceId,
      boolean sync,
      long[] seenWords
    ) {
      int remaining = prefix.length() - offset;
      String edge = node.edge;
      int edgeLen = edge.length();
      int compare = Math.min(remaining, edgeLen);
      for (int i = 0; i < compare; i++) {
        if (edge.charAt(i) != prefix.charAt(offset + i)) {
          return 0;
        }
      }
      if (remaining <= edgeLen) {
        return collectSubtreeWide(node, frame, excludeInstanceId, sync, seenWords);
      }
      int accepted = emitNodeWide(node, frame, excludeInstanceId, sync, seenWords);
      RadixNode child = node.findChild(prefix.charAt(offset + edgeLen));
      if (child != null) {
        accepted += collectPrefixWide(child, prefix, offset + edgeLen, frame, excludeInstanceId, sync, seenWords);
      }
      return accepted;
    }

    private static int collectSubtreeWide(
      RadixNode node,
      WireFrame frame,
      @Nullable String excludeInstanceId,
      boolean sync,
      long[] seenWords
    ) {
      int accepted = emitNodeWide(node, frame, excludeInstanceId, sync, seenWords);
      for (RadixNode child : node.children) {
        accepted += collectSubtreeWide(child, frame, excludeInstanceId, sync, seenWords);
      }
      return accepted;
    }

    private static int emitNodeWide(
      RadixNode node,
      WireFrame frame,
      @Nullable String excludeInstanceId,
      boolean sync,
      long[] seenWords
    ) {
      int accepted = 0;
      SubscriptionBucket[] buckets = node.buckets;
      int[] ids = node.bucketIds;
      for (int i = 0; i < buckets.length; i++) {
        int id = ids[i];
        int word = id >>> 6;
        long bit = 1L << (id & 63);
        if ((seenWords[word] & bit) != 0L) {
          continue;
        }
        seenWords[word] |= bit;
        accepted += buckets[i].enqueue(frame, excludeInstanceId, sync);
      }
      return accepted;
    }

    private static boolean edgeMatchesKey(String edge, String key, int offset) {
      int edgeLen = edge.length();
      if (key.length() - offset < edgeLen) {
        return false;
      }
      for (int i = 0; i < edgeLen; i++) {
        if (edge.charAt(i) != key.charAt(offset + i)) {
          return false;
        }
      }
      return true;
    }
  }

  /** Immutable compressed radix trie node carrying parallel bucket references and snapshot ids. */
  private static final class RadixNode {

    static final SubscriptionBucket[] EMPTY_BUCKETS = new SubscriptionBucket[0];
    static final RadixNode[] EMPTY_CHILDREN = new RadixNode[0];
    static final int[] EMPTY_IDS = new int[0];

    final String edge;
    final int[] bucketIds;
    final RadixNode[] children;
    final SubscriptionBucket[] buckets;

    RadixNode(String edge, SubscriptionBucket[] buckets, int[] bucketIds, RadixNode[] children) {
      this.edge = edge;
      this.buckets = buckets;
      this.bucketIds = bucketIds;
      this.children = children;
    }

    @Nullable
    RadixNode findChild(char firstChar) {
      RadixNode[] list = children;
      int lo = 0;
      int hi = list.length - 1;
      while (lo <= hi) {
        int mid = (lo + hi) >>> 1;
        char c = list[mid].edge.charAt(0);
        if (c == firstChar) {
          return list[mid];
        }
        if (c < firstChar) {
          lo = mid + 1;
        } else {
          hi = mid - 1;
        }
      }
      return null;
    }
  }

  /** Mutable builder used strictly under {@link #registryLock} when publishing a new snapshot. */
  private static final class TrieBuilder {

    private final MutableNode root = new MutableNode("");

    void insert(String prefix, SubscriptionBucket bucket, int bucketId) {
      MutableNode current = root;
      int offset = 0;
      while (offset < prefix.length()) {
        char ch = prefix.charAt(offset);
        MutableNode child = current.findChild(ch);
        if (child == null) {
          MutableNode leaf = new MutableNode(prefix.substring(offset));
          leaf.addBucket(bucket, bucketId);
          current.children.add(leaf);
          return;
        }
        int common = commonEdgeLength(child.edge, prefix, offset);
        if (common < child.edge.length()) {
          MutableNode split = new MutableNode(child.edge.substring(common));
          split.buckets.addAll(child.buckets);
          split.bucketIds.addAll(child.bucketIds);
          split.children.addAll(child.children);
          child.edge = child.edge.substring(0, common);
          child.buckets.clear();
          child.bucketIds.clear();
          child.children.clear();
          child.children.add(split);
        }
        offset += common;
        current = child;
      }
      current.addBucket(bucket, bucketId);
    }

    RadixNode build() {
      return freeze(root);
    }

    private static RadixNode freeze(MutableNode node) {
      SubscriptionBucket[] buckets = node.buckets.isEmpty()
        ? RadixNode.EMPTY_BUCKETS
        : node.buckets.toArray(SubscriptionBucket[]::new);
      int[] ids;
      if (node.bucketIds.isEmpty()) {
        ids = RadixNode.EMPTY_IDS;
      } else {
        ids = new int[node.bucketIds.size()];
        for (int i = 0; i < ids.length; i++) {
          ids[i] = node.bucketIds.get(i);
        }
      }
      RadixNode[] children;
      if (node.children.isEmpty()) {
        children = RadixNode.EMPTY_CHILDREN;
      } else {
        node.children.sort(Comparator.comparingInt(child -> child.edge.charAt(0)));
        children = new RadixNode[node.children.size()];
        for (int i = 0; i < children.length; i++) {
          children[i] = freeze(node.children.get(i));
        }
      }
      return new RadixNode(node.edge, buckets, ids, children);
    }

    private static int commonEdgeLength(String edge, String key, int offset) {
      int limit = Math.min(edge.length(), key.length() - offset);
      int i = 0;
      while (i < limit && edge.charAt(i) == key.charAt(offset + i)) {
        i++;
      }
      return i;
    }

    private static final class MutableNode {

      final List<SubscriptionBucket> buckets = new ArrayList<>(1);
      final List<MutableNode> children = new ArrayList<>(2);
      final List<Integer> bucketIds = new ArrayList<>(1);
      String edge;

      MutableNode(String edge) {
        this.edge = edge;
      }

      void addBucket(SubscriptionBucket bucket, int bucketId) {
        buckets.add(bucket);
        bucketIds.add(bucketId);
      }

      @Nullable
      MutableNode findChild(char firstChar) {
        for (MutableNode child : children) {
          if (child.edge.charAt(0) == firstChar) {
            return child;
          }
        }
        return null;
      }
    }
  }

  /**
   * Coalesces frames for one canonical {@link PrefixSubscription}, encodes each batch once per
   * bucket, and dispatches per-shard slices into permanent {@link DeliveryShard}s while holding
   * its own monitor so {@code moveSession} sees strict FIFO boundaries.
   */
  private final class SubscriptionBucket {

    @SuppressWarnings("unchecked")
    private final @Nullable Map<String, Session>[] membersByShard = new Map[shards.length];

    private final Session[][] sessionsByShard = new Session[shards.length][];
    private final PrefixSubscription subscription;
    private final Runnable drainTask = this::drain;

    @GuardedBy("this")
    private @Nullable ArrayDeque<PendingEntry> controlQueue;

    @GuardedBy("this")
    private @Nullable ArrayDeque<PendingEntry> syncQueue;

    @GuardedBy("this")
    private @Nullable ScheduledFuture<?> lingerFuture;

    private @Nullable String @Nullable [] excludeBuffer;
    private WireFrame @Nullable [] batchBuffer;

    @GuardedBy("this")
    private long controlQueuedBytes;

    @GuardedBy("this")
    private long syncQueuedBytes;

    @GuardedBy("this")
    private int immediateControlCount;

    @GuardedBy("this")
    private int totalSessions;

    @GuardedBy("this")
    private boolean lingerArmed;

    @GuardedBy("this")
    private boolean draining;

    @GuardedBy("this")
    private boolean closed;

    @GuardedBy("this")
    private long lingerGen;

    private SubscriptionBucket(PrefixSubscription subscription) {
      this.subscription = subscription;
      Arrays.fill(sessionsByShard, EMPTY_SESSIONS);
    }

    @GuardedBy("this")
    private void addMemberLocked(Session session) {
      int shardIndex = session.shardIndex;
      Map<String, Session> members = membersByShard[shardIndex];
      if (members == null) {
        members = new HashMap<>(4);
        membersByShard[shardIndex] = members;
      }
      members.put(session.instanceId(), session);
      sessionsByShard[shardIndex] = members.values().toArray(Session[]::new);
      totalSessions++;
    }

    @GuardedBy("this")
    private boolean removeMemberLocked(Session session) {
      int shardIndex = session.shardIndex;
      Map<String, Session> members = membersByShard[shardIndex];
      if (members != null && members.remove(session.instanceId(), session)) {
        sessionsByShard[shardIndex] = members.isEmpty() ? EMPTY_SESSIONS : members.values().toArray(Session[]::new);
        totalSessions--;
      }
      return totalSessions == 0;
    }

    private int sessionCount() {
      synchronized (this) {
        return totalSessions;
      }
    }

    @GuardedBy("this")
    private boolean copyCarryoverLocked(Session session, DeliveryShard shard) {
      String instanceId = session.instanceId();
      boolean wake = false;
      synchronized (shard) {
        if (controlQueue != null) {
          for (PendingEntry entry : controlQueue) {
            if (instanceId.equals(entry.excludeInstanceId)) {
              continue;
            }
            int outcome = shard.enqueueLocked(ShardDispatch.direct(entry.frame, session, 1, false));
            if (outcome < 0) {
              dropped.incrementAndGet();
            } else if (outcome > 0) {
              wake = true;
            }
          }
        }
        if (syncQueue != null) {
          for (PendingEntry entry : syncQueue) {
            if (instanceId.equals(entry.excludeInstanceId)) {
              continue;
            }
            int outcome = shard.enqueueLocked(ShardDispatch.direct(entry.frame, session, 1, true));
            if (outcome < 0) {
              dropped.incrementAndGet();
            } else if (outcome > 0) {
              wake = true;
            }
          }
        }
      }
      return wake;
    }

    private int enqueue(WireFrame frame, @Nullable String excludeInstanceId, boolean sync) {
      int size = frame.size();
      boolean immediate = !sync && isImmediate(frame);
      ScheduledFuture<?> cancel = null;
      int recipients;
      int action = 0; // 0 = none, 1 = flush now, 2 = arm linger
      long armedGen = 0L;
      synchronized (this) {
        if (closed || totalSessions == 0) {
          return 0;
        }
        recipients = totalSessions - (hasMemberLocked(excludeInstanceId) ? 1 : 0);
        if (recipients <= 0) {
          return 0;
        }
        if (!sync) {
          ArrayDeque<PendingEntry> queue = controlQueue();
          if (queue.size() >= BUCKET_CONTROL_CAPACITY) {
            dropped.addAndGet(recipients);
            return 0;
          }
          queue.addLast(new PendingEntry(frame, excludeInstanceId, immediate));
          controlQueuedBytes += size;
          if (immediate) {
            immediateControlCount++;
          }
        } else {
          ArrayDeque<PendingEntry> queue = syncQueue();
          if (queue.size() >= BUCKET_SYNC_CAPACITY || size > BUCKET_SYNC_BYTE_CAPACITY - syncQueuedBytes) {
            dropped.addAndGet(recipients);
            return 0;
          }
          queue.addLast(new PendingEntry(frame, excludeInstanceId, false));
          syncQueuedBytes += size;
        }

        if (!draining) {
          if (shouldFlushNowLocked()) {
            lingerGen++;
            lingerArmed = false;
            cancel = takeLingerFutureLocked();
            draining = true;
            action = 1;
          } else if (!lingerArmed) {
            armedGen = ++lingerGen;
            lingerArmed = true;
            action = 2;
          }
        }
      }

      if (cancel != null) {
        cancel.cancel(false);
      }
      if (action == 1) {
        scheduleDrain();
      } else if (action == 2) {
        scheduleLinger(armedGen);
      }
      return recipients;
    }

    @GuardedBy("this")
    private boolean hasMemberLocked(@Nullable String instanceId) {
      if (instanceId == null) {
        return false;
      }
      Map<String, Session> members = membersByShard[shardIndexOf(instanceId)];
      return members != null && members.containsKey(instanceId);
    }

    @GuardedBy("this")
    private ArrayDeque<PendingEntry> controlQueue() {
      ArrayDeque<PendingEntry> queue = controlQueue;
      if (queue == null) {
        queue = new ArrayDeque<>(INITIAL_QUEUE_CAPACITY);
        controlQueue = queue;
      }
      return queue;
    }

    @GuardedBy("this")
    private ArrayDeque<PendingEntry> syncQueue() {
      ArrayDeque<PendingEntry> queue = syncQueue;
      if (queue == null) {
        queue = new ArrayDeque<>(INITIAL_QUEUE_CAPACITY);
        syncQueue = queue;
      }
      return queue;
    }

    @GuardedBy("this")
    private boolean hasQueuedLocked() {
      return (controlQueue != null && !controlQueue.isEmpty()) || (syncQueue != null && !syncQueue.isEmpty());
    }

    @GuardedBy("this")
    private int queuedFramesLocked() {
      int control = controlQueue == null ? 0 : controlQueue.size();
      int sync = syncQueue == null ? 0 : syncQueue.size();
      return control + sync;
    }

    @GuardedBy("this")
    private long queuedBytesLocked() {
      return controlQueuedBytes + syncQueuedBytes;
    }

    /**
     * Returns whether a yield-to-executor drain turn should keep pulling batches. Sub-threshold
     * leftovers stop the turn so the finally block can re-arm linger and coalesce them with the
     * next arrivals instead of paying an immediate extra send.
     */
    private boolean shouldKeepDraining() {
      synchronized (this) {
        return !closed && hasQueuedLocked() && (queuedFramesLocked() >= FANOUT_BATCH_FRAMES || shouldFlushNowLocked());
      }
    }

    @GuardedBy("this")
    private boolean shouldFlushNowLocked() {
      return (
        closed ||
        immediateControlCount > 0 ||
        batchLingerMillis <= 0L ||
        lingerScheduler == null ||
        queuedFramesLocked() >= FANOUT_BATCH_FRAMES ||
        queuedBytesLocked() >= maxBatchBytes
      );
    }

    private void expediteLinger() {
      ScheduledFuture<?> cancel;
      boolean schedule;
      synchronized (this) {
        if (closed || draining || !hasQueuedLocked()) {
          return;
        }
        lingerGen++;
        lingerArmed = false;
        cancel = takeLingerFutureLocked();
        draining = true;
        schedule = true;
      }
      if (cancel != null) {
        cancel.cancel(false);
      }
      if (schedule) {
        scheduleDrain();
      }
    }

    private void onLingerExpired(long gen) {
      boolean schedule;
      synchronized (this) {
        if (closed || !lingerArmed || lingerGen != gen || draining || !hasQueuedLocked()) {
          return;
        }
        lingerArmed = false;
        lingerFuture = null;
        draining = true;
        schedule = true;
      }
      if (schedule) {
        scheduleDrain();
      }
    }

    private boolean awaitPending(long deadline) {
      for (;;) {
        ScheduledFuture<?> cancel = null;
        boolean expedite = false;
        synchronized (this) {
          if (closed || (!draining && !lingerArmed && !hasQueuedLocked())) {
            return false;
          }
          if (!draining && lingerArmed && hasQueuedLocked()) {
            lingerGen++;
            lingerArmed = false;
            cancel = takeLingerFutureLocked();
            draining = true;
            expedite = true;
          } else {
            long remainingMillis = deadline - TimeSource.monotonicMillis();
            if (remainingMillis <= 0L) {
              return false;
            }
            try {
              wait(remainingMillis);
            } catch (InterruptedException e) {
              return true;
            }
          }
        }
        if (cancel != null) {
          cancel.cancel(false);
        }
        if (expedite) {
          scheduleDrain();
        }
      }
    }

    private void closeQueue() {
      ScheduledFuture<?> cancel;
      synchronized (this) {
        cancel = closeQueueLocked();
      }
      if (cancel != null) {
        cancel.cancel(false);
      }
    }

    @GuardedBy("this")
    private @Nullable ScheduledFuture<?> closeQueueLocked() {
      closed = true;
      lingerGen++;
      lingerArmed = false;
      immediateControlCount = 0;
      controlQueuedBytes = 0L;
      syncQueuedBytes = 0L;
      if (controlQueue != null) {
        controlQueue.clear();
      }
      if (syncQueue != null) {
        syncQueue.clear();
      }
      notifyAll();
      return takeLingerFutureLocked();
    }

    @GuardedBy("this")
    private @Nullable ScheduledFuture<?> takeLingerFutureLocked() {
      ScheduledFuture<?> future = lingerFuture;
      lingerFuture = null;
      return future;
    }

    private void scheduleLinger(long gen) {
      ScheduledExecutorService scheduler = lingerScheduler;
      if (scheduler == null || batchLingerMillis <= 0L) {
        onLingerExpired(gen);
        return;
      }
      ScheduledFuture<?> scheduled;
      try {
        scheduled = scheduler.schedule(() -> onLingerExpired(gen), batchLingerMillis, TimeUnit.MILLISECONDS);
      } catch (RejectedExecutionException e) {
        onLingerExpired(gen);
        return;
      }
      boolean cancel;
      synchronized (this) {
        if (closed || !lingerArmed || lingerGen != gen) {
          cancel = true;
        } else {
          lingerFuture = scheduled;
          cancel = false;
        }
      }
      if (cancel) {
        scheduled.cancel(false);
      }
    }

    private void scheduleDrain() {
      Executor executor = fanoutExecutor;
      if (executor != null) {
        try {
          executor.execute(drainTask);
          return;
        } catch (RejectedExecutionException e) {
          // Drain inline so queued frames are not stranded with draining == true.
        }
      }
      drainLoop(false);
    }

    private void drain() {
      drainLoop(true);
    }

    private void drainLoop(boolean yieldToExecutor) {
      for (;;) {
        boolean completedNormally = false;
        boolean reschedule = false;
        boolean armLinger = false;
        long armedGen = 0L;
        try {
          int rounds = 0;
          while (!yieldToExecutor || rounds < BUCKET_BATCHES_PER_TURN) {
            long wakeShards = drainOneBatch();
            if (wakeShards < 0L) {
              break;
            }
            wakeDeliveryShards(wakeShards);
            rounds++;
            if (yieldToExecutor && !shouldKeepDraining()) {
              break;
            }
          }
          completedNormally = true;
        } finally {
          synchronized (this) {
            if (completedNormally && !closed && hasQueuedLocked()) {
              if (shouldFlushNowLocked()) {
                reschedule = true;
              } else {
                draining = false;
                armedGen = ++lingerGen;
                lingerArmed = true;
                armLinger = true;
                notifyAll();
              }
            } else {
              draining = false;
              notifyAll();
            }
          }
        }
        if (armLinger) {
          scheduleLinger(armedGen);
          return;
        }
        if (!reschedule) {
          return;
        }
        if (yieldToExecutor) {
          scheduleDrain();
          return;
        }
      }
    }

    /**
     * Pops one batch, encodes it once, and pushes per-shard slices while holding {@code this} so
     * {@code moveSession} observes exact FIFO boundaries.
     *
     * @return bitmask of delivery shards to wake, or {@code -1L} when nothing was drained
     */
    private long drainOneBatch() {
      synchronized (this) {
        if (closed) {
          return -1L;
        }
        ArrayDeque<PendingEntry> controls = controlQueue;
        if (controls != null && !controls.isEmpty()) {
          return drainControlsLocked(controls);
        }
        ArrayDeque<PendingEntry> syncs = syncQueue;
        if (syncs != null && !syncs.isEmpty()) {
          return drainSyncsLocked(syncs);
        }
        return -1L;
      }
    }

    @GuardedBy("this")
    private long drainControlsLocked(ArrayDeque<PendingEntry> controls) {
      PendingEntry first = controls.peekFirst();
      if (first == null) {
        return -1L;
      }
      if (first.excludeInstanceId != null || first.frame.tag() == WireFrame.TAG_BATCH || controls.size() == 1) {
        controls.removeFirst();
        controlQueuedBytes -= first.frame.size();
        if (first.immediate) {
          immediateControlCount--;
        }
        return totalSessions == 0 ? 0L : dispatchToShardsLocked(first.frame, first.excludeInstanceId, 1, false);
      }

      WireFrame[] buf = batchBuffer();
      int count = 0;
      long batchBytes = 2L;
      while (count < FANOUT_BATCH_FRAMES) {
        PendingEntry next = controls.peekFirst();
        if (next == null || next.excludeInstanceId != null) {
          break;
        }
        long nextBytes = nextBatchBytes(next.frame, count, batchBytes);
        if (nextBytes < 0L) {
          break;
        }
        controls.removeFirst();
        controlQueuedBytes -= next.frame.size();
        if (next.immediate) {
          immediateControlCount--;
        }
        buf[count++] = next.frame;
        batchBytes = nextBytes;
      }
      try {
        if (totalSessions == 0) {
          return 0L;
        }
        WireFrame out = count == 1 ? buf[0] : WireCodec.encodeFrameBatch(buf, count);
        return dispatchToShardsLocked(out, null, count, false);
      } finally {
        Arrays.fill(buf, 0, count, null);
      }
    }

    @GuardedBy("this")
    private long drainSyncsLocked(ArrayDeque<PendingEntry> syncs) {
      PendingEntry first = syncs.peekFirst();
      if (first == null) {
        return -1L;
      }
      if (first.frame.tag() == WireFrame.TAG_BATCH || syncs.size() == 1) {
        syncs.removeFirst();
        syncQueuedBytes -= first.frame.size();
        return totalSessions == 0 ? 0L : dispatchToShardsLocked(first.frame, first.excludeInstanceId, 1, true);
      }

      WireFrame[] buf = batchBuffer();
      @Nullable
      String[] excludes = excludeBuffer();
      int count = 0;
      long batchBytes = 2L;
      boolean sameExclude = true;
      String firstExclude = first.excludeInstanceId;
      while (count < FANOUT_BATCH_FRAMES) {
        PendingEntry next = syncs.peekFirst();
        if (next == null) {
          break;
        }
        long nextBytes = nextBatchBytes(next.frame, count, batchBytes);
        if (nextBytes < 0L) {
          break;
        }
        syncs.removeFirst();
        syncQueuedBytes -= next.frame.size();
        buf[count] = next.frame;
        excludes[count] = next.excludeInstanceId;
        if (count > 0 && sameExclude && !Objects.equals(firstExclude, next.excludeInstanceId)) {
          sameExclude = false;
        }
        count++;
        batchBytes = nextBytes;
      }
      try {
        if (totalSessions == 0) {
          return 0L;
        }
        if (count == 1) {
          return dispatchToShardsLocked(buf[0], excludes[0], 1, true);
        }
        if (sameExclude) {
          return dispatchToShardsLocked(WireCodec.encodeFrameBatch(buf, count), excludes[0], count, true);
        }
        if (totalSessions > EXACT_EXCLUDE_THRESHOLD) {
          // App decodeSync drops self-origin echoes, keeping large buckets to one shared batch.
          return dispatchToShardsLocked(WireCodec.encodeFrameBatch(buf, count), null, count, true);
        }
        long wake = 0L;
        for (int i = 0; i < count; i++) {
          wake |= dispatchToShardsLocked(buf[i], excludes[i], 1, true);
        }
        return wake;
      } finally {
        Arrays.fill(buf, 0, count, null);
        Arrays.fill(excludes, 0, count, null);
      }
    }

    @GuardedBy("this")
    private long dispatchToShardsLocked(WireFrame frame, @Nullable String excludeInstanceId, int weight, boolean sync) {
      int excludeShard = excludeInstanceId == null ? -1 : shardIndexOf(excludeInstanceId);
      long wakeMask = 0L;
      long missed = 0L;
      for (int s = 0; s < shards.length; s++) {
        Session[] members = sessionsByShard[s];
        if (members.length == 0) {
          continue;
        }
        String shardExclude = s == excludeShard ? excludeInstanceId : null;
        int recipients = members.length;
        if (shardExclude != null) {
          boolean present = false;
          for (Session member : members) {
            if (shardExclude.equals(member.instanceId())) {
              present = true;
              break;
            }
          }
          if (present && --recipients == 0) {
            continue;
          }
        }
        DeliveryShard shard = shards[s];
        int outcome;
        synchronized (shard) {
          outcome = shard.enqueueLocked(ShardDispatch.group(frame, members, shardExclude, weight, sync));
        }
        if (outcome < 0) {
          missed += (long) weight * recipients;
        } else if (outcome > 0) {
          wakeMask |= 1L << s;
        }
      }
      if (missed > 0L) {
        dropped.addAndGet(missed);
      }
      return wakeMask;
    }

    @GuardedBy("this")
    private WireFrame[] batchBuffer() {
      WireFrame[] buf = batchBuffer;
      if (buf == null) {
        buf = new WireFrame[FANOUT_BATCH_FRAMES];
        batchBuffer = buf;
      }
      return buf;
    }

    @GuardedBy("this")
    private @Nullable String[] excludeBuffer() {
      @Nullable
      String[] buf = excludeBuffer;
      if (buf == null) {
        buf = new String[FANOUT_BATCH_FRAMES];
        excludeBuffer = buf;
      }
      return buf;
    }

    private long nextBatchBytes(WireFrame frame, int count, long batchBytes) {
      if (count > 0 && frame.tag() == WireFrame.TAG_BATCH) {
        return -1L;
      }
      int size = frame.size();
      long cost = ByteWriter.varIntSize(size) + (long) size;
      return count > 0 && batchBytes + cost > maxBatchBytes ? -1L : batchBytes + cost;
    }
  }

  private void wakeDeliveryShards(long wakeMask) {
    while (wakeMask != 0L) {
      int shardIndex = Long.numberOfTrailingZeros(wakeMask);
      wakeMask &= wakeMask - 1L;
      shards[shardIndex].scheduleDrain();
    }
  }

  private static boolean isImmediate(WireFrame frame) {
    byte tag = frame.tag();
    return tag == WireFrame.TAG_HEARTBEAT || tag == WireFrame.TAG_HOT_SNAPSHOT;
  }

  /**
   * Permanent fan-out shard serializing every {@link Session#offer} call for its pinned sessions.
   */
  private final class DeliveryShard {

    private final Runnable drainTask = this::drain;

    @GuardedBy("this")
    private final ArrayDeque<ShardDispatch> controlQueue = new ArrayDeque<>(INITIAL_QUEUE_CAPACITY);

    @GuardedBy("this")
    private final ArrayDeque<ShardDispatch> syncQueue = new ArrayDeque<>(INITIAL_QUEUE_CAPACITY);

    @GuardedBy("this")
    private long syncQueuedBytes;

    @GuardedBy("this")
    private boolean draining;

    @GuardedBy("this")
    private boolean closed;

    /**
     * Enqueues one dispatch while holding {@code this}.
     *
     * @return {@code -1} if full or closed, {@code 0} if queued onto an active drainer, {@code 1}
     *         if the caller must wake {@link #scheduleDrain()} outside locks
     */
    @GuardedBy("this")
    private int enqueueLocked(ShardDispatch dispatch) {
      if (closed) {
        return -1;
      }
      if (!dispatch.sync) {
        if (controlQueue.size() >= SHARD_CONTROL_CAPACITY) {
          return -1;
        }
        controlQueue.addLast(dispatch);
      } else {
        int size = dispatch.frame.size();
        if (syncQueue.size() >= SHARD_SYNC_CAPACITY || size > SHARD_SYNC_BYTE_CAPACITY - syncQueuedBytes) {
          return -1;
        }
        syncQueue.addLast(dispatch);
        syncQueuedBytes += size;
      }
      if (draining) {
        return 0;
      }
      draining = true;
      return 1;
    }

    private synchronized boolean awaitPending(long deadline) {
      while (!closed && (draining || !controlQueue.isEmpty() || !syncQueue.isEmpty())) {
        long remainingMillis = deadline - TimeSource.monotonicMillis();
        if (remainingMillis <= 0L) {
          return false;
        }
        try {
          wait(remainingMillis);
        } catch (InterruptedException e) {
          return true;
        }
      }
      return false;
    }

    private void closeQueue() {
      synchronized (this) {
        closed = true;
        controlQueue.clear();
        syncQueue.clear();
        syncQueuedBytes = 0L;
        notifyAll();
      }
    }

    private void scheduleDrain() {
      Executor executor = fanoutExecutor;
      if (executor != null) {
        try {
          executor.execute(drainTask);
          return;
        } catch (RejectedExecutionException e) {
          // Drain inline so queued dispatches are not stranded with draining == true.
        }
      }
      drainLoop(false);
    }

    private void drain() {
      drainLoop(true);
    }

    private void drainLoop(boolean yieldToExecutor) {
      for (;;) {
        boolean completedNormally = false;
        boolean reschedule = false;
        try {
          int rounds = 0;
          while (!yieldToExecutor || rounds < SHARD_DISPATCHES_PER_TURN) {
            if (!drainOneDispatch()) {
              break;
            }
            rounds++;
          }
          completedNormally = true;
        } finally {
          synchronized (this) {
            if (completedNormally && !closed && (!controlQueue.isEmpty() || !syncQueue.isEmpty())) {
              reschedule = true;
            } else {
              draining = false;
              notifyAll();
            }
          }
        }
        if (!reschedule) {
          return;
        }
        if (yieldToExecutor) {
          scheduleDrain();
          return;
        }
      }
    }

    private boolean drainOneDispatch() {
      ShardDispatch dispatch;
      synchronized (this) {
        if (closed) {
          return false;
        }
        dispatch = controlQueue.pollFirst();
        if (dispatch == null) {
          dispatch = syncQueue.pollFirst();
          if (dispatch == null) {
            return false;
          }
          syncQueuedBytes -= dispatch.frame.size();
        }
      }

      if (dispatch.directTarget != null) {
        if (!dispatch.directTarget.offer(dispatch.frame, dispatch.sync)) {
          dropped.addAndGet(dispatch.weight);
        }
        return true;
      }
      Session[] members = Objects.requireNonNull(dispatch.members);
      String exclude = dispatch.excludeInstanceId;
      long missed = 0L;
      for (Session member : members) {
        if (exclude != null && exclude.equals(member.instanceId())) {
          continue;
        }
        if (!member.offer(dispatch.frame, dispatch.sync)) {
          missed += dispatch.weight;
        }
      }
      if (missed > 0L) {
        dropped.addAndGet(missed);
      }
      return true;
    }
  }

  /**
   * One connected App instance with bounded control/sync queues and a single-writer token.
   *
   * <p>The session monitor is never held across {@code onNext}, {@code onCompleted}, or
   * {@code onClosed}, keeping writes and deregistration deadlock-free against outer locks.
   */
  public static final class Session {

    private static final int SCHEDULED_BUDGET = 64;

    private final ServerCallStreamObserver<WireFrame> observer;
    private final Consumer<Session> onClosed;
    private final Executor drainExecutor;
    private final String instanceId;
    private final int maxBatchBytes;
    private final int byteCapacity;
    private final int shardIndex;
    private final int capacity;

    @GuardedBy("this")
    private final ArrayDeque<WireFrame> controlPending = new ArrayDeque<>();

    @GuardedBy("this")
    private final ArrayDeque<WireFrame> syncPending = new ArrayDeque<>();

    private volatile PrefixSubscription subscription;
    private volatile @Nullable SubscriptionBucket bucket;
    private volatile boolean registered;
    private volatile boolean closed;

    @GuardedBy("this")
    private long syncPendingBytes;

    @GuardedBy("this")
    private boolean draining;

    @GuardedBy("this")
    private boolean finished;

    private Session(
      String instanceId,
      int shardIndex,
      PrefixSubscription subscription,
      ServerCallStreamObserver<WireFrame> observer,
      int capacity,
      int byteCapacity,
      int maxBatchBytes,
      Executor drainExecutor,
      Consumer<Session> onClosed
    ) {
      this.instanceId = instanceId;
      this.shardIndex = shardIndex;
      this.subscription = subscription;
      this.observer = observer;
      this.capacity = capacity;
      this.byteCapacity = byteCapacity;
      this.maxBatchBytes = maxBatchBytes;
      this.drainExecutor = drainExecutor;
      this.onClosed = onClosed;
      observer.setOnReadyHandler(this::resume);
      observer.setOnCancelHandler(this::close);
    }

    /** Returns the App instance this session serves. */
    public String instanceId() {
      return instanceId;
    }

    /** Returns the active canonical subscription for this session. */
    public PrefixSubscription subscription() {
      return subscription;
    }

    boolean isClosed() {
      return closed;
    }

    private void setBucket(SubscriptionBucket bucket) {
      this.bucket = bucket;
      this.subscription = bucket.subscription;
    }

    private synchronized void enqueueGreeting(WireFrame greeting) {
      controlPending.addLast(greeting);
    }

    boolean offer(WireFrame frame) {
      return offer(frame, frame.tag() == WireFrame.TAG_SYNC);
    }

    boolean offer(WireFrame frame, boolean sync) {
      boolean idle;
      synchronized (this) {
        if (closed) {
          return false;
        }
        boolean ready = observer.isReady();
        idle = ready && !draining && !hasPendingLocked();
        if (!idle) {
          if (!enqueueLocked(frame, sync)) {
            return false;
          }
          if (draining || !ready) {
            return true;
          }
        }
        draining = true;
      }
      if (idle) {
        if (!write(frame)) {
          closeAndReleaseToken();
          return false;
        }
        releaseAfterWrite();
        return true;
      }
      if (!scheduleDrain()) {
        closeAndReleaseToken();
        return false;
      }
      return true;
    }

    void resume() {
      synchronized (this) {
        if (!registered || closed || draining || !hasPendingLocked()) {
          return;
        }
        draining = true;
      }
      if (!scheduleDrain()) {
        closeAndReleaseToken();
      }
    }

    /**
     * Drains up to {@code budget} logical frames while ready, coalescing queued non-batch frames
     * into {@link WireFrame#TAG_BATCH} using a local buffer allocated only when a queue holds
     * multiple frames.
     */
    void drain(int budget) {
      int drained = 0;
      while (drained < budget) {
        WireFrame out;
        int count;
        boolean close = false;
        synchronized (this) {
          if (closed) {
            draining = false;
            close = claimFinishLocked();
            out = null;
            count = 0;
          } else if (!observer.isReady() || !hasPendingLocked()) {
            draining = false;
            return;
          } else {
            int limit = Math.min(budget - drained, FANOUT_BATCH_FRAMES);
            BatchTake taken = pollBatchLocked(limit);
            out = taken.frame;
            count = taken.count;
          }
        }
        if (close) {
          finishClose();
          return;
        }
        if (!write(Objects.requireNonNull(out))) {
          closeAndReleaseToken();
          return;
        }
        drained += count;
      }
      releaseAfterWrite();
    }

    @GuardedBy("this")
    private BatchTake pollBatchLocked(int limit) {
      boolean sync = controlPending.isEmpty();
      ArrayDeque<WireFrame> queue = sync ? syncPending : controlPending;
      WireFrame first = Objects.requireNonNull(queue.pollFirst());
      if (sync) {
        syncPendingBytes -= first.size();
      }
      if (
        limit <= 1 ||
        queue.isEmpty() ||
        first.tag() == WireFrame.TAG_BATCH ||
        first.tag() == WireFrame.TAG_SUBSCRIBE ||
        isImmediate(first)
      ) {
        return new BatchTake(first, 1);
      }

      long batchBytes = 2L + ByteWriter.varIntSize(first.size()) + (long) first.size();
      WireFrame[] buf = null;
      int count = 1;
      while (count < limit) {
        WireFrame next = queue.peekFirst();
        if (
          next == null ||
          next.tag() == WireFrame.TAG_BATCH ||
          next.tag() == WireFrame.TAG_SUBSCRIBE ||
          isImmediate(next)
        ) {
          break;
        }
        int size = next.size();
        long cost = ByteWriter.varIntSize(size) + (long) size;
        if (batchBytes + cost > maxBatchBytes) {
          break;
        }
        queue.pollFirst();
        if (sync) {
          syncPendingBytes -= size;
        }
        if (buf == null) {
          buf = new WireFrame[Math.min(limit, queue.size() + 2)];
          buf[0] = first;
        }
        buf[count++] = next;
        batchBytes += cost;
      }
      return count == 1
        ? new BatchTake(first, 1)
        : new BatchTake(WireCodec.encodeFrameBatch(Objects.requireNonNull(buf), count), count);
    }

    private record BatchTake(WireFrame frame, int count) {}

    private boolean scheduleDrain() {
      try {
        drainExecutor.execute(() -> drain(SCHEDULED_BUDGET));
        return true;
      } catch (RejectedExecutionException e) {
        return false;
      }
    }

    private void releaseAfterWrite() {
      boolean close;
      boolean more;
      synchronized (this) {
        if (closed) {
          draining = false;
          more = false;
        } else {
          more = hasPendingLocked() && observer.isReady();
          if (!more) {
            draining = false;
          }
        }
        close = closed && claimFinishLocked();
      }
      if (close) {
        finishClose();
      } else if (more && !scheduleDrain()) {
        closeAndReleaseToken();
      }
    }

    private void closeAndReleaseToken() {
      boolean notify;
      synchronized (this) {
        closeLocked();
        draining = false;
        notify = claimFinishLocked();
      }
      if (notify) {
        finishClose();
      }
    }

    void close() {
      boolean notify;
      synchronized (this) {
        if (!closeLocked()) {
          return;
        }
        notify = !draining && claimFinishLocked();
      }
      if (notify) {
        finishClose();
      }
    }

    @GuardedBy("this")
    private boolean enqueueLocked(WireFrame frame, boolean sync) {
      if (!sync) {
        if (controlPending.size() >= capacity) {
          return false;
        }
        controlPending.addLast(frame);
        return true;
      }
      int size = frame.size();
      if (syncPending.size() >= capacity || size > byteCapacity - syncPendingBytes) {
        return false;
      }
      syncPending.addLast(frame);
      syncPendingBytes += size;
      return true;
    }

    @GuardedBy("this")
    private boolean hasPendingLocked() {
      return !controlPending.isEmpty() || !syncPending.isEmpty();
    }

    synchronized boolean markRegistered() {
      if (closed) {
        return false;
      }
      registered = true;
      return true;
    }

    synchronized boolean suppressClose() {
      if (finished) {
        return false;
      }
      closeLocked();
      finished = true;
      return true;
    }

    @GuardedBy("this")
    private boolean claimFinishLocked() {
      if (finished) {
        return false;
      }
      finished = true;
      return true;
    }

    @GuardedBy("this")
    private boolean closeLocked() {
      if (closed) {
        return false;
      }
      closed = true;
      controlPending.clear();
      syncPending.clear();
      syncPendingBytes = 0L;
      return true;
    }

    private void finishClose() {
      try {
        observer.onCompleted();
      } catch (RuntimeException e) {
        // Already cancelled or completed.
      } finally {
        if (registered) {
          onClosed.accept(this);
        }
      }
    }

    /** Returns frames still queued for this session across both queues. */
    synchronized int pending() {
      return controlPending.size() + syncPending.size();
    }

    /** Returns payload bytes still queued for the sync plane. */
    synchronized long pendingBytes() {
      return syncPendingBytes;
    }

    private boolean write(WireFrame frame) {
      if (observer.isCancelled()) {
        return false;
      }
      try {
        observer.onNext(frame);
        return true;
      } catch (RuntimeException e) {
        return false;
      }
    }
  }
}
