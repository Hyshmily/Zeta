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
import io.github.hyshmily.zeta.transport.wire.ByteWriter;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Hashes;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/**
 * The Worker's fan-out index: one entry per connected App instance.
 *
 * <p><b>The index is single-tenant.</b> The endpoint refuses a handshake for any tenant but its own,
 * so every session here serves the same application and a decision reaches exactly the instances that
 * application runs. Grouping the sessions by tenant would add a level no broadcast can distinguish.
 *
 * <p><b>A broadcast walks a published array, not the map.</b> The open and close paths publish an
 * immutable {@code Session[]} under {@link #registryLock}, so {@link #broadcast} is lock-free and
 * allocates nothing: no view object, no iterator and no bin that a resize could reorder. A stream
 * that opens or closes mid-fan-out is visible on the next broadcast, never on the one in flight.
 *
 * <p><b>A slow reader never stalls the fan-out.</b> Each session owns two queues: a control queue
 * for decisions and heartbeats, and a sync queue for cache-sync frames. The control queue is bounded
 * by frame count only; the sync queue is bounded by frame count and by payload bytes, and is always
 * drained after the control queue. Splitting them is what stops a burst of large sync frames from
 * exhausting the byte budget that a decision needs — and from putting a zero-byte heartbeat behind a
 * megabyte of sync traffic. A frame that finds its queue's bound reached is dropped for that session
 * and counted; the App converges through its hard TTL and the next transition.
 *
 * <p><b>Enqueueing never writes more than the frame it was given.</b> An offer to an idle, ready
 * session claims the single-writer token ({@code draining}) and writes its one frame on the caller's
 * thread, touching neither queue; anything else appends the frame and lets the token holder write.
 * The thread that holds the token — the broadcaster for a lone frame, the drain executor for a
 * backlog — is the only writer, so {@code onNext} is never concurrent with itself or with the
 * {@code onCompleted} of a close, which is what the gRPC stream API requires.
 *
 * <p>One live session per instance: a reconnecting instance replaces its own predecessor in one map
 * operation, and the displaced session's close cannot remove the replacement because deregistration
 * is identity-checked. Closing a session runs its hook outside {@link #registryLock}, so a stream
 * callback can never deadlock against a concurrent open or broadcast.
 */
@Internal
public final class SessionRegistry {

  private static final long SHARD_SYNC_BYTE_CAPACITY = 16L * 1024L * 1024L;
  private static final int SHARD_CONTROL_CAPACITY = 4_096;
  private static final Session[] EMPTY = new Session[0];
  private static final int EXACT_EXCLUDE_THRESHOLD = 4;
  private static final int SHARD_SYNC_CAPACITY = 4_096;
  private static final int SHARD_BATCHES_PER_TURN = 8;
  private static final int FANOUT_BATCH_FRAMES = 32;
  private static final int MAX_FANOUT_SHARDS = 64;

  private final ReentrantLock registryLock = new ReentrantLock();

  @GuardedBy("registryLock")
  private final Map<String, Session> sessions = new HashMap<>();

  private final AtomicInteger liveCount = new AtomicInteger();
  private final AtomicLong dropped = new AtomicLong();
  private final AtomicLong opened = new AtomicLong();
  private final FanoutShard @Nullable [] shards;
  private final int maxBatchBytes;
  private final int shardMask;

  /** The live sessions as of the last change in inline mode; replaced, never mutated. */
  private volatile Session[] snapshot = EMPTY;

  /** Executor draining fan-out shards when sharded mode is active. */
  private volatile @Nullable Executor fanoutExecutor;

  /** Set by {@link #closeAll()}; a session that arrives afterwards is completed instead of indexed. */
  private volatile boolean registryClosed;

  /** Creates a registry in direct inline mode (no fan-out shards). */
  public SessionRegistry() {
    this.shards = null;
    this.shardMask = 0;
    this.maxBatchBytes = 0;
  }

  /**
   * Creates a registry in sharded asynchronous fan-out mode without an executor attached yet.
   * Call {@link #attachFanoutExecutor(Executor)} before broadcasting; until then shard drains run
   * inline.
   *
   * @param fanoutShards  requested shard count, rounded up to a power of two capped at 64
   * @param maxBatchBytes encoded byte ceiling for bundled {@link WireFrame#TAG_BATCH} frames
   */
  public SessionRegistry(int fanoutShards, int maxBatchBytes) {
    if (fanoutShards <= 0) {
      throw new IllegalArgumentException("fanoutShards must be positive");
    }
    if (maxBatchBytes <= 0) {
      throw new IllegalArgumentException("maxBatchBytes must be positive");
    }
    int count = 1;
    while (count < fanoutShards && count < MAX_FANOUT_SHARDS) {
      count <<= 1;
    }
    this.shardMask = count - 1;
    this.maxBatchBytes = maxBatchBytes;
    this.shards = new FanoutShard[count];
    for (int i = 0; i < count; i++) {
      this.shards[i] = new FanoutShard();
    }
  }

  /**
   * Creates a registry in sharded asynchronous fan-out mode backed by {@code fanoutExecutor}.
   *
   * @param fanoutShards   requested shard count, rounded up to a power of two capped at 64
   * @param maxBatchBytes  encoded byte ceiling for bundled {@link WireFrame#TAG_BATCH} frames
   * @param fanoutExecutor executor running shard drain passes
   */
  public SessionRegistry(int fanoutShards, int maxBatchBytes, Executor fanoutExecutor) {
    this(fanoutShards, maxBatchBytes);
    attachFanoutExecutor(fanoutExecutor);
  }

  /**
   * Attaches the executor that drains fan-out shards.
   *
   * @param executor executor used by sharded fan-out drains, never {@code null}
   */
  public void attachFanoutExecutor(Executor executor) {
    this.fanoutExecutor = Objects.requireNonNull(executor, "executor must not be null");
  }

  /**
   * Registers a new downlink session, displacing any predecessor of the same instance.
   *
   * <p>The greeting is queued before the session is published, so it is the first frame this peer
   * can receive: a decision that a broadcast delivers in the same instant queues behind it instead
   * of overtaking a heartbeat the App has not recorded yet.
   *
   * <p>Publication and the counters are serialized by the session's own monitor, which
   * {@link Session#close()} also takes: a cancel either lands before registration — the session is
   * skipped and not counted as opened — or after it, where the close hook sees {@code registered}
   * and removes it. A closed registry refuses the session instead of indexing a stream nobody will
   * ever complete.
   *
   * @param instanceId    this App instance's validated id
   * @param observer      the downlink response stream
   * @param greeting      the frame this peer must receive first, or {@code null} for none
   * @param capacity      the per-session outbound frame capacity
   * @param byteCapacity  the per-session outbound payload-byte capacity
   * @param drainExecutor runs the drain of a session with a backlog; must not be {@code null}
   * @return the session, already closed when the registry refused it
   */
  public Session open(
    String instanceId,
    ServerCallStreamObserver<WireFrame> observer,
    @Nullable WireFrame greeting,
    int capacity,
    int byteCapacity,
    Executor drainExecutor
  ) {
    Session session = register(instanceId, observer, greeting, capacity, byteCapacity, drainExecutor, null);
    return Objects.requireNonNull(session);
  }

  /**
   * Registers a new downlink session only when the registry is open and {@code accepting} holds.
   *
   * <p>When refused before registration (and before a concurrent cancel already claimed
   * completion), {@code observer} is left untouched so the caller can reject the RPC with its own
   * status instead of completing it with {@code OK}.
   *
   * @param instanceId    this App instance's validated id
   * @param observer      the downlink response stream
   * @param greeting      the frame this peer must receive first, or {@code null} for none
   * @param capacity      the per-session outbound frame capacity
   * @param byteCapacity  the per-session outbound payload-byte capacity
   * @param drainExecutor runs the drain of a session with a backlog; must not be {@code null}
   * @param accepting     admission predicate checked under the registry lock alongside close state
   * @return the registered (or concurrently cancelled) session, or {@code null} when refused
   */
  @Nullable
  Session openIfAccepting(
    String instanceId,
    ServerCallStreamObserver<WireFrame> observer,
    @Nullable WireFrame greeting,
    int capacity,
    int byteCapacity,
    Executor drainExecutor,
    BooleanSupplier accepting
  ) {
    return register(instanceId, observer, greeting, capacity, byteCapacity, drainExecutor, accepting);
  }

  private @Nullable Session register(
    String instanceId,
    ServerCallStreamObserver<WireFrame> observer,
    @Nullable WireFrame greeting,
    int capacity,
    int byteCapacity,
    Executor drainExecutor,
    @Nullable BooleanSupplier accepting
  ) {
    if (accepting != null && (registryClosed || !accepting.getAsBoolean())) {
      return null;
    }
    Session session = new Session(
      instanceId,
      observer,
      greeting,
      capacity,
      byteCapacity,
      drainExecutor,
      this::onClosed
    );
    Session displaced = null;
    boolean refused = false;
    registryLock.lock();
    try {
      if (accepting != null && (registryClosed || !accepting.getAsBoolean())) {
        // Suppress a late cancel handler from calling onCompleted before the caller calls onError.
        refused = session.suppressClose();
      } else if (!registryClosed && session.markRegistered()) {
        // registryLock stays held through publication and opened++, so a concurrent cancel that
        // observes registered=true blocks in onClosed() until this insertion completes.
        if (shards == null) {
          displaced = sessions.put(session.instanceId(), session);
          if (displaced == null) {
            liveCount.incrementAndGet();
          }
          publishLocked();
        } else {
          FanoutShard shard = shardFor(session.instanceId());
          displaced = shard.members.put(session.instanceId(), session);
          if (displaced == null) {
            liveCount.incrementAndGet();
          }
          shard.publishLocked();
        }
        opened.incrementAndGet();
      }
    } finally {
      registryLock.unlock();
    }
    if (refused) {
      return null;
    }
    // A displaced stream is completed outside every lock: its cancel callback re-enters the
    // registry, and a callback run under the lock would be a lock-order inversion.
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
   * Offers one frame to every connected session.
   *
   * @param frame the frame to deliver
   * @return the number of sessions that accepted it
   */
  public int broadcast(WireFrame frame) {
    return broadcast(frame, null);
  }

  /**
   * Offers one frame to every connected session except one instance.
   *
   * @param frame             the frame to deliver
   * @param excludeInstanceId the sending instance whose own echo must not be relayed, or {@code null}
   * @return the number of sessions that accepted it
   */
  public int broadcast(WireFrame frame, @Nullable String excludeInstanceId) {
    if (shards == null) {
      int accepted = 0;
      int missed = 0;
      for (Session session : snapshot) {
        if (excludeInstanceId != null && excludeInstanceId.equals(session.instanceId())) {
          continue;
        }
        if (session.offer(frame)) {
          accepted++;
        } else {
          missed++;
        }
      }
      if (missed > 0) {
        dropped.addAndGet(missed);
      }
      return accepted;
    }
    if (liveCount.get() == 0) {
      return 0;
    }
    FanoutShard excludedShard = excludeInstanceId == null ? null : shardFor(excludeInstanceId);
    boolean isSync = frame.tag() == WireFrame.TAG_SYNC;
    int accepted = 0;
    int missed = 0;
    for (FanoutShard shard : shards) {
      Session[] members = shard.sessions;
      int recipients = members.length;
      if (recipients == 0) {
        continue;
      }
      if (shard == excludedShard && excludeInstanceId != null) {
        for (Session member : members) {
          if (excludeInstanceId.equals(member.instanceId())) {
            recipients--;
            break;
          }
        }
        if (recipients == 0) {
          continue;
        }
      }
      boolean queued = isSync
        ? shard.enqueueSync(frame, excludeInstanceId)
        : shard.enqueueControl(frame, null, excludeInstanceId);
      if (queued) {
        accepted += recipients;
      } else {
        missed += recipients;
      }
    }
    if (missed > 0) {
      dropped.addAndGet(missed);
    }
    return accepted;
  }

  /**
   * Returns a single-session {@link FrameSender} whose drops are charged to {@link #dropped()}.
   * In sharded mode frames enter that session's shard control queue to preserve FIFO order against
   * live decisions and heartbeats.
   *
   * @param session the target downlink session
   * @return sender targeting {@code session}
   */
  public FrameSender senderFor(Session session) {
    if (shards == null) {
      return frame -> {
        if (session.offer(frame)) {
          return 1;
        }
        dropped.incrementAndGet();
        return 0;
      };
    }
    FanoutShard shard = shardFor(session.instanceId());
    return frame -> {
      if (shard.enqueueControl(frame, session, null)) {
        return 1;
      }
      dropped.incrementAndGet();
      return 0;
    };
  }

  /** Returns the live session count. */
  public int size() {
    return liveCount.get();
  }

  /** Returns the cumulative frames dropped because a session or shard queue was full or closed. */
  public long dropped() {
    return dropped.get();
  }

  /** Returns the cumulative sessions registered since startup. */
  public long opened() {
    return opened.get();
  }

  /**
   * Waits up to {@code timeoutMillis} for already-queued fan-out shard frames to drain into
   * sessions before shutdown completes streams. No-op in inline mode.
   *
   * @param timeoutMillis maximum wait time in milliseconds across all shards
   */
  public void drainPending(long timeoutMillis) {
    if (shards == null || timeoutMillis <= 0L) {
      return;
    }
    long deadline = TimeSource.monotonicMillis() + timeoutMillis;
    boolean interrupted = false;
    for (FanoutShard shard : shards) {
      interrupted = shard.awaitPending(deadline);
      if (interrupted || TimeSource.monotonicMillis() >= deadline) {
        break;
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Refuses further sessions and completes every registered one.
   *
   * <p>The index is emptied under the lock before any stream is completed, so a session that opens
   * while the sweep runs finds {@code registryClosed} and completes itself.
   */
  public void closeAll() {
    List<Session> live;
    registryLock.lock();
    try {
      registryClosed = true;
      liveCount.set(0);
      if (shards == null) {
        live = Arrays.asList(snapshot);
        sessions.clear();
        snapshot = EMPTY;
      } else {
        live = new ArrayList<>();
        for (FanoutShard shard : shards) {
          live.addAll(shard.members.values());
          shard.members.clear();
          shard.sessions = EMPTY;
          shard.closeQueue();
        }
      }
    } finally {
      registryLock.unlock();
    }
    for (Session session : live) {
      session.close();
    }
  }

  /**
   * Deregisters one closed session. The identity check is what keeps a displaced session's late
   * close from removing the session that replaced it under the same instance id.
   */
  private void onClosed(Session session) {
    registryLock.lock();
    try {
      if (shards == null) {
        // Session inherits Object.equals (reference identity), so remove(k, v) is identity-checked.
        if (sessions.remove(session.instanceId(), session)) {
          liveCount.decrementAndGet();
          publishLocked();
        }
      } else {
        FanoutShard shard = shardFor(session.instanceId());
        if (shard.members.remove(session.instanceId(), session)) {
          liveCount.decrementAndGet();
          shard.publishLocked();
        }
      }
    } finally {
      registryLock.unlock();
    }
  }

  /** Replaces the broadcast array with the current index; one allocation per open or close. */
  @GuardedBy("registryLock")
  private void publishLocked() {
    snapshot = sessions.values().toArray(Session[]::new);
  }

  private FanoutShard shardFor(String instanceId) {
    return Objects.requireNonNull(shards)[(int) (Hashes.mix64(instanceId) & shardMask)];
  }

  private record PendingFrame(WireFrame frame, @Nullable Session target, @Nullable String excludeInstanceId) {}

  private record PendingSync(WireFrame frame, @Nullable String excludeInstanceId) {}

  /**
   * Bounded fan-out shard with strict control-before-sync priority and a single drainer token that
   * bundles consecutive broadcast frames into {@link WireFrame#TAG_BATCH} once per shard.
   */
  private final class FanoutShard {

    // Guarded by the enclosing registryLock; @GuardedBy cannot name the outer lock from here.
    private final Map<String, Session> members = new HashMap<>();

    private final WireFrame[] batchBuffer = new WireFrame[FANOUT_BATCH_FRAMES];
    private final @Nullable String[] excludeBuffer = new String[FANOUT_BATCH_FRAMES];
    private final Runnable drainTask = this::drain;

    @GuardedBy("this")
    private final ArrayDeque<PendingFrame> controlQueue = new ArrayDeque<>();

    @GuardedBy("this")
    private final ArrayDeque<PendingSync> syncQueue = new ArrayDeque<>();

    private volatile Session[] sessions = EMPTY;

    @GuardedBy("this")
    private long syncQueuedBytes;

    @GuardedBy("this")
    private boolean draining;

    @GuardedBy("this")
    private boolean closed;

    // Guarded by the enclosing registryLock; @GuardedBy cannot name the outer lock from here.
    private void publishLocked() {
      sessions = members.values().toArray(Session[]::new);
    }

    private boolean enqueueControl(WireFrame frame, @Nullable Session target, @Nullable String excludeInstanceId) {
      boolean schedule;
      synchronized (this) {
        if (closed || controlQueue.size() >= SHARD_CONTROL_CAPACITY) {
          return false;
        }
        controlQueue.addLast(new PendingFrame(frame, target, excludeInstanceId));
        schedule = !draining;
        if (schedule) {
          draining = true;
        }
      }
      if (schedule) {
        scheduleDrain();
      }
      return true;
    }

    private boolean enqueueSync(WireFrame frame, @Nullable String excludeInstanceId) {
      int size = frame.size();
      boolean schedule;
      synchronized (this) {
        if (closed || syncQueue.size() >= SHARD_SYNC_CAPACITY || size > SHARD_SYNC_BYTE_CAPACITY - syncQueuedBytes) {
          return false;
        }
        syncQueue.addLast(new PendingSync(frame, excludeInstanceId));
        syncQueuedBytes += size;
        schedule = !draining;
        if (schedule) {
          draining = true;
        }
      }
      if (schedule) {
        scheduleDrain();
      }
      return true;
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
        try {
          int rounds = 0;
          while (!yieldToExecutor || rounds < SHARD_BATCHES_PER_TURN) {
            if (drainOneBatch() == 0) {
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

    private int drainOneBatch() {
      int count = 0;
      boolean sync = false;
      boolean sameExclude = true;
      PendingFrame directControl = null;
      synchronized (this) {
        if (closed) {
          return 0;
        }
        PendingFrame head = controlQueue.peekFirst();
        if (head != null) {
          if (head.target() != null || head.excludeInstanceId() != null) {
            controlQueue.removeFirst();
            directControl = head;
          } else {
            long batchBytes = 2L;
            while (count < FANOUT_BATCH_FRAMES) {
              PendingFrame next = controlQueue.peekFirst();
              if (next == null || next.target() != null || next.excludeInstanceId() != null) {
                break;
              }
              WireFrame frame = next.frame();
              long nextBytes = nextBatchBytes(frame, count, batchBytes);
              if (nextBytes < 0L) {
                break;
              }
              controlQueue.removeFirst();
              batchBuffer[count++] = frame;
              batchBytes = nextBytes;
              if (frame.tag() == WireFrame.TAG_BATCH) {
                break;
              }
            }
          }
        } else {
          PendingSync firstSync = syncQueue.peekFirst();
          if (firstSync == null) {
            return 0;
          }
          sync = true;
          long batchBytes = 2L;
          String firstExclude = firstSync.excludeInstanceId();
          while (count < FANOUT_BATCH_FRAMES) {
            PendingSync next = syncQueue.peekFirst();
            if (next == null) {
              break;
            }
            WireFrame frame = next.frame();
            long nextBytes = nextBatchBytes(frame, count, batchBytes);
            if (nextBytes < 0L) {
              break;
            }
            syncQueue.removeFirst();
            syncQueuedBytes -= frame.size();
            batchBuffer[count] = frame;
            excludeBuffer[count] = next.excludeInstanceId();
            if (count > 0 && sameExclude && !Objects.equals(firstExclude, next.excludeInstanceId())) {
              sameExclude = false;
            }
            count++;
            batchBytes = nextBytes;
            if (frame.tag() == WireFrame.TAG_BATCH) {
              break;
            }
          }
        }
      }

      if (directControl != null) {
        deliverDirectControl(directControl);
        return 1;
      }
      Session[] members = sessions;
      try {
        if (members.length == 0) {
          return 1;
        }
        if (!sync) {
          deliverControlBatch(members, count);
        } else {
          deliverSyncBatch(members, count, sameExclude);
        }
      } finally {
        Arrays.fill(batchBuffer, 0, count, null);
        if (sync) {
          Arrays.fill(excludeBuffer, 0, count, null);
        }
      }
      return 1;
    }

    private long nextBatchBytes(WireFrame frame, int count, long batchBytes) {
      if (count > 0 && frame.tag() == WireFrame.TAG_BATCH) {
        return -1L;
      }
      int size = frame.size();
      long cost = ByteWriter.varIntSize(size) + (long) size;
      return count > 0 && batchBytes + cost > maxBatchBytes ? -1L : batchBytes + cost;
    }

    private void deliverDirectControl(PendingFrame item) {
      Session target = item.target();
      if (target != null) {
        if (!target.offer(item.frame(), false)) {
          dropped.incrementAndGet();
        }
        return;
      }
      String exclude = item.excludeInstanceId();
      WireFrame frame = item.frame();
      int missed = 0;
      for (Session member : sessions) {
        if (exclude != null && exclude.equals(member.instanceId())) {
          continue;
        }
        if (!member.offer(frame, false)) {
          missed++;
        }
      }
      if (missed > 0) {
        dropped.addAndGet(missed);
      }
    }

    private void deliverControlBatch(Session[] members, int count) {
      WireFrame out = count == 1 ? batchBuffer[0] : WireCodec.encodeFrameBatch(batchBuffer, count);
      int missed = 0;
      for (Session member : members) {
        if (!member.offer(out, false)) {
          missed += count;
        }
      }
      if (missed > 0) {
        dropped.addAndGet(missed);
      }
    }

    private void deliverSyncBatch(Session[] members, int count, boolean sameExclude) {
      if (count == 1) {
        offerSync(members, batchBuffer[0], excludeBuffer[0], 1);
        return;
      }
      if (sameExclude) {
        offerSync(members, WireCodec.encodeFrameBatch(batchBuffer, count), excludeBuffer[0], count);
        return;
      }
      if (members.length > EXACT_EXCLUDE_THRESHOLD) {
        // App decodeSync filters self-origin echoes, so large shards avoid per-frame fan-out.
        offerSync(members, WireCodec.encodeFrameBatch(batchBuffer, count), null, count);
        return;
      }
      int missed = 0;
      for (int i = 0; i < count; i++) {
        WireFrame frame = batchBuffer[i];
        String exclude = excludeBuffer[i];
        for (Session member : members) {
          if (exclude != null && exclude.equals(member.instanceId())) {
            continue;
          }
          if (!member.offer(frame, true)) {
            missed++;
          }
        }
      }
      if (missed > 0) {
        dropped.addAndGet(missed);
      }
    }

    private void offerSync(Session[] members, WireFrame frame, @Nullable String exclude, int weight) {
      int missed = 0;
      for (Session member : members) {
        if (exclude != null && exclude.equals(member.instanceId())) {
          continue;
        }
        if (!member.offer(frame, true)) {
          missed += weight;
        }
      }
      if (missed > 0) {
        dropped.addAndGet(missed);
      }
    }
  }

  /**
   * One connected App instance: its instance id, its bounded outbound queues and the single-writer
   * token that serialises writes to its downlink stream.
   */
  public static final class Session {

    /** Frames a scheduled drain writes before yielding the executor to another session. */
    private static final int SCHEDULED_BUDGET = 64;

    private final ServerCallStreamObserver<WireFrame> observer;
    private final Consumer<Session> onClosed;
    private final Executor drainExecutor;
    private final String instanceId;
    private final int byteCapacity;
    private final int capacity;

    /** Decisions and heartbeats; drained before {@link #syncPending}. */
    @GuardedBy("this")
    private final ArrayDeque<WireFrame> controlPending = new ArrayDeque<>();

    /** Cache-sync frames; bounded by payload bytes so a sync burst cannot own the session. */
    @GuardedBy("this")
    private final ArrayDeque<WireFrame> syncPending = new ArrayDeque<>();

    /** Whether this session was published to the registry, and therefore counted in {@code opened}. */
    private volatile boolean registered;

    private volatile boolean closed;

    /** Payload bytes queued for the sync plane; {@code long} so an extreme setting cannot overflow. */
    @GuardedBy("this")
    private long syncPendingBytes;

    /**
     * The single-writer token: exactly one thread may call {@code observer.onNext}. Claimed by the
     * thread that transitions it to {@code true}, released by whoever finishes the drain.
     */
    @GuardedBy("this")
    private boolean draining;

    /** Whether {@link #finishClose()} already ran. */
    @GuardedBy("this")
    private boolean finished;

    private Session(
      String instanceId,
      ServerCallStreamObserver<WireFrame> observer,
      @Nullable WireFrame greeting,
      int capacity,
      int byteCapacity,
      Executor drainExecutor,
      Consumer<Session> onClosed
    ) {
      this.instanceId = instanceId;
      this.observer = observer;
      this.capacity = capacity;
      this.byteCapacity = byteCapacity;
      this.drainExecutor = drainExecutor;
      this.onClosed = onClosed;
      if (greeting != null) {
        // Queued before the session is reachable by a broadcast, so no decision can precede it.
        controlPending.addLast(greeting);
      }
      observer.setOnReadyHandler(this::resume);
      observer.setOnCancelHandler(this::close);
    }

    /** Returns the App instance this session serves. */
    public String instanceId() {
      return instanceId;
    }

    boolean isClosed() {
      return closed;
    }

    /**
     * Appends one frame and, when the session was idle and ready, writes it on the caller's thread.
     *
     * <p>The monitor covers only the token transition and, for a session that already has a backlog,
     * the append. An offer to an idle, ready session therefore costs two short critical sections and
     * no queue operation at all; anything queued behind it is a backlog and belongs to the drain
     * pool, because the offering thread may be the Worker's control plane — a heartbeat that wrote
     * the sync frames behind it would put a cache-invalidation burst on the heartbeat thread.
     *
     * <p>A stream that is not ready gets no drain at all: the frame is queued and the session's
     * {@code onReady} callback owns the wake-up. Scheduling a task there would buy nothing — the
     * task would see {@code !isReady()} and exit immediately — while putting one task per
     * broadcast frame onto the executor this session shares with every healthy peer's uplink
     * callback, so one stalled App would degrade the whole Worker.
     *
     * @param frame the frame to deliver
     * @return {@code true} when the frame was written or queued, {@code false} when it was dropped
     */
    boolean offer(WireFrame frame) {
      return offer(frame, frame.tag() == WireFrame.TAG_SYNC);
    }

    /**
     * Appends one frame to the control or sync queue and, when the session was idle and ready,
     * writes it on the caller's thread. Passing {@code sync} explicitly lets a bundled
     * {@link WireFrame#TAG_BATCH} of sync frames stay inside the sync queue and byte budget.
     *
     * @param frame the frame to deliver
     * @param sync  {@code true} to route into the byte-bounded sync queue
     * @return {@code true} when the frame was written or queued, {@code false} when it was dropped
     */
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

    /**
     * Re-arms the drain when the stream reports readiness after a stall, or when a session is
     * published with its greeting.
     *
     * <p>Runs on the gRPC callback thread, which never writes: the token is claimed here and the
     * backlog is handed to the drain pool, so a batch of sessions recovering at once cannot occupy
     * the threads that dispatch every other session's inbound frames.
     */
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
     * Writes queued frames while the stream reports ready, always draining control before sync.
     *
     * <p>The budget bounds how long one session holds the writer token: a peer that is ready but
     * far behind yields the executor after {@code budget} frames and is re-queued, so it cannot
     * monopolise a drain thread. Writes happen outside the monitor, which is what keeps a
     * recovering peer from blocking {@code broadcast} for the length of its backlog.
     *
     * @param budget frames this pass may write before yielding
     */
    void drain(int budget) {
      for (int i = 0; i < budget; i++) {
        WireFrame next;
        boolean close = false;
        synchronized (this) {
          if (closed) {
            draining = false;
            close = claimFinishLocked();
            next = null;
          } else if (!observer.isReady() || (next = pollLocked()) == null) {
            draining = false;
            return;
          }
        }
        if (close) {
          finishClose();
          return;
        }
        if (!write(Objects.requireNonNull(next))) {
          closeAndReleaseToken();
          return;
        }
      }
      releaseAfterWrite();
    }

    /**
     * Hands the writer token's next batch to the drain executor.
     *
     * @return {@code false} when the executor refused the task, which means the pool is shutting
     *         down and the caller must complete the stream itself
     */
    private boolean scheduleDrain() {
      try {
        drainExecutor.execute(() -> drain(SCHEDULED_BUDGET));
        return true;
      } catch (RejectedExecutionException e) {
        return false;
      }
    }

    /**
     * Releases the writer token after a pass wrote what it was given, then either finishes a close
     * that landed while it wrote or hands the remaining backlog to the drain pool.
     *
     * <p>Every exit that releases the token re-checks {@code closed}: {@link #close()} sees
     * {@code draining} and delegates the completion to the writer, so an exit that only cleared the
     * token would leave a closed session registered and its stream never completed.
     */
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

    /**
     * Marks the session closed and releases its queue.
     *
     * <p>When a drain holds the writer token, the close is completed by that drain as soon as it
     * observes {@code closed}: calling {@code onCompleted} here would race the {@code onNext} it is
     * in the middle of, which the gRPC stream API forbids.
     */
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
    private @Nullable WireFrame pollLocked() {
      WireFrame next = controlPending.pollFirst();
      if (next == null) {
        next = syncPending.pollFirst();
        if (next != null) {
          syncPendingBytes -= next.size();
        }
      }
      return next;
    }

    @GuardedBy("this")
    private boolean hasPendingLocked() {
      return !controlPending.isEmpty() || !syncPending.isEmpty();
    }

    /**
     * Marks this session registered inside its monitor when still open. Callers hold
     * {@code registryLock} through publication so a concurrent cancel's {@code onClosed} waits
     * until registration completes.
     */
    synchronized boolean markRegistered() {
      if (closed) {
        return false;
      }
      registered = true;
      return true;
    }

    /** Claims terminal completion without invoking {@code onCompleted}, if not already claimed. */
    synchronized boolean suppressClose() {
      if (finished) {
        return false;
      }
      closeLocked();
      finished = true;
      return true;
    }

    /** Claims the right to run {@link #finishClose()} exactly once. */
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

    /**
     * Completes the stream and deregisters the session, outside the session monitor.
     *
     * <p>{@code onCompleted} can synchronously reach a cancel handler that re-enters the registry's
     * lock, while a broadcast never holds it and an open holds it while waiting for this session's
     * monitor. Running the callback outside the monitor removes that pair; the deregistration hook
     * is idempotent, so a concurrent close that lost the race is harmless.
     */
    private void finishClose() {
      try {
        // Tell a displaced peer to stop using this stream; a client whose downlink dies rebuilds
        // both directions. A cancelled call rejects onCompleted, which is the same outcome.
        observer.onCompleted();
      } catch (RuntimeException e) {
        // Already cancelled or completed; nothing to tell.
      } finally {
        if (registered) {
          onClosed.accept(this);
        }
      }
    }

    /** Returns the frames still queued for this session across both queues. */
    synchronized int pending() {
      return controlPending.size() + syncPending.size();
    }

    /** Returns the payload bytes still queued for the sync plane. */
    synchronized long pendingBytes() {
      return syncPendingBytes;
    }

    /** Writes one frame; the caller holds the writer token and therefore is the only writer. */
    private boolean write(WireFrame frame) {
      if (observer.isCancelled()) {
        // A cancelled call silently accepts nothing; reporting a write would count a lost frame as
        // sent in the broadcaster's ledger.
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
