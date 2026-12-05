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
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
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
public final class SessionRegistry {

  private static final Session[] EMPTY = new Session[0];

  private final ReentrantLock registryLock = new ReentrantLock();

  @GuardedBy("registryLock")
  private final Map<String, Session> sessions = new HashMap<>();

  private final AtomicLong dropped = new AtomicLong();
  private final AtomicLong opened = new AtomicLong();
  private final AtomicLong closed = new AtomicLong();

  /** The live sessions as of the last change; replaced, never mutated, so a broadcast is lock-free. */
  private volatile Session[] snapshot = EMPTY;

  /** Set by {@link #closeAll()}; a session that arrives afterwards is completed instead of indexed. */
  private volatile boolean registryClosed;

  /**
   * Registers a new downlink session, displacing any predecessor of the same instance.
   *
   * <p>The greeting is queued before the session is published, so it is the first frame this peer
   * can receive: a decision that a broadcast delivers in the same instant queues behind it instead
   * of overtaking a heartbeat the App has not recorded yet.
   *
   * <p>Publication and the counters are serialized by the session's own monitor, which
   * {@link Session#close()} also takes: a cancel either lands before registration — the session is
   * skipped and counted as neither opened nor closed — or after it, where the close hook sees
   * {@code registered} and removes it. A closed registry refuses the session instead of indexing a
   * stream nobody will ever complete.
   *
   * @param hello        the handshake naming the tenant and instance
   * @param observer     the downlink response stream
   * @param greeting     the frame this peer must receive first, or {@code null} for none
   * @param capacity     the per-session outbound frame capacity
   * @param byteCapacity the per-session outbound payload-byte capacity
   * @param drainExecutor runs the drain of a session with a backlog; must not be {@code null}
   * @return the session, already closed when the registry refused it
   */
  public Session open(
    TransportMethods.Hello hello,
    ServerCallStreamObserver<WireFrame> observer,
    @Nullable WireFrame greeting,
    int capacity,
    int byteCapacity,
    Executor drainExecutor
  ) {
    Session session = new Session(
      hello.instanceId(),
      observer,
      greeting,
      capacity,
      byteCapacity,
      drainExecutor,
      this::onClosed
    );
    Session displaced = null;
    registryLock.lock();
    try {
      if (!registryClosed) {
        synchronized (session) {
          if (!session.isClosed()) {
            // Counted inside the monitor that publishes the session: the close hook runs outside
            // this lock, so counting after it would let an immediate cancel increment closed while
            // this path skipped opened.
            session.registered = true;
            displaced = sessions.put(session.instanceId(), session);
            opened.incrementAndGet();
            publishLocked();
          }
        }
      }
    } finally {
      registryLock.unlock();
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

  /** Returns the live session count. */
  public int size() {
    return snapshot.length;
  }

  /** Returns the cumulative frames dropped because a session queue was full or closed. */
  public long dropped() {
    return dropped.get();
  }

  /** Returns the cumulative sessions registered since startup. */
  public long opened() {
    return opened.get();
  }

  /** Returns the cumulative sessions closed since startup. */
  public long closed() {
    return closed.get();
  }

  /**
   * Refuses further sessions and completes every registered one.
   *
   * <p>The index is emptied under the lock before any stream is completed, so a session that opens
   * while the sweep runs finds {@code registryClosed} and completes itself.
   */
  public void closeAll() {
    Session[] live;
    registryLock.lock();
    try {
      registryClosed = true;
      live = snapshot;
      sessions.clear();
      snapshot = EMPTY;
    } finally {
      registryLock.unlock();
    }
    for (Session session : live) {
      session.close();
    }
  }

  /**
   * Deregisters one closed session and counts it. The identity check is what keeps a displaced
   * session's late close from removing the session that replaced it under the same instance id.
   */
  private void onClosed(Session session) {
    registryLock.lock();
    try {
      if (sessions.get(session.instanceId()) == session) {
        sessions.remove(session.instanceId());
        publishLocked();
      }
    } finally {
      registryLock.unlock();
    }
    // A session cancelled before it was published was never counted as opened.
    if (session.registered) {
      closed.incrementAndGet();
    }
  }

  /** Replaces the broadcast array with the current index; one allocation per open or close. */
  private void publishLocked() {
    snapshot = sessions.values().toArray(Session[]::new);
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
      boolean idle;
      synchronized (this) {
        if (closed) {
          return false;
        }
        boolean ready = observer.isReady();
        idle = ready && !draining && !hasPendingLocked();
        if (!idle) {
          if (!enqueueLocked(frame)) {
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
        if (closed || draining || !hasPendingLocked()) {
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
     * @return whether this pass wrote at least one frame
     */
    boolean drain(int budget) {
      int remaining = budget;
      boolean wrote = false;
      for (;;) {
        WireFrame next;
        boolean close = false;
        synchronized (this) {
          if (closed) {
            draining = false;
            close = claimFinishLocked();
            next = null;
          } else if (!observer.isReady()) {
            draining = false;
            next = null;
          } else {
            next = pollLocked();
            if (next == null) {
              draining = false;
              return wrote;
            }
          }
        }

        if (close) {
          finishClose();
          return wrote;
        }

        if (next == null) {
          return wrote;
        }
        remaining--;
        if (!write(next)) {
          closeAndReleaseToken();
          return wrote;
        }

        wrote = true;
        if (remaining <= 0) {
          releaseAfterWrite();
          return wrote;
        }
      }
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

    private boolean enqueueLocked(WireFrame frame) {
      int size = frame.size();
      if (frame.tag() != WireFrame.TAG_SYNC) {
        if (controlPending.size() >= capacity) {
          return false;
        }
        controlPending.addLast(frame);
        return true;
      }
      if (syncPending.size() >= capacity || size > byteCapacity - syncPendingBytes) {
        return false;
      }
      syncPending.addLast(frame);
      syncPendingBytes += size;
      return true;
    }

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

    private boolean hasPendingLocked() {
      return !controlPending.isEmpty() || !syncPending.isEmpty();
    }

    /** Claims the right to run {@link #finishClose()} exactly once. */
    private boolean claimFinishLocked() {
      if (finished) {
        return false;
      }
      finished = true;
      return true;
    }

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
        onClosed.accept(this);
      }
    }

    /** Returns the frames still queued for this session across both queues. */
    public synchronized int pending() {
      return controlPending.size() + syncPending.size();
    }

    /** Returns the payload bytes still queued for the sync plane. */
    public synchronized long pendingBytes() {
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
