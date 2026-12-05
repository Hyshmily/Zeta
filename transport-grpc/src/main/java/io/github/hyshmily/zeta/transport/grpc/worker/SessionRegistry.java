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
import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * The Worker's fan-out index: one entry per connected App instance.
 *
 * <p><b>The index is single-tenant.</b> The endpoint refuses a handshake for any tenant but its own,
 * so every session here serves the same application and a decision reaches exactly the instances that
 * application runs. Grouping the sessions by tenant would add a level no broadcast can distinguish.
 *
 * <p><b>A slow reader never stalls the fan-out.</b> Each session owns two queues: a control queue
 * for decisions and heartbeats, and a sync queue for cache-sync frames. The control queue is bounded
 * by frame count only; the sync queue is bounded by frame count and by payload bytes, and is always
 * drained after the control queue. Splitting them is what stops a burst of large sync frames from
 * exhausting the byte budget that a decision needs — and from putting a zero-byte heartbeat behind a
 * megabyte of sync traffic. A frame that finds its queue's bound reached is dropped for that session
 * and counted; the App converges through its hard TTL and the next transition.
 *
 * <p><b>Enqueueing never writes more than the frame it was given.</b> {@link Session#offer} holds the
 * session monitor only long enough to append the frame and, when the session was idle, claim the
 * single-writer token ({@code draining}). The thread that claims it — the broadcaster for an idle
 * session, the gRPC callback for a {@code onReady} wake-up, or the drain executor for a backlog —
 * writes one frame inline and hands any further backlog to the drain pool, in bounded batches. A
 * session recovering from a stall therefore cannot hold the monitor for the length of its backlog
 * while {@code broadcast} waits behind it, and a control-plane thread that offers a heartbeat never
 * writes the sync frames queued behind it.
 * Because only the token holder writes, {@code onNext} is never concurrent with itself or with the
 * {@code onCompleted} of a close, which is what the gRPC stream API requires.
 *
 * <p>One live session per instance: a reconnecting instance replaces its own predecessor in a single
 * map bin operation, and the displaced session's close cannot remove the replacement because
 * deregistration is identity-checked. Closing a session runs its hook outside every registry bin
 * lock, so a stream callback can never deadlock against a concurrent open or broadcast.
 */
public final class SessionRegistry {

  private final ConcurrentMap<String, Session> sessions = new ConcurrentHashMap<>();
  private final AtomicInteger activeSessions = new AtomicInteger();
  private final AtomicLong dropped = new AtomicLong();
  private final AtomicLong opened = new AtomicLong();
  private final AtomicLong closed = new AtomicLong();

  /** Set by {@link #closeAll()}; a session that arrives afterwards is completed instead of indexed. */
  private volatile boolean registryClosed;

  /**
   * Registers a new downlink session, displacing any predecessor of the same instance.
   *
   * <p>Publication and the counters are serialized by the session's own monitor, which
   * {@link Session#close()} also takes: a cancel either lands before registration — the session is
   * skipped and counted as neither opened nor closed — or after it, where the close hook sees
   * {@code registered} and removes it. A closed registry refuses the session instead of indexing a
   * stream nobody will ever complete.
   *
   * @param hello        the handshake naming the tenant and instance
   * @param observer     the downlink response stream
   * @param capacity     the per-session outbound frame capacity
   * @param byteCapacity the per-session outbound payload-byte capacity
   * @param drainExecutor runs the drain of a session with a backlog; must not be {@code null}
   * @return the session, already closed when the registry refused it
   */
  public Session open(
    TransportMethods.Hello hello,
    ServerCallStreamObserver<WireFrame> observer,
    int capacity,
    int byteCapacity,
    Executor drainExecutor
  ) {
    Session session = new Session(hello, observer, capacity, byteCapacity, drainExecutor, this::onClosed);
    Session[] displaced = new Session[1];
    sessions.compute(hello.instanceId(), (instanceId, previous) -> {
      synchronized (session) {
        if (registryClosed || session.isClosed()) {
          return previous;
        }
        // Counted inside the monitor that publishes the session: the close hook runs outside this
        // bin lock, so counting after it would let an immediate cancel increment closed while this
        // path skipped opened, or let this path count a put the hook already removed.
        session.registered = true;
        displaced[0] = previous;
        if (previous == null) {
          activeSessions.incrementAndGet();
        }
        opened.incrementAndGet();
        return session;
      }
    });
    // A displaced stream is completed outside the bin lock: its cancel callback re-enters the
    // registry, and a callback run under the lock would be a lock-order inversion.
    if (displaced[0] != null) {
      displaced[0].close();
    }
    // A refused session still owns a live stream. So does one whose bin was still a reservation when
    // closeAll() copied the key set — CHM traversal skips a bin whose head is a ReservationNode, so
    // that sweep could not see it. Completing it here is idempotent and is what keeps the shutdown
    // from waiting on a downlink nobody will ever end.
    if (!session.registered || registryClosed) {
      session.close();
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
    for (Session session : sessions.values()) {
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
    return activeSessions.get();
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
   * <p>A session whose bin still holds a compute reservation is skipped by the traversal, and it
   * closes itself in {@link #open}: the reservation proves the publish had not landed when the values
   * were copied, so {@code registryClosed} is already visible to the check that runs after it.
   */
  public void closeAll() {
    registryClosed = true;
    for (Session session : List.copyOf(sessions.values())) {
      session.close();
    }
  }

  /**
   * Deregisters one closed session and counts it. The identity check is what keeps a displaced
   * session's late close from removing the session that replaced it under the same instance id.
   */
  private void onClosed(Session session) {
    if (sessions.remove(session.instanceId(), session)) {
      activeSessions.decrementAndGet();
    }
    // A session cancelled before it was published was never counted as opened.
    if (session.registered) {
      closed.incrementAndGet();
    }
  }

  /**
   * One connected App instance: its handshake identity, its bounded outbound queues and the
   * single-writer token that serialises writes to its downlink stream.
   */
  public static final class Session {

    /** Frames a scheduled drain writes before yielding the executor to another session. */
    private static final int SCHEDULED_BUDGET = 64;

    /**
     * Frames the offering thread writes inline when the session was idle. Exactly one: the frame it
     * was handed. Anything queued behind it is a backlog and belongs to the drain pool, because the
     * offering thread may be the Worker's control plane — a heartbeat that wrote the sync frames
     * behind it would put a cache-invalidation burst on the heartbeat thread.
     */
    private static final int INLINE_BUDGET = 1;

    private final ServerCallStreamObserver<WireFrame> observer;
    private final Consumer<Session> onClosed;
    private final Executor drainExecutor;
    private final String instanceId;
    private final int byteCapacity;
    private final String appName;
    private final int capacity;
    private final String id;

    /** Decisions and heartbeats; drained before {@link #syncPending}. */
    @GuardedBy("this")
    private final ArrayDeque<WireFrame> controlPending = new ArrayDeque<>();

    /** Cache-sync frames; bounded by payload bytes so a sync burst cannot own the session. */
    @GuardedBy("this")
    private final ArrayDeque<WireFrame> syncPending = new ArrayDeque<>();

    /** Whether this session was published to the registry, and therefore counted in {@code opened}. */
    private volatile boolean registered;

    private volatile boolean closed;

    /**
     * Payload bytes queued per plane; {@code long} because a byte budget is configurable and an
     * {@code int} sum could overflow at extreme settings.
     */
    @GuardedBy("this")
    private long controlPendingBytes;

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
      TransportMethods.Hello hello,
      ServerCallStreamObserver<WireFrame> observer,
      int capacity,
      int byteCapacity,
      Executor drainExecutor,
      Consumer<Session> onClosed
    ) {
      this.id = hello.appName() + ':' + hello.instanceId();
      this.appName = hello.appName();
      this.instanceId = hello.instanceId();
      this.observer = observer;
      this.capacity = capacity;
      this.byteCapacity = byteCapacity;
      this.drainExecutor = drainExecutor;
      this.onClosed = onClosed;
      observer.setOnReadyHandler(this::onReady);
      observer.setOnCancelHandler(this::close);
    }

    /** Returns the session key, {@code <appName>:<instanceId>}. */
    public String id() {
      return id;
    }

    /** Returns the tenant this session serves. */
    public String appName() {
      return appName;
    }

    /** Returns the App instance this session serves. */
    public String instanceId() {
      return instanceId;
    }

    boolean isClosed() {
      return closed;
    }

    /**
     * Appends one frame and, when the session was idle and ready, claims the writer token for the
     * caller.
     *
     * <p>The monitor covers only the append, the bound checks and the token transition; no write
     * happens inside it. An idle session is drained inline by the offering thread — the common
     * case costs one {@code onNext} and no thread hand-off — while a session that already has a
     * backlog schedules the drain and returns immediately, so the broadcaster pays a bounded cost
     * per session regardless of how far behind that peer is.
     *
     * <p>A stream that is not ready gets no drain at all: the frame is queued and the session's
     * {@code onReady} callback owns the wake-up. Scheduling a task here would buy nothing — the
     * task would see {@code !isReady()} and exit immediately — while putting one task per
     * broadcast frame onto the executor this session shares with every healthy peer's uplink
     * callback, so one stalled App would degrade the whole Worker.
     *
     * <p>The queue choice is the plane separation: a frame that is not {@link WireFrame#TAG_SYNC}
     * (a decision or a heartbeat) is admitted by frame count only, while a sync frame must also fit
     * the payload-byte budget.
     *
     * @param frame the frame to deliver
     * @return {@code true} when the frame was queued, {@code false} when it was dropped
     */
    boolean offer(WireFrame frame) {
      boolean inline;
      synchronized (this) {
        if (closed) {
          return false;
        }
        boolean idle = controlPending.isEmpty() && syncPending.isEmpty();
        if (!enqueueLocked(frame)) {
          return false;
        }
        if (draining || !observer.isReady()) {
          return true;
        }
        draining = true;
        inline = idle;
      }
      if (inline) {
        // An idle session is drained here, so the caller learns the frame's fate: a write that
        // closed the stream means this frame was lost, while a not-ready stream keeps it queued.
        return drain(INLINE_BUDGET) || !closed;
      }
      scheduleDrain();
      return true;
    }

    /**
     * Re-arms the drain when the stream reports readiness after a stall.
     *
     * <p>Runs on the gRPC callback thread; the token hand-off keeps a concurrent {@code offer}
     * from starting a second writer.
     */
    private void onReady() {
      synchronized (this) {
        if (closed || draining || !hasPendingLocked()) {
          return;
        }
        draining = true;
      }
      // Already on the call executor: draining here saves the task hand-off, and the budget still
      // bounds how long this callback runs.
      drain(SCHEDULED_BUDGET);
    }

    /**
     * Writes queued frames while the stream reports ready, always draining control before sync.
     *
     * <p>The budget bounds how long one session holds the writer token: a peer that is ready but
     * far behind yields the executor after {@code budget} frames and is re-queued, so it cannot
     * monopolise a drain thread. Writes happen outside the monitor, which is what keeps a
     * recovering peer from blocking {@code broadcast} for the length of its backlog.
     *
     * <p><b>Every exit that releases the token re-checks {@code closed}.</b> {@link #close()} sees
     * {@code draining} and delegates the completion to this thread, so an exit that only cleared
     * the token would leave a closed session registered and its stream never completed. The budget
     * exit is the one this matters for: a close can land in the middle of the frame that exhausts
     * the budget, and the pass then leaves through the continuation branch rather than the loop
     * head.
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
          boolean more;
          synchronized (this) {
            // A close that landed while this pass wrote its last budgeted frame delegated
            // finishClose() to this drain; leaving without claiming it would strand the session in
            // the registry forever, so the server's shutdown would wait out its full grace period.
            if (closed) {
              draining = false;
              more = false;
            } else {
              more = observer.isReady() && hasPendingLocked();
              if (!more) {
                draining = false;
              }
            }
            close = closed && claimFinishLocked();
          }
          if (close) {
            finishClose();
            return wrote;
          }
          if (more) {
            scheduleDrain();
          }
          return wrote;
        }
      }
    }

    /** Hands the writer token's next batch to the drain executor, or closes if it refuses. */
    private void scheduleDrain() {
      try {
        drainExecutor.execute(() -> drain(SCHEDULED_BUDGET));
      } catch (RejectedExecutionException e) {
        // The server is shutting down and will accept no more tasks; complete the stream here
        // rather than leave a queue that nobody drains and a monitor that nobody releases.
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
        controlPendingBytes += size;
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
      if (next != null) {
        controlPendingBytes -= next.size();
        return next;
      }
      next = syncPending.pollFirst();
      if (next != null) {
        syncPendingBytes -= next.size();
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
      controlPendingBytes = 0L;
      syncPendingBytes = 0L;
      return true;
    }

    /**
     * Completes the stream and deregisters the session, outside the session monitor.
     *
     * <p>{@code onCompleted} can synchronously reach a cancel handler that re-enters the registry's
     * bin lock, while a broadcast holding that bin lock may be waiting for this session's monitor.
     * Running the callback outside the monitor removes that AB-BA pair; the deregistration hook is
     * idempotent, so a concurrent close that lost the race is harmless.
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

    /** Returns the payload bytes still queued for this session across both queues. */
    public synchronized long pendingBytes() {
      return controlPendingBytes + syncPendingBytes;
    }

    /** Writes one frame; the caller holds the writer token and therefore is the only writer. */
    private boolean write(WireFrame frame) {
      try {
        observer.onNext(frame);
        return true;
      } catch (RuntimeException e) {
        return false;
      }
    }
  }
}
