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

import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.stub.ServerCallStreamObserver;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/**
 * The Worker's fan-out index: one entry per connected App instance, grouped by tenant so a decision
 * reaches exactly the instances of its application.
 *
 * <p><b>A slow reader never stalls the fan-out.</b> Each session owns two queues: a control queue
 * for decisions and heartbeats, and a sync queue for cache-sync frames. The control queue is bounded
 * by frame count only; the sync queue is bounded by frame count and by payload bytes, and is always
 * drained after the control queue. Splitting them is what stops a burst of large sync frames from
 * exhausting the byte budget that a decision needs — and from putting a zero-byte heartbeat behind a
 * megabyte of sync traffic. A frame that finds its queue's bound reached is dropped for that session
 * and counted; the App converges through its hard TTL and the next transition.
 *
 * <p>One live session per {@code (appName, instanceId)}: a reconnecting instance replaces its own
 * predecessor in a single map bin operation, and the displaced session's close cannot remove the
 * replacement because deregistration is identity-checked. Closing a session runs its hook outside
 * every registry bin lock, so a stream callback can never deadlock against a concurrent open or
 * broadcast.
 */
public final class SessionRegistry {

  private final ConcurrentMap<String, ConcurrentMap<String, Session>> byApp = new ConcurrentHashMap<>();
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
   * @return the session, already closed when the registry refused it
   */
  public Session open(
    TransportMethods.Hello hello,
    ServerCallStreamObserver<WireFrame> observer,
    int capacity,
    int byteCapacity
  ) {
    Session session = new Session(hello, observer, capacity, byteCapacity, this::onClosed);
    Session[] displaced = new Session[1];
    byApp.compute(hello.appName(), (appName, sessions) -> {
      synchronized (session) {
        if (registryClosed || session.isClosed()) {
          return sessions;
        }
        ConcurrentMap<String, Session> current = sessions != null ? sessions : new ConcurrentHashMap<>();
        // Counted inside the monitor that publishes the session: the close hook runs outside this
        // bin lock, so counting after it would let an immediate cancel increment closed while this
        // path skipped opened, or let this path count a put the hook already removed.
        session.registered = true;
        displaced[0] = current.put(hello.instanceId(), session);
        if (displaced[0] == null) {
          activeSessions.incrementAndGet();
        }
        opened.incrementAndGet();
        return current;
      }
    });
    // A displaced stream is completed outside the bin lock: its cancel callback re-enters the
    // registry, and a callback run under the lock would be a lock-order inversion.
    if (displaced[0] != null) {
      displaced[0].close();
    }
    // A refused session still owns a live stream. So does one whose tenant bin was still a
    // reservation when closeAll() copied the key set — CHM traversal skips a bin whose head is a
    // ReservationNode, so that sweep could not see it. Completing it here is idempotent and is what
    // keeps the shutdown from waiting on a downlink nobody will ever end.
    if (!session.registered || registryClosed) {
      session.close();
    }
    return session;
  }

  /**
   * Offers one frame to every session of the tenant.
   *
   * @param appName the tenant whose instances should receive the frame
   * @param frame   the frame to deliver
   * @return the number of sessions that accepted it
   */
  public int broadcast(String appName, WireFrame frame) {
    return broadcast(appName, frame, null);
  }

  /**
   * Offers one frame to every session of the tenant except one instance.
   *
   * @param appName            the tenant whose instances should receive the frame
   * @param frame              the frame to deliver
   * @param excludeInstanceId  the sending instance whose own echo must not be relayed, or {@code null}
   * @return the number of sessions that accepted it
   */
  public int broadcast(String appName, WireFrame frame, @Nullable String excludeInstanceId) {
    ConcurrentMap<String, Session> sessions = byApp.get(appName);
    if (sessions == null) {
      return 0;
    }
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

  /** Returns the live session count across every tenant. */
  public int size() {
    return activeSessions.get();
  }

  /**
   * Returns the live session count of one tenant.
   *
   * @param appName the tenant key
   * @return the number of connected instances
   */
  public int size(String appName) {
    ConcurrentMap<String, Session> sessions = byApp.get(appName);
    return sessions == null ? 0 : sessions.size();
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
   * <p>The victims are collected under the per-tenant bin lock that {@link #open} holds, so a
   * registration that won the race is collected as soon as the sweep reaches its tenant, and one
   * that lost it observes {@code registryClosed} and returns without publishing. A bin still holding
   * a compute reservation is skipped by the traversal, and that session closes itself in
   * {@link #open}: the reservation proves the publish had not landed when the key set was copied, so
   * {@code registryClosed} is already visible to the check that runs after it.
   */
  public void closeAll() {
    registryClosed = true;
    List<Session> victims = new ArrayList<>();
    for (String appName : List.copyOf(byApp.keySet())) {
      byApp.computeIfPresent(appName, (app, sessions) -> {
        victims.addAll(sessions.values());
        return sessions;
      });
    }
    victims.forEach(Session::close);
  }

  /**
   * Deregisters one closed session and counts it. The identity check is what keeps a displaced
   * session's late close from removing the session that replaced it under the same instance id.
   */
  private void onClosed(Session session) {
    boolean removed = removeIfSame(session);
    if (removed) {
      activeSessions.decrementAndGet();
    }
    // A session cancelled before it was published was never counted as opened.
    if (session.registered) {
      closed.incrementAndGet();
    }
  }

  private boolean removeIfSame(Session target) {
    boolean[] removed = { false };
    byApp.computeIfPresent(target.appName(), (appName, sessions) -> {
      if (!sessions.remove(target.instanceId(), target)) {
        return sessions;
      }
      removed[0] = true;
      return sessions.isEmpty() ? null : sessions;
    });
    return removed[0];
  }

  /**
   * One connected App instance: its handshake identity, its bounded outbound queue and the observer
   * that writes to its downlink stream.
   */
  public static final class Session {

    private final String id;
    private final String appName;
    private final String instanceId;
    private final ServerCallStreamObserver<WireFrame> observer;
    private final int capacity;
    private final int byteCapacity;
    private final Consumer<Session> onClosed;
    /** Decisions and heartbeats; drained before {@link #syncPending}. */
    private final ArrayDeque<WireFrame> controlPending = new ArrayDeque<>();
    /** Cache-sync frames; bounded by payload bytes so a sync burst cannot own the session. */
    private final ArrayDeque<WireFrame> syncPending = new ArrayDeque<>();

    /** Payload bytes queued per plane; {@code long} because a byte budget is configurable and an
     * {@code int} sum could overflow at extreme settings. */
    private long controlPendingBytes;
    private long syncPendingBytes;
    private volatile boolean closed;
    /** Whether this session was published to the registry, and therefore counted in {@code opened}. */
    private volatile boolean registered;

    private Session(
      TransportMethods.Hello hello,
      ServerCallStreamObserver<WireFrame> observer,
      int capacity,
      int byteCapacity,
      Consumer<Session> onClosed
    ) {
      this.id = hello.appName() + ':' + hello.instanceId();
      this.appName = hello.appName();
      this.instanceId = hello.instanceId();
      this.observer = observer;
      this.capacity = capacity;
      this.byteCapacity = byteCapacity;
      this.onClosed = onClosed;
      observer.setOnReadyHandler(this::drain);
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
     * Offers one frame, writing immediately when the stream is ready and both queues are empty.
     *
     * <p>The queue choice is the plane separation: a frame that is not {@link WireFrame#TAG_SYNC}
     * (a decision or a heartbeat) is admitted by frame count only, while a sync frame must also fit
     * the payload-byte budget. A fast path never bypasses the byte budget for a large sync frame
     * beyond the fact that an empty, ready queue does not retain it.
     *
     * @param frame the frame to deliver
     * @return {@code true} when the frame was written or queued, {@code false} when it was dropped
     */
    boolean offer(WireFrame frame) {
      boolean notifyClose = false;
      boolean accepted = false;
      synchronized (this) {
        if (closed) {
          return false;
        }
        if (controlPending.isEmpty() && syncPending.isEmpty() && observer.isReady()) {
          if (writeLocked(frame)) {
            accepted = true;
          } else {
            notifyClose = closeLocked();
          }
        } else {
          int size = frame.size();
          if (frame.tag() != WireFrame.TAG_SYNC) {
            if (controlPending.size() < capacity) {
              controlPending.addLast(frame);
              controlPendingBytes += size;
              accepted = true;
            }
          } else if (syncPending.size() < capacity && size <= byteCapacity - syncPendingBytes) {
            syncPending.addLast(frame);
            syncPendingBytes += size;
            accepted = true;
          }
        }
      }
      if (notifyClose) {
        finishClose();
      }
      return accepted;
    }

    /**
     * Writes queued frames while the stream reports ready, always draining control before sync.
     *
     * <p>A decision or heartbeat already queued cannot be displaced by a sync frame that arrives
     * while the stream is slow; the sync queue is only reached once the control queue is empty.
     */
    void drain() {
      boolean notifyClose = false;
      synchronized (this) {
        while (!closed && observer.isReady()) {
          WireFrame next = controlPending.pollFirst();
          if (next != null) {
            controlPendingBytes -= next.size();
          } else {
            next = syncPending.pollFirst();
            if (next == null) {
              break;
            }
            syncPendingBytes -= next.size();
          }
          if (!writeLocked(next)) {
            notifyClose = closeLocked();
            break;
          }
        }
      }
      if (notifyClose) {
        finishClose();
      }
    }

    /** Marks the session closed, releases its queue and runs the deregistration hook once. */
    void close() {
      boolean notifyClose;
      synchronized (this) {
        notifyClose = closeLocked();
      }
      if (notifyClose) {
        finishClose();
      }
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

    private boolean writeLocked(WireFrame frame) {
      try {
        observer.onNext(frame);
        return true;
      } catch (RuntimeException e) {
        return false;
      }
    }
  }
}
