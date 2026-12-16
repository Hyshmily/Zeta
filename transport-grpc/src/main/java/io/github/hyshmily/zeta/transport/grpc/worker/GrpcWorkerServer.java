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
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * The Worker's stream endpoint: accepts App uplinks and downlinks, dispatches inbound frames by
 * plane, and fans decisions out to the sessions of one tenant.
 *
 * <p>A frame's tag is its plane ({@code report}, {@code sync}, {@code decision},
 * {@code heartbeat}, {@code hot_snapshot}), not an address: the App opens one connection per Worker,
 * so the connection is
 * the destination and no routing key is emulated on top of it.
 *
 * <p><b>Both directions are tenant-gated before a payload is read.</b> Each call names its tenant and
 * instance id in the call metadata, which {@link TenantGate} checks in {@code startCall} — the one
 * instant before any message is granted and deframed. An App pointed at the wrong Worker therefore
 * costs one rejected header block, not a prefetch window of {@code max-inbound-message-bytes}
 * frames.
 *
 * <p>An inbound handler runs on the gRPC stream thread and must be non-blocking; a handler
 * exception is logged and the frame discarded, because a poison frame must not close a stream that
 * also carries every other key's traffic.
 *
 * <p><b>Inbound is pulled in a bounded batch.</b> Automatic inbound flow control is disabled and
 * {@link #UPLINK_PREFETCH} messages are requested up front, with {@link #UPLINK_REFILL} more after
 * every {@link #UPLINK_REFILL} consumed. The prefetch is deliberately small: gRPC deframes each
 * granted message before the handler runs, so the in-flight bound is the prefetch count times
 * {@code max-inbound-message-bytes}, not the HTTP/2 window. At four frames even an 8 MiB frame cap
 * holds at most 32 MiB of undelivered work per session, while a stream of tiny sync frames pays one
 * flow-control hand-off per two messages instead of one per frame.
 *
 * <p><b>Keep-alive is answered, not just sent.</b> The endpoint pings an idle peer so a half-open
 * connection left by a network partition is torn down instead of silently dropping decisions, and
 * it permits client pings at {@link TransportTuning#permitKeepAliveMillis()} so the ping limiter
 * cannot answer an App's own keep-alive with {@code GOAWAY too_many_pings}.
 */
@Internal
@Slf4j
public final class GrpcWorkerServer implements AutoCloseable {

  /**
   * Bounds for the pool that drains a slow session's backlog. A drain blocks on the peer's flow
   * control, so it must not run on the pool that dispatches inbound frames, and it needs only as many
   * threads as there are sessions that can be behind at once.
   */
  private static final int DRAIN_THREADS_MIN = 2;

  private static final int DRAIN_THREADS_MAX = 4;

  /**
   * Messages requested before the first handler runs. Four keeps the worst-case deframed queue at
   * four frames while still halving the flow-control cost: one {@code request} per two frames, not
   * one per frame.
   */
  private static final int UPLINK_PREFETCH = 4;

  /**
   * Messages requested after each pair consumed: half the window, so the deframer already holds the
   * next two frames while the handler processes the current one instead of running dry at every
   * window boundary. The outstanding count never exceeds {@link #UPLINK_PREFETCH}, so the in-flight
   * bound is still four frames.
   */
  private static final int UPLINK_REFILL = 2;

  /** One handler per plane tag, indexed by the tag itself; registered before {@link #start()}. */
  @SuppressWarnings("unchecked")
  private final Consumer<WireFrame>[] handlers = new Consumer[WireFrame.TAG_COUNT];

  private final SessionRegistry sessions = new SessionRegistry();

  /**
   * Admission and termination of the live uplinks, under one lock: {@link #close()} must be able to
   * end a stream whose peer never closes its own half (a partitioned or stalled App would otherwise
   * hold the server open for the whole termination grace), and a stream admitted into that sweep
   * would be closed by nobody and stall the termination anyway.
   */
  private final Object uplinkLock = new Object();

  /** The live uplinks, guarded by {@link #uplinkLock} so the close sweep sees a stable set. */
  @GuardedBy("uplinkLock")
  private final Set<UplinkCall> uplinks = new HashSet<>();

  /** Set by the close sweep: every later uplink is refused before it is granted any inbound frame. */
  @GuardedBy("uplinkLock")
  private boolean uplinksClosed;

  /** Serializes {@link #start()} and {@link #close()}, so one call cannot publish a closed server. */
  private final Object lifecycleLock = new Object();

  private final TransportTuning tuning;
  private final String appName;
  private final int port;

  /** Set by {@link #close()} before tearing down the server so {@link #start()} refuses a closed endpoint. */
  @GuardedBy("lifecycleLock")
  private boolean closed;

  /** Set when the first {@link #start()} begins: handlers and session hooks must be registered before it. */
  @GuardedBy("lifecycleLock")
  private boolean started;

  /** Set by {@link #stopAccepting()} so a later {@link #start()} cannot re-open the admission gate. */
  @GuardedBy("lifecycleLock")
  private boolean acceptStopped;

  /**
   * Set by {@link #stopAccepting()}. An inbound frame that arrives afterwards is dropped: the planes
   * it feeds are stopping in the phases that follow, so a promote or abort it produced would be
   * submitted to a dispatcher that is already draining.
   */
  private volatile boolean accepting;

  private volatile @Nullable Server server;

  /**
   * The port this endpoint bound, kept after the server stops listening: a graceful shutdown
   * terminates {@link Server} as soon as its last call completes, and {@code getPort()} throws on a
   * terminated server even though the address a caller needs has not changed.
   */
  private volatile int boundPort = -1;

  private volatile @Nullable ExecutorService callExecutor;
  private volatile @Nullable ExecutorService drainExecutor;

  /** Produces the frame every new session receives first, or {@code null} for none. */
  private volatile @Nullable Supplier<WireFrame> greeting;

  /** Runs once per downlink that became a live session, with a sender bound to that one session. */
  private volatile @Nullable Consumer<FrameSender> sessionOpened;

  /**
   * Creates a single-tenant server that rejects a handshake for any other app name.
   *
   * @param port    the TCP port to bind, {@code 0} for an ephemeral port
   * @param tuning  the resolved stream tuning
   * @param appName the tenant this Worker serves; never blank
   */
  // server / callExecutor are created by start(); this constructor only captures the configuration.
  @SuppressWarnings("NullAway.Init")
  public GrpcWorkerServer(int port, TransportTuning tuning, String appName) {
    this.port = port;
    this.tuning = tuning;
    this.appName = appName;
  }

  /**
   * Registers the handler of one inbound plane. Register before {@link #start()}: the handlers are
   * plain array slots published to the call threads by the server start.
   *
   * @param tag     the plane tag the handler consumes
   * @param handler the non-blocking handler
   * @return this server, for chaining
   */
  public GrpcWorkerServer on(WireFrame.Tag tag, Consumer<WireFrame> handler) {
    Objects.requireNonNull(tag, "tag must not be null");
    Objects.requireNonNull(handler, "handler must not be null");
    synchronized (lifecycleLock) {
      if (started || closed) {
        throw new IllegalStateException("register plane handlers before start()");
      }
      if (handlers[tag.code()] != null) {
        throw new IllegalStateException("a handler is already registered for tag " + tag);
      }
      handlers[tag.code()] = handler;
    }
    return this;
  }

  /**
   * Registers what a session that opens receives, and the callback that runs right after it.
   *
   * <p>The Worker uses both to push what a one-shot decision stream cannot carry: its incarnation's
   * heartbeat and the HOT set as of the moment the session opened. The greeting is queued before the
   * session becomes reachable, so no live decision can overtake it; the hook runs once the session is
   * visible, which is what lets it submit the snapshot behind every decision already in flight.
   *
   * <p>Register before {@link #start()}: the hook runs on the gRPC callback thread and must not
   * block.
   *
   * @param greeting the frame every new session receives first, or {@code null} for none
   * @param hook     the callback receiving a sender bound to the session, or {@code null}
   * @return this server, for chaining
   */
  public GrpcWorkerServer onSessionOpened(
    @Nullable Supplier<WireFrame> greeting,
    @Nullable Consumer<FrameSender> hook
  ) {
    synchronized (lifecycleLock) {
      if (started || closed) {
        throw new IllegalStateException("register session hooks before start()");
      }
      this.greeting = greeting;
      this.sessionOpened = hook;
    }
    return this;
  }

  /**
   * Binds the port and starts accepting streams. Idempotent, and throws instead of leaking a second
   * server when the port cannot be bound.
   *
   * @throws IOException when the port cannot be bound
   */
  public void start() throws IOException {
    synchronized (lifecycleLock) {
      if (closed) {
        throw new IllegalStateException("Worker stream endpoint is closed");
      }
      if (server != null) {
        return;
      }
      started = true;
      // gRPC's default application executor is one shared unbounded cached pool for every channel
      // and server in the JVM. Under a report burst that pool grows a thread per concurrent
      // callback; a Worker with hundreds of App sessions would pay the context switches, not the
      // detection work.
      int threads = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
      ExecutorService calls = Executors.newFixedThreadPool(threads, new ZetaThreadFactory("zeta-grpc-worker"));
      // A session's backlog drain blocks on that peer's flow control, so it uses its own pool
      // instead of occupying callback threads needed by other sessions' reports (design decisions:
      // transport).
      ExecutorService drains = Executors.newFixedThreadPool(
        Math.min(DRAIN_THREADS_MAX, Math.max(DRAIN_THREADS_MIN, threads / 4)),
        new ZetaThreadFactory("zeta-grpc-drain")
      );

      Server started;
      // Published before the server can dispatch a callback: close() releases exactly what these
      // fields name, so a callback must never observe a started server with no executor.
      callExecutor = calls;
      drainExecutor = drains;
      accepting = !acceptStopped;
      try {
        started = NettyServerBuilder.forPort(port)
          .executor(calls)
          .maxInboundMessageSize(tuning.maxInboundMessageBytes())
          .flowControlWindow(tuning.flowControlWindowBytes())
          .keepAliveTime(tuning.keepAliveMillis(), TimeUnit.MILLISECONDS)
          .keepAliveTimeout(tuning.keepAliveTimeoutMillis(), TimeUnit.MILLISECONDS)
          .permitKeepAliveTime(tuning.permitKeepAliveMillis(), TimeUnit.MILLISECONDS)
          .permitKeepAliveWithoutCalls(tuning.keepAliveWithoutCalls())
          .addService(service())
          .build()
          .start();
      } catch (IOException | RuntimeException e) {
        // A bind that failed left no server to release, but the two pools exist and the endpoint
        // must not look accepting or half-built to the next start().
        calls.shutdownNow();
        drains.shutdownNow();
        callExecutor = null;
        drainExecutor = null;
        accepting = false;
        throw e;
      }

      server = started;
      boundPort = started.getPort();
      log.info("Worker stream endpoint listening on {}", boundPort);
    }
  }

  /** Returns the bound port, or {@code -1} before {@link #start()}. */
  public int port() {
    return boundPort;
  }

  /**
   * Offers one frame to every session of this Worker's tenant.
   *
   * @param frame the frame to deliver
   * @return the number of sessions that accepted it
   */
  public int broadcast(WireFrame frame) {
    return sessions.broadcast(frame);
  }

  /**
   * Offers one frame to every session of this Worker's tenant except one instance.
   *
   * <p>The endpoint is single-tenant by construction — both directions refuse a handshake for
   * another tenant — so the fan-out needs no tenant argument and compares no tenant per frame.
   *
   * @param frame             the frame to deliver
   * @param excludeInstanceId the sending instance whose own echo must not be relayed, or {@code null}
   * @return the number of sessions that accepted it
   */
  public int broadcast(WireFrame frame, @Nullable String excludeInstanceId) {
    return sessions.broadcast(frame, excludeInstanceId);
  }

  /** Returns the session index, for wiring and observability. */
  public SessionRegistry sessions() {
    return sessions;
  }

  /**
   * Stops accepting new streams and stops dispatching inbound frames, while every established
   * downlink keeps running.
   *
   * <p>This is the first half of a coordinated shutdown: the port stops admitting Apps, but the
   * live downlinks stay writable so the planes behind this endpoint — the cool-down wheels and the
   * decision drain — can still deliver their remaining decisions to a connected peer. Inbound traffic
   * is cut here as well, because the ingest path feeds exactly those planes: an uplink that keeps
   * delivering reports during the drain would promote keys whose HOT is then dropped, and abort the
   * promotion into a registry the shutdown already left.
   *
   * <p>Completing the sessions belongs to {@link #close()}, which runs after those planes have
   * drained (design decisions: worker pipeline). The uplink admission flag is flipped under the
   * uplink lock so a stream that is entering {@code uplink()} right now either observes it or is
   * already registered for the close sweep.
   *
   * <p>Idempotent, and safe before {@link #start()}.
   */
  public void stopAccepting() {
    Server current;
    synchronized (lifecycleLock) {
      acceptStopped = true;
      current = server;
    }
    synchronized (uplinkLock) {
      accepting = false;
    }
    if (current != null) {
      current.shutdown();
    }
  }

  /**
   * Stops accepting new streams, completes every live session and every live uplink, and waits
   * briefly for the server to terminate. Stopping acceptance first is what lets the wait end as soon
   * as the last stream completes: a session registered after the sweep would otherwise stay open
   * with nobody left to complete it, and the graceful wait would always run to its deadline.
   */
  @Override
  public void close() {
    Server current;
    ExecutorService calls;
    ExecutorService drains;
    synchronized (lifecycleLock) {
      if (closed) {
        return;
      }
      closed = true;
      accepting = false;
      current = server;
      calls = callExecutor;
      drains = drainExecutor;
      server = null;
      callExecutor = null;
      drainExecutor = null;
    }
    if (current != null) {
      current.shutdown();
    }

    sessions.closeAll();
    closeUplinks();
    boolean interrupted = false;
    if (current != null) {
      try {
        if (!current.awaitTermination(5, TimeUnit.SECONDS)) {
          current.shutdownNow();
        }
      } catch (InterruptedException e) {
        current.shutdownNow();
        interrupted = true;
      }
    }

    interrupted |= shutdown(calls, 2);
    interrupted |= shutdown(drains, 2);
    // Restored only after both waits: re-asserting it here would make the executor wait throw
    // immediately and leave the pool to its own termination timeout.
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Ends every live uplink.
   *
   * <p>Completing the downlinks is not enough: the peer closes the uplink when it observes that, but
   * an App behind a partition or frozen mid-callback never observes anything, and the server then
   * waits out its whole termination grace before forcing the stream down. Closing the inbound half
   * here is what makes the wait proportional to the streams that can actually finish.
   *
   * <p>The sweep closes the door before it takes the snapshot, so no stream is registered after it
   * and left to nobody. Each call is ended exactly once: {@link UplinkCall#finished} is the single
   * gate between this sweep and the stream's own terminal callback, which gRPC may run concurrently
   * on its callback thread — a {@code ServerCallStreamObserver} is not thread-safe, and
   * {@code onError} beside {@code onCompleted} is a protocol violation, not a harmless race.
   */
  private void closeUplinks() {
    List<UplinkCall> live;
    synchronized (uplinkLock) {
      uplinksClosed = true;
      live = List.copyOf(uplinks);
      uplinks.clear();
    }
    for (UplinkCall handle : live) {
      if (!handle.finished.compareAndSet(false, true)) {
        continue;
      }
      try {
        handle.call.onError(Status.UNAVAILABLE.withDescription("worker is shutting down").asRuntimeException());
      } catch (RuntimeException e) {
        // Already completed, or cancelled by its peer.
      }
    }
  }

  /**
   * Stops one pool and waits briefly for its threads.
   *
   * @return {@code true} when the wait was interrupted
   */
  private static boolean shutdown(@Nullable ExecutorService executor, long timeoutSeconds) {
    if (executor == null) {
      return false;
    }
    executor.shutdown();
    try {
      if (!executor.awaitTermination(timeoutSeconds, TimeUnit.SECONDS)) {
        executor.shutdownNow();
      }
    } catch (InterruptedException e) {
      executor.shutdownNow();
      return true;
    }
    return false;
  }

  private ServerServiceDefinition service() {
    ServerServiceDefinition streams = ServerServiceDefinition.builder(TransportMethods.SERVICE)
      .addMethod(TransportMethods.UPLINK, ServerCalls.asyncClientStreamingCall(this::uplink))
      .addMethod(TransportMethods.DOWNLINK, ServerCalls.asyncServerStreamingCall(this::downlink))
      .build();
    return ServerInterceptors.intercept(streams, new TenantGate(appName));
  }

  private StreamObserver<WireFrame> uplink(StreamObserver<TransportMethods.Ack> responseObserver) {
    // The callbacks of one client-streaming call are serialized by gRPC on the call executor, so the
    // consumed counter below needs no synchronization.
    ServerCallStreamObserver<TransportMethods.Ack> call = (ServerCallStreamObserver<
      TransportMethods.Ack
    >) responseObserver;
    // Disabled before admission check so a refused stream receives no implicit prefetch grant.
    call.disableAutoInboundFlowControl();
    UplinkCall handle = new UplinkCall(call);
    boolean admitted;
    synchronized (uplinkLock) {
      // Admission and the close sweep share this lock, so this stream is either in the sweep's
      // snapshot or refused here — never registered afterwards, where nobody would close it and the
      // graceful wait would run to its deadline.
      admitted = accepting && !uplinksClosed;
      if (admitted) {
        uplinks.add(handle);
      }
    }
    if (!admitted) {
      // Refused before any inbound frame is granted: no prefetch, no registration, and a peer that
      // learns the Worker is going away instead of streaming into a half that is never read.
      call.onError(Status.UNAVAILABLE.withDescription("worker is shutting down").asRuntimeException());
      return IgnoredUplink.INSTANCE;
    }

    try {
      call.request(UPLINK_PREFETCH);
    } catch (IllegalStateException e) {
      // The close sweep ended this call between the registration and the grant.
    }
    return new StreamObserver<>() {
      private int accepted;
      private int consumed;

      @Override
      public void onNext(WireFrame frame) {
        try {
          if (!accepting) {
            // Shutdown is draining the planes this frame feeds; dispatching it would submit a
            // promotion nobody will deliver. The flow-control refill below still runs.
            return;
          }
          byte tag = frame.tag();
          Consumer<WireFrame> handler = tag > 0 && tag < WireFrame.TAG_COUNT ? handlers[tag] : null;
          if (handler == null) {
            log.debug("No handler for wire frame tag {}; frame dropped", tag);
            return;
          }
          try {
            handler.accept(frame);
            accepted++;
          } catch (RuntimeException e) {
            log.warn("Wire frame tag {} handler failed; frame dropped", tag, e);
          }
        } finally {
          // Refill at half the window: a per-frame request is the dispatch cost this window exists
          // to remove, and waiting for the window to empty would leave the deframer idle while the
          // handler runs. The outstanding count still never exceeds UPLINK_PREFETCH.
          if (++consumed >= UPLINK_REFILL) {
            consumed = 0;
            requestNext(call);
          }
        }
      }

      @Override
      public void onError(Throwable t) {
        handle.finished.set(true);
        deregister(handle);
        logStreamClosed("Uplink", t);
      }

      @Override
      public void onCompleted() {
        deregister(handle);
        // A peer half-close triggers this callback while the same call may already be ending in the
        // close sweep. Only one terminal signal may reach the peer.
        if (handle.finished.compareAndSet(false, true)) {
          try {
            call.onNext(new TransportMethods.Ack(accepted));
            call.onCompleted();
          } catch (RuntimeException e) {
            // The peer cancelled between the CAS and the terminal write; the call is already dead.
            log.debug("Uplink closed before its terminal ack could be sent", e);
          }
        }
      }
    };
  }

  /**
   * Removes one uplink from the sweep's set.
   *
   * @param handle the stream that ended
   */
  private void deregister(UplinkCall handle) {
    synchronized (uplinkLock) {
      uplinks.remove(handle);
    }
  }

  /**
   * Asks for more inbound frames, tolerating a call the client has already cancelled.
   *
   * @param call the inbound call whose window is advanced
   */
  private static void requestNext(ServerCallStreamObserver<?> call) {
    try {
      call.request(UPLINK_REFILL);
    } catch (IllegalStateException e) {
      // The peer cancelled between delivery and the next pull; nothing remains to read.
    }
  }

  /** Logs a stream failure: a verdict the peer will repeat is a warning, the rest is chatter. */
  private static void logStreamClosed(String plane, Throwable failure) {
    Status.Code code = Status.fromThrowable(failure).getCode();
    if (code == Status.Code.RESOURCE_EXHAUSTED) {
      log.warn("{} reset by its peer ({}): {}", plane, code, failure.getMessage());
    } else {
      log.debug("{} closed", plane, failure);
    }
  }

  private void downlink(TransportMethods.Empty ignored, StreamObserver<WireFrame> responseObserver) {
    ExecutorService drainExecutor = this.drainExecutor;
    if (drainExecutor == null || !accepting) {
      // The server was closed (or is closing) while this stream was being established: there is no
      // executor left to drain a backlog, and a session nobody can drain would hold a stream open
      // forever.
      responseObserver.onError(Status.UNAVAILABLE.withDescription("worker is shutting down").asRuntimeException());
      return;
    }

    String instanceId = TransportMethods.PEER_INSTANCE_ID.get();
    ServerCallStreamObserver<WireFrame> observer = (ServerCallStreamObserver<WireFrame>) responseObserver;
    Supplier<WireFrame> greetingSource = greeting;
    SessionRegistry.Session session = sessions.open(
      instanceId,
      observer,
      greetingSource == null ? null : greetingSource.get(),
      tuning.outboundCapacity(),
      tuning.outboundQueueBytes(),
      drainExecutor
    );

    if (session.isClosed()) {
      log.debug("Refused downlink for app={}, instance={}: the server is shutting down", appName, instanceId);
      return;
    }

    log.debug("App session opened: app={}, instance={}", appName, instanceId);
    Consumer<FrameSender> hook = sessionOpened;
    if (hook != null) {
      try {
        // Bound to this session alone: the hook pushes state one peer needs, and a broadcast
        // would repeat it for every other instance on every connect.
        hook.accept(sessions.senderFor(session));
      } catch (RuntimeException e) {
        log.warn("Session-open hook failed for app={}, instance={}", appName, instanceId, e);
      }
    }
    // The stream stays open until the client cancels; the session's cancel handler deregisters it.
  }

  /**
   * One registered uplink and the single gate on its terminal signal.
   *
   * <p>The stream's own {@code onCompleted}/{@code onError} runs on the call's callback thread while
   * {@link #closeUplinks()} may run on the shutdown thread, and a
   * {@code ServerCallStreamObserver} is not thread-safe. {@link #finished} is the one
   * compare-and-set both sides must win to write a terminal event, so exactly one of them reaches
   * the peer. It is taken outside {@link #uplinkLock} because the winner may then call into gRPC,
   * which can re-enter this class's callbacks; a lock around that call would deadlock.
   */
  private static final class UplinkCall {

    private final ServerCallStreamObserver<TransportMethods.Ack> call;

    /** {@code true} once a terminal event has been written to {@link #call}, by either side. */
    private final AtomicBoolean finished = new AtomicBoolean();

    private UplinkCall(ServerCallStreamObserver<TransportMethods.Ack> call) {
      this.call = call;
    }
  }

  /**
   * The observer returned for a stream refused at admission on an already closing endpoint. Its call
   * is ended before it is returned, so every callback arrives on a closed stream and none is
   * expected to do any work.
   */
  private static final class IgnoredUplink implements StreamObserver<WireFrame> {

    private static final IgnoredUplink INSTANCE = new IgnoredUplink();

    @Override
    public void onNext(WireFrame frame) {}

    @Override
    public void onError(Throwable t) {}

    @Override
    public void onCompleted() {}
  }

  /**
   * Rejects any RPC whose call metadata does not name this Worker's tenant and a non-blank
   * instance id, in {@code startCall}, and binds {@link TransportMethods#PEER_INSTANCE_ID}.
   *
   * <p>Gating {@code startCall} prevents a mismatched peer from entering {@link #UPLINK_PREFETCH}
   * or opening a downlink session or deframing a single message before seeing {@code PERMISSION_DENIED}
   * or {@code INVALID_ARGUMENT}.
   */
  private static final class TenantGate implements ServerInterceptor {

    private final String appName;

    private TenantGate(String appName) {
      this.appName = appName;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call,
      Metadata headers,
      ServerCallHandler<ReqT, RespT> next
    ) {
      String tenant = headers.get(TransportMethods.APP_NAME);
      String instance = headers.get(TransportMethods.INSTANCE_ID);
      Status refusal;
      if (tenant == null || tenant.isBlank() || instance == null || instance.isBlank()) {
        refusal = Status.INVALID_ARGUMENT.withDescription("appName and instanceId must not be blank");
      } else if (!appName.equals(tenant)) {
        refusal = Status.PERMISSION_DENIED.withDescription(
          "this Worker serves tenant '" + appName + "', not '" + tenant + "'"
        );
      } else {
        Context context = Context.current().withValue(TransportMethods.PEER_INSTANCE_ID, instance);
        return Contexts.interceptCall(context, call, headers, next);
      }

      call.close(refusal, new Metadata());
      log.warn("Rejected {} handshake: {}", call.getMethodDescriptor().getBareMethodName(), refusal.getDescription());
      return new ServerCall.Listener<>() {};
    }
  }
}
