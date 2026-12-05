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
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * The Worker's stream endpoint: accepts App uplinks and downlinks, dispatches inbound frames by
 * plane, and fans decisions out to the sessions of one tenant.
 *
 * <p>A frame's tag is its plane ({@code report}, {@code sync}, {@code decision},
 * {@code heartbeat}), not an address: the App opens one connection per Worker, so the connection is
 * the destination and no routing key is emulated on top of it.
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

  /** Serializes {@link #start()} and {@link #close()}, so one call cannot publish a closed server. */
  private final Object lifecycleLock = new Object();

  private final TransportTuning tuning;
  private final String appName;
  private final int port;

  /** Set by {@link #close()} before tearing down the server so {@link #start()} refuses a closed endpoint. */
  @GuardedBy("lifecycleLock")
  private boolean closed;

  /**
   * Set by {@link #stopAccepting()}. An inbound frame that arrives afterwards is dropped: the planes
   * it feeds are stopping in the phases that follow, so a promote or abort it produced would be
   * submitted to a dispatcher that is already draining.
   */
  private volatile boolean accepting;

  private volatile @Nullable Server server;
  private volatile @Nullable ExecutorService callExecutor;
  private volatile @Nullable ExecutorService drainExecutor;

  /** Runs once per downlink that became a live session, with a sender bound to that one session. */
  private volatile @Nullable Consumer<FrameSender> sessionOpened;

  /**
   * Creates a single-tenant server that rejects a downlink handshake for any other app name.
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
   * @param tag     the plane tag the handler consumes, one of the {@link WireFrame} constants
   * @param handler the non-blocking handler
   * @return this server, for chaining
   */
  public GrpcWorkerServer on(byte tag, Consumer<WireFrame> handler) {
    if (tag <= 0 || tag >= WireFrame.TAG_COUNT) {
      throw new IllegalArgumentException("Unknown wire frame tag: " + tag);
    }
    handlers[tag] = Objects.requireNonNull(handler, "handler must not be null");
    return this;
  }

  /**
   * Registers the callback that runs when a downlink becomes a live session.
   *
   * <p>The Worker uses it to push what a one-shot decision stream cannot carry: its incarnation's
   * heartbeat, and the HOT set as of the moment the session opened. The callback receives a sender
   * bound to that single session, so it cannot reach the other instances by accident.
   *
   * <p>Register before {@link #start()}: the hook runs on the gRPC callback thread and must not
   * block.
   *
   * @param hook the callback, or {@code null} to detach it
   * @return this server, for chaining
   */
  public GrpcWorkerServer onSessionOpened(@Nullable Consumer<FrameSender> hook) {
    this.sessionOpened = hook;
    return this;
  }

  /**
   * Binds the port and starts accepting streams.
   *
   * @throws IOException when the port cannot be bound
   */
  public void start() throws IOException {
    synchronized (lifecycleLock) {
      if (closed) {
        throw new IllegalStateException("Worker stream endpoint is closed");
      }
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
      accepting = true;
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
        calls.shutdownNow();
        drains.shutdownNow();
        throw e;
      }

      server = started;
      log.info("Worker stream endpoint listening on {}", started.getPort());
    }
  }

  /** Returns the bound port, or {@code -1} before {@link #start()}. */
  public int port() {
    Server current = server;
    return current == null ? -1 : current.getPort();
  }

  /**
   * Offers one frame to every session of this Worker's tenant.
   *
   * @param appName the tenant key the frame is addressed to
   * @param frame   the frame to deliver
   * @return the number of sessions that accepted it
   */
  public int broadcast(String appName, WireFrame frame) {
    return broadcast(appName, frame, null);
  }

  /**
   * Offers one frame to every session of this Worker's tenant except one instance.
   *
   * <p>The endpoint is single-tenant, so the tenant argument is a claim to check rather than a lookup
   * key: a frame addressed elsewhere has no session here, and delivering it would put another
   * application's decisions on this application's streams.
   *
   * @param appName            the tenant key the frame is addressed to
   * @param frame              the frame to deliver
   * @param excludeInstanceId  the sending instance whose own echo must not be relayed, or {@code null}
   * @return the number of sessions that accepted it
   */
  public int broadcast(String appName, WireFrame frame, @Nullable String excludeInstanceId) {
    if (!this.appName.equals(appName)) {
      log.debug("Refused broadcast for tenant '{}'; this Worker serves '{}'", appName, this.appName);
      return 0;
    }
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
   * drained (design decisions: worker pipeline).
   *
   * <p>Idempotent, and safe before {@link #start()}.
   */
  public void stopAccepting() {
    accepting = false;
    Server current = server;
    if (current != null) {
      current.shutdown();
    }
  }

  /**
   * Stops accepting new streams, completes every live session, and waits briefly for the server to
   * terminate. Stopping acceptance first is what lets the wait end as soon as the last downlink
   * completes: a session registered after the sweep would otherwise stay open with nobody left to
   * complete it, and the graceful wait would always run to its deadline.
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
   * Stops one pool and waits briefly for its threads.
   *
   * @return {@code true} when the wait was interrupted
   */
  private static boolean shutdown(@Nullable ExecutorService executor, long timeoutSeconds) {
    if (executor == null) {
      return false;
    }
    // A terminated server dispatches no further callbacks; the pools it borrowed are ours.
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
    return ServerServiceDefinition.builder(TransportMethods.SERVICE)
      .addMethod(TransportMethods.UPLINK, ServerCalls.asyncClientStreamingCall(this::uplink))
      .addMethod(TransportMethods.DOWNLINK, ServerCalls.asyncServerStreamingCall(this::downlink))
      .build();
  }

  private StreamObserver<WireFrame> uplink(StreamObserver<TransportMethods.Ack> responseObserver) {
    // The callbacks of one client-streaming call are serialized by gRPC on the call executor, so a
    // plain int is enough here; no concurrent onNext exists.
    ServerCallStreamObserver<TransportMethods.Ack> call = (ServerCallStreamObserver<
      TransportMethods.Ack
    >) responseObserver;
    call.disableAutoInboundFlowControl();
    call.request(UPLINK_PREFETCH);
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
        log.debug("Uplink closed with an error", t);
      }

      @Override
      public void onCompleted() {
        responseObserver.onNext(new TransportMethods.Ack(accepted));
        responseObserver.onCompleted();
      }
    };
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

  private void downlink(TransportMethods.Hello hello, StreamObserver<WireFrame> responseObserver) {
    ExecutorService drainExecutor = this.drainExecutor;
    if (drainExecutor == null || !accepting) {
      // The server was closed (or is closing) while this stream was being established: there is no
      // executor left to drain a backlog, and a session nobody can drain would hold a stream open
      // forever.
      responseObserver.onError(Status.UNAVAILABLE.withDescription("worker is shutting down").asRuntimeException());
      return;
    }

    if (hello.appName().isBlank() || hello.instanceId().isBlank()) {
      // An empty tenant or instance would enter the session index under a key no broadcast can
      // address and no relay can exclude, so the handshake is refused instead of registered.
      responseObserver.onError(
        Status.INVALID_ARGUMENT.withDescription("appName and instanceId must not be blank").asRuntimeException()
      );
      log.warn("Rejected downlink handshake with a blank app name or instance id");
      return;
    }

    if (!appName.equals(hello.appName())) {
      responseObserver.onError(
        Status.PERMISSION_DENIED.withDescription(
          "this Worker serves tenant '" + appName + "', not '" + hello.appName() + "'"
        ).asRuntimeException()
      );
      log.warn("Rejected downlink handshake for tenant '{}'; this Worker serves '{}'", hello.appName(), appName);
      return;
    }

    ServerCallStreamObserver<WireFrame> observer = (ServerCallStreamObserver<WireFrame>) responseObserver;
    SessionRegistry.Session session = sessions.open(
      hello,
      observer,
      tuning.outboundCapacity(),
      tuning.outboundQueueBytes(),
      drainExecutor
    );

    if (session.isClosed()) {
      log.debug(
        "Refused downlink for app={}, instance={}: the server is shutting down",
        hello.appName(),
        hello.instanceId()
      );
    } else {
      log.debug("App session opened: app={}, instance={}", hello.appName(), hello.instanceId());
      Consumer<FrameSender> hook = sessionOpened;
      if (hook != null) {
        try {
          // Bound to this session alone: the hook pushes state one peer needs, and a broadcast
          // would repeat it for every other instance on every connect.
          hook.accept(frame -> session.offer(frame) ? 1 : 0);
        } catch (RuntimeException e) {
          log.warn("Session-open hook failed for app={}, instance={}", hello.appName(), hello.instanceId(), e);
        }
      }
    }
    // The stream stays open until the client cancels; the session's cancel handler deregisters it.
  }
}
