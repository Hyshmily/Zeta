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
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.ReloadableTls;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerBuilder;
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
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.ssl.SslBundles;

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
 * costs one rejected header block, not a prefetch window of {@code max-frame-size}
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
 * {@code max-frame-size}, not the HTTP/2 window. At four frames even an 8 MiB frame cap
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
   * Bounds for the pool that drains a slow session's backlog and fan-out shard/batch limits. A
   * drain blocks on the peer's flow control, so it must not run on the pool that dispatches inbound
   * frames, and it needs only as many threads as there are sessions that can be behind at once.
   */
  private static final int MAX_FANOUT_BATCH_BYTES = 64 * 1024;
  private static final long FANOUT_DRAIN_TIMEOUT_MS = 1_000L;
  private static final int DRAIN_THREADS_MAX = 16;
  private static final int MAX_FANOUT_SHARDS = 16;
  private static final int DRAIN_THREADS_MIN = 2;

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

  private static final Status SHUTTING_DOWN = Status.UNAVAILABLE.withDescription("worker is shutting down");

  /** One handler per plane tag, indexed by the tag itself; registered before {@link #start()}. */
  @SuppressWarnings("unchecked")
  private final Consumer<WireFrame>[] handlers = new Consumer[WireFrame.TAG_COUNT];

  private final SessionRegistry sessions;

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

  private final String appName;
  private final TransportTuning tuning;
  private final boolean ownsCallExecutor;
  private final boolean ownsDrainExecutor;
  private final @Nullable ReloadableTls reloadableTls;
  private final AtomicReference<List<byte[]>> acceptedTokens;
  private final Supplier<ServerBuilder<?>> serverBuilderFactory;

  /** Set by {@link #close()} before tearing down the server so {@link #start()} refuses a closed endpoint. */
  @GuardedBy("lifecycleLock")
  private boolean closed;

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
  private volatile @Nullable ExecutorService fanoutExecutor;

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
  public GrpcWorkerServer(int port, TransportTuning tuning, String appName) {
    this(port, tuning, appName, List.of(), null, null);
  }

  /**
   * Creates a single-tenant server with optional shared-token authentication and native TLS/mTLS.
   *
   * @param port       the TCP port to bind, {@code 0} for an ephemeral port
   * @param tuning     the resolved stream tuning
   * @param appName    the tenant this Worker serves; never blank
   * @param authTokens accepted {@code x-zeta-auth} tokens; empty disables token verification
   * @param tls        optional TLS/mTLS settings; plaintext when {@code null} or disabled
   */
  public GrpcWorkerServer(
    int port,
    TransportTuning tuning,
    String appName,
    List<String> authTokens,
    TransportProperties.@Nullable Tls tls
  ) {
    this(port, tuning, appName, authTokens, tls, null);
  }

  /**
   * Creates a single-tenant server with optional shared-token authentication and reloadable
   * TLS/mTLS backed by direct PEM files or a Spring Boot {@link SslBundles} entry.
   *
   * @param port       the TCP port to bind, {@code 0} for an ephemeral port
   * @param tuning     the resolved stream tuning
   * @param appName    the tenant this Worker serves; never blank
   * @param authTokens accepted {@code x-zeta-auth} tokens; empty disables token verification
   * @param tls        optional TLS/mTLS settings; plaintext when {@code null} or disabled
   * @param sslBundles optional Spring Boot SSL bundle registry when {@code tls.bundle} is set
   */
  public GrpcWorkerServer(
    int port,
    TransportTuning tuning,
    String appName,
    List<String> authTokens,
    TransportProperties.@Nullable Tls tls,
    @Nullable SslBundles sslBundles
  ) {
    this(
      tuning,
      appName,
      tls != null && tls.isEnabled() ? ReloadableTls.forServer(tls, sslBundles) : null,
      port,
      authTokens
    );
  }

  private GrpcWorkerServer(
    TransportTuning tuning,
    String appName,
    @Nullable ReloadableTls reloadableTls,
    int port,
    List<String> authTokens
  ) {
    this(tuning, appName, serverBuilderFactory(port, reloadableTls), null, null, authTokens, reloadableTls);
  }

  /**
   * Creates a single-tenant server over an alternate gRPC server builder and executors.
   *
   * @param tuning               the resolved stream tuning
   * @param appName              the tenant this Worker serves; never blank
   * @param serverBuilderFactory builds the gRPC server for one {@link #start()}
   * @param callExecutor         caller-owned callback executor, or {@code null} to own one
   * @param drainExecutor        caller-owned drain executor, or {@code null} to own one
   */
  GrpcWorkerServer(
    TransportTuning tuning,
    String appName,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor
  ) {
    this(tuning, appName, serverBuilderFactory, callExecutor, drainExecutor, List.of(), null);
  }

  /**
   * Creates a single-tenant server over an alternate gRPC server builder, executors, and accepted
   * auth tokens.
   */
  GrpcWorkerServer(
    TransportTuning tuning,
    String appName,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor,
    List<String> authTokens
  ) {
    this(tuning, appName, serverBuilderFactory, callExecutor, drainExecutor, authTokens, null);
  }

  private GrpcWorkerServer(
    TransportTuning tuning,
    String appName,
    Supplier<ServerBuilder<?>> serverBuilderFactory,
    @Nullable ExecutorService callExecutor,
    @Nullable ExecutorService drainExecutor,
    List<String> authTokens,
    @Nullable ReloadableTls reloadableTls
  ) {
    this.appName = appName;
    this.tuning = tuning;
    this.reloadableTls = reloadableTls;
    this.acceptedTokens = new AtomicReference<>(normalizeTokens(authTokens));
    this.ownsCallExecutor = callExecutor == null;
    this.ownsDrainExecutor = drainExecutor == null;
    this.serverBuilderFactory = serverBuilderFactory;
    this.callExecutor = callExecutor;
    this.drainExecutor = drainExecutor;
    this.sessions = new SessionRegistry(
      defaultFanoutShards(),
      Math.min(MAX_FANOUT_BATCH_BYTES, tuning.maxInboundMessageBytes())
    );
  }

  private static int defaultFanoutShards() {
    return Integer.highestOneBit(Math.max(2, Math.min(MAX_FANOUT_SHARDS, Runtime.getRuntime().availableProcessors())));
  }

  private static Supplier<ServerBuilder<?>> serverBuilderFactory(int port, @Nullable ReloadableTls tls) {
    if (tls == null) {
      return () -> NettyServerBuilder.forPort(port);
    }
    return () -> NettyServerBuilder.forPort(port).sslContext(tls.sslContext());
  }

  private static List<byte[]> normalizeTokens(@Nullable List<String> tokens) {
    if (tokens == null || tokens.isEmpty()) {
      return List.of();
    }
    List<byte[]> encoded = new ArrayList<>(tokens.size());
    for (String token : tokens) {
      if (token != null && !token.isBlank()) {
        encoded.add(token.trim().getBytes(StandardCharsets.UTF_8));
      }
    }
    return List.copyOf(encoded);
  }

  /** Atomically replaces the accepted {@code x-zeta-auth} tokens without closing live streams. */
  public void updateAuthTokens(List<String> tokens) {
    acceptedTokens.set(normalizeTokens(tokens));
  }

  /**
   * Verifies a candidate bearer token in constant time across all accepted tokens. Returns
   * {@code true} when token authentication is disabled (no accepted tokens configured).
   */
  public boolean verifyAuthToken(@Nullable String token) {
    List<byte[]> expected = acceptedTokens.get();
    if (expected.isEmpty()) {
      return true;
    }
    if (token == null) {
      return false;
    }
    byte[] supplied = token.getBytes(StandardCharsets.UTF_8);
    boolean matched = false;
    for (byte[] candidate : expected) {
      matched |= MessageDigest.isEqual(candidate, supplied);
    }
    return matched;
  }

  /**
   * Returns the calling uplink's validated peer instance id from gRPC call metadata, if any.
   *
   * <p>Exposed here so callers outside this package do not need to touch {@code io.grpc.Context}.
   *
   * @return the peer instance id, or {@code null} when the call carries none
   */
  public @Nullable String currentPeerInstanceId() {
    return TransportMethods.PEER_INSTANCE_ID.get();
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
      if (server != null || closed) {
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
      if (server != null || closed) {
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
      // gRPC's default application executor is one shared unbounded cached pool for every channel
      // and server in the JVM. Under a report burst that pool grows a thread per concurrent
      // callback; a Worker with hundreds of App sessions would pay the context switches, not the
      // detection work.
      int threads = Math.max(4, Runtime.getRuntime().availableProcessors() * 2);
      ExecutorService calls =
        callExecutor != null
          ? callExecutor
          : Executors.newFixedThreadPool(threads, new ZetaThreadFactory("zeta-grpc-worker"));
      // A session's backlog drain blocks on that peer's flow control, so it uses its own pool
      // instead of occupying callback threads needed by other sessions' reports (design decisions:
      // transport).
      ExecutorService drains =
        drainExecutor != null
          ? drainExecutor
          : Executors.newFixedThreadPool(
              Math.min(DRAIN_THREADS_MAX, Math.max(DRAIN_THREADS_MIN, threads / 2)),
              new ZetaThreadFactory("zeta-grpc-drain")
            );
      ExecutorService fanout = Executors.newFixedThreadPool(
        defaultFanoutShards(),
        new ZetaThreadFactory("zeta-grpc-fanout")
      );

      Server bound = null;
      // Published before the server can dispatch a callback: close() releases exactly what these
      // fields name, so a callback must never observe a started server with no executor.
      callExecutor = calls;
      drainExecutor = drains;
      fanoutExecutor = fanout;
      sessions.attachFanoutExecutor(fanout);
      accepting = !acceptStopped;
      try {
        ServerBuilder<?> builder = serverBuilderFactory.get();
        builder.executor(calls).maxInboundMessageSize(tuning.maxInboundMessageBytes());
        if (builder instanceof NettyServerBuilder netty) {
          netty
            .flowControlWindow(tuning.flowControlWindowBytes())
            .keepAliveTime(tuning.keepAliveMillis(), TimeUnit.MILLISECONDS)
            .keepAliveTimeout(tuning.keepAliveTimeoutMillis(), TimeUnit.MILLISECONDS)
            .permitKeepAliveTime(tuning.permitKeepAliveMillis(), TimeUnit.MILLISECONDS)
            .permitKeepAliveWithoutCalls(tuning.keepAliveWithoutCalls());
        }
        bound = builder.addService(service()).build().start();
        if (reloadableTls != null) {
          reloadableTls.start();
        }
        server = bound;
        boundPort = bound.getPort();
      } catch (Throwable e) {
        if (bound != null) {
          bound.shutdownNow();
        }
        server = null;
        boundPort = -1;
        // A bind or TLS-watcher start failure leaves no active server, so shut down owned pools
        // and clear state so the endpoint does not look accepting or half-built to the next start().
        if (ownsCallExecutor) {
          calls.shutdownNow();
          callExecutor = null;
        }
        if (ownsDrainExecutor) {
          drains.shutdownNow();
          drainExecutor = null;
        }
        fanout.shutdownNow();
        fanoutExecutor = null;
        accepting = false;
        throw e;
      }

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
    ExecutorService fanout;
    synchronized (lifecycleLock) {
      if (closed) {
        return;
      }
      closed = true;
      accepting = false;
      current = server;
      calls = callExecutor;
      drains = drainExecutor;
      fanout = fanoutExecutor;
      server = null;
      callExecutor = null;
      drainExecutor = null;
      fanoutExecutor = null;
    }
    if (current != null) {
      current.shutdown();
    }

    sessions.drainPending(FANOUT_DRAIN_TIMEOUT_MS);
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

    interrupted |= shutdown(fanout, 2);
    if (ownsCallExecutor) {
      interrupted |= shutdown(calls, 2);
    }
    if (ownsDrainExecutor) {
      interrupted |= shutdown(drains, 2);
    }
    if (reloadableTls != null) {
      reloadableTls.close();
    }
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
      handle.fail(SHUTTING_DOWN);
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
    ServerServiceDefinition service = ServerServiceDefinition.builder(TransportMethods.SERVICE)
      .addMethod(TransportMethods.UPLINK, ServerCalls.asyncClientStreamingCall(this::uplink))
      .addMethod(TransportMethods.DOWNLINK, ServerCalls.asyncServerStreamingCall(this::downlink))
      .build();
    return ServerInterceptors.intercept(service, new TenantGate(appName, this::verifyAuthToken));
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
      call.onError(SHUTTING_DOWN.asRuntimeException());
      return IgnoredUplink.INSTANCE;
    }

    handle.request(UPLINK_PREFETCH);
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
            handle.request(UPLINK_REFILL);
          }
        }
      }

      @Override
      public void onError(Throwable t) {
        handle.markFinished();
        deregister(handle);
        logStreamClosed("Uplink", t);
      }

      @Override
      public void onCompleted() {
        deregister(handle);
        handle.complete(accepted);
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
    ExecutorService drains = this.drainExecutor;
    if (drains == null || !accepting) {
      // The server was closed (or is closing) while this stream was being established: there is no
      // executor left to drain a backlog, and a session nobody can drain would hold a stream open
      // forever.
      responseObserver.onError(SHUTTING_DOWN.asRuntimeException());
      return;
    }

    String instanceId = TransportMethods.PEER_INSTANCE_ID.get();
    ServerCallStreamObserver<WireFrame> observer = (ServerCallStreamObserver<WireFrame>) responseObserver;
    Supplier<WireFrame> greetingSource = greeting;
    SessionRegistry.Session session = sessions.openIfAccepting(
      instanceId,
      observer,
      greetingSource == null ? null : greetingSource.get(),
      tuning.outboundCapacity(),
      tuning.outboundQueueBytes(),
      drains,
      () -> accepting
    );

    if (session == null) {
      responseObserver.onError(SHUTTING_DOWN.asRuntimeException());
      return;
    }
    if (session.isClosed()) {
      log.debug(
        "Downlink closed before activation for app={}, instance={} (cancelled or shutting down)",
        appName,
        instanceId
      );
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
   * One registered uplink synchronizing all {@link ServerCallStreamObserver} operations.
   *
   * <p>A {@code ServerCallStreamObserver} is not thread-safe: {@link #closeUplinks()} may invoke
   * {@code onError} on the shutdown thread concurrently with {@code request}, {@code onNext}, or
   * {@code onCompleted} on the gRPC callback thread. Serializing every observer call on this handle
   * outside {@link #uplinkLock} ensures at most one terminal signal and prevents concurrent access.
   */
  private static final class UplinkCall {

    private final ServerCallStreamObserver<TransportMethods.Ack> call;

    @GuardedBy("this")
    private boolean finished;

    private UplinkCall(ServerCallStreamObserver<TransportMethods.Ack> call) {
      this.call = call;
    }

    synchronized void request(int count) {
      if (finished) {
        return;
      }
      try {
        call.request(count);
      } catch (IllegalStateException ignored) {
        // The peer cancelled or closed the call.
      }
    }

    synchronized void markFinished() {
      finished = true;
    }

    synchronized void complete(int accepted) {
      if (finished) {
        return;
      }
      finished = true;
      try {
        call.onNext(new TransportMethods.Ack(accepted));
        call.onCompleted();
      } catch (RuntimeException e) {
        log.debug("Uplink closed before its terminal ack could be sent", e);
      }
    }

    synchronized void fail(Status status) {
      if (finished) {
        return;
      }
      finished = true;
      try {
        call.onError(status.asRuntimeException());
      } catch (RuntimeException ignored) {
        // Already completed, or cancelled by its peer.
      }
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

    private final Predicate<@Nullable String> authVerifier;
    private final String appName;

    private TenantGate(String appName, Predicate<@Nullable String> authVerifier) {
      this.appName = appName;
      this.authVerifier = authVerifier;
    }

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call,
      Metadata headers,
      ServerCallHandler<ReqT, RespT> next
    ) {
      Status refusal = null;
      if (!authVerifier.test(headers.get(TransportMethods.AUTH_TOKEN))) {
        refusal = Status.UNAUTHENTICATED.withDescription("invalid or missing auth token");
      }
      if (refusal == null) {
        String tenant = headers.get(TransportMethods.APP_NAME);
        String instance = headers.get(TransportMethods.INSTANCE_ID);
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
      }

      call.close(refusal, new Metadata());
      log.warn("Rejected {} handshake: {}", call.getMethodDescriptor().getBareMethodName(), refusal.getDescription());
      return new ServerCall.Listener<>() {};
    }
  }
}
