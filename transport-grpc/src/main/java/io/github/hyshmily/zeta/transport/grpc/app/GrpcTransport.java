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
package io.github.hyshmily.zeta.transport.grpc.app;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.ReloadableTls;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * One App instance's connection to one Worker: a downlink that receives decisions and membership,
 * an uplink that carries reports and cache-sync frames, and a reconnect loop that rebuilds both
 * after the Worker goes away.
 *
 * <p>Each direction is its own HTTP/2 stream on one channel, so the inbound prefetch bound and the
 * outbound queue bounds move independently: a report burst is refused at the uplink window without
 * touching the decisions this instance still has to receive. Sends never block: a frame offered while
 * the previous connection is still down, or while the stream's flow-control window is closed, is
 * refused and the caller drops it. That is the contract the report and sync planes already
 * implement — a refused send is a lost observation, not an error to retry from inside the transport.
 *
 * <p>Reconnect uses jittered exponential backoff bounded by {@link #MAX_BACKOFF_MS}: when a Worker
 * restarts, every App instance it served reconnects at once, and an unjittered retry would rebuild
 * the same thundering herd the restart just destroyed. The attempt counter advances only after a
 * real backoff, and resets only when the downlink actually delivers a frame; an asynchronous connect
 * failure therefore cannot make every retry look like the first one.
 *
 * <p>A retry against a channel stuck in {@code TRANSIENT_FAILURE} first calls
 * {@link ManagedChannel#resetConnectBackoff()}: gRPC keeps its own subchannel backoff, which can
 * exceed this transport's 10 s ceiling, and the same call asks the resolver for a fresh address when
 * a StatefulSet pod has been rescheduled under the same DNS name.
 */
@Internal
@Slf4j
public final class GrpcTransport implements AutoCloseable {

  /** First reconnect delay. */
  private static final long INITIAL_BACKOFF_MS = 250L;

  /** Reconnect delay ceiling; a Worker that stays down is retried at this cadence. */
  private static final long MAX_BACKOFF_MS = 10_000L;

  /** Exponent cap for {@link #INITIAL_BACKOFF_MS}; 250 ms << 8 already exceeds {@link #MAX_BACKOFF_MS}. */
  private static final int MAX_BACKOFF_SHIFT = 8;

  /** How long {@link #close()} waits for the channel to release its threads. */
  static final long SHUTDOWN_GRACE_SECONDS = 3L;

  /**
   * Ceiling on one TCP connect attempt. Netty's default is thirty seconds, which a Worker pod that
   * was rescheduled onto a new IP turns into a black hole: the old address drops the SYN silently,
   * the channel stays {@code CONNECTING} and never asks the resolver for the new pod — three times
   * both the reconnect ceiling and the heartbeat timeout.
   */
  private static final int CONNECT_TIMEOUT_MS = 5_000;

  private final AtomicBoolean oversizedLogged = new AtomicBoolean();
  private final AtomicBoolean reconnecting = new AtomicBoolean();
  private final AtomicInteger attempt = new AtomicInteger();
  private final ScheduledExecutorService reconnector;
  private final Object uplinkLock = new Object();
  private final @Nullable ReloadableTls ownedTls;
  private final Consumer<WireFrame> listener;
  private final boolean ownsReconnector;
  private final boolean ownsChannel;
  /** The peer's inbound frame limit: a larger frame is refused here instead of resetting the stream. */
  private final int maxFrameBytes;
  private final Channel channel;

  private volatile @Nullable ClientCallStreamObserver<WireFrame> uplink;
  private volatile boolean closed;

  /**
   * Identifies the current stream pair; a callback from another generation is ignored. Written under
   * {@link #uplinkLock} and read lock-free by the downlink callback guard, so it is volatile.
   */
  private volatile int generation;

  @GuardedBy("uplinkLock")
  private @Nullable ScheduledFuture<?> reconnectFuture;

  @GuardedBy("uplinkLock")
  private @Nullable ClientCall<WireFrame, TransportMethods.Ack> uplinkCall;

  @GuardedBy("uplinkLock")
  private @Nullable ClientCall<TransportMethods.Empty, WireFrame> downlinkCall;

  /**
   * Creates a transport over an existing channel; the channel is owned by the caller.
   *
   * @param channel            the channel to the Worker
   * @param listener           receives every downlink frame
   * @param sharedReconnector  the links' shared reconnect scheduler, or {@code null} to own one
   * @param maxFrameBytes      the largest frame the peer accepts on the uplink
   * @param ownsChannel        whether this transport shuts the channel down on close
   */
  private GrpcTransport(
    Channel channel,
    Consumer<WireFrame> listener,
    @Nullable ScheduledExecutorService sharedReconnector,
    int maxFrameBytes,
    boolean ownsChannel,
    @Nullable ReloadableTls ownedTls
  ) {
    this.channel = channel;
    this.listener = listener;
    this.ownsChannel = ownsChannel;
    this.maxFrameBytes = maxFrameBytes;
    this.ownedTls = ownedTls;
    if (sharedReconnector != null) {
      this.reconnector = sharedReconnector;
      this.ownsReconnector = false;
    } else {
      this.reconnector = Executors.newSingleThreadScheduledExecutor(new ZetaThreadFactory("zeta-transport-reconnect"));
      this.ownsReconnector = true;
    }
  }

  /**
   * Opens both streams over a caller-owned {@link ManagedChannel}. Closing the transport cancels its
   * streams and stops any owned reconnector without shutting down {@code channel}.
   *
   * @param channel       the caller-owned channel to the Worker
   * @param listener      receives every downlink frame
   * @param reconnector   the links' shared reconnect scheduler, or {@code null} to own one
   * @param maxFrameBytes the largest frame the peer accepts on the uplink
   * @return an opened transport over {@code channel}
   */
  static GrpcTransport forChannel(
    ManagedChannel channel,
    Consumer<WireFrame> listener,
    @Nullable ScheduledExecutorService reconnector,
    int maxFrameBytes
  ) {
    return openTransport(channel, listener, reconnector, maxFrameBytes, false, null);
  }

  /**
   * Opens a plaintext channel to a Worker and starts both streams.
   *
   * <p>The keep-alive values must match what the Worker permits: a ping faster than its
   * {@code permitKeepAliveTime} is answered with {@code GOAWAY too_many_pings}, which would churn
   * the very connections the keep-alive exists to protect. The flow-control window bounds the
   * decisions buffered on this side before the listener runs.
   *
   * @param host         the Worker host
   * @param port         the Worker stream port
   * @param appName      the tenant key sent in call metadata
   * @param instanceId   this App instance's stable id sent in call metadata
   * @param listener     receives every downlink frame
   * @param tuning       the resolved stream tuning
   * @param reconnector  the links' shared scheduler, or {@code null} to own one
   * @param callExecutor the links' bounded callback executor, or {@code null} for gRPC's default
   * @return a connected transport
   */
  public static GrpcTransport connect(
    String host,
    int port,
    String appName,
    String instanceId,
    Consumer<WireFrame> listener,
    TransportTuning tuning,
    @Nullable ScheduledExecutorService reconnector,
    @Nullable Executor callExecutor
  ) {
    return connect(
      host,
      port,
      appName,
      instanceId,
      listener,
      tuning,
      reconnector,
      callExecutor,
      () -> null,
      (TransportProperties.Tls) null
    );
  }

  /**
   * Opens a channel (plaintext or TLS/mTLS) to a Worker with dynamic shared-token auth and starts
   * both streams.
   *
   * @param host              the Worker host
   * @param port              the Worker stream port
   * @param appName           the tenant key sent in call metadata
   * @param instanceId        this App instance's stable id sent in call metadata
   * @param listener          receives every downlink frame
   * @param tuning            the resolved stream tuning
   * @param reconnector       the links' shared scheduler, or {@code null} to own one
   * @param callExecutor      the links' bounded callback executor, or {@code null} for gRPC's default
   * @param authTokenSupplier supplies the current bearer token on each new call/reconnect
   * @param tls               optional TLS/mTLS configuration; plaintext when {@code null} or disabled
   * @return a connected transport
   */
  public static GrpcTransport connect(
    String host,
    int port,
    String appName,
    String instanceId,
    Consumer<WireFrame> listener,
    TransportTuning tuning,
    @Nullable ScheduledExecutorService reconnector,
    @Nullable Executor callExecutor,
    Supplier<@Nullable String> authTokenSupplier,
    TransportProperties.@Nullable Tls tls
  ) {
    ReloadableTls ownedTls = tls != null && tls.isEnabled() ? ReloadableTls.forClient(tls, null) : null;
    try {
      return connectInternal(
        host,
        port,
        appName,
        instanceId,
        listener,
        tuning,
        reconnector,
        callExecutor,
        authTokenSupplier,
        ownedTls,
        ownedTls
      );
    } catch (RuntimeException | Error e) {
      if (ownedTls != null) {
        ownedTls.close();
      }
      throw e;
    }
  }

  /**
   * Opens a channel sharing a caller-owned {@link ReloadableTls} instance (so all Worker channels
   * share one watcher or SSL bundle listener).
   */
  static GrpcTransport connect(
    String host,
    int port,
    String appName,
    String instanceId,
    Consumer<WireFrame> listener,
    TransportTuning tuning,
    @Nullable ScheduledExecutorService reconnector,
    @Nullable Executor callExecutor,
    Supplier<@Nullable String> authTokenSupplier,
    @Nullable ReloadableTls sharedTls
  ) {
    return connectInternal(
      host,
      port,
      appName,
      instanceId,
      listener,
      tuning,
      reconnector,
      callExecutor,
      authTokenSupplier,
      sharedTls,
      null
    );
  }

  private static GrpcTransport connectInternal(
    String host,
    int port,
    String appName,
    String instanceId,
    Consumer<WireFrame> listener,
    TransportTuning tuning,
    @Nullable ScheduledExecutorService reconnector,
    @Nullable Executor callExecutor,
    Supplier<@Nullable String> authTokenSupplier,
    @Nullable ReloadableTls tls,
    @Nullable ReloadableTls ownedTls
  ) {
    NettyChannelBuilder builder = NettyChannelBuilder.forAddress(host, port)
      .maxInboundMessageSize(tuning.maxInboundMessageBytes())
      .keepAliveTime(tuning.keepAliveMillis(), TimeUnit.MILLISECONDS)
      .keepAliveTimeout(tuning.keepAliveTimeoutMillis(), TimeUnit.MILLISECONDS)
      .keepAliveWithoutCalls(tuning.keepAliveWithoutCalls())
      .withOption(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_TIMEOUT_MS)
      .flowControlWindow(tuning.flowControlWindowBytes())
      // Names this instance on every call; TenantGate validates both streams on it in startCall.
      .intercept(MetadataUtils.newAttachHeadersInterceptor(TransportMethods.handshakeHeaders(appName, instanceId)))
      .intercept(authInterceptor(authTokenSupplier));
    if (tls != null) {
      builder.sslContext(tls.sslContext());
    } else {
      builder.usePlaintext();
    }

    if (callExecutor != null) {
      // One bounded executor serves every link: gRPC's default is a shared unbounded cached pool,
      // which turns a decision/sync burst into one thread per callback.
      builder.executor(callExecutor);
    }

    return openTransport(builder.build(), listener, reconnector, tuning.maxInboundMessageBytes(), true, ownedTls);
  }

  private static ClientInterceptor authInterceptor(Supplier<@Nullable String> authTokenSupplier) {
    return new ClientInterceptor() {
      @Override
      public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
        MethodDescriptor<ReqT, RespT> method,
        CallOptions callOptions,
        Channel next
      ) {
        ClientCall<ReqT, RespT> delegate = next.newCall(method, callOptions);
        return new ForwardingClientCall.SimpleForwardingClientCall<>(delegate) {
          @Override
          public void start(Listener<RespT> responseListener, Metadata headers) {
            String token = authTokenSupplier.get();
            if (token != null && !token.isBlank()) {
              headers.put(TransportMethods.AUTH_TOKEN, token.trim());
            }
            super.start(responseListener, headers);
          }
        };
      }
    };
  }

  private static GrpcTransport openTransport(
    ManagedChannel channel,
    Consumer<WireFrame> listener,
    @Nullable ScheduledExecutorService reconnector,
    int maxFrameBytes,
    boolean ownsChannel,
    @Nullable ReloadableTls ownedTls
  ) {
    GrpcTransport transport = new GrpcTransport(channel, listener, reconnector, maxFrameBytes, ownsChannel, ownedTls);
    try {
      if (ownedTls != null) {
        ownedTls.start();
      }
      transport.open();
    } catch (IOException e) {
      transport.beginClose();
      if (ownsChannel) {
        channel.shutdownNow();
      }
      throw new UncheckedIOException("Failed to start client TLS reload watcher", e);
    } catch (RuntimeException | Error e) {
      // Release everything this transport owns before the exception leaves: a reconnector created
      // for this link is its own thread, and an owned channel must not outlive a failed first open.
      transport.beginClose();
      if (ownsChannel) {
        channel.shutdownNow();
      }
      throw e;
    }
    return transport;
  }

  /**
   * Opens both streams. Called once on a fresh transport and again by the reconnect loop.
   *
   * <p>Each attempt owns a generation. A callback from a superseded attempt must not clear the live
   * streams, which is why every clear and every reconnect is generation-guarded: a GOAWAY from the
   * old connection could otherwise null the references the reconnect had just installed, or trigger
   * another reconnect that displaces the healthy one.
   *
   * <p>Both calls are created before either is published, so publication is the only instant at
   * which this transport owns the pair. Anything that leaves the window unpublished — a concurrent
   * close, a superseded attempt, or a throw from any step of the setup — advances the generation and
   * cancels whichever calls already exist, so a failed attempt leaves no half-open stream behind.
   */
  void open() {
    int current;
    ClientCall<?, ?> previousUplink;
    ClientCall<?, ?> previousDownlink;
    synchronized (uplinkLock) {
      if (closed) {
        return;
      }
      current = ++generation;
      previousUplink = uplinkCall;
      previousDownlink = downlinkCall;
      uplink = null;
      uplinkCall = null;
      downlinkCall = null;
    }
    cancelQuietly(previousUplink);
    cancelQuietly(previousDownlink);

    ClientCall<WireFrame, TransportMethods.Ack> newUplinkCall = null;
    ClientCall<TransportMethods.Empty, WireFrame> newDownlinkCall = null;
    boolean published = false;
    try {
      newUplinkCall = channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT);
      ClientCallStreamObserver<WireFrame> stream =
        (ClientCallStreamObserver<WireFrame>) ClientCalls.asyncClientStreamingCall(
          newUplinkCall,
          uplinkObserver(current)
        );

      newDownlinkCall = channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT);
      ClientCalls.asyncServerStreamingCall(newDownlinkCall, TransportMethods.Empty.INSTANCE, downlinkObserver(current));

      synchronized (uplinkLock) {
        if (!closed && current == generation) {
          uplink = stream;
          uplinkCall = newUplinkCall;
          downlinkCall = newDownlinkCall;
          published = true;
        }
      }
    } finally {
      if (!published) {
        // Advance the generation before releasing the calls: each cancel delivers onError on gRPC's
        // own thread, and a callback still carrying `current` would schedule a reconnect for a pair
        // this attempt never published. An attempt that already advanced the counter owns the pair.
        synchronized (uplinkLock) {
          if (current == generation) {
            generation++;
          }
        }
        cancelQuietly(newUplinkCall);
        cancelQuietly(newDownlinkCall);
      }
    }
  }

  /**
   * Sends one frame uplink.
   *
   * @param frame the frame to send
   * @return {@code true} when handed to the stream, {@code false} when refused (no connection, a
   *         closed flow-control window, or a frame over the peer's inbound limit)
   */
  public boolean send(WireFrame frame) {
    return sendFrame(frame);
  }

  /**
   * Encodes and sends one frame only when the uplink is ready, avoiding encoding cost under
   * backpressure or while disconnected.
   *
   * @param encoder produces the frame only after readiness is confirmed
   * @return {@code true} when handed to the stream, {@code false} when refused
   */
  public boolean send(Supplier<WireFrame> encoder) {
    return isReady() && sendFrame(encoder.get());
  }

  private boolean sendFrame(WireFrame frame) {
    if (frame.size() > maxFrameBytes) {
      // Both ends read the same max-frame-size. A larger frame makes the peer reset this
      // stream with RESOURCE_EXHAUSTED, and a failed half cancels its sibling on this side, so one
      // oversized report would take the downlink — decisions, heartbeats and sync — with it, and a
      // burst that keeps producing one would rebuild and lose the pair on every attempt. The client
      // side has no usable equivalent: withMaxOutboundMessageSize throws from onNext, which is the
      // same stream failure.
      if (oversizedLogged.compareAndSet(false, true)) {
        log.warn(
          "Refusing uplink frames over {} bytes (first: {} bytes); raise zeta.transport.max-frame-size",
          maxFrameBytes,
          frame.size()
        );
      }
      return false;
    }
    int failedGeneration;
    // gRPC requires serialized writes per stream; the caller may be any reporter thread.
    synchronized (uplinkLock) {
      ClientCallStreamObserver<WireFrame> stream = uplink;
      if (stream == null || closed || !stream.isReady()) {
        return false;
      }

      try {
        stream.onNext(frame);
        return true;
      } catch (RuntimeException e) {
        failedGeneration = generation;
      }
    }
    // An onNext failure means this stream is unusable. The generation is read under the same lock
    // that produced the failure, so a wrap-around cannot turn it into a "skip the cleanup" sentinel.
    onStreamClosed(failedGeneration);
    return false;
  }

  /**
   * Returns {@code true} only while the channel has an established transport. The streams are
   * installed before the asynchronous connection verdict arrives, so a non-null uplink alone would
   * report a Worker that is still unreachable as connected.
   */
  public boolean isConnected() {
    return !closed && uplink != null && isChannelReady();
  }

  /**
   * Returns {@code true} only while a frame can be handed to the uplink right now: the channel is
   * established and the stream's flow-control window is open.
   *
   * <p>Lock-free and cheap enough to run before encoding a frame. A batch is tens of kilobytes of
   * keys, counts and strings, so a producer that checks this first saves the whole encode plus the
   * write lock that would only refuse the frame afterwards.
   *
   * @return whether the uplink currently accepts a frame
   */
  public boolean isReady() {
    ClientCallStreamObserver<WireFrame> stream = uplink;
    return stream != null && stream.isReady() && isChannelReady();
  }

  /** Whether the channel has a live transport; a non-managed channel is assumed reachable. */
  private boolean isChannelReady() {
    return !(channel instanceof ManagedChannel managed) || managed.getState(false) == ConnectivityState.READY;
  }

  /** Closes the transport and stops the reconnect loop. */
  @Override
  public void close() {
    beginClose();
    if (awaitClose(System.nanoTime() + TimeUnit.SECONDS.toNanos(SHUTDOWN_GRACE_SECONDS))) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Retires the streams and starts the graceful channel shutdown without waiting for it. Links that
   * close together call this first and then share one {@link #awaitClose(long) deadline}.
   *
   * <p>Half-closing the uplink is only worth a round trip when the channel is established: only then
   * can the queued sync frames still leave, and only then is the peer's completion the next event.
   * On any other state the calls are cancelled outright, because a graceful shutdown of a channel
   * that never connected waits out its grace period for a stream that has nowhere to go.
   */
  void beginClose() {
    ScheduledFuture<?> pendingReconnect;
    ClientCallStreamObserver<WireFrame> stream;
    ClientCall<WireFrame, TransportMethods.Ack> uplinkToCancel;
    ClientCall<TransportMethods.Empty, WireFrame> downlinkToCancel;
    synchronized (uplinkLock) {
      if (closed) {
        return;
      }
      closed = true;
      generation++;
      pendingReconnect = reconnectFuture;
      reconnectFuture = null;
      stream = uplink;
      uplink = null;
      uplinkToCancel = uplinkCall;
      downlinkToCancel = downlinkCall;
      uplinkCall = null;
      downlinkCall = null;
    }
    if (pendingReconnect != null) {
      pendingReconnect.cancel(false);
    }
    if (ownsReconnector) {
      reconnector.shutdownNow();
    }

    cancelQuietly(downlinkToCancel);
    if (stream != null && isChannelReady()) {
      try {
        stream.onCompleted();
      } catch (RuntimeException e) {
        log.debug("Uplink already closed", e);
      }
    } else {
      cancelQuietly(uplinkToCancel);
    }
    if (ownsChannel && channel instanceof ManagedChannel managed) {
      managed.shutdown();
    }
    if (ownedTls != null) {
      ownedTls.close();
    }
  }

  /**
   * Waits until the channel terminates or the shared deadline passes, then forces it down.
   *
   * <p>An interrupt is reported rather than re-asserted: the caller is closing several links under
   * one deadline, and re-asserting here would abort the remaining channels and the executor drain
   * on the next blocking call. The caller restores the flag after it has closed everything.
   *
   * @param deadlineNanos the {@link System#nanoTime()} instant shared by every link being closed
   * @return {@code true} when the wait was interrupted
   */
  boolean awaitClose(long deadlineNanos) {
    if (!ownsChannel || !(channel instanceof ManagedChannel managed)) {
      return false;
    }

    long remaining = deadlineNanos - System.nanoTime();
    try {
      if (remaining <= 0L || !managed.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
        managed.shutdownNow();
      }
      return false;
    } catch (InterruptedException e) {
      managed.shutdownNow();
      return true;
    }
  }

  /**
   * Ends one attempt and schedules the next. A callback from a superseded generation is a no-op: it
   * must neither clear the live streams nor displace them with another reconnect.
   *
   * @param attemptGeneration the attempt whose stream ended
   */
  private void onStreamClosed(int attemptGeneration) {
    ClientCall<?, ?> uplinkToCancel;
    ClientCall<?, ?> downlinkToCancel;
    synchronized (uplinkLock) {
      if (attemptGeneration != generation || closed) {
        return;
      }
      // Retire this attempt so the sibling stream's callback is ignored: one reconnect per failure,
      // and no callback from the pair can outlive the attempt that opened it.
      generation++;
      uplink = null;
      uplinkToCancel = uplinkCall;
      downlinkToCancel = downlinkCall;
      uplinkCall = null;
      downlinkCall = null;
    }
    cancelQuietly(uplinkToCancel);
    cancelQuietly(downlinkToCancel);
    scheduleReconnect();
  }

  private void scheduleReconnect() {
    if (closed || !reconnecting.compareAndSet(false, true)) {
      return;
    }
    AtomicBoolean executed = new AtomicBoolean();
    long delay = backoff(attempt.getAndUpdate(a -> Math.min(a + 1, MAX_BACKOFF_SHIFT)));
    try {
      ScheduledFuture<?> future = reconnector.schedule(
        () -> {
          executed.set(true);
          synchronized (uplinkLock) {
            reconnectFuture = null;
          }
          reconnecting.set(false);
          if (closed) {
            return;
          }
          try {
            // A subchannel that has failed keeps its own exponential backoff, which can exceed the
            // transport's 10 s ceiling after a Worker restart. Resetting it also asks the name
            // resolver for a fresh address, which is what notices a StatefulSet pod's new IP.
            if (
              channel instanceof ManagedChannel managed &&
              managed.getState(false) == ConnectivityState.TRANSIENT_FAILURE
            ) {
              managed.resetConnectBackoff();
            }
            open();
          } catch (RuntimeException e) {
            log.debug("Reconnect attempt failed", e);
            scheduleReconnect();
          }
        },
        delay,
        TimeUnit.MILLISECONDS
      );
      boolean cancelNow;
      synchronized (uplinkLock) {
        cancelNow = closed;
        if (!cancelNow && !executed.get()) {
          reconnectFuture = future;
        }
      }
      if (cancelNow) {
        future.cancel(false);
      }
    } catch (RejectedExecutionException e) {
      // The shared scheduler was shut down by a concurrent close; the transport is going away.
      reconnecting.set(false);
    }
  }

  /**
   * Forces a channel that did not terminate within the links' grace period down without blocking the
   * caller. Called from {@code GrpcAppLinks.refresh()} on the shared scheduler.
   */
  void forceClose() {
    if (ownsChannel && channel instanceof ManagedChannel managed && !managed.isTerminated()) {
      managed.shutdownNow();
    }
  }

  private StreamObserver<TransportMethods.Ack> uplinkObserver(int current) {
    return new StreamObserver<>() {
      @Override
      public void onNext(TransportMethods.Ack ack) {
        log.debug("Uplink acknowledged {} frames", ack.accepted());
      }

      @Override
      public void onError(Throwable t) {
        logStreamClosed("Uplink", t);
        onStreamClosed(current);
      }

      @Override
      public void onCompleted() {
        onStreamClosed(current);
      }
    };
  }

  private StreamObserver<WireFrame> downlinkObserver(int current) {
    return new StreamObserver<>() {
      @Override
      public void onNext(WireFrame frame) {
        // A frame from a superseded attempt must not reach the listener after a reopen: it
        // belongs to a stream the transport already replaced.
        if (closed || current != generation) {
          return;
        }
        // Only a delivered frame proves the Worker is reachable; a connect attempt that has not
        // failed yet must not reset the backoff that the previous failures earned. Every frame
        // takes this path while the counter is zero for the whole steady state, so the read
        // decides whether a store is needed at all: an unconditional one would invalidate the
        // line for every reader on each frame.
        if (attempt.get() != 0) {
          attempt.set(0);
        }
        try {
          listener.accept(frame);
        } catch (RuntimeException e) {
          log.warn("Downlink listener failed for frame tag {}", frame.tag(), e);
        }
      }

      @Override
      public void onError(Throwable t) {
        logStreamClosed("Downlink", t);
        onStreamClosed(current);
      }

      @Override
      public void onCompleted() {
        onStreamClosed(current);
      }
    };
  }

  private static long backoff(int attempt) {
    long base = Math.min(MAX_BACKOFF_MS, INITIAL_BACKOFF_MS << attempt);
    long span = base / 2L;
    long floor = base >= MAX_BACKOFF_MS ? MAX_BACKOFF_MS - span : base;
    return Math.min(MAX_BACKOFF_MS, floor + ThreadLocalRandom.current().nextLong(span + 1L));
  }

  /**
   * Logs a stream failure at the level its verdict deserves.
   *
   * <p>A refused tenant, a peer on another wire contract and a reset caused by a mismatched
   * {@code max-frame-size} repeat on every reconnect, so they are the failures an
   * operator has to act on; a peer going away or this side closing is chatter.
   */
  private static void logStreamClosed(String plane, Throwable failure) {
    Status.Code code = Status.fromThrowable(failure).getCode();
    boolean persistent = switch (code) {
      case PERMISSION_DENIED, UNAUTHENTICATED, INVALID_ARGUMENT, UNIMPLEMENTED, RESOURCE_EXHAUSTED -> true;
      default -> false;
    };
    if (persistent) {
      log.warn("{} rejected by Worker ({}): {}", plane, code, failure.getMessage());
    } else {
      log.debug("{} closed", plane, failure);
    }
  }

  private static void cancelQuietly(@Nullable ClientCall<?, ?> call) {
    if (call == null) {
      return;
    }
    try {
      call.cancel("stream closed", null);
    } catch (RuntimeException e) {
      log.debug("Stream already closed", e);
    }
  }
}
