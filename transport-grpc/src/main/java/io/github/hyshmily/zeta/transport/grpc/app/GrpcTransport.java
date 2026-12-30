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
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ConnectivityState;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * One App instance's connection to one Worker: a downlink carrying the initial
 * {@link WireFrame#TAG_SUBSCRIBE} request and receiving decisions, heartbeats, snapshots, and sync
 * relays; an uplink carrying reports, sync frames, and durable additive subscription updates; and
 * a jittered reconnect loop that rebuilds both streams together.
 */
@Internal
@Slf4j
public final class GrpcTransport implements AutoCloseable {

  static final long SHUTDOWN_GRACE_SECONDS = 3L;
  private static final long INITIAL_BACKOFF_MS = 250L;
  private static final long MAX_BACKOFF_MS = 10_000L;
  private static final int CONNECT_TIMEOUT_MS = 5_000;
  private static final int MAX_BACKOFF_SHIFT = 8;

  private final AtomicBoolean oversizedLogged = new AtomicBoolean();
  private final AtomicBoolean reconnecting = new AtomicBoolean();
  private final AtomicInteger attempt = new AtomicInteger();
  private final ScheduledExecutorService reconnector;
  private final Object uplinkLock = new Object();
  private final @Nullable ReloadableTls ownedTls;
  private final Consumer<WireFrame> listener;
  private final boolean ownsReconnector;
  private final boolean ownsChannel;
  private final int maxFrameBytes;
  private final Channel channel;

  private volatile @Nullable ClientCallStreamObserver<WireFrame> uplink;
  private volatile boolean downlinkConfirmed;
  private volatile boolean closed;
  private volatile int generation;

  @GuardedBy("uplinkLock")
  private PrefixSubscription desiredSub;

  @GuardedBy("uplinkLock")
  private @Nullable PrefixSubscription syncedSub;

  @GuardedBy("uplinkLock")
  private @Nullable ScheduledFuture<?> reconnectFuture;

  @GuardedBy("uplinkLock")
  private @Nullable ClientCall<WireFrame, TransportMethods.Ack> uplinkCall;

  @GuardedBy("uplinkLock")
  private @Nullable ClientCall<WireFrame, WireFrame> downlinkCall;

  private GrpcTransport(
    Channel channel,
    Consumer<WireFrame> listener,
    PrefixSubscription initialSubscription,
    @Nullable ScheduledExecutorService sharedReconnector,
    int maxFrameBytes,
    boolean ownsChannel,
    @Nullable ReloadableTls ownedTls
  ) {
    this.channel = channel;
    this.listener = listener;
    this.desiredSub = Objects.requireNonNull(initialSubscription, "initialSubscription must not be null");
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

  /** Opens both streams over a caller-owned {@link ManagedChannel}. */
  static GrpcTransport forChannel(
    ManagedChannel channel,
    Consumer<WireFrame> listener,
    PrefixSubscription initialSubscription,
    @Nullable ScheduledExecutorService reconnector,
    int maxFrameBytes
  ) {
    return openTransport(channel, listener, initialSubscription, reconnector, maxFrameBytes, false, null);
  }

  /** Opens a plaintext channel to a Worker and starts both streams. */
  public static GrpcTransport connect(
    String host,
    int port,
    String appName,
    String group,
    String instanceId,
    PrefixSubscription initialSubscription,
    Consumer<WireFrame> listener,
    TransportTuning tuning,
    @Nullable ScheduledExecutorService reconnector,
    @Nullable Executor callExecutor
  ) {
    return connect(
      host,
      port,
      appName,
      group,
      instanceId,
      initialSubscription,
      listener,
      tuning,
      reconnector,
      callExecutor,
      () -> null,
      (TransportProperties.Tls) null
    );
  }

  /** Opens a plaintext or TLS/mTLS channel with dynamic bearer-token auth and starts both streams. */
  public static GrpcTransport connect(
    String host,
    int port,
    String appName,
    String group,
    String instanceId,
    PrefixSubscription initialSubscription,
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
        group,
        instanceId,
        initialSubscription,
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

  /** Opens a channel sharing a caller-owned {@link ReloadableTls} instance. */
  static GrpcTransport connect(
    String host,
    int port,
    String appName,
    String group,
    String instanceId,
    PrefixSubscription initialSubscription,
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
      group,
      instanceId,
      initialSubscription,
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
    String group,
    String instanceId,
    PrefixSubscription initialSubscription,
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
      .intercept(
        MetadataUtils.newAttachHeadersInterceptor(TransportMethods.handshakeHeaders(appName, group, instanceId))
      )
      .intercept(authInterceptor(authTokenSupplier));
    if (tls != null) {
      builder.sslContext(tls.sslContext());
    } else {
      builder.usePlaintext();
    }
    if (callExecutor != null) {
      builder.executor(callExecutor);
    }
    return openTransport(
      builder.build(),
      listener,
      initialSubscription,
      reconnector,
      tuning.maxInboundMessageBytes(),
      true,
      ownedTls
    );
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
    PrefixSubscription initialSubscription,
    @Nullable ScheduledExecutorService reconnector,
    int maxFrameBytes,
    boolean ownsChannel,
    @Nullable ReloadableTls ownedTls
  ) {
    GrpcTransport transport = new GrpcTransport(
      channel,
      listener,
      initialSubscription,
      reconnector,
      maxFrameBytes,
      ownsChannel,
      ownedTls
    );
    try {
      if (ownedTls != null) {
        ownedTls.start();
      }
      transport.open();
    } catch (IOException e) {
      abortOpen(transport, channel, ownsChannel);
      throw new UncheckedIOException("Failed to start client TLS reload watcher", e);
    } catch (RuntimeException | Error e) {
      abortOpen(transport, channel, ownsChannel);
      throw e;
    }
    return transport;
  }

  private static void abortOpen(GrpcTransport transport, ManagedChannel channel, boolean ownsChannel) {
    transport.beginClose();
    if (ownsChannel) {
      channel.shutdownNow();
    }
  }

  void open() {
    int current;
    PrefixSubscription initialSub;
    ClientCall<?, ?> previousUplink;
    ClientCall<?, ?> previousDownlink;
    synchronized (uplinkLock) {
      if (closed) {
        return;
      }
      current = ++generation;
      initialSub = desiredSub;
      syncedSub = null;
      downlinkConfirmed = false;
      previousUplink = uplinkCall;
      previousDownlink = downlinkCall;
      uplink = null;
      uplinkCall = null;
      downlinkCall = null;
    }
    cancelQuietly(previousUplink);
    cancelQuietly(previousDownlink);

    ClientCall<WireFrame, TransportMethods.Ack> newUplinkCall = null;
    ClientCall<WireFrame, WireFrame> newDownlinkCall = null;
    boolean published = false;
    try {
      newUplinkCall = channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT);
      ClientCallStreamObserver<WireFrame> stream =
        (ClientCallStreamObserver<WireFrame>) ClientCalls.asyncClientStreamingCall(
          newUplinkCall,
          uplinkObserver(current)
        );

      newDownlinkCall = channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT);
      WireFrame subscribeFrame = WireCodec.encodeSubscribe(initialSub, false);
      ClientCalls.asyncServerStreamingCall(newDownlinkCall, subscribeFrame, downlinkObserver(current));

      synchronized (uplinkLock) {
        if (!closed && current == generation) {
          uplink = stream;
          uplinkCall = newUplinkCall;
          downlinkCall = newDownlinkCall;
          syncedSub = initialSub;
          published = true;
        }
      }
    } finally {
      if (!published) {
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
   * Durably widens this transport's desired subscription. If the downlink is not yet confirmed or
   * the uplink is not ready, {@code onReady} or reconnect delivers the update automatically.
   */
  public void updateSubscription(PrefixSubscription subscription) {
    Objects.requireNonNull(subscription, "subscription must not be null");
    int current;
    synchronized (uplinkLock) {
      try {
        desiredSub = desiredSub.union(subscription);
      } catch (IllegalArgumentException e) {
        log.warn("Ignored subscription widening for worker link: {}", e.getMessage());
        return;
      }
      current = generation;
    }
    syncSubscription(current);
  }

  private void syncSubscription(int expectedGen) {
    boolean sendFailed = false;
    synchronized (uplinkLock) {
      ClientCallStreamObserver<WireFrame> stream = uplink;
      if (
        closed ||
        expectedGen != generation ||
        !downlinkConfirmed ||
        stream == null ||
        !isChannelReady() ||
        !stream.isReady() ||
        desiredSub.equals(syncedSub)
      ) {
        return;
      }
      PrefixSubscription toSend = desiredSub;
      WireFrame frame = WireCodec.encodeSubscribe(toSend, true);
      if (!fitsFrameLimit(frame)) {
        return;
      }
      try {
        stream.onNext(frame);
        syncedSub = toSend;
      } catch (RuntimeException e) {
        sendFailed = true;
      }
    }
    if (sendFailed) {
      onStreamClosed(expectedGen);
    }
  }

  /** Sends one frame uplink when ready; returns {@code false} if refused or oversized. */
  public boolean send(WireFrame frame) {
    return isChannelReady() && sendFrame(frame);
  }

  /** Encodes and sends one frame only after confirming uplink readiness. */
  public boolean send(Supplier<WireFrame> encoder) {
    return isReady() && sendFrame(encoder.get());
  }

  private boolean fitsFrameLimit(WireFrame frame) {
    if (frame.size() <= maxFrameBytes) {
      return true;
    }
    if (oversizedLogged.compareAndSet(false, true)) {
      log.warn(
        "Refusing uplink frames over {} bytes (first: {} bytes); raise zeta.transport.max-frame-size",
        maxFrameBytes,
        frame.size()
      );
    }
    return false;
  }

  private boolean sendFrame(WireFrame frame) {
    if (!fitsFrameLimit(frame)) {
      return false;
    }
    int failedGeneration;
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
    onStreamClosed(failedGeneration);
    return false;
  }

  /** Returns whether the channel has an established transport and active uplink. */
  public boolean isConnected() {
    return !closed && uplink != null && isChannelReady();
  }

  /** Lock-free readiness probe avoiding encoding work under backpressure. */
  public boolean isReady() {
    ClientCallStreamObserver<WireFrame> stream = uplink;
    return stream != null && stream.isReady() && isChannelReady();
  }

  private boolean isChannelReady() {
    return !(channel instanceof ManagedChannel managed) || managed.getState(false) == ConnectivityState.READY;
  }

  @Override
  public void close() {
    beginClose();
    if (awaitClose(System.nanoTime() + TimeUnit.SECONDS.toNanos(SHUTDOWN_GRACE_SECONDS))) {
      Thread.currentThread().interrupt();
    }
  }

  void beginClose() {
    ScheduledFuture<?> pendingReconnect;
    ClientCallStreamObserver<WireFrame> stream;
    ClientCall<WireFrame, TransportMethods.Ack> uplinkToCancel;
    ClientCall<WireFrame, WireFrame> downlinkToCancel;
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

  private void onStreamClosed(int attemptGeneration) {
    ClientCall<?, ?> uplinkToCancel;
    ClientCall<?, ?> downlinkToCancel;
    synchronized (uplinkLock) {
      if (attemptGeneration != generation || closed) {
        return;
      }
      generation++;
      uplink = null;
      downlinkConfirmed = false;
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
      reconnecting.set(false);
    }
  }

  void forceClose() {
    if (ownsChannel && channel instanceof ManagedChannel managed && !managed.isTerminated()) {
      managed.shutdownNow();
    }
  }

  private ClientResponseObserver<WireFrame, TransportMethods.Ack> uplinkObserver(int current) {
    return new ClientResponseObserver<>() {
      @Override
      public void beforeStart(ClientCallStreamObserver<WireFrame> requestStream) {
        requestStream.setOnReadyHandler(() -> syncSubscription(current));
      }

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
        if (closed || current != generation) {
          return;
        }
        if (attempt.get() != 0) {
          attempt.set(0);
        }
        if (!downlinkConfirmed) {
          boolean shouldSync = false;
          synchronized (uplinkLock) {
            if (!closed && current == generation && !downlinkConfirmed) {
              downlinkConfirmed = true;
              shouldSync = uplink != null && !desiredSub.equals(syncedSub);
            }
          }
          if (shouldSync) {
            syncSubscription(current);
          }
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
