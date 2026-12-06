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
package io.github.hyshmily.zeta.transport.grpc;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.model.DecisionKind;
import io.github.hyshmily.zeta.model.DecisionStamp;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.local.SyncType;
import io.github.hyshmily.zeta.sync.worker.WorkerDecision;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * End-to-end tests over a real loopback channel: a session is registered from the downlink
 * handshake, a decision broadcast reaches that session, and an uplink frame reaches its plane
 * handler.
 */
class TransportRoundTripTest {

  private static final long AWAIT_MS = 5_000L;

  private GrpcWorkerServer server;
  private GrpcTransport transport;

  @BeforeEach
  void setUp() {
    server = new GrpcWorkerServer(0, tuning(4 * 1024 * 1024), "order");
  }

  @AfterEach
  void tearDown() {
    if (transport != null) {
      transport.close();
    }
    if (server != null) {
      server.close();
    }
  }

  @Test
  void aBroadcastReachesTheConnectedSession() {
    BlockingQueue<WireFrame> received = new LinkedBlockingQueue<>();
    startServer();
    connect("order", "app-1", received::add);

    WireFrame decision = decision("user:42", DecisionKind.HOT, 7L);
    await("session registered", () -> server.sessions().size() == 1);

    assertThat(server.broadcast(decision)).isEqualTo(1);
    WireFrame delivered = poll(received);
    assertThat(delivered.tag()).isEqualTo(WireFrame.TAG_DECISION);
    assertThat(delivered.bytes()).isEqualTo(decision.bytes());
    assertThat(WireCodec.decodeDecision(delivered, app -> true).cacheKey()).isEqualTo("user:42");
  }

  @Test
  void anUplinkFrameReachesItsPlaneHandler() {
    BlockingQueue<WireFrame> reports = new LinkedBlockingQueue<>();
    server.on(WireFrame.Tag.REPORT, reports::add);
    startServer();
    connect("order", "app-1", frame -> {});
    await("session registered", () -> server.sessions().size() == 1);

    ReportMessage report = new ReportMessage(1L, "order", 2L, 3L, new String[] { "k" }, new long[] { 1L }, 1);
    assertThat(transport.send(WireCodec.encodeReport(report))).isTrue();

    WireFrame received = poll(reports);
    assertThat(received.tag()).isEqualTo(WireFrame.TAG_REPORT);
    ReportMessage decoded = WireCodec.decodeReport(received, (app, ts, epoch, size) -> true);
    assertThat(decoded).isNotNull();
    assertThat(decoded.appName()).isEqualTo("order");
    assertThat(decoded.targetEpoch()).isEqualTo(3L);
    assertThat(decoded.keys()).containsExactly("k");
    assertThat(decoded.counts()).containsExactly(1L);
  }

  @Test
  void aReconnectingInstanceDisplacesItsPredecessor() {
    startServer();
    connect("order", "app-1", frame -> {});
    await("first session", () -> server.sessions().size() == 1);

    BlockingQueue<WireFrame> second = new LinkedBlockingQueue<>();
    GrpcTransport secondTransport = GrpcTransport.connect(
      "127.0.0.1",
      server.port(),
      "order",
      "app-1",
      second::add,
      tuning(4 * 1024 * 1024),
      null,
      null
    );
    try {
      await("predecessor displaced", () -> server.sessions().opened() >= 2 && server.sessions().size() == 1);
      assertThat(server.broadcast(decision("k", DecisionKind.COOL, 8L))).isEqualTo(1);
      assertThat(poll(second).tag()).isEqualTo(WireFrame.TAG_DECISION);
    } finally {
      secondTransport.close();
    }
  }

  @Test
  void aMatchingTenantRegistersASession() {
    server = new GrpcWorkerServer(0, tuning(1024 * 1024), "order");
    startServer();
    connect("order", "app-1", frame -> {});

    await("session registered", () -> server.sessions().size() == 1);
  }

  @Test
  void aForeignTenantIsRejectedAtTheHandshake() throws Exception {
    server = new GrpcWorkerServer(0, tuning(1024 * 1024), "order");
    startServer();
    ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.port())
      .usePlaintext()
      .intercept(MetadataUtils.newAttachHeadersInterceptor(TransportMethods.handshakeHeaders("other", "app-1")))
      .build();
    try {
      CountDownLatch terminated = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      ClientCalls.asyncServerStreamingCall(
        channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
        TransportMethods.Empty.INSTANCE,
        new StreamObserver<>() {
          @Override
          public void onNext(WireFrame frame) {}

          @Override
          public void onError(Throwable t) {
            failure.set(t);
            terminated.countDown();
          }

          @Override
          public void onCompleted() {
            terminated.countDown();
          }
        }
      );

      assertThat(terminated.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(failure.get()).isNotNull();
      assertThat(Status.fromThrowable(failure.get()).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(server.sessions().size()).isZero();
    } finally {
      channel.shutdownNow();
    }
  }

  @Test
  void anUnreachableWorkerIsNotReportedConnected() {
    startServer();
    int port = server.port();
    server.close();

    GrpcTransport unreachable = GrpcTransport.connect(
      "127.0.0.1",
      port,
      "order",
      "app-1",
      frame -> {},
      tuning(4 * 1024 * 1024),
      null,
      null
    );
    try {
      assertThat(unreachable.isConnected()).isFalse();
    } finally {
      unreachable.close();
    }
  }

  @Test
  void closingTheServerCompletesAnOpenDownlinkInsteadOfWaitingForTheGracePeriod() {
    startServer();
    connect("order", "app-1", frame -> {});
    await("session registered", () -> server.sessions().size() == 1);

    long started = System.nanoTime();
    server.close();

    assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(2_000L);
  }

  /**
   * A peer that never closes its half must not hold the shutdown: the downlink completing is not
   * something an App behind a partition observes, so the endpoint ends the uplinks itself.
   */
  @Test
  void closingTheServerEndsAnUplinkItsPeerNeverCloses() throws Exception {
    CountDownLatch delivered = new CountDownLatch(1);
    server.on(WireFrame.Tag.REPORT, frame -> delivered.countDown());
    startServer();
    ManagedChannel channel = uplinkChannel("order", "app-1");
    try {
      ClientCallStreamObserver<WireFrame> uplink = openUplink(
        channel,
        new StreamObserver<>() {
          @Override
          public void onNext(TransportMethods.Ack ack) {}

          @Override
          public void onError(Throwable t) {}

          @Override
          public void onCompleted() {}
        }
      );
      uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
      assertThat(delivered.await(AWAIT_MS, TimeUnit.MILLISECONDS)).isTrue();

      long started = System.nanoTime();
      server.close();

      assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(2_000L);
    } finally {
      channel.shutdownNow();
    }
  }

  /**
   * The uplink is gated on its call metadata, before the flow-control grant that would deframe the
   * frames a mismatched App sent.
   */
  @Test
  void anUplinkForAnotherTenantIsRejectedBeforeItsFirstFrameReachesAPlane() throws Exception {
    AtomicInteger delivered = new AtomicInteger();
    server.on(WireFrame.Tag.REPORT, frame -> delivered.incrementAndGet());
    startServer();
    ManagedChannel channel = uplinkChannel("another-app", "app-1");
    try {
      CountDownLatch terminated = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      ClientCallStreamObserver<WireFrame> uplink = openUplink(
        channel,
        new StreamObserver<>() {
          @Override
          public void onNext(TransportMethods.Ack ack) {}

          @Override
          public void onError(Throwable t) {
            failure.set(t);
            terminated.countDown();
          }

          @Override
          public void onCompleted() {
            terminated.countDown();
          }
        }
      );

      try {
        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
      } catch (RuntimeException e) {
        // The rejection can land before the frame is even handed to the transport.
      }

      assertThat(terminated.await(AWAIT_MS, TimeUnit.MILLISECONDS)).isTrue();
      assertThat(failure.get()).isNotNull();
      assertThat(Status.fromThrowable(failure.get()).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(delivered.get()).isZero();
    } finally {
      channel.shutdownNow();
    }
  }

  @Test
  void anOversizedFrameIsRefusedWithoutKillingTheStreams() {
    TransportTuning narrow = tuning(1024);
    server = new GrpcWorkerServer(0, narrow, "order");
    startServer();
    transport = GrpcTransport.connect("127.0.0.1", server.port(), "order", "app-1", frame -> {}, narrow, null, null);
    await("stream established", transport::isConnected);

    WireFrame oversized = WireCodec.encodeSync(
      "order",
      "instance-1",
      1L,
      SyncType.INVALIDATE,
      1L,
      1L,
      "k".repeat(4096)
    );
    WireFrame accepted = WireCodec.encodeSync("order", "instance-1", 1L, SyncType.INVALIDATE, 1L, 2L, "k");

    assertThat(transport.send(oversized)).isFalse();
    // The peer never saw the oversized frame, so neither stream was reset and the next one goes out.
    assertThat(transport.isConnected()).isTrue();
    assertThat(transport.send(accepted)).isTrue();
  }

  /**
   * The peer half-closing its uplink and the Worker closing the server are two threads writing the
   * same non-thread-safe call. Exactly one terminal signal may reach the peer, and neither the
   * callback nor {@link GrpcWorkerServer#close()} may fail or wait out the termination grace.
   */
  @Test
  void aConcurrentHalfCloseAndShutdownWriteExactlyOneTerminalSignal() throws Exception {
    CountDownLatch delivered = new CountDownLatch(1);
    server.on(WireFrame.Tag.REPORT, frame -> delivered.countDown());
    startServer();
    ManagedChannel channel = uplinkChannel("order", "app-1");
    AtomicInteger terminals = new AtomicInteger();
    AtomicReference<Throwable> failure = new AtomicReference<>();
    try {
      ClientCallStreamObserver<WireFrame> uplink = openUplink(
        channel,
        new StreamObserver<>() {
          @Override
          public void onNext(TransportMethods.Ack ack) {}

          @Override
          public void onError(Throwable t) {
            failure.set(t);
            terminals.incrementAndGet();
          }

          @Override
          public void onCompleted() {
            terminals.incrementAndGet();
          }
        }
      );
      uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
      assertThat(delivered.await(AWAIT_MS, TimeUnit.MILLISECONDS)).isTrue();

      CountDownLatch go = new CountDownLatch(1);
      AtomicLong closeMillis = new AtomicLong(-1L);
      Thread halfClose = new Thread(
        () -> {
          awaitLatch(go);
          uplink.onCompleted();
        },
        "test-uplink-half-close"
      );
      Thread shutdown = new Thread(
        () -> {
          awaitLatch(go);
          long started = System.nanoTime();
          server.close();
          closeMillis.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        },
        "test-worker-shutdown"
      );
      halfClose.start();
      shutdown.start();
      go.countDown();
      halfClose.join(AWAIT_MS);
      shutdown.join(AWAIT_MS);

      assertThat(closeMillis.get()).as("the close did not wait the 5 s termination grace").isLessThan(2_000L);
      await("one terminal signal", () -> terminals.get() == 1);
      Throwable observed = failure.get();
      if (observed != null) {
        assertThat(Status.fromThrowable(observed).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
      }
    } finally {
      channel.shutdownNow();
    }
  }

  /**
   * Once the endpoint stops taking work, a new uplink is refused instead of being registered into a
   * set nobody sweeps any more, and no frame it sent reaches a plane.
   */
  @Test
  void anUplinkOpenedAfterStopAcceptingIsRefusedWithoutReachingAPlane() throws Exception {
    AtomicInteger delivered = new AtomicInteger();
    server.on(WireFrame.Tag.REPORT, frame -> delivered.incrementAndGet());
    startServer();
    int boundPort = server.port();
    server.stopAccepting();
    // A graceful listener shutdown terminates the underlying server once its last call completes;
    // the bound port must stay readable so a peer can still be told where the endpoint was.
    assertThat(server.port()).isEqualTo(boundPort);
    ManagedChannel channel = uplinkChannel("order", "app-1");
    try {
      CountDownLatch terminated = new CountDownLatch(1);
      ClientCallStreamObserver<WireFrame> uplink = openUplink(
        channel,
        new StreamObserver<>() {
          @Override
          public void onNext(TransportMethods.Ack ack) {}

          @Override
          public void onError(Throwable t) {
            terminated.countDown();
          }

          @Override
          public void onCompleted() {
            terminated.countDown();
          }
        }
      );
      try {
        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
      } catch (RuntimeException e) {
        // The refusal can land before the frame is handed to the transport.
      }

      assertThat(terminated.await(AWAIT_MS, TimeUnit.MILLISECONDS)).isTrue();
      assertThat(delivered.get()).isZero();
    } finally {
      channel.shutdownNow();
    }
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      latch.await(AWAIT_MS, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void startServer() {
    try {
      server.start();
    } catch (Exception e) {
      throw new IllegalStateException("Cannot start the test server", e);
    }
  }

  private void connect(String appName, String instanceId, Consumer<WireFrame> sink) {
    transport = GrpcTransport.connect(
      "127.0.0.1",
      server.port(),
      appName,
      instanceId,
      sink,
      tuning(4 * 1024 * 1024),
      null,
      null
    );
  }

  /**
   * A tuning with the given inbound frame limit, matching the shipped defaults everywhere else: the
   * client refuses a frame over the peer's limit instead of resetting the stream.
   */
  private static TransportTuning tuning(int maxInboundMessageBytes) {
    return new TransportTuning(maxInboundMessageBytes, 64, 1024 * 1024, 256 * 1024, 30_000L, 10_000L, true, 22_500L);
  }

  /** A bare channel carrying the handshake metadata, for driving one RPC by hand. */
  private ManagedChannel uplinkChannel(String appName, String instanceId) {
    return NettyChannelBuilder.forAddress("127.0.0.1", server.port())
      .usePlaintext()
      .intercept(MetadataUtils.newAttachHeadersInterceptor(TransportMethods.handshakeHeaders(appName, instanceId)))
      .build();
  }

  private static ClientCallStreamObserver<WireFrame> openUplink(
    ManagedChannel channel,
    StreamObserver<TransportMethods.Ack> responses
  ) {
    return (ClientCallStreamObserver<WireFrame>) ClientCalls.asyncClientStreamingCall(
      channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
      responses
    );
  }

  private static WireFrame decision(String cacheKey, DecisionKind kind, long version) {
    return WireCodec.encodeDecision(cacheKey, kind, version, 1L, 1L, "worker-1", "order");
  }

  private static WireFrame poll(BlockingQueue<WireFrame> queue) {
    try {
      WireFrame frame = queue.poll(AWAIT_MS, TimeUnit.MILLISECONDS);
      assertThat(frame).as("a frame within %d ms", AWAIT_MS).isNotNull();
      return frame;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static void await(String what, BooleanSupplier condition) {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(AWAIT_MS);
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      try {
        Thread.sleep(10L);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    throw new AssertionError("Timed out waiting for " + what);
  }
}
