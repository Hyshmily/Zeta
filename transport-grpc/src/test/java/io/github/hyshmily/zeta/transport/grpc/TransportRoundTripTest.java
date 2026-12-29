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

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import io.github.hyshmily.zeta.transport.grpc.app.TransportTestAccess;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.testkit.GrpcCluster;
import io.github.hyshmily.zeta.transport.grpc.testkit.GrpcTopology;
import io.github.hyshmily.zeta.transport.grpc.testkit.HandshakeFaultInterceptor;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServerTestAccess;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Fast in-process end-to-end tests for session registration, frame routing, tenant gating, and shutdown. */
@ZetaIntegrationTest
class TransportRoundTripTest {

  private static final long AWAIT_MS = 5_000L;

  @Test
  @GrpcTopology(workers = 1, apps = 1)
  void broadcastReachesConnectedSession(GrpcCluster cluster) throws Exception {
    WireFrame decision = decision("user:42", DecisionKind.HOT, 7L);

    assertThat(cluster.worker(0).broadcast(decision)).isEqualTo(1);

    WireFrame delivered = pollTag(cluster.appInbox(0), WireFrame.TAG_DECISION);
    assertThat(delivered).isNotNull();
    assertThat(delivered.tag()).isEqualTo(WireFrame.TAG_DECISION);
    assertThat(delivered.bytes()).isEqualTo(decision.bytes());
    assertThat(WireCodec.decodeDecision(delivered).key()).isEqualTo("user:42");
  }

  @Test
  void uplinkFrameReachesPlaneHandler() throws Exception {
    BlockingQueue<WireFrame> reports = new LinkedBlockingQueue<>();
    try (GrpcCluster cluster = GrpcCluster.builder().workerHandler(WireFrame.Tag.REPORT, reports::add).start()) {
      cluster.awaitConnected();
      Await.until(() -> cluster.transport(0, 0).isReady());
      ReportMessage report = new ReportMessage(1L, 2L, 3L, new String[] { "k" }, new long[] { 1L }, 1);
      assertThat(cluster.reportSink(0).publish(cluster.workerNodeId(0), report)).isTrue();

      WireFrame received = reports.poll(AWAIT_MS, TimeUnit.MILLISECONDS);
      assertThat(received).isNotNull();
      assertThat(received.tag()).isEqualTo(WireFrame.TAG_REPORT);
      ReportMessage decoded = WireCodec.decodeReport(received, (ts, epoch, size) -> true);
      assertThat(decoded).isNotNull();
      assertThat(decoded.targetEpoch()).isEqualTo(3L);
      assertThat(decoded.keys()).containsExactly("k");
      assertThat(decoded.counts()).containsExactly(1L);
    }
  }

  @Test
  @GrpcTopology(workers = 1, apps = 1)
  void reconnectingInstanceDisplacesPredecessor(GrpcCluster cluster) throws Exception {
    BlockingQueue<WireFrame> replacementInbox = new LinkedBlockingQueue<>();
    ManagedChannel replacementChannel = InProcessChannelBuilder.forName(cluster.serverName(0))
      .directExecutor()
      .intercept(
        MetadataUtils.newAttachHeadersInterceptor(
          TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, cluster.appInstanceId(0))
        )
      )
      .build();
    GrpcTransport replacement = TransportTestAccess.forChannel(
      replacementChannel,
      replacementInbox::add,
      null,
      GrpcCluster.DEFAULT_TUNING.maxInboundMessageBytes()
    );
    try {
      Await.until(() -> cluster.worker(0).sessions().opened() >= 2 && cluster.worker(0).sessions().size() == 1);
      assertThat(cluster.worker(0).broadcast(decision("k", DecisionKind.COOL, 8L))).isEqualTo(1);
      WireFrame frame = pollTag(replacementInbox, WireFrame.TAG_DECISION);
      assertThat(frame).isNotNull();
      assertThat(frame.tag()).isEqualTo(WireFrame.TAG_DECISION);
    } finally {
      replacement.close();
      shutdownChannel(replacementChannel);
    }
  }

  @Test
  void foreignTenantIsRejectedAtHandshake() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    try (GrpcWorkerServer server = inProcessServer(serverName, tuning(1024 * 1024))) {
      server.start();
      ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
        .directExecutor()
        .intercept(HandshakeFaultInterceptor.wrongTenant("other"))
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-1")
          )
        )
        .build();
      try {
        CountDownLatch terminated = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ClientCalls.asyncServerStreamingCall(
          channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
          WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
          terminalObserver(failure, terminated)
        );

        assertThat(terminated.await(AWAIT_MS, TimeUnit.MILLISECONDS)).isTrue();
        assertThat(failure.get()).isNotNull();
        assertThat(Status.fromThrowable(failure.get()).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
        assertThat(server.sessions().size()).isZero();
      } finally {
        shutdownChannel(channel);
      }
    }
  }

  @Test
  void unreachableWorkerIsNotReportedConnected() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    GrpcWorkerServer server = inProcessServer(serverName, tuning(4 * 1024 * 1024));
    server.start();
    server.close();

    ManagedChannel channel = inProcessChannel(serverName, "order", "app-1");
    GrpcTransport unreachable = TransportTestAccess.forChannel(channel, frame -> {}, null, 4 * 1024 * 1024);
    try {
      assertThat(unreachable.isConnected()).isFalse();
    } finally {
      unreachable.close();
      shutdownChannel(channel);
    }
  }

  @Test
  @GrpcTopology(workers = 1, apps = 1)
  void closingServerCompletesOpenDownlinkImmediately(GrpcCluster cluster) {
    long started = System.nanoTime();
    cluster.worker(0).close();

    assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(2_000L);
    Await.until(() -> !cluster.transport(0, 0).isConnected());
  }

  @Test
  void closingServerEndsUplinkPeerNeverCloses() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    CountDownLatch delivered = new CountDownLatch(1);
    try (GrpcWorkerServer server = inProcessServer(serverName, tuning(4 * 1024 * 1024))) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> delivered.countDown());
      server.start();
      ManagedChannel channel = inProcessChannel(serverName, "order", "app-1");
      try {
        ClientCallStreamObserver<WireFrame> uplink = openUplink(channel, noopAckObserver());
        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
        assertThat(delivered.await(AWAIT_MS, TimeUnit.MILLISECONDS)).isTrue();

        long started = System.nanoTime();
        server.close();

        assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started)).isLessThan(2_000L);
      } finally {
        shutdownChannel(channel);
      }
    }
  }

  @Test
  void uplinkForAnotherTenantIsRejectedBeforeFirstFrameReachesPlane() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    AtomicInteger delivered = new AtomicInteger();
    try (GrpcWorkerServer server = inProcessServer(serverName, tuning(4 * 1024 * 1024))) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> delivered.incrementAndGet());
      server.start();
      ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
        .directExecutor()
        .intercept(HandshakeFaultInterceptor.wrongTenant("another-app"))
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-1")
          )
        )
        .build();
      try {
        CountDownLatch terminated = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ClientCallStreamObserver<WireFrame> uplink = openUplink(channel, ackObserver(failure, terminated));
        try {
          uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
        } catch (RuntimeException ignored) {
          // Rejection can land before the first frame is accepted.
        }

        assertThat(terminated.await(AWAIT_MS, TimeUnit.MILLISECONDS)).isTrue();
        assertThat(failure.get()).isNotNull();
        assertThat(Status.fromThrowable(failure.get()).getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
        assertThat(delivered.get()).isZero();
      } finally {
        shutdownChannel(channel);
      }
    }
  }

  @Test
  void oversizedFrameIsRefusedWithoutKillingStreams() {
    try (GrpcCluster cluster = GrpcCluster.builder().tuning(tuning(1024)).start()) {
      cluster.awaitConnected();
      Await.until(() -> cluster.transport(0, 0).isReady());
      WireFrame oversized = WireCodec.encodeSync("instance-1", 1L, SyncType.INVALIDATE, 1L, 1L, "k".repeat(4096));
      WireFrame accepted = WireCodec.encodeSync("instance-1", 1L, SyncType.INVALIDATE, 1L, 2L, "k");

      assertThat(cluster.transport(0, 0).send(oversized)).isFalse();
      assertThat(cluster.transport(0, 0).isConnected()).isTrue();
      assertThat(cluster.transport(0, 0).send(accepted)).isTrue();
    }
  }

  @Test
  void concurrentHalfCloseAndShutdownWriteExactlyOneTerminalSignal() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    CountDownLatch delivered = new CountDownLatch(1);
    ExecutorService pool = Executors.newFixedThreadPool(2, new ZetaThreadFactory("zeta-test-roundtrip-race"));
    try (GrpcWorkerServer server = inProcessServer(serverName, tuning(4 * 1024 * 1024))) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> delivered.countDown());
      server.start();
      ManagedChannel channel = inProcessChannel(serverName, "order", "app-1");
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
        Future<?> halfClose = pool.submit(() -> {
          awaitLatch(go);
          try {
            uplink.onCompleted();
          } catch (RuntimeException e) {
            // InProcessTransport dispatches server halfClosed synchronously on the server executor.
            if (!(e.getCause() instanceof RejectedExecutionException)) {
              throw e;
            }
          }
        });
        Future<?> shutdown = pool.submit(() -> {
          awaitLatch(go);
          long started = System.nanoTime();
          server.close();
          closeMillis.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        });
        go.countDown();
        halfClose.get(AWAIT_MS, TimeUnit.MILLISECONDS);
        shutdown.get(AWAIT_MS, TimeUnit.MILLISECONDS);

        assertThat(closeMillis.get()).isLessThan(2_000L);
        Await.until(() -> terminals.get() == 1);
        Throwable observed = failure.get();
        if (observed != null) {
          assertThat(Status.fromThrowable(observed).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        }
      } finally {
        shutdownChannel(channel);
      }
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(2, TimeUnit.SECONDS);
    }
  }

  @Test
  void uplinkOpenedAfterStopAcceptingIsRefusedWithoutReachingPlane() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    AtomicInteger delivered = new AtomicInteger();
    try (GrpcWorkerServer server = inProcessServer(serverName, tuning(4 * 1024 * 1024))) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> delivered.incrementAndGet());
      server.start();
      int boundPort = server.port();
      server.stopAccepting();
      assertThat(server.port()).isEqualTo(boundPort);

      ManagedChannel channel = inProcessChannel(serverName, "order", "app-1");
      try {
        CountDownLatch terminated = new CountDownLatch(1);
        ClientCallStreamObserver<WireFrame> uplink = openUplink(
          channel,
          ackObserver(new AtomicReference<>(), terminated)
        );
        try {
          uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
        } catch (RuntimeException ignored) {
          // Refusal can land before the frame is handed to the transport.
        }

        assertThat(terminated.await(AWAIT_MS, TimeUnit.MILLISECONDS)).isTrue();
        assertThat(delivered.get()).isZero();
      } finally {
        shutdownChannel(channel);
      }
    }
  }

  private static GrpcWorkerServer inProcessServer(String serverName, TransportTuning tuning) {
    return GrpcWorkerServerTestAccess.inProcess(serverName, tuning, "order", null, null);
  }

  private static ManagedChannel inProcessChannel(String serverName, String appName, String instanceId) {
    return InProcessChannelBuilder.forName(serverName)
      .directExecutor()
      .intercept(
        MetadataUtils.newAttachHeadersInterceptor(
          TransportMethods.handshakeHeaders(appName, ZetaAppProperties.DEFAULT_GROUP, instanceId)
        )
      )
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

  private static StreamObserver<TransportMethods.Ack> noopAckObserver() {
    return new StreamObserver<>() {
      @Override
      public void onNext(TransportMethods.Ack ack) {}

      @Override
      public void onError(Throwable t) {}

      @Override
      public void onCompleted() {}
    };
  }

  private static StreamObserver<TransportMethods.Ack> ackObserver(
    AtomicReference<Throwable> failure,
    CountDownLatch terminated
  ) {
    return new StreamObserver<>() {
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
    };
  }

  private static StreamObserver<WireFrame> terminalObserver(
    AtomicReference<Throwable> failure,
    CountDownLatch terminated
  ) {
    return new StreamObserver<>() {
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
    };
  }

  private static WireFrame decision(String cacheKey, DecisionKind kind, long version) {
    return WireCodec.encodeDecision(cacheKey, kind, version, 1L, 1L, "worker-1");
  }

  private static TransportTuning tuning(int maxInboundMessageBytes) {
    return new TransportTuning(
      maxInboundMessageBytes,
      64,
      1024 * 1024,
      256 * 1024,
      30_000L,
      10_000L,
      true,
      22_500L,
      0L
    );
  }

  private static void awaitLatch(CountDownLatch latch) {
    try {
      latch.await(AWAIT_MS, TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static WireFrame pollTag(BlockingQueue<WireFrame> inbox, byte tag) {
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(AWAIT_MS);
    try {
      while (true) {
        long remaining = deadline - System.nanoTime();
        WireFrame frame = remaining <= 0L ? null : inbox.poll(remaining, TimeUnit.NANOSECONDS);
        if (frame == null || frame.tag() == tag) {
          return frame;
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    }
  }

  private static void shutdownChannel(ManagedChannel channel) {
    channel.shutdownNow();
    try {
      channel.awaitTermination(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
