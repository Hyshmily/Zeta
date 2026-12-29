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
import io.github.hyshmily.zeta.testkit.junit.ZetaLoopbackTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Netty loopback tests covering real {@code flowControlWindowBytes}, {@code maxInboundMessageSize},
 * bound port visibility after {@code stopAccepting()}, and TCP disconnect reconnect backoff.
 */
@ZetaLoopbackTest
class NettyFlowControlAndReconnectLoopbackIT {

  @Test
  void boundPortStaysReadableAfterStopAccepting() throws Exception {
    TransportTuning tuning = tuning(1 << 20, 256 * 1024);
    try (GrpcWorkerServer server = new GrpcWorkerServer(GrpcWorkerServer.Config.singleTenant(0, tuning, "order"))) {
      server.start();
      int port = server.port();
      assertThat(port).isPositive();

      server.stopAccepting();
      assertThat(server.port()).isEqualTo(port);
    }
  }

  @Test
  void serverEnforcesMaxInboundMessageSizeWithResourceExhausted() throws Exception {
    TransportTuning narrow = tuning(1024, 65_535);
    try (GrpcWorkerServer server = new GrpcWorkerServer(GrpcWorkerServer.Config.singleTenant(0, narrow, "order"))) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {});
      server.start();
      ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.port())
        .usePlaintext()
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-1")
          )
        )
        .build();
      try {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ClientCallStreamObserver<WireFrame> uplink = openUplink(
          channel,
          ackObserver(new AtomicReference<>(), failure, done)
        );
        byte[] oversized = new byte[2048];
        oversized[0] = WireFrame.TAG_REPORT;
        uplink.onNext(new WireFrame(oversized));

        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(failure.get()).isNotNull();
        assertThat(Status.fromThrowable(failure.get()).getCode()).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
      } finally {
        channel.shutdownNow();
        channel.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void burstLargerThanFlowControlWindowDeliversEveryFrameIntact() throws Exception {
    int windowBytes = 65_535;
    int frameCount = 16;
    int payloadBytes = 16 * 1024;
    AtomicInteger received = new AtomicInteger();
    TransportTuning tuning = tuning(1 << 20, windowBytes);
    try (GrpcWorkerServer server = new GrpcWorkerServer(GrpcWorkerServer.Config.singleTenant(0, tuning, "order"))) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> received.incrementAndGet());
      server.start();
      ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.port())
        .usePlaintext()
        .flowControlWindow(windowBytes)
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-1")
          )
        )
        .build();
      try {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<TransportMethods.Ack> ack = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ClientCallStreamObserver<WireFrame> uplink = openUplink(channel, ackObserver(ack, failure, done));
        byte[] payload = new byte[payloadBytes];
        payload[0] = WireFrame.TAG_REPORT;
        for (int i = 0; i < frameCount; i++) {
          uplink.onNext(new WireFrame(payload));
        }
        uplink.onCompleted();

        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(failure.get()).isNull();
        assertThat(ack.get()).isEqualTo(new TransportMethods.Ack(frameCount));
        assertThat(received.get()).isEqualTo(frameCount);
      } finally {
        channel.shutdownNow();
        channel.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void tcpDisconnectAndRefusedRetryDriveExponentialBackoff() throws Exception {
    TransportTuning tuning = tuning(1 << 20, 256 * 1024);
    ManualScheduledExecutor reconnector = new ManualScheduledExecutor();
    GrpcWorkerServer server = new GrpcWorkerServer(GrpcWorkerServer.Config.singleTenant(0, tuning, "order"));
    server.onSessionOpened(tenant -> new WireFrame(new byte[] { WireFrame.TAG_HEARTBEAT, 1 }), null);
    server.start();
    int port = server.port();
    CountDownLatch greeted = new CountDownLatch(1);
    GrpcTransport transport = GrpcTransport.connect(
      "127.0.0.1",
      port,
      "order",
      ZetaAppProperties.DEFAULT_GROUP,
      "app-1",
      PrefixSubscription.WILDCARD,
      frame -> greeted.countDown(),
      tuning,
      reconnector,
      null
    );
    try {
      Await.until(transport::isConnected);
      assertThat(greeted.await(5, TimeUnit.SECONDS)).isTrue();

      server.close();
      Await.until(() -> !reconnector.recordedDelaysMillis().isEmpty());
      long firstDelay = reconnector.recordedDelaysMillis().get(0);
      assertThat(firstDelay).isBetween(250L, 375L);
      assertThat(transport.isConnected()).isFalse();
      assertThat(transport.send(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }))).isFalse();

      reconnector.runNext();
      Await.until(() -> reconnector.recordedDelaysMillis().size() >= 2);
      long secondDelay = reconnector.recordedDelaysMillis().get(1);
      assertThat(secondDelay).isBetween(500L, 750L);
    } finally {
      transport.close();
      server.close();
    }
  }

  private static TransportTuning tuning(int maxInbound, int flowControlWindowBytes) {
    return new TransportTuning(maxInbound, 64, 1 << 20, flowControlWindowBytes, 30_000L, 10_000L, true, 22_500L, 0L);
  }

  private static ClientCallStreamObserver<WireFrame> openUplink(
    ManagedChannel channel,
    StreamObserver<TransportMethods.Ack> observer
  ) {
    return (ClientCallStreamObserver<WireFrame>) ClientCalls.asyncClientStreamingCall(
      channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
      observer
    );
  }

  private static StreamObserver<TransportMethods.Ack> ackObserver(
    AtomicReference<TransportMethods.Ack> ack,
    AtomicReference<Throwable> failure,
    CountDownLatch done
  ) {
    return new StreamObserver<>() {
      @Override
      public void onNext(TransportMethods.Ack value) {
        ack.set(value);
      }

      @Override
      public void onError(Throwable t) {
        failure.set(t);
        done.countDown();
      }

      @Override
      public void onCompleted() {
        done.countDown();
      }
    };
  }
}
