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
import io.github.hyshmily.zeta.testkit.junit.AllowRealSleep;
import io.github.hyshmily.zeta.testkit.junit.ZetaLoopbackTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Netty loopback test proving inbound callbacks remain serialized: a handler that has not returned
 * prevents subsequent {@code onNext} deliveries while bounded prefetch sits at the transport.
 */
@ZetaLoopbackTest
class InboundBackpressureLoopbackIT {

  @Test
  @AllowRealSleep(reason = "Blocks inbound Netty handler thread to verify HTTP/2 flow control")
  void slowHandlerHoldsNextFrameAtStream() throws Exception {
    AtomicInteger delivered = new AtomicInteger();
    CountDownLatch handlerEntered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    TransportTuning tuning = new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 22_500L, 0L);
    try (GrpcWorkerServer server = new GrpcWorkerServer(GrpcWorkerServer.Config.singleTenant(0, tuning, "order"))) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {
        delivered.incrementAndGet();
        handlerEntered.countDown();
        try {
          release.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      });
      server.start();

      ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.port())
        .usePlaintext()
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "instance-1")
          )
        )
        .build();
      try {
        ClientCallStreamObserver<WireFrame> uplink =
          (ClientCallStreamObserver<WireFrame>) ClientCalls.asyncClientStreamingCall(
            channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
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
        assertThat(handlerEntered.await(5, TimeUnit.SECONDS)).isTrue();

        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 2 }));
        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 3 }));

        Thread.sleep(300L);
        assertThat(delivered.get()).isEqualTo(1);

        release.countDown();
        Await.until(() -> delivered.get() == 3);
        uplink.onCompleted();
      } finally {
        channel.shutdownNow();
        channel.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }
}
