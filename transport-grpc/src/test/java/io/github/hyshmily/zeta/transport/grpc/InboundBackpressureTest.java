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
 * Proves the call's callbacks are serialized: a handler that has not returned stops the next
 * {@code onNext}, so a flooding App cannot run report batches concurrently even though the Worker
 * keeps a small bounded prefetch outstanding at the transport.
 */
class InboundBackpressureTest {

  @Test
  void aSlowHandlerHoldsTheNextFrameAtTheStream() throws Exception {
    AtomicInteger delivered = new AtomicInteger();
    CountDownLatch handlerEntered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try (GrpcWorkerServer server = new GrpcWorkerServer(0, tuning(), "order")) {
      server.on(WireFrame.Tag.REPORT, frame -> {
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
        // The uplink is gated on the tenant it names, so this channel names the one the server serves.
        .intercept(MetadataUtils.newAttachHeadersInterceptor(TransportMethods.handshakeHeaders("order", "instance-1")))
        .build();
      try {
        ClientCallStreamObserver<WireFrame> uplink = uplink(channel);
        uplink.onNext(frame(1));
        assertThat(handlerEntered.await(5, TimeUnit.SECONDS)).isTrue();

        uplink.onNext(frame(2));
        uplink.onNext(frame(3));

        // The handler is still inside frame 1: without an explicit pull the other two cannot be
        // delivered, however fast the sender writes them.
        Thread.sleep(300);
        assertThat(delivered.get()).isEqualTo(1);

        release.countDown();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (delivered.get() < 3 && System.nanoTime() < deadline) {
          Thread.sleep(20);
        }
        assertThat(delivered.get()).isEqualTo(3);
        uplink.onCompleted();
      } finally {
        channel.shutdownNow();
      }
    }
  }

  private static TransportTuning tuning() {
    return new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 22_500L);
  }

  private static ClientCallStreamObserver<WireFrame> uplink(ManagedChannel channel) {
    return (ClientCallStreamObserver<WireFrame>) ClientCalls.asyncClientStreamingCall(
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
  }

  /** A report frame; the handler under test never reads the body. */
  private static WireFrame frame(int marker) {
    return new WireFrame(new byte[] { WireFrame.TAG_REPORT, (byte) marker });
  }
}
