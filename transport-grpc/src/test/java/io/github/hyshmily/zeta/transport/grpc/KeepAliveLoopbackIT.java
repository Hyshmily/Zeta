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
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Netty loopback test proving a stream survives a real HTTP/2 keep-alive ping at Netty's 10 s floor
 * without triggering {@code GOAWAY too_many_pings}.
 */
@ZetaLoopbackTest
class KeepAliveLoopbackIT {

  private static final long PING_MILLIS = 10_000L;

  @Test
  void workerPermittingIntervalKeepsStreamOpenAcrossRealPing() throws Exception {
    TransportTuning tuning = new TransportTuning(
      1024 * 1024,
      64,
      1024 * 1024,
      256 * 1024,
      PING_MILLIS,
      1_000L,
      true,
      PING_MILLIS - PING_MILLIS / 4,
      0L
    );
    try (GrpcWorkerServer server = new GrpcWorkerServer(GrpcWorkerServer.Config.singleTenant(0, tuning, "app-1"))) {
      server.on(WireFrame.Tag.DECISION, (tenant, frame) -> {});
      server.start();

      CountDownLatch terminated = new CountDownLatch(1);
      ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", server.port())
        .usePlaintext()
        .keepAliveTime(PING_MILLIS, TimeUnit.MILLISECONDS)
        .keepAliveTimeout(1, TimeUnit.SECONDS)
        .keepAliveWithoutCalls(true)
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("app-1", ZetaAppProperties.DEFAULT_GROUP, "instance-1")
          )
        )
        .build();
      try {
        ClientCalls.asyncServerStreamingCall(
          channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
          WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
          new StreamObserver<>() {
            @Override
            public void onNext(WireFrame frame) {}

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
        Await.until(() -> server.sessions().size() == 1);

        assertThat(terminated.await(PING_MILLIS + 2_000L, TimeUnit.MILLISECONDS))
          .as("the stream survived the first keep-alive ping")
          .isFalse();
        assertThat(server.sessions().size()).isEqualTo(1);
      } finally {
        channel.shutdownNow();
        channel.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }
}
