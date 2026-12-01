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
import io.grpc.stub.ClientCalls;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Tests the keep-alive contract end to end: a Worker that permits the configured interval keeps an
 * idle stream open across many ping cycles, which is what detects a half-open connection after a
 * network partition.
 *
 * <p>Why the permit is derived rather than copied: gRPC's limiter accepts a ping only when it
 * arrives at least {@code permitKeepAliveTime} after the previous one, so a permit equal to the
 * client's interval can reject a ping that merely arrives a few milliseconds early — and three
 * rejections end the connection with {@code GOAWAY too_many_pings}. {@link
 * TransportTuning#permitKeepAliveMillis()} sits below the interval for that reason.
 */
class KeepAliveTest {

  private static final long PING_MILLIS = 400L;

  @Test
  void aWorkerThatPermitsTheIntervalKeepsTheStreamOpen() throws Exception {
    TransportTuning serverTuning = tuning(300L);
    try (GrpcWorkerServer server = new GrpcWorkerServer(0, serverTuning, null)) {
      server.on(WireFrame.TAG_DECISION, frame -> {});
      server.start();

      CountDownLatch terminated = new CountDownLatch(1);
      ManagedChannel channel = channel(server.port(), PING_MILLIS);
      try {
        openDownlink(channel, terminated);

        // Several ping intervals with no downlink traffic: the pings are the only keep-alive.
        assertThat(terminated.await(3, TimeUnit.SECONDS)).isFalse();
        assertThat(server.sessions().size("app-1")).isEqualTo(1);
      } finally {
        channel.shutdownNow();
      }
    }
  }

  private static TransportTuning tuning(long permitMillis) {
    return new TransportTuning(1024 * 1024, 64, 1024 * 1024, 64 * 1024, PING_MILLIS, 1_000L, true, permitMillis);
  }

  private static ManagedChannel channel(int port, long pingMillis) {
    return NettyChannelBuilder.forAddress("127.0.0.1", port)
      .usePlaintext()
      .keepAliveTime(pingMillis, TimeUnit.MILLISECONDS)
      .keepAliveTimeout(1, TimeUnit.SECONDS)
      .keepAliveWithoutCalls(true)
      .build();
  }

  private static void openDownlink(ManagedChannel channel, CountDownLatch terminated) {
    ClientCalls.asyncServerStreamingCall(
      channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
      new TransportMethods.Hello("app-1", "instance-1"),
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
  }
}
