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

import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Pins the keep-alive floor both ends actually enforce.
 *
 * <p>{@code grpc-netty}'s {@code KeepAliveManager} clamps an idle ping interval up to 10 s and a ping
 * timeout up to 10 ms; a smaller configured value is silently raised on the wire while this
 * deployment derives its permit from the configured one. The properties therefore reject a smaller
 * value at startup instead of letting the two ends disagree.
 *
 * <p>The end-to-end half proves a stream survives the first real ping at that floor: the server
 * permits {@link TransportTuning#permitKeepAliveMillis()} of a quarter-interval margin, so the ping
 * that the client sends at ten seconds is accepted rather than answered with
 * {@code GOAWAY too_many_pings}.
 */
class KeepAliveTest {

  /** Netty's floor; below this the client is clamped and the test would prove nothing. */
  private static final long PING_MILLIS = 10_000L;

  private static final Validator VALIDATOR = Validation.buildDefaultValidatorFactory().getValidator();

  @Test
  void aPingIntervalBelowTheNettyFloorIsRejectedAtStartup() {
    TransportProperties properties = new TransportProperties();
    properties.setKeepAliveTime(Duration.ofMillis(400));

    Set<ConstraintViolation<TransportProperties>> violations = VALIDATOR.validate(properties);

    assertThat(violations)
      .extracting(violation -> violation.getPropertyPath().toString())
      .contains("keepAliveTimeValid");
  }

  @Test
  void aPingTimeoutBelowTheNettyFloorIsRejectedAtStartup() {
    TransportProperties properties = new TransportProperties();
    properties.setKeepAliveTimeout(Duration.ofMillis(1));

    Set<ConstraintViolation<TransportProperties>> violations = VALIDATOR.validate(properties);

    assertThat(violations)
      .extracting(violation -> violation.getPropertyPath().toString())
      .contains("keepAliveTimeoutValid");
  }

  @Test
  void aWorkerThatPermitsTheIntervalKeepsTheStreamOpenAcrossARealPing() throws Exception {
    TransportTuning tuning = new TransportTuning(
      1024 * 1024,
      64,
      1024 * 1024,
      256 * 1024,
      PING_MILLIS,
      1_000L,
      true,
      PING_MILLIS - PING_MILLIS / 4
    );
    try (GrpcWorkerServer server = new GrpcWorkerServer(0, tuning, "app-1")) {
      server.on(WireFrame.Tag.DECISION, frame -> {});
      server.start();

      CountDownLatch terminated = new CountDownLatch(1);
      ManagedChannel channel = channel(server.port(), PING_MILLIS);
      try {
        openDownlink(channel, terminated);

        // One full idle interval plus its timeout: the ping has been sent and answered, and a
        // rejected ping would have torn the stream down instead of leaving the session in place.
        assertThat(terminated.await(PING_MILLIS + 2_000L, TimeUnit.MILLISECONDS))
          .as("the stream survived the first keep-alive ping")
          .isFalse();
        assertThat(server.sessions().size()).isEqualTo(1);
      } finally {
        channel.shutdownNow();
      }
    }
  }

  private static ManagedChannel channel(int port, long pingMillis) {
    return NettyChannelBuilder.forAddress("127.0.0.1", port)
      .usePlaintext()
      .keepAliveTime(pingMillis, TimeUnit.MILLISECONDS)
      .keepAliveTimeout(1, TimeUnit.SECONDS)
      .keepAliveWithoutCalls(true)
      .intercept(MetadataUtils.newAttachHeadersInterceptor(TransportMethods.handshakeHeaders("app-1", "instance-1")))
      .build();
  }

  private static void openDownlink(ManagedChannel channel, CountDownLatch terminated) {
    ClientCalls.asyncServerStreamingCall(
      channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
      TransportMethods.Empty.INSTANCE,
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
