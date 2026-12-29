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
package io.github.hyshmily.zeta.transport.grpc.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** In-process tests for Worker {@code auth-token}, {@code group}, and executor retention on bind failure. */
@ZetaIntegrationTest
class GrpcWorkerServerAuthTest {

  private static final TransportTuning TUNING = new TransportTuning(
    1 << 20,
    64,
    1 << 20,
    256 * 1024,
    30_000L,
    10_000L,
    true,
    7_500L,
    0L
  );

  @Test
  void rejectsMissingOrWrongAuthTokenWithUnauthenticatedAndAcceptsMatchingToken() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    try (
      GrpcWorkerServer server = GrpcWorkerServerTestAccess.create(
        TUNING,
        ZetaAppProperties.DEFAULT_GROUP,
        "order",
        List.of("s3cr3t-token"),
        () -> InProcessServerBuilder.forName(serverName),
        null,
        null
      )
    ) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {});
      server.start();

      assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, null)).isEqualTo(Status.Code.UNAUTHENTICATED);
      assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, "wrong-token")).isEqualTo(
        Status.Code.UNAUTHENTICATED
      );
      assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, "s3cr3t-token")).isEqualTo(Status.Code.OK);
    }
  }

  @Test
  void rejectsMismatchedOrBlankGroupBeforeStreamOpen() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    try (
      GrpcWorkerServer server = GrpcWorkerServerTestAccess.create(
        TUNING,
        "payments",
        "order",
        List.of(),
        () -> InProcessServerBuilder.forName(serverName),
        null,
        null
      )
    ) {
      server.start();
      assertThat(probeAuth(serverName, "default", null)).isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(probeAuth(serverName, " ", null)).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(probeAuth(serverName, "payments", null)).isEqualTo(Status.Code.OK);
    }
  }

  @Test
  void supportsDualActiveTokensAndLiveRotationWithoutDisconnectingExistingStream() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    try (
      GrpcWorkerServer server = GrpcWorkerServerTestAccess.create(
        TUNING,
        ZetaAppProperties.DEFAULT_GROUP,
        "order",
        List.of("token-a", "token-b"),
        () -> InProcessServerBuilder.forName(serverName),
        null,
        null
      )
    ) {
      AtomicInteger received = new AtomicInteger();
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> received.incrementAndGet());
      server.start();

      assertThat(server.verifyAuthToken("order", "token-a")).isTrue();
      assertThat(server.verifyAuthToken("order", "token-b")).isTrue();
      assertThat(server.verifyAuthToken("order", "token-c")).isFalse();
      assertThat(server.verifyAuthToken("order", null)).isFalse();
      assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, "token-a")).isEqualTo(Status.Code.OK);
      assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, "token-b")).isEqualTo(Status.Code.OK);
      assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, "token-c")).isEqualTo(
        Status.Code.UNAUTHENTICATED
      );

      ManagedChannel liveChannel = InProcessChannelBuilder.forName(serverName)
        .directExecutor()
        .intercept(MetadataUtils.newAttachHeadersInterceptor(authHeaders(ZetaAppProperties.DEFAULT_GROUP, "token-a")))
        .build();
      try {
        CountDownLatch done = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();
        StreamObserver<WireFrame> uplink = ClientCalls.asyncClientStreamingCall(
          liveChannel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
          new StreamObserver<>() {
            @Override
            public void onNext(TransportMethods.Ack value) {}

            @Override
            public void onError(Throwable t) {
              error.set(t);
              done.countDown();
            }

            @Override
            public void onCompleted() {
              done.countDown();
            }
          }
        );

        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
        Await.until(() -> received.get() == 1);

        server.updateAuthTokens("order", List.of("token-b", "token-c"));
        assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, "token-a")).isEqualTo(
          Status.Code.UNAUTHENTICATED
        );
        assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, "token-b")).isEqualTo(Status.Code.OK);
        assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, "token-c")).isEqualTo(Status.Code.OK);

        uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 2 }));
        uplink.onCompleted();
        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(error.get()).isNull();
        assertThat(received.get()).isEqualTo(2);

        server.updateAuthTokens("order", List.of());
        assertThat(server.verifyAuthToken("order", null)).isTrue();
        assertThat(probeAuth(serverName, ZetaAppProperties.DEFAULT_GROUP, null)).isEqualTo(Status.Code.OK);
      } finally {
        liveChannel.shutdownNow();
        liveChannel.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void callerOwnedExecutorsRemainUsableAfterBindFailureRetry() throws Exception {
    ExecutorService calls = Executors.newSingleThreadExecutor();
    ExecutorService drains = Executors.newSingleThreadExecutor();
    AtomicBoolean failFirst = new AtomicBoolean(true);
    String serverName = InProcessServerBuilder.generateName();
    try (
      GrpcWorkerServer server = GrpcWorkerServerTestAccess.create(
        TUNING,
        ZetaAppProperties.DEFAULT_GROUP,
        "order",
        List.of(),
        () -> {
          if (failFirst.compareAndSet(true, false)) {
            throw new IllegalStateException("simulated bind failure");
          }
          ServerBuilder<?> builder = InProcessServerBuilder.forName(serverName);
          return builder;
        },
        calls,
        drains
      )
    ) {
      assertThatThrownBy(server::start).isInstanceOf(IllegalStateException.class);
      assertThat(calls.isShutdown()).isFalse();
      assertThat(drains.isShutdown()).isFalse();
      server.start();
    } catch (IOException e) {
      throw new AssertionError("Unexpected IOException", e);
    } finally {
      assertThat(calls.isShutdown()).isFalse();
      assertThat(drains.isShutdown()).isFalse();
      calls.shutdownNow();
      drains.shutdownNow();
      calls.awaitTermination(2, TimeUnit.SECONDS);
      drains.awaitTermination(2, TimeUnit.SECONDS);
    }
  }

  @Test
  void rejectsBlankOrNullAuthTokensInsteadOfFailingOpen() {
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of("   "),
          null,
          null
        )
      )
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("auth-tokens");
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          Arrays.asList("ok", null),
          null,
          null
        )
      )
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("auth-tokens");

    try (
      GrpcWorkerServer server = new GrpcWorkerServer(
        GrpcWorkerServer.Config.singleTenant(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          "order",
          List.of("tok-1"),
          null,
          null
        )
      )
    ) {
      assertThatThrownBy(() -> server.updateAuthTokens("order", List.of("   ")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("auth-tokens");
      assertThatThrownBy(() -> server.updateAuthTokens("order", null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("auth-tokens");
      assertThat(server.verifyAuthToken("order", "tok-1")).isTrue();
      assertThat(server.verifyAuthToken("order", null)).isFalse();
    }
  }

  @Test
  void failsFastWhenClientIdentityPolicyIsConfiguredWithoutMtls() {
    TransportProperties.Tls disabled = new TransportProperties.Tls();
    Map<String, GrpcWorkerServer.TenantAccess> policy = Map.of(
      "order",
      new GrpcWorkerServer.TenantAccess(List.of(), List.of("cn:zeta-test-app"))
    );
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        new GrpcWorkerServer.Config(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          disabled,
          null,
          policy,
          null,
          null,
          null,
          null
        )
      )
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("requires mTLS");

    String serverName = InProcessServerBuilder.generateName();
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        new GrpcWorkerServer.Config(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          null,
          null,
          policy,
          () -> InProcessServerBuilder.forName(serverName),
          null,
          null,
          null
        )
      )
    )
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("requires mTLS");

    try (GrpcWorkerServer plaintext = new GrpcWorkerServer(GrpcWorkerServer.Config.singleTenant(0, TUNING, "order"))) {
      assertThat(plaintext.requiresClientAuth()).isFalse();
      assertThat(plaintext.verifyClientCertificate("order", null)).isTrue();
      assertThatThrownBy(() -> plaintext.updateAllowedClientIdentities("order", List.of("cn:zeta-test-app")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("requires mTLS");
      assertThatThrownBy(() -> plaintext.updateAllowedClientIdentities("order", List.of("uri:*")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("invalid identity patterns");
    }
  }

  private static Metadata authHeaders(String group, String token) {
    Metadata headers = TransportMethods.handshakeHeaders("order", group, "app-1");
    if (token != null) {
      headers.put(TransportMethods.AUTH_TOKEN, token);
    }
    return headers;
  }

  private static Status.Code probeAuth(String serverName, String group, String token) throws InterruptedException {
    ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
      .directExecutor()
      .intercept(MetadataUtils.newAttachHeadersInterceptor(authHeaders(group, token)))
      .build();
    try {
      CountDownLatch done = new CountDownLatch(1);
      AtomicReference<Throwable> error = new AtomicReference<>();
      StreamObserver<WireFrame> uplink = ClientCalls.asyncClientStreamingCall(
        channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
        new StreamObserver<>() {
          @Override
          public void onNext(TransportMethods.Ack value) {}

          @Override
          public void onError(Throwable t) {
            error.set(t);
            done.countDown();
          }

          @Override
          public void onCompleted() {
            done.countDown();
          }
        }
      );
      uplink.onCompleted();
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      return error.get() == null ? Status.Code.OK : Status.fromThrowable(error.get()).getCode();
    } finally {
      channel.shutdownNow();
      channel.awaitTermination(2, TimeUnit.SECONDS);
    }
  }
}
