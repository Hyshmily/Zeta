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
package io.github.hyshmily.zeta.it.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.it.testkit.ZetaE2ECluster;
import io.github.hyshmily.zeta.reporting.ReportMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

/** Verifies zero-downtime dual-active auth token rotation across live gRPC Worker/App streams. */
@ZetaIntegrationTest
class DualActiveAuthTokenRotationE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(5);
  private static final String APP_NAME = "auth-rotation-e2e";

  @Test
  void rotatesTokensWithoutDroppingExistingStreamAndRejectsRetiredToken() throws IOException {
    ScheduledExecutorService reconnector = Executors.newSingleThreadScheduledExecutor(
      new ZetaThreadFactory("zeta-auth-e2e-reconnect")
    );
    ExecutorService callExecutor = Executors.newFixedThreadPool(2, new ZetaThreadFactory("zeta-auth-e2e-calls"));
    AtomicInteger reportsReceived = new AtomicInteger();
    AtomicInteger app1Greetings = new AtomicInteger();
    AtomicInteger appT2Greetings = new AtomicInteger();
    AtomicInteger appT1Greetings = new AtomicInteger();
    AtomicInteger appNewGreetings = new AtomicInteger();
    AtomicReference<String> app1Token = new AtomicReference<>("t1");

    GrpcWorkerServer server = new GrpcWorkerServer(
      GrpcWorkerServer.Config.singleTenant(
        0,
        ZetaAppProperties.DEFAULT_GROUP,
        ZetaE2ECluster.DEFAULT_TUNING,
        APP_NAME,
        List.of("t1"),
        null,
        null
      )
    );
    server.on(WireFrame.Tag.REPORT, (tenant, frame) -> reportsReceived.incrementAndGet());
    server.onSessionOpened(
      tenant -> WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(0L, "w1", 1L, WorkerState.ACTIVE)),
      null
    );

    GrpcTransport app1 = null;
    GrpcTransport appT2 = null;
    GrpcTransport appT1 = null;
    GrpcTransport appNew = null;
    try {
      server.start();
      int port = server.port();

      assertThat(server.verifyAuthToken(APP_NAME, "t1")).isTrue();
      assertThat(server.verifyAuthToken(APP_NAME, "t2")).isFalse();

      app1 = connect(port, "app-1", app1Token::get, app1Greetings, reconnector, callExecutor);
      Await.until(() -> server.sessions().size() == 1 && app1Greetings.get() == 1, AWAIT_TIMEOUT);
      long openedAfterApp1 = server.sessions().opened();
      assertThat(app1.send(reportFrame("k:before"))).isTrue();
      Await.until(() -> reportsReceived.get() == 1, AWAIT_TIMEOUT);

      server.updateAuthTokens(APP_NAME, List.of("t2", "t1"));
      assertThat(app1.isConnected()).isTrue();
      assertThat(server.sessions().opened()).isEqualTo(openedAfterApp1);

      appT2 = connect(port, "app-t2", () -> "t2", appT2Greetings, reconnector, callExecutor);
      appT1 = connect(port, "app-t1", () -> "t1", appT1Greetings, reconnector, callExecutor);
      Await.until(
        () -> server.sessions().size() == 3 && appT2Greetings.get() == 1 && appT1Greetings.get() == 1,
        AWAIT_TIMEOUT
      );
      assertThat(probeDownlinkStatus(port, "app-bad", "wrong")).isEqualTo(Status.Code.UNAUTHENTICATED);

      app1Token.set("t2");
      server.updateAuthTokens(APP_NAME, List.of("t2"));
      assertThat(app1.isConnected()).isTrue();
      assertThat(server.verifyAuthToken(APP_NAME, "t1")).isFalse();
      assertThat(server.verifyAuthToken(APP_NAME, "t2")).isTrue();
      assertThat(server.verifyAuthToken(APP_NAME, null)).isFalse();
      assertThat(app1.send(reportFrame("k:after"))).isTrue();
      Await.until(() -> reportsReceived.get() == 2, AWAIT_TIMEOUT);

      appT1.close();
      appT1 = null;
      Await.until(() -> server.sessions().size() == 2, AWAIT_TIMEOUT);

      assertThat(probeDownlinkStatus(port, "app-old", "t1")).isEqualTo(Status.Code.UNAUTHENTICATED);

      appNew = connect(port, "app-new", app1Token::get, appNewGreetings, reconnector, callExecutor);
      Await.until(() -> server.sessions().size() == 3 && appNewGreetings.get() == 1, AWAIT_TIMEOUT);
      assertThat(app1Greetings.get()).isEqualTo(1);
    } finally {
      closeQuietly(appNew);
      closeQuietly(appT1);
      closeQuietly(appT2);
      closeQuietly(app1);
      server.close();
      shutdownExecutor(reconnector);
      shutdownExecutor(callExecutor);
    }
  }

  private static GrpcTransport connect(
    int port,
    String instanceId,
    Supplier<String> tokenSupplier,
    AtomicInteger greetings,
    ScheduledExecutorService reconnector,
    ExecutorService callExecutor
  ) {
    return GrpcTransport.connect(
      "127.0.0.1",
      port,
      APP_NAME,
      ZetaAppProperties.DEFAULT_GROUP,
      instanceId,
      PrefixSubscription.WILDCARD,
      frame -> {
        if (frame.tag() == WireFrame.TAG_HEARTBEAT) {
          greetings.incrementAndGet();
        }
      },
      ZetaE2ECluster.DEFAULT_TUNING,
      reconnector,
      callExecutor,
      tokenSupplier,
      null
    );
  }

  private static Status.Code probeDownlinkStatus(int port, String instanceId, String token) {
    ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    try {
      CompletableFuture<Status.Code> outcome = new CompletableFuture<>();
      ClientCall<WireFrame, WireFrame> call = channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT);
      Metadata headers = TransportMethods.handshakeHeaders(APP_NAME, ZetaAppProperties.DEFAULT_GROUP, instanceId);
      headers.put(TransportMethods.AUTH_TOKEN, token);
      call.start(
        new ClientCall.Listener<>() {
          @Override
          public void onMessage(WireFrame message) {
            call.cancel("probe complete", null);
            outcome.complete(Status.Code.OK);
          }

          @Override
          public void onClose(Status status, Metadata trailers) {
            outcome.complete(status.getCode());
          }
        },
        headers
      );
      call.sendMessage(WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false));
      call.halfClose();
      call.request(1);
      return outcome.join();
    } finally {
      channel.shutdownNow();
      try {
        channel.awaitTermination(2L, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private static WireFrame reportFrame(String key) {
    return WireCodec.encodeReport(
      new ReportMessage(1L, TimeSource.currentTimeMillis(), 1L, new String[] { key }, new long[] { 5L }, 1)
    );
  }

  private static void closeQuietly(GrpcTransport transport) {
    if (transport != null) {
      transport.close();
    }
  }

  private static void shutdownExecutor(ExecutorService executor) {
    executor.shutdownNow();
    try {
      executor.awaitTermination(2L, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
