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
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/** In-process tests for multi-tenant isolation, auth rotation, and hooks on {@link GrpcWorkerServer}. */
@ZetaIntegrationTest
class GrpcWorkerServerMultiTenantTest {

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
  void rejectsInvalidTenantConfigurationMaps() {
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        new GrpcWorkerServer.Config(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          null,
          null,
          Map.of(),
          null,
          null,
          null,
          null
        )
      )
    ).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        new GrpcWorkerServer.Config(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          null,
          null,
          Map.of("  ", new GrpcWorkerServer.TenantAccess(List.of("t"), List.of())),
          null,
          null,
          null,
          null
        )
      )
    ).isInstanceOf(IllegalArgumentException.class);
    Map<String, GrpcWorkerServer.TenantAccess> nullAccess = new HashMap<>();
    nullAccess.put("order", null);
    assertThatThrownBy(() ->
      new GrpcWorkerServer(
        new GrpcWorkerServer.Config(
          0,
          ZetaAppProperties.DEFAULT_GROUP,
          TUNING,
          null,
          null,
          nullAccess,
          null,
          null,
          null,
          null
        )
      )
    ).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new GrpcWorkerServer.TenantAccess(null, List.of())).isInstanceOf(
      IllegalStateException.class
    );
    assertThatThrownBy(() -> GrpcWorkerServer.Config.singleTenant(0, TUNING, "   ")).isInstanceOf(
      IllegalArgumentException.class
    );
    assertThatThrownBy(() ->
      GrpcWorkerServer.Config.singleTenant(0, "bad!group", TUNING, "order", List.of(), null, null)
    ).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void isolatesAuthTokensSessionsHooksAndBroadcastsPerTenant() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    List<String> uplinkTenants = new CopyOnWriteArrayList<>();
    List<String> hookTenants = new CopyOnWriteArrayList<>();
    Map<String, List<String>> config = Map.of("order", List.of("tok-order"), "pay", List.of("tok-pay"));
    try (GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, TUNING, config, null, null)) {
      server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {
        assertThat(server.currentPeerAppName()).isEqualTo(tenant);
        assertThat(server.currentPeerGroup()).isEqualTo(ZetaAppProperties.DEFAULT_GROUP);
        uplinkTenants.add(tenant);
      });
      server.onSessionOpened(
        tenant -> WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, "w-" + tenant, 1L)),
        (tenant, sender) -> hookTenants.add(tenant)
      );
      server.start();

      assertThat(server.tenants()).containsExactlyInAnyOrder("order", "pay");
      assertThatThrownBy(() -> server.tenants().add("x")).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(server::sessions).isInstanceOf(IllegalStateException.class);
      assertThatThrownBy(() -> server.broadcast(new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1 }))).isInstanceOf(
        IllegalStateException.class
      );
      assertThatThrownBy(() -> server.sessions("missing")).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() ->
        server.broadcast("missing", new WireFrame(new byte[] { WireFrame.TAG_DECISION, 1 }))
      ).isInstanceOf(IllegalArgumentException.class);

      assertThat(probeStatus(serverName, " ", "i-1", "tok-order")).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(probeStatus(serverName, "order", " ", "tok-order")).isEqualTo(Status.Code.INVALID_ARGUMENT);
      assertThat(probeStatus(serverName, "unknown", "i-1", "tok-order")).isEqualTo(Status.Code.PERMISSION_DENIED);
      assertThat(probeStatus(serverName, "order", "i-1", "tok-pay")).isEqualTo(Status.Code.UNAUTHENTICATED);
      assertThat(probeStatus(serverName, "order", "i-1", null)).isEqualTo(Status.Code.UNAUTHENTICATED);
      assertThat(probeStatus(serverName, "pay", "i-1", "tok-order")).isEqualTo(Status.Code.UNAUTHENTICATED);

      BlockingQueue<WireFrame> order1Inbox = new LinkedBlockingQueue<>();
      BlockingQueue<WireFrame> order2Inbox = new LinkedBlockingQueue<>();
      BlockingQueue<WireFrame> pay1Inbox = new LinkedBlockingQueue<>();
      ManagedChannel order1 = openChannel(serverName, "order", "order-1", "tok-order");
      ManagedChannel order2 = openChannel(serverName, "order", "order-2", "tok-order");
      ManagedChannel pay1 = openChannel(serverName, "pay", "pay-1", "tok-pay");
      try {
        openDownlink(order1, order1Inbox);
        openDownlink(order2, order2Inbox);
        openDownlink(pay1, pay1Inbox);
        Await.until(() -> server.sessions("order").size() == 2 && server.sessions("pay").size() == 1);

        assertThat(WireCodec.decodeHeartbeat(order1Inbox.poll(5, TimeUnit.SECONDS)).workerId()).isEqualTo("w-order");
        assertThat(WireCodec.decodeHeartbeat(order2Inbox.poll(5, TimeUnit.SECONDS)).workerId()).isEqualTo("w-order");
        assertThat(WireCodec.decodeHeartbeat(pay1Inbox.poll(5, TimeUnit.SECONDS)).workerId()).isEqualTo("w-pay");
        assertThat(hookTenants).containsExactlyInAnyOrder("order", "order", "pay");

        WireFrame orderDecision = new WireFrame(new byte[] { WireFrame.TAG_DECISION, 11 });
        assertThat(server.broadcast("order", orderDecision)).isEqualTo(2);
        assertThat(order1Inbox.poll(5, TimeUnit.SECONDS).bytes()).isEqualTo(orderDecision.bytes());
        assertThat(order2Inbox.poll(5, TimeUnit.SECONDS).bytes()).isEqualTo(orderDecision.bytes());
        assertThat(pay1Inbox).isEmpty();

        WireFrame orderSync = new WireFrame(new byte[] { WireFrame.TAG_SYNC, 22 });
        assertThat(server.broadcast("order", orderSync, "order-1")).isEqualTo(1);
        assertThat(order2Inbox.poll(5, TimeUnit.SECONDS).bytes()).isEqualTo(orderSync.bytes());
        assertThat(order1Inbox).isEmpty();
        assertThat(pay1Inbox).isEmpty();

        sendOneReport(order1);
        sendOneReport(pay1);
        Await.until(() -> uplinkTenants.size() == 2);
        assertThat(uplinkTenants).containsExactlyInAnyOrder("order", "pay");

        server.updateAuthTokens("order", List.of("tok-order-v2"));
        assertThat(server.verifyAuthToken("order", "tok-order")).isFalse();
        assertThat(server.verifyAuthToken("order", "tok-order-v2")).isTrue();
        assertThat(server.verifyAuthToken("pay", "tok-pay")).isTrue();
        assertThat(probeStatus(serverName, "order", "i-2", "tok-order")).isEqualTo(Status.Code.UNAUTHENTICATED);
        assertThat(probeStatus(serverName, "order", "i-2", "tok-order-v2")).isEqualTo(Status.Code.OK);
        assertThat(probeStatus(serverName, "pay", "i-2", "tok-pay")).isEqualTo(Status.Code.OK);
      } finally {
        shutdown(order1);
        shutdown(order2);
        shutdown(pay1);
      }
    }
  }

  private static void sendOneReport(ManagedChannel channel) throws InterruptedException {
    CountDownLatch done = new CountDownLatch(1);
    StreamObserver<WireFrame> uplink = ClientCalls.asyncClientStreamingCall(
      channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
      new StreamObserver<>() {
        @Override
        public void onNext(TransportMethods.Ack value) {}

        @Override
        public void onError(Throwable t) {
          done.countDown();
        }

        @Override
        public void onCompleted() {
          done.countDown();
        }
      }
    );
    uplink.onNext(new WireFrame(new byte[] { WireFrame.TAG_REPORT, 1 }));
    uplink.onCompleted();
    assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
  }

  private static Status.Code probeStatus(
    String serverName,
    String tenant,
    String instanceId,
    @Nullable String token
  ) throws InterruptedException {
    ManagedChannel channel = openChannel(serverName, tenant, instanceId, token);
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
      shutdown(channel);
    }
  }

  private static ManagedChannel openChannel(
    String serverName,
    String tenant,
    String instanceId,
    @Nullable String token
  ) {
    Metadata headers = TransportMethods.handshakeHeaders(tenant, ZetaAppProperties.DEFAULT_GROUP, instanceId);
    if (token != null) {
      headers.put(TransportMethods.AUTH_TOKEN, token);
    }
    return InProcessChannelBuilder.forName(serverName)
      .directExecutor()
      .intercept(MetadataUtils.newAttachHeadersInterceptor(headers))
      .build();
  }

  private static void openDownlink(ManagedChannel channel, BlockingQueue<WireFrame> inbox) {
    ClientCalls.asyncServerStreamingCall(
      channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
      WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
      new StreamObserver<>() {
        @Override
        public void onNext(WireFrame frame) {
          inbox.add(frame);
        }

        @Override
        public void onError(Throwable t) {}

        @Override
        public void onCompleted() {}
      }
    );
  }

  private static void shutdown(ManagedChannel channel) {
    channel.shutdownNow();
    try {
      channel.awaitTermination(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
