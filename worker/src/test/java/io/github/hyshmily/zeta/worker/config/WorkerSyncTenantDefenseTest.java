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
package io.github.hyshmily.zeta.worker.config;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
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
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Prefix-routed SYNC relay and malformed-frame rejection wired by {@link WorkerAutoConfiguration}. */
@ZetaIntegrationTest
class WorkerSyncTenantDefenseTest {

  private static final String TENANT = "order";

  @TempDir
  Path tempDir;

  @Test
  void routesSyncFramesByPrefixAndDropsMalformedFramesWithoutSelfEcho() {
    new ApplicationContextRunner()
      .withUserConfiguration(WorkerAutoConfiguration.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=" + TENANT,
        "zeta.transport.port=0",
        "zeta.transport.batch-linger=0ms",
        "zeta.worker.node-id=worker-sync-defense",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-sync"),
        "zeta.worker.defaults.hot-qps=10",
        "zeta.worker.defaults.cool-qps=1",
        "zeta.worker.defaults.cool-for=2s"
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        GrpcWorkerServer server = context.getBean(GrpcWorkerServer.class);
        int port = server.port();
        ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
        try {
          List<String> appARelayed = new CopyOnWriteArrayList<>();
          List<String> appBRelayed = new CopyOnWriteArrayList<>();
          List<String> appCRelayed = new CopyOnWriteArrayList<>();

          openDownlink(channel, "app-a", PrefixSubscription.WILDCARD, appARelayed);
          openDownlink(channel, "app-b", PrefixSubscription.of("orders:"), appBRelayed);
          openDownlink(channel, "app-c", PrefixSubscription.of("users:"), appCRelayed);
          Await.until(() -> server.sessions().size() == 3);

          CountDownLatch acked = new CountDownLatch(1);
          StreamObserver<WireFrame> sender = ClientCalls.asyncClientStreamingCall(
            MetadataUtils.newAttachHeadersInterceptor(
              TransportMethods.handshakeHeaders(TENANT, "default", "app-a")
            ).interceptCall(TransportMethods.UPLINK, CallOptions.DEFAULT, channel),
            new StreamObserver<>() {
              @Override
              public void onNext(TransportMethods.Ack value) {}

              @Override
              public void onError(Throwable t) {
                acked.countDown();
              }

              @Override
              public void onCompleted() {
                acked.countDown();
              }
            }
          );

          sender.onNext(new WireFrame(new byte[] { WireFrame.TAG_SYNC, 0x7F }));
          sender.onNext(WireCodec.encodeSync("app-a", 1L, SyncType.INVALIDATE, 1L, 1L, "users:1"));
          sender.onNext(WireCodec.encodeSync("app-a", 1L, SyncType.INVALIDATE, 2L, 2L, "orders:2"));
          sender.onCompleted();

          Await.until(() -> appBRelayed.contains("orders:2") && appCRelayed.contains("users:1"));
          assertThat(acked.await(5, TimeUnit.SECONDS)).isTrue();
          assertThat(appBRelayed).containsExactly("orders:2");
          assertThat(appCRelayed).containsExactly("users:1");
          assertThat(appARelayed).isEmpty();
        } finally {
          channel.shutdownNow();
          channel.awaitTermination(5, TimeUnit.SECONDS);
        }
      });
  }

  private static void openDownlink(
    ManagedChannel channel,
    String instanceId,
    PrefixSubscription subscription,
    List<String> receivedKeys
  ) {
    ClientCalls.asyncServerStreamingCall(
      MetadataUtils.newAttachHeadersInterceptor(
        TransportMethods.handshakeHeaders(TENANT, "default", instanceId)
      ).interceptCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT, channel),
      WireCodec.encodeSubscribe(subscription, false),
      new StreamObserver<>() {
        @Override
        public void onNext(WireFrame frame) {
          if (frame.tag() != WireFrame.TAG_SYNC) {
            return;
          }
          WireCodec.DecodedSync decoded = WireCodec.decodeSync(frame, "never-matches");
          if (decoded instanceof WireCodec.SingleSync single && single.event().key() != null) {
            receivedKeys.add(single.event().key());
          }
        }

        @Override
        public void onError(Throwable t) {}

        @Override
        public void onCompleted() {}
      }
    );
  }
}
