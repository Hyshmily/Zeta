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
import io.github.hyshmily.zeta.it.testkit.E2EApp;
import io.github.hyshmily.zeta.it.testkit.E2EWorker;
import io.github.hyshmily.zeta.it.testkit.ZetaE2ECluster;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Multi-tenant isolation across {@code TenantGate} handshakes, report routing, and sync planes. */
@ZetaIntegrationTest
class MultiTenantIsolationE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(5);

  @Test
  void rejectsMismatchedAndBlankHandshakesAndIsolatesTenants() throws Exception {
    try (
      ZetaE2ECluster tenantA = ZetaE2ECluster.builder().workers(1).apps(1).appName("tenant-a").start();
      ZetaE2ECluster tenantB = ZetaE2ECluster.builder().workers(1).apps(1).appName("tenant-b").start()
    ) {
      tenantA.awaitConnected();
      tenantA.awaitAllHealthy();
      tenantB.awaitConnected();
      tenantB.awaitAllHealthy();

      E2EWorker workerA = tenantA.worker(0);
      E2EApp appA = tenantA.app(0);
      E2EApp appB = tenantB.app(0);

      assertHandshakeRejected(workerA.serverName(), "tenant-b", "rogue-b", Status.Code.PERMISSION_DENIED, false);
      assertHandshakeRejected(workerA.serverName(), "tenant-b", "rogue-b", Status.Code.PERMISSION_DENIED, true);
      assertHandshakeRejected(workerA.serverName(), "   ", "rogue-blank", Status.Code.INVALID_ARGUMENT, false);
      assertHandshakeRejected(workerA.serverName(), "tenant-a", "", Status.Code.INVALID_ARGUMENT, true);
      assertThat(workerA.server().sessions().size()).isEqualTo(1);

      appB.zeta().tag("foreign:key", 50L);
      Await.until(() -> tenantB.worker(0).registry().isHot("foreign:key"), AWAIT_TIMEOUT);
      assertThat(workerA.registry().isHot("foreign:key")).isFalse();

      appA.zeta().put("shared:key", "val-a");
      appB.zeta().put("shared:key", "val-b");

      appA.zeta().invalidate("shared:key");
      Await.until(() -> appA.zeta().peek("shared:key") == null, AWAIT_TIMEOUT);
      assertThat((Object) appB.zeta().peek("shared:key")).isEqualTo("val-b");
    }
  }

  private static void assertHandshakeRejected(
    String serverName,
    String tenant,
    String instanceId,
    Status.Code expectedCode,
    boolean uplink
  ) throws InterruptedException {
    ManagedChannel channel = inProcessChannel(serverName, tenant, instanceId);
    try {
      CountDownLatch done = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      if (uplink) {
        StreamObserver<WireFrame> req = ClientCalls.asyncClientStreamingCall(
          channel.newCall(TransportMethods.UPLINK, CallOptions.DEFAULT),
          terminalObserver(failure, done)
        );
        req.onCompleted();
      } else {
        ClientCalls.asyncServerStreamingCall(
          channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
          WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
          terminalObserver(failure, done)
        );
      }
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(failure.get()).isNotNull();
      assertThat(Status.fromThrowable(failure.get()).getCode()).isEqualTo(expectedCode);
    } finally {
      channel.shutdownNow();
      channel.awaitTermination(2, TimeUnit.SECONDS);
    }
  }

  private static ManagedChannel inProcessChannel(String serverName, String tenant, String instanceId) {
    return InProcessChannelBuilder.forName(serverName)
      .directExecutor()
      .intercept(
        MetadataUtils.newAttachHeadersInterceptor(
          TransportMethods.handshakeHeaders(tenant, ZetaAppProperties.DEFAULT_GROUP, instanceId)
        )
      )
      .build();
  }

  private static <T> StreamObserver<T> terminalObserver(AtomicReference<Throwable> failure, CountDownLatch done) {
    return new StreamObserver<>() {
      @Override
      public void onNext(T value) {}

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
