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
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Worker two-phase graceful shutdown: tail {@code COOL} delivery while rejecting new streams and reports. */
@ZetaIntegrationTest
class GracefulDrainTailCoolE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(6);

  @Test
  void deliversTailCoolDuringPhaseOneDrainWhileRejectingNewStreamsAndReports() throws Exception {
    HotKeyRule expireRule = new HotKeyRule("expire-fast", MatchType.REGEX, ".*", 0, 0, 5L, 0L, 0L, 400L, null);
    try (
      ZetaE2ECluster cluster = ZetaE2ECluster.builder()
        .workers(1)
        .apps(1)
        .customizeWorker((idx, spec) -> spec.ruleSet(RuleSet.of(List.of(), expireRule)))
        .start()
    ) {
      cluster.awaitConnected();
      cluster.awaitAllHealthy();
      E2EWorker worker = cluster.worker(0);
      E2EApp app = cluster.app(0);

      app.zeta().tag("tail:key", 12L);
      Await.until(() -> worker.registry().isHot("tail:key"), AWAIT_TIMEOUT);
      Await.until(() -> app.zeta().detector().isClusterHot("tail:key"), AWAIT_TIMEOUT);

      worker.stopAccepting();

      assertNewDownlinkRejected(worker.serverName(), cluster.appName());
      app.zeta().tag("post:stop", 50L);

      Await.until(() -> !worker.registry().isHot("tail:key"), AWAIT_TIMEOUT);
      Await.until(() -> !app.zeta().detector().isClusterHot("tail:key"), AWAIT_TIMEOUT);
      assertThat(worker.registry().isHot("post:stop")).isFalse();

      worker.shutdownTwoPhase();
      assertThat(worker.server().sessions().size()).isZero();
    }
  }

  private static void assertNewDownlinkRejected(String serverName, String appName) throws InterruptedException {
    ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
      .directExecutor()
      .intercept(
        MetadataUtils.newAttachHeadersInterceptor(
          TransportMethods.handshakeHeaders(appName, ZetaAppProperties.DEFAULT_GROUP, "late-app")
        )
      )
      .build();
    try {
      CountDownLatch done = new CountDownLatch(1);
      AtomicReference<Throwable> failure = new AtomicReference<>();
      ClientCalls.asyncServerStreamingCall(
        channel.newCall(TransportMethods.DOWNLINK, CallOptions.DEFAULT),
        WireCodec.encodeSubscribe(PrefixSubscription.WILDCARD, false),
        new StreamObserver<>() {
          @Override
          public void onNext(WireFrame value) {}

          @Override
          public void onError(Throwable t) {
            failure.set(t);
            done.countDown();
          }

          @Override
          public void onCompleted() {
            done.countDown();
          }
        }
      );
      assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
      assertThat(failure.get()).isNotNull();
      assertThat(Status.fromThrowable(failure.get()).getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    } finally {
      channel.shutdownNow();
      channel.awaitTermination(2, TimeUnit.SECONDS);
    }
  }
}
