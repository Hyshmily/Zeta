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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaFacadeAutoConfiguration;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.sync.local.CacheSyncListener;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncType;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcAppLinks;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcAppTransportConfiguration;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcReportSink;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcSyncSink;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;

/**
 * The point of the transport wiring: with the shipped defaults and no broker
 * client on the classpath, the report and cache-sync planes still start and receive their stream
 * channels; without the transport module the report plane stays unwired instead of failing startup.
 */
class GrpcAppTransportConfigurationTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(
      GrpcAppTransportConfiguration.class,
      ZetaClusterAutoConfiguration.class,
      ZetaFacadeAutoConfiguration.class,
      ZetaAutoConfiguration.class
    )
  );

  private final ApplicationContextRunner standalone = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(
      ZetaClusterAutoConfiguration.class,
      ZetaFacadeAutoConfiguration.class,
      ZetaAutoConfiguration.class
    )
  );

  @Test
  void thePlanesStartAndBindToTheStreamSinksWithoutAnExplicitTransportType() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.local.instance-id=app-1",
        "zeta.report.enabled=true",
        "zeta.sync.enabled=true",
        // Nothing listens on this port: a Worker that is down must not fail App startup.
        "zeta.transport.discovery=static",
        "zeta.transport.workers[0].node-id=worker-1",
        "zeta.transport.workers[0].address=127.0.0.1:65001"
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        assertThat(context.getBean(ReportSink.class)).isInstanceOf(GrpcReportSink.class);
        assertThat(context.getBean(SyncSink.class)).isInstanceOf(GrpcSyncSink.class);
        assertThat(context).hasSingleBean(KeyReporter.class);
        assertThat(context).hasSingleBean(CacheSyncPublisher.class);
        assertThat(context.getBean(GrpcAppLinks.class).transport("worker-1")).isNotNull();
      });
  }

  @Test
  void withoutTheStreamTransportTheReportPlaneStaysUnwired() {
    standalone
      .withPropertyValues("zeta.app-name=order", "zeta.local.instance-id=app-1")
      .run(context -> {
        assertThat(context).hasNotFailed();
        assertThat(context).doesNotHaveBean(ReportSink.class);
        assertThat(context).doesNotHaveBean(KeyReporter.class);
      });
  }

  @Test
  void aSyncFrameOnTheDownlinkReachesTheCacheSyncListener() throws Exception {
    GrpcWorkerServer server = new GrpcWorkerServer(0, tuning(), "order");
    server.start();
    try {
      CacheSyncListener listener = mock(CacheSyncListener.class);
      AtomicReference<WireFrame> received = new AtomicReference<>();
      doAnswer(invocation -> {
        received.set(invocation.getArgument(0));
        return null;
      })
        .when(listener)
        .onFrame(any(WireFrame.class));

      runner
        .withBean(CacheSyncListener.class, () -> listener)
        .withPropertyValues(
          "zeta.app-name=order",
          "zeta.local.instance-id=app-1",
          "zeta.sync.enabled=true",
          "zeta.transport.discovery=static",
          "zeta.transport.workers[0].node-id=zeta-worker-0",
          "zeta.transport.workers[0].address=127.0.0.1:" + server.port()
        )
        .run(context -> {
          assertThat(context).hasNotFailed();
          await("the downlink session", () -> server.sessions().size() == 1);
          server.broadcast(WireCodec.encodeSync("order", "peer-1", 1L, SyncType.INVALIDATE, 1L, 7L, "cache-key"));
          await("the sync frame", () -> received.get() != null);
          assertThat(
            ((WireCodec.SingleSync) WireCodec.decodeSync(received.get(), app -> true, "app-1")).event().key()
          ).isEqualTo("cache-key");
        });
    } finally {
      server.close();
    }
  }

  @Test
  void aMalformedWorkerAddressFailsStartup() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.transport.discovery=static",
        "zeta.transport.workers[0].node-id=worker-1",
        "zeta.transport.workers[0].address=not-an-address"
      )
      .run(context -> assertThat(context).hasFailed());
  }

  @Test
  void anOutOfRangeGrpcPortFailsStartupThroughBeanValidation() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.transport.port=70000",
        "zeta.transport.discovery=static",
        "zeta.transport.workers[0].node-id=worker-1",
        "zeta.transport.workers[0].address=127.0.0.1:65001"
      )
      .run(context -> assertThat(context).hasFailed());
  }

  @Test
  void theLinksBootstrapStopsAfterTheWebServerAndLeavesTheOutboundStreamsOpen() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.local.instance-id=app-1",
        "zeta.sync.enabled=true",
        "zeta.transport.discovery=static",
        "zeta.transport.workers[0].node-id=worker-1",
        "zeta.transport.workers[0].address=127.0.0.1:65001"
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        SmartLifecycle bootstrap = context.getBean("grpcLinksBootstrap", SmartLifecycle.class);
        // The Web server drains at DEFAULT_PHASE - 1024, so the links stop has to run behind it.
        assertThat(bootstrap.getPhase()).isLessThan(SmartLifecycle.DEFAULT_PHASE - 1024);
        GrpcAppLinks links = context.getBean(GrpcAppLinks.class);
        assertThat(links.transport("worker-1")).isNotNull();

        bootstrap.stop();

        // The outbound channels survive the lifecycle stop: singleton destruction closes them, after
        // the broadcast buffer has flushed its pending sync frames.
        assertThat(links.transport("worker-1")).isNotNull();
      });
  }

  @Test
  void aNonPositiveKeepAliveIntervalFailsStartupThroughBeanValidation() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.transport.discovery=static",
        "zeta.transport.keep-alive-time=0s",
        "zeta.transport.workers[0].node-id=worker-1",
        "zeta.transport.workers[0].address=127.0.0.1:65001"
      )
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasStackTraceContaining("zeta.transport.keep-alive-time");
      });
  }

  @Test
  void aKeepAliveBelowTheNettyFloorFailsStartupInsteadOfBeingSilentlyRaised() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.transport.discovery=static",
        "zeta.transport.keep-alive-time=2s",
        "zeta.transport.workers[0].node-id=worker-1",
        "zeta.transport.workers[0].address=127.0.0.1:65001"
      )
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasStackTraceContaining("zeta.transport.keep-alive-time");
      });
  }

  @Test
  void anInboundLimitAboveTheFrameCeilingFailsStartupThroughBeanValidation() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.transport.discovery=static",
        "zeta.transport.max-inbound-message-bytes=134217728",
        "zeta.transport.workers[0].node-id=worker-1",
        "zeta.transport.workers[0].address=127.0.0.1:65001"
      )
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasStackTraceContaining("max-inbound-message-bytes");
      });
  }

  @Test
  void theDefaultDiscoveryIsDnsAndRequiresAServiceName() {
    runner
      .withPropertyValues("zeta.app-name=order", "zeta.local.instance-id=app-1")
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure())
          .hasMessageContaining("zeta.transport.dns.service")
          .hasMessageContaining("discovery=static");
      });
  }

  private static TransportTuning tuning() {
    return new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 22_500L);
  }

  private static void await(String what, BooleanSupplier condition) {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
    while (System.nanoTime() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      try {
        Thread.sleep(20L);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
    }
    throw new AssertionError("Timed out waiting for " + what);
  }
}
