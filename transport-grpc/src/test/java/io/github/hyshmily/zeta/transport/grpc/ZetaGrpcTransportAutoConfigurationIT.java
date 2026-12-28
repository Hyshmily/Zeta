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

import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.testkit.junit.ZetaLoopbackTest;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcAppLinks;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcReportSink;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcSyncSink;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;

/** Loopback wiring tests where {@link GrpcAppLinks} opens real Netty channels. */
@ZetaLoopbackTest
class ZetaGrpcTransportAutoConfigurationIT {

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(
      ZetaGrpcTransportAutoConfiguration.class,
      ZetaClusterAutoConfiguration.class,
      ZetaRuntimeAutoConfiguration.class,
      ZetaAutoConfiguration.class
    )
  );

  @Test
  void clusterGateStartsPlanesAndBindsStreamSinks() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.instance-id=app-1",
        "zeta.cluster.enabled=true",
        "zeta.workers[0]=127.0.0.1:" + unusedPort()
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        assertThat(context.getBean(ReportSink.class)).isInstanceOf(GrpcReportSink.class);
        assertThat(context.getBean(SyncSink.class)).isInstanceOf(GrpcSyncSink.class);
        assertThat(context).hasSingleBean(KeyReporter.class);
        assertThat(context).hasSingleBean(CacheSyncPublisher.class);
        assertThat(context.getBean(GrpcAppLinks.class).snapshot()).hasSize(1);
      });
  }

  @Test
  void linksBootstrapStopsAfterWebServerAndLeavesOutboundStreamsOpen() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.instance-id=app-1",
        "zeta.cluster.enabled=true",
        "zeta.workers[0]=127.0.0.1:" + unusedPort()
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        SmartLifecycle bootstrap = context.getBean("grpcLinksBootstrap", SmartLifecycle.class);
        assertThat(bootstrap.getPhase()).isLessThan(SmartLifecycle.DEFAULT_PHASE - 1024);
        assertThat(bootstrap.isRunning()).isTrue();
        bootstrap.start();
        GrpcAppLinks links = context.getBean(GrpcAppLinks.class);
        assertThat(links.snapshot()).hasSize(1);

        bootstrap.stop();
        assertThat(bootstrap.isRunning()).isFalse();
        assertThat(links.snapshot()).hasSize(1);
      });
  }

  private static int unusedPort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot allocate ephemeral test port", e);
    }
  }
}
