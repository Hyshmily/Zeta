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
package io.github.hyshmily.zeta.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatPolicy;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.testkit.RecordingReportSink;
import io.github.hyshmily.zeta.testkit.RecordingSyncSink;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Verifies conditional activation of report, sync, and decision planes in {@link ZetaClusterAutoConfiguration}. */
@ZetaContractTest
class ZetaClusterAutoConfigurationTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(
      ZetaAutoConfiguration.class,
      ZetaRuntimeAutoConfiguration.class,
      ZetaClusterAutoConfiguration.class
    )
  );

  @Test
  void allClusterPlanesStayDisabledByDefault() {
    runner.run(ctx -> {
      assertThat(ctx).doesNotHaveBean(ConsistentHashRing.class);
      assertThat(ctx).doesNotHaveBean(KeyReporter.class);
      assertThat(ctx).doesNotHaveBean(CacheSyncPublisher.class);
      assertThat(ctx).doesNotHaveBean(SyncReceiver.class);
      assertThat(ctx).doesNotHaveBean(HeatDirectory.class);
      assertThat(ctx).doesNotHaveBean(WorkerListener.class);
    });
  }

  @Test
  void clusterGateTurnsOnEveryPlaneAndPerPlaneSwitchCanOptOut() {
    runner
      .withPropertyValues("zeta.cluster.enabled=true", "zeta.app-name=orders")
      .withBean(ReportSink.class, RecordingReportSink::new)
      .withBean(SyncSink.class, RecordingSyncSink::new)
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(ConsistentHashRing.class);
        assertThat(ctx).hasSingleBean(KeyReporter.class);
        assertThat(ctx).hasSingleBean(CacheSyncPublisher.class);
        assertThat(ctx).hasSingleBean(SyncReceiver.class);
        assertThat(ctx).hasSingleBean(HeatDirectory.class);
        assertThat(ctx).hasSingleBean(WorkerListener.class);
      });

    runner
      .withPropertyValues("zeta.cluster.enabled=true", "zeta.report.enabled=false", "zeta.app-name=orders")
      .withBean(ReportSink.class, RecordingReportSink::new)
      .run(ctx -> {
        assertThat(ctx).doesNotHaveBean(ConsistentHashRing.class);
        assertThat(ctx).doesNotHaveBean(KeyReporter.class);
        assertThat(ctx).hasSingleBean(SyncReceiver.class);
        assertThat(ctx).hasSingleBean(WorkerListener.class);
      });
  }

  @Test
  void reportPlaneWiresRingAndReporterOnlyWhenReportSinkIsPresent() {
    runner
      .withPropertyValues("zeta.report.enabled=true")
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(ConsistentHashRing.class);
        assertThat(ctx).doesNotHaveBean(KeyReporter.class);
      });

    runner
      .withPropertyValues("zeta.report.enabled=true")
      .withBean(ReportSink.class, RecordingReportSink::new)
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(ConsistentHashRing.class);
        assertThat(ctx).hasSingleBean(KeyReporter.class);
      });
  }

  @Test
  void syncPlaneRequiresSyncEnabledAndWiresPublisherWhenSinkPresent() {
    runner
      .withPropertyValues("zeta.sync.enabled=true")
      .run(ctx -> {
        assertThat(ctx).doesNotHaveBean(CacheSyncPublisher.class);
        assertThat(ctx).hasSingleBean(SyncContext.class);
        assertThat(ctx).hasSingleBean(SyncPolicy.class);
        assertThat(ctx).hasSingleBean(SyncReceiver.class);
      });

    runner
      .withPropertyValues("zeta.sync.enabled=true", "zeta.app-name=orders")
      .withBean(SyncSink.class, RecordingSyncSink::new)
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(CacheSyncPublisher.class);
        assertThat(ctx).hasSingleBean(SyncReceiver.class);
      });
  }

  @Test
  void decisionPlaneWiresHeatDirectoryHandlerAndWorkerListener() {
    runner
      .withPropertyValues("zeta.decision.enabled=true", "zeta.app-name=orders")
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(HeatDirectory.class);
        assertThat(ctx).hasSingleBean(HeatPolicy.class);
        assertThat(ctx).hasSingleBean(WorkerListener.class);
        assertThat(ctx).hasBean("zetaHeatNotifyExecutor");
        assertThat(ctx).hasBean("zetaDecisionScheduler");
      });

    HeatPolicy custom = mock(HeatPolicy.class);
    runner
      .withPropertyValues("zeta.decision.enabled=true")
      .withBean(HeatPolicy.class, () -> custom)
      .run(ctx -> assertThat(ctx.getBean(HeatPolicy.class)).isSameAs(custom));
  }

  @Test
  void workerModeSuppressesEveryAppClusterPlane() {
    runner
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.cluster.enabled=true",
        "zeta.report.enabled=true",
        "zeta.sync.enabled=true",
        "zeta.decision.enabled=true"
      )
      .withBean(ReportSink.class, RecordingReportSink::new)
      .withBean(SyncSink.class, RecordingSyncSink::new)
      .run(ctx -> {
        assertThat(ctx).doesNotHaveBean(KeyReporter.class);
        assertThat(ctx).doesNotHaveBean(CacheSyncPublisher.class);
        assertThat(ctx).doesNotHaveBean(SyncReceiver.class);
        assertThat(ctx).doesNotHaveBean(WorkerListener.class);
      });
  }

  @Test
  void workerDiscoveryBeanActivatesClusterPlanesWithoutStaticWorkers() {
    WorkerDiscovery discovery = () -> List.of(new WorkerEndpoint("worker-1", 9090));

    runner
      .withBean(WorkerDiscovery.class, () -> discovery)
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(ConsistentHashRing.class);
        assertThat(ctx).hasSingleBean(SyncReceiver.class);
        assertThat(ctx).hasSingleBean(WorkerListener.class);
      });

    runner
      .withBean(WorkerDiscovery.class, () -> discovery)
      .withPropertyValues("zeta.cluster.enabled=false")
      .run(ctx -> {
        assertThat(ctx).doesNotHaveBean(ConsistentHashRing.class);
        assertThat(ctx).doesNotHaveBean(SyncReceiver.class);
        assertThat(ctx).doesNotHaveBean(WorkerListener.class);
      });

    runner
      .withBean(WorkerDiscovery.class, () -> discovery)
      .withPropertyValues("zeta.worker.enabled=true")
      .run(ctx -> {
        assertThat(ctx).doesNotHaveBean(ConsistentHashRing.class);
        assertThat(ctx).doesNotHaveBean(SyncReceiver.class);
        assertThat(ctx).doesNotHaveBean(WorkerListener.class);
      });
  }
}
