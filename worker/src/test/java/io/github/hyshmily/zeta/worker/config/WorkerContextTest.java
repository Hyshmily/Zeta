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

import io.github.hyshmily.zeta.autoconfigure.ZetaProperties;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The Worker's bean graph is its delivery contract: every decision and heartbeat leaves through the
 * stream transport, and enabling reporting on a Worker must not make the context fail.
 */
class WorkerContextTest {

  @TempDir
  Path tempDir;

  @Configuration(proxyBeanMethods = false)
  static class TestSchedulers {

    @Bean(name = "hotKeyScheduler", destroyMethod = "shutdownNow")
    ScheduledExecutorService hotKeyScheduler() {
      return Executors.newSingleThreadScheduledExecutor();
    }
  }

  private ApplicationContextRunner runner(boolean reportEnabled) {
    return new ApplicationContextRunner()
      .withUserConfiguration(WorkerAutoConfiguration.class, TestSchedulers.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.report.enabled=" + reportEnabled,
        // Ephemeral port: the test must not collide with a Worker on the host.
        "zeta.transport.port=0",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-" + reportEnabled),
        "zeta.worker.detection.defaults.hot-qps=10",
        "zeta.worker.detection.defaults.cool.strategy=COOL_FOR_LOW_QPS",
        "zeta.worker.detection.defaults.cool.cool-qps=1",
        "zeta.worker.detection.defaults.cool.low-qps-for=2s"
      );
  }

  /**
   * A configuration class under the application's scan base package must be listed as an
   * auto-configuration, not picked up by component scanning: the scan runs before
   * {@code @EnableAutoConfiguration}'s deferred imports, so its {@code @ConditionalOnMissingBean}
   * decisions would otherwise be made before the common module's auto-configurations exist.
   */
  @Test
  void workerAutoConfigurationIsRegisteredAsAnAutoConfiguration() throws Exception {
    assertThat(WorkerAutoConfiguration.class.isAnnotationPresent(AutoConfiguration.class)).isTrue();
    try (
      InputStream imports = getClass()
        .getClassLoader()
        .getResourceAsStream("META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports")
    ) {
      assertThat(imports).isNotNull();
      assertThat(new String(imports.readAllBytes(), StandardCharsets.UTF_8)).contains(
        WorkerAutoConfiguration.class.getName()
      );
    }
  }

  @Test
  void workerContextStartsWithReportingEnabledAndBroadcastsOverTheStream() {
    runner(true).run(context -> {
      assertThat(context).hasNotFailed();
      assertThat(context).hasSingleBean(WorkerBroadcaster.class);
      assertThat(context).hasSingleBean(ReportConsumer.class);
      assertThat(context).hasSingleBean(DecisionDispatcher.class);
      assertThat(context).hasSingleBean(CoolingScheduler.class);
      assertThat(context).hasSingleBean(DetectionPipeline.class);

      assertThat(context).hasSingleBean(Consumer.class);
      assertThat(context.getBean(GrpcWorkerServer.class).port()).isPositive();

      assertThat(context).doesNotHaveBean(KeyReporter.class);
    });
  }

  @Test
  void workerContextStartsWithReportingDisabled() {
    runner(false).run(context -> {
      assertThat(context).hasNotFailed();
      assertThat(context).hasSingleBean(WorkerBroadcaster.class);
      assertThat(context).hasSingleBean(Consumer.class);
    });
  }

  /**
   * The configured node id is the epoch-file identity. Without it, an unset {@code INSTANCE_ID}
   * would generate a random id per start and reset epoch persistence.
   */
  @Test
  void workerIdentityUsesTheConfiguredNodeId() {
    WorkerProperties properties = new WorkerProperties();
    properties.setNodeId("worker-a");
    properties.setEpochFile(tempDir.resolve("epoch-worker-a").toString());
    WorkerAutoConfiguration config = new WorkerAutoConfiguration(properties);

    WorkerIdentity identity = config.workerIdentity(new ZetaProperties());

    assertThat(identity.nodeId()).isEqualTo("worker-a");
  }
}
