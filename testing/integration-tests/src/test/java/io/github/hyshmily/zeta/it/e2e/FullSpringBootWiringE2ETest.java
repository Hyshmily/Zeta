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

import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaMicrometerAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.config.TenantRuntime;
import io.github.hyshmily.zeta.worker.config.TenantRuntimes;
import io.github.hyshmily.zeta.worker.config.WorkerAutoConfiguration;
import io.github.hyshmily.zeta.worker.config.WorkerGracefulShutdown;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Verifies real Spring Boot Worker and App auto-configurations, lifecycle phases, metrics, and gRPC wiring. */
@ZetaIntegrationTest
class FullSpringBootWiringE2ETest {

  @TempDir
  Path tempDir;

  @Configuration(proxyBeanMethods = false)
  static class MetricsConfig {

    @Bean(destroyMethod = "close")
    MeterRegistry meterRegistry() {
      return new SimpleMeterRegistry();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class WorkerSchedulersConfig {

    @Bean(name = "hotKeyScheduler", destroyMethod = "shutdownNow")
    ScheduledExecutorService hotKeyScheduler() {
      return Executors.newSingleThreadScheduledExecutor();
    }
  }

  @Test
  void bootsWorkerAndAppContextsWithExpectedPhasesMetersAndLiveRoundTrip() {
    ApplicationContextRunner workerRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withUserConfiguration(MetricsConfig.class, WorkerSchedulersConfig.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=spring-e2e",
        "zeta.transport.port=0",
        "zeta.worker.node-id=worker-boot",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-boot"),
        "zeta.worker.heartbeat-interval=100ms",
        "zeta.worker.window=1s",
        "zeta.worker.warmup-duration=0s",
        "zeta.worker.defaults.hot-qps=5",
        "zeta.worker.defaults.cool-qps=1",
        "zeta.worker.defaults.cool-for=2s"
      );

    workerRunner.run(workerCtx -> {
      assertThat(workerCtx).hasNotFailed();
      GrpcWorkerServer server = workerCtx.getBean(GrpcWorkerServer.class);
      TenantRuntime runtime = workerCtx.getBean(TenantRuntimes.class).sole();
      SmartLifecycle dispatcher = workerCtx.getBean("tenantDispatchersLifecycle", SmartLifecycle.class);
      CoolingScheduler cooling = workerCtx.getBean(CoolingScheduler.class);
      SmartLifecycle workerEndpoint = workerCtx.getBean("grpcServerLifecycle", SmartLifecycle.class);
      SmartLifecycle workerScheduling = workerCtx.getBean("workerScheduling", SmartLifecycle.class);
      SmartLifecycle gracefulShutdown = workerCtx.getBean(WorkerGracefulShutdown.class);
      HotKeyRegistry registry = runtime.registry();
      MeterRegistry workerMeters = workerCtx.getBean(MeterRegistry.class);

      assertThat(dispatcher.getPhase()).isLessThan(cooling.getPhase());
      assertThat(cooling.getPhase()).isLessThan(workerEndpoint.getPhase());
      assertThat(workerEndpoint.getPhase()).isLessThan(workerScheduling.getPhase());
      assertThat(workerScheduling.getPhase()).isEqualTo(Integer.MAX_VALUE - 2);
      assertThat(gracefulShutdown.getPhase()).isEqualTo(WorkerGracefulShutdown.PHASE);
      assertThat(server.port()).isPositive();
      assertThat(workerMeters.find(WorkerDetectionMetrics.METRIC_HOT_ACTIVE).gauge()).isNotNull();
      assertThat(workerMeters.find("zeta.worker.sessions.active").gauge()).isNotNull();

      ApplicationContextRunner appRunner = new ApplicationContextRunner()
        .withConfiguration(
          AutoConfigurations.of(
            ZetaRuntimeAutoConfiguration.class,
            ZetaAutoConfiguration.class,
            ZetaClusterAutoConfiguration.class,
            ZetaGrpcTransportAutoConfiguration.class,
            ZetaMicrometerAutoConfiguration.class
          )
        )
        .withUserConfiguration(MetricsConfig.class)
        .withPropertyValues(
          "zeta.worker.enabled=false",
          "zeta.app-name=spring-e2e",
          "zeta.cluster.enabled=true",
          "zeta.workers[0]=127.0.0.1:" + server.port(),
          "zeta.cluster.instance-id=spring-app-0",
          "zeta.cluster.node-id=7",
          "zeta.report.interval=20ms",
          "zeta.cluster.heartbeat-timeout=5000ms"
        );

      appRunner.run(appCtx -> {
        assertThat(appCtx).hasNotFailed();
        SmartLifecycle linksBootstrap = appCtx.getBean("grpcLinksBootstrap", SmartLifecycle.class);
        assertThat(linksBootstrap.getPhase()).isEqualTo(SmartLifecycle.DEFAULT_PHASE - 2048);

        HealthView health = appCtx.getBean(HealthView.class);
        Zeta zeta = appCtx.getBean(Zeta.class);
        MeterRegistry appMeters = appCtx.getBean(MeterRegistry.class);
        assertThat(appMeters.find("zeta.cache.requests").tag("result", "hit").functionCounter()).isNotNull();
        assertThat(appMeters.find("zeta.cache.requests").tag("result", "miss").functionCounter()).isNotNull();

        Await.until(() -> server.sessions().size() == 1 && health.isClusterHealthy(), Duration.ofSeconds(5));
        zeta.tag("spring:hot", 15L);

        Await.until(() -> registry.isHot("spring:hot"), Duration.ofSeconds(5));
        Await.until(() -> zeta.detector().isClusterHot("spring:hot"), Duration.ofSeconds(5));
        assertThat(zeta.detector().clusterLease("spring:hot")).isNotNull();
      });
    });
  }
}
