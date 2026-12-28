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
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcAppLinks;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.config.WorkerAutoConfiguration;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Verifies custom {@link WorkerDiscovery} auto-activates cluster planes and drives push topology updates. */
@ZetaIntegrationTest
class CustomWorkerDiscoveryE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(5);

  @TempDir
  Path tempDir;

  @Configuration(proxyBeanMethods = false)
  static class WorkerSchedulersConfig {

    @Bean(name = "hotKeyScheduler", destroyMethod = "shutdownNow")
    ScheduledExecutorService hotKeyScheduler() {
      return Executors.newSingleThreadScheduledExecutor();
    }
  }

  static final class PushWorkerDiscovery implements WorkerDiscovery {

    private final AtomicReference<List<WorkerEndpoint>> endpoints;
    private final AtomicReference<Runnable> listener = new AtomicReference<>();
    private final AtomicBoolean unsubscribed = new AtomicBoolean();

    PushWorkerDiscovery(List<WorkerEndpoint> initial) {
      this.endpoints = new AtomicReference<>(List.copyOf(initial));
    }

    @Override
    public List<WorkerEndpoint> resolve() {
      return endpoints.get();
    }

    @Override
    public boolean isDynamic() {
      return false;
    }

    @Override
    public AutoCloseable subscribe(Runnable onChange) {
      listener.set(onChange);
      return () -> unsubscribed.set(true);
    }

    void publish(List<WorkerEndpoint> updated) {
      endpoints.set(List.copyOf(updated));
      Runnable callback = listener.get();
      if (callback != null) {
        callback.run();
      }
    }

    boolean isSubscribed() {
      return listener.get() != null;
    }

    boolean isUnsubscribed() {
      return unsubscribed.get();
    }
  }

  @Test
  void customDiscoveryActivatesClusterPlanesWithoutWorkersPropertyAndPushesScaleEvents() {
    ApplicationContextRunner worker0Runner = workerRunner("worker-spi-0", "epoch-spi-0");
    ApplicationContextRunner worker1Runner = workerRunner("worker-spi-1", "epoch-spi-1");

    worker0Runner.run(worker0Ctx -> {
      assertThat(worker0Ctx).hasNotFailed();
      GrpcWorkerServer server0 = worker0Ctx.getBean(GrpcWorkerServer.class);
      WorkerEndpoint endpoint0 = new WorkerEndpoint("127.0.0.1", server0.port());

      worker1Runner.run(worker1Ctx -> {
        assertThat(worker1Ctx).hasNotFailed();
        GrpcWorkerServer server1 = worker1Ctx.getBean(GrpcWorkerServer.class);
        WorkerEndpoint endpoint1 = new WorkerEndpoint("127.0.0.1", server1.port());

        PushWorkerDiscovery discovery = new PushWorkerDiscovery(List.of(endpoint0));
        ApplicationContextRunner appRunner = new ApplicationContextRunner()
          .withConfiguration(
            AutoConfigurations.of(
              ZetaRuntimeAutoConfiguration.class,
              ZetaAutoConfiguration.class,
              ZetaClusterAutoConfiguration.class,
              ZetaGrpcTransportAutoConfiguration.class
            )
          )
          .withBean(WorkerDiscovery.class, () -> discovery)
          .withPropertyValues(
            "zeta.worker.enabled=false",
            "zeta.app-name=spi-e2e",
            "zeta.cluster.instance-id=spi-app-0",
            "zeta.cluster.node-id=11",
            "zeta.cluster.heartbeat-timeout=5000ms"
          );

        appRunner.run(appCtx -> {
          assertThat(appCtx).hasNotFailed();
          assertThat(appCtx).hasSingleBean(Zeta.class);
          assertThat(appCtx).hasSingleBean(HealthView.class);
          assertThat(appCtx).hasSingleBean(ReportSink.class);
          assertThat(appCtx).hasSingleBean(SyncSink.class);
          assertThat(appCtx).hasSingleBean(GrpcAppLinks.class);
          assertThat(discovery.isSubscribed()).isTrue();

          HealthView health = appCtx.getBean(HealthView.class);
          Await.until(
            () ->
              server0.sessions().size() == 1 &&
              health.isClusterHealthy() &&
              health.getAliveWorkerIds().contains("worker-spi-0"),
            AWAIT_TIMEOUT
          );
          assertThat(server1.sessions().size()).isZero();

          discovery.publish(List.of(endpoint0, endpoint1));
          Await.until(
            () ->
              server0.sessions().size() == 1 &&
              server1.sessions().size() == 1 &&
              health.getAliveWorkerIds().containsAll(List.of("worker-spi-0", "worker-spi-1")),
            AWAIT_TIMEOUT
          );

          discovery.publish(List.of(endpoint0));
          Await.until(
            () ->
              server1.sessions().size() == 0 &&
              health.getAliveWorkerIds().contains("worker-spi-0") &&
              !health.getAliveWorkerIds().contains("worker-spi-1"),
            AWAIT_TIMEOUT
          );
        });

        assertThat(discovery.isUnsubscribed()).isTrue();
      });
    });
  }

  private ApplicationContextRunner workerRunner(String nodeId, String epochFile) {
    return new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withUserConfiguration(WorkerSchedulersConfig.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=spi-e2e",
        "zeta.transport.port=0",
        "zeta.worker.node-id=" + nodeId,
        "zeta.worker.epoch-file=" + tempDir.resolve(epochFile),
        "zeta.worker.heartbeat-interval=100ms"
      );
  }
}
