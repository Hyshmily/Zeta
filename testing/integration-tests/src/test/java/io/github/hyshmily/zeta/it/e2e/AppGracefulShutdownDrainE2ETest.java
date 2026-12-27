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
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.ZetaKeyPolicyConfigurer;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.config.WorkerAutoConfiguration;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Verifies App links stay open past the Web-server graceful shutdown phase and flush in-flight syncs. */
@ZetaIntegrationTest
class AppGracefulShutdownDrainE2ETest {

  @TempDir
  Path tempDir;

  @Configuration(proxyBeanMethods = false)
  static class WorkerSchedulersConfig {

    @Bean(name = "hotKeyScheduler", destroyMethod = "shutdownNow")
    ScheduledExecutorService hotKeyScheduler() {
      return Executors.newSingleThreadScheduledExecutor();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class PeerLoaderConfig {

    @Bean
    ZetaKeyPolicyConfigurer peerFallbackLoader() {
      return registry -> registry.fallbackLoader(key -> "reloaded");
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class WebDrainProbeConfig {

    @Bean
    SmartLifecycle webDrainProbe(ObjectProvider<Zeta> zeta) {
      return new SmartLifecycle() {
        private volatile boolean running;

        @Override
        public void start() {
          running = true;
        }

        @Override
        public void stop() {
          running = false;
          zeta.getObject().invalidate("order:42");
        }

        @Override
        public boolean isRunning() {
          return running;
        }

        @Override
        public int getPhase() {
          return SmartLifecycle.DEFAULT_PHASE - 1024;
        }
      };
    }
  }

  @Test
  void stopsLinksAfterWebPhaseAndFlushesInFlightSyncToSurvivingPeer() {
    ApplicationContextRunner workerRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withUserConfiguration(WorkerSchedulersConfig.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=drain-e2e",
        "zeta.transport.port=0",
        "zeta.worker.node-id=worker-drain",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-drain"),
        "zeta.worker.heartbeat-interval=100ms",
        "zeta.worker.defaults.hot-qps=5",
        "zeta.worker.defaults.cool-qps=1",
        "zeta.worker.defaults.cool-for=2s"
      );

    workerRunner.run(workerCtx -> {
      assertThat(workerCtx).hasNotFailed();
      GrpcWorkerServer server = workerCtx.getBean(GrpcWorkerServer.class);
      String address = "127.0.0.1:" + server.port();

      ApplicationContextRunner peerRunner = appRunner("peer-app", 2, address).withUserConfiguration(
        PeerLoaderConfig.class
      );
      ApplicationContextRunner exitingRunner = appRunner("exiting-app", 1, address).withUserConfiguration(
        WebDrainProbeConfig.class
      );

      peerRunner.run(peerCtx -> {
        assertThat(peerCtx).hasNotFailed();
        Zeta peerZeta = peerCtx.getBean(Zeta.class);
        HealthView peerHealth = peerCtx.getBean(HealthView.class);
        peerZeta.put("order:42", "stale");
        peerZeta.put("order:buffered", "stale");

        exitingRunner.run(exitingCtx -> {
          assertThat(exitingCtx).hasNotFailed();
          SmartLifecycle linksBootstrap = exitingCtx.getBean("grpcLinksBootstrap", SmartLifecycle.class);
          SmartLifecycle webDrain = exitingCtx.getBean("webDrainProbe", SmartLifecycle.class);
          assertThat(linksBootstrap.getPhase()).isLessThan(webDrain.getPhase());

          HealthView exitingHealth = exitingCtx.getBean(HealthView.class);
          Await.until(
            () -> server.sessions().size() == 2 && peerHealth.isClusterHealthy() && exitingHealth.isClusterHealthy(),
            Duration.ofSeconds(5)
          );
          exitingCtx.getBean(Zeta.class).refresh("order:buffered", () -> "reloaded", RefreshPolicy.synced());
        });

        Await.until(() -> peerZeta.peek("order:42") == null, Duration.ofSeconds(5));
        Await.until(() -> "reloaded".equals(peerZeta.peek("order:buffered")), Duration.ofSeconds(5));
      });
    });
  }

  private static ApplicationContextRunner appRunner(String instanceId, int nodeId, String workerAddress) {
    return new ApplicationContextRunner()
      .withConfiguration(
        AutoConfigurations.of(
          ZetaRuntimeAutoConfiguration.class,
          ZetaAutoConfiguration.class,
          ZetaClusterAutoConfiguration.class,
          ZetaGrpcTransportAutoConfiguration.class
        )
      )
      .withPropertyValues(
        "zeta.worker.enabled=false",
        "zeta.app-name=drain-e2e",
        "zeta.cluster.enabled=true",
        "zeta.sync.flush-delay=5s",
        "zeta.workers[0]=" + workerAddress,
        "zeta.cluster.instance-id=" + instanceId,
        "zeta.cluster.node-id=" + nodeId,
        "zeta.cluster.heartbeat-timeout=5000ms"
      );
  }
}
