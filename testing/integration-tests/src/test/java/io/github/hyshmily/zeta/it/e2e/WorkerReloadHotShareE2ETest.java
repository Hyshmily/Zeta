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
import io.github.hyshmily.zeta.heat.HeatLease;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.config.TenantRuntime;
import io.github.hyshmily.zeta.worker.config.TenantRuntimes;
import io.github.hyshmily.zeta.worker.config.WorkerAutoConfiguration;
import io.github.hyshmily.zeta.worker.config.WorkerConfigReloader;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Verifies live YAML rule reloads preserve active HOT leases and adaptive hot-share across a 10x swing. */
@ZetaIntegrationTest
class WorkerReloadHotShareE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(6);

  private static final String INITIAL_RULES = """
    zeta:
      worker:
        defaults:
          hot-qps: 10
          cool-qps: 2
          cool-for: 1500ms
        rules:
          - id: items
            match: "item:*"
            hot-qps: 10
            hot-share: 0.25
            cool-qps: 2
            cool-for: 1500ms
    """;

  private static final String RELOADED_RULES = """
    zeta:
      worker:
        defaults:
          hot-qps: 50
          cool-qps: 5
          cool-for: 1500ms
        rules:
          - id: items
            match: "item:*"
            hot-qps: 10
            hot-share: 0.25
            cool-qps: 2
            cool-for: 1500ms
          - id: vip
            match: "vip:*"
            hot-qps: 5
            cool-qps: 1
            cool-for: 1500ms
    """;

  @TempDir
  Path tempDir;

  @Configuration(proxyBeanMethods = false)
  static class WorkerSchedulersConfig {

    @Bean(name = "hotKeyScheduler", destroyMethod = "shutdownNow")
    ScheduledExecutorService hotKeyScheduler() {
      return Executors.newSingleThreadScheduledExecutor();
    }
  }

  @Test
  void reloadPreservesHotLeaseAndHotShareAdaptsPromotionAndCoolingAcrossTrafficSwing() {
    Path rulesFile = tempDir.resolve("rules.yml");
    write(rulesFile, INITIAL_RULES);

    ApplicationContextRunner workerRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withUserConfiguration(WorkerSchedulersConfig.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=reload-share-e2e",
        "zeta.transport.port=0",
        "zeta.worker.node-id=worker-share",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-share"),
        "zeta.worker.rules-file=" + rulesFile,
        "zeta.worker.heartbeat-interval=100ms",
        "zeta.worker.window=1s",
        "zeta.worker.defaults.hot-qps=10",
        "zeta.worker.defaults.cool-qps=2",
        "zeta.worker.defaults.cool-for=1500ms"
      );

    workerRunner.run(workerCtx -> {
      assertThat(workerCtx).hasNotFailed();
      GrpcWorkerServer server = workerCtx.getBean(GrpcWorkerServer.class);
      TenantRuntime runtime = workerCtx.getBean(TenantRuntimes.class).sole();
      WorkerConfigReloader reloader = runtime.reloader();
      DetectionPipeline pipeline = runtime.pipeline();
      HotKeyRegistry registry = runtime.registry();
      WindowGeometry window = runtime.settings().window();
      RuleResolver resolver = runtime.rules();

      assertThat(reloader.sourcePath()).isEqualTo(rulesFile.toAbsolutePath().normalize());
      reloader.reload();
      String initialHash = resolver.hash();
      assertThat(resolver.hasShareRules()).isTrue();
      assertThat(resolver.ruleCount()).isEqualTo(1);

      ApplicationContextRunner appRunner = new ApplicationContextRunner()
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
          "zeta.app-name=reload-share-e2e",
          "zeta.workers[0]=127.0.0.1:" + server.port(),
          "zeta.cluster.instance-id=share-app-0",
          "zeta.cluster.node-id=13",
          "zeta.cluster.heartbeat-timeout=5000ms"
        );

      appRunner.run(appCtx -> {
        assertThat(appCtx).hasNotFailed();
        HealthView health = appCtx.getBean(HealthView.class);
        Zeta zeta = appCtx.getBean(Zeta.class);
        Await.until(() -> server.sessions().size() == 1 && health.isClusterHealthy(), AWAIT_TIMEOUT);

        long hotCount = window.toWindowCount(10);
        long coolCount = window.toWindowCount(2);
        long lowSlice = pipeline.sliceIndex(TimeSource.monotonicMillis());
        pipeline.onReport("item:below-floor", hotCount - 2L, lowSlice);
        assertThat(registry.isHot("item:below-floor")).isFalse();

        pipeline.onReport("item:low-hot", hotCount + 2L, lowSlice);
        Await.until(
          () -> registry.isHot("item:low-hot") && zeta.detector().isClusterHot("item:low-hot"),
          AWAIT_TIMEOUT
        );
        HeatLease leaseBefore = zeta.detector().clusterLease("item:low-hot");
        assertThat(leaseBefore).isNotNull();

        write(rulesFile, RELOADED_RULES);
        reloader.reload();
        assertThat(resolver.hash()).isNotEqualTo(initialHash);
        assertThat(resolver.reloadCount()).isGreaterThanOrEqualTo(2L);
        assertThat(resolver.ruleCount()).isEqualTo(2);
        assertThat(resolver.resolveRule("vip:1").id()).isEqualTo("vip");
        assertThat(registry.isHot("item:low-hot")).isTrue();
        assertThat(zeta.detector().isClusterHot("item:low-hot")).isTrue();
        assertThat(zeta.detector().clusterLease("item:low-hot").stamp().version()).isEqualTo(
          leaseBefore.stamp().version()
        );

        long peakSlice = pipeline.sliceIndex(TimeSource.monotonicMillis());
        long bgPerKey = hotCount * 4L;
        for (int i = 0; i < 10; i++) {
          pipeline.onReport("item:bg" + i, bgPerKey, peakSlice);
        }
        pipeline.onReport("item:mid-cold", hotCount * 2L, peakSlice);
        assertThat(registry.isHot("item:mid-cold")).isFalse();

        pipeline.onReport("item:peak-hot", hotCount * 20L, peakSlice);
        Await.until(
          () -> registry.isHot("item:peak-hot") && zeta.detector().isClusterHot("item:peak-hot"),
          AWAIT_TIMEOUT
        );

        long bgTickMs = 100L;
        long bgTickPerKey = Math.max(1L, (hotCount * 4L) / 10L);
        long lowTickMs = Math.max(50L, window.windowMs() / (coolCount + 2L));
        AtomicLong lastBg = new AtomicLong(TimeSource.monotonicMillis());
        AtomicLong lastLow = new AtomicLong(lastBg.get());
        Await.until(
          () -> {
            long now = TimeSource.monotonicMillis();
            long slice = pipeline.sliceIndex(now);
            if (now - lastBg.get() >= bgTickMs) {
              lastBg.set(now);
              for (int i = 0; i < 10; i++) {
                pipeline.onReport("item:bg" + i, bgTickPerKey, slice);
              }
            }
            if (now - lastLow.get() >= lowTickMs) {
              lastLow.set(now);
              pipeline.onReport("item:low-hot", 1L, slice);
            }
            return !registry.isHot("item:low-hot") && !zeta.detector().isClusterHot("item:low-hot");
          },
          AWAIT_TIMEOUT
        );
      });
    });
  }

  private static void write(Path file, String content) {
    try {
      Files.writeString(file, content);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
