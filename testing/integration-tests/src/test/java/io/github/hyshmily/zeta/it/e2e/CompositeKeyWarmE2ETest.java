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

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.annotation.WarmTrigger;
import io.github.hyshmily.zeta.annotation.ZetaCached;
import io.github.hyshmily.zeta.autoconfigure.ZetaAnnotationAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaMicrometerAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.policy.KeyDecoder;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.config.TenantRuntimes;
import io.github.hyshmily.zeta.worker.config.WorkerAutoConfiguration;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** End-to-end composite-key HOT promotion, reverse-decoded prewarm, L1 hit, KeepWarm renewal, and COOL stop. */
@ZetaIntegrationTest
class CompositeKeyWarmE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(10);
  private static final long HARD_TTL_MS = 3_500L;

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

  public static class OrderKeyDecoder implements KeyDecoder {

    @Override
    public @Nullable Object @Nullable [] decode(String key) {
      if (!key.startsWith("orders:")) {
        return null;
      }
      String body = key.substring("orders:".length());
      int split = body.lastIndexOf(':');
      return split > 0 && split < body.length() - 1
        ? new Object[] { body.substring(0, split), body.substring(split + 1) }
        : null;
    }
  }

  public static class CatalogService {

    private final ConcurrentMap<String, AtomicInteger> loads = new ConcurrentHashMap<>();

    @ZetaCached(
      pattern = "catalog:{categoryId}:{page}",
      hardTtl = "3500ms",
      prewarm = WarmTrigger.CLUSTER,
      keepWarm = WarmTrigger.CLUSTER
    )
    public String listProducts(Long categoryId, int page) {
      int n = loads
        .computeIfAbsent("catalog:" + categoryId + ":" + page, ignored -> new AtomicInteger())
        .incrementAndGet();
      return "cat=" + categoryId + ",page=" + page + ",v=" + n;
    }

    @ZetaCached(
      pattern = "catalog:featured:{region}",
      hardTtl = "3500ms",
      prewarm = WarmTrigger.CLUSTER,
      keepWarm = WarmTrigger.CLUSTER
    )
    public String featured(String region) {
      int n = loads.computeIfAbsent("catalog:featured:" + region, ignored -> new AtomicInteger()).incrementAndGet();
      return "featured=" + region + ",v=" + n;
    }

    @ZetaCached(
      pattern = "orders:{tenant}:{orderId}",
      decoder = OrderKeyDecoder.class,
      hardTtl = "3500ms",
      prewarm = WarmTrigger.CLUSTER,
      keepWarm = WarmTrigger.CLUSTER
    )
    public String order(String tenant, String orderId) {
      int n = loads
        .computeIfAbsent("orders:" + tenant + ":" + orderId, ignored -> new AtomicInteger())
        .incrementAndGet();
      return "order=" + tenant + "/" + orderId + ",v=" + n;
    }

    int loadCount(String key) {
      AtomicInteger counter = loads.get(key);
      return counter == null ? 0 : counter.get();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class AppServiceConfig {

    @Bean
    CatalogService catalogService() {
      return new CatalogService();
    }
  }

  private static ApplicationContextRunner appRunner(int workerPort, String instanceId, int nodeId) {
    return new ApplicationContextRunner()
      .withConfiguration(
        AutoConfigurations.of(
          ZetaRuntimeAutoConfiguration.class,
          ZetaAutoConfiguration.class,
          ZetaClusterAutoConfiguration.class,
          ZetaGrpcTransportAutoConfiguration.class,
          ZetaMicrometerAutoConfiguration.class,
          ZetaAnnotationAutoConfiguration.class
        )
      )
      .withUserConfiguration(MetricsConfig.class, AppServiceConfig.class)
      .withPropertyValues(
        "zeta.worker.enabled=false",
        "zeta.app-name=composite-e2e",
        "zeta.cluster.enabled=true",
        "zeta.workers[0]=127.0.0.1:" + workerPort,
        "zeta.cluster.instance-id=" + instanceId,
        "zeta.cluster.node-id=" + nodeId,
        "zeta.report.interval=20ms",
        "zeta.cluster.heartbeat-timeout=5000ms",
        "zeta.cache.ttl-jitter=0.0"
      );
  }

  @Test
  void promotesCompositeKeysPrewarmsPeerRenewsKeepWarmAndStopsOnCool() {
    ApplicationContextRunner workerRunner = new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withUserConfiguration(MetricsConfig.class, WorkerSchedulersConfig.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=composite-e2e",
        "zeta.transport.port=0",
        "zeta.worker.node-id=worker-composite",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-composite"),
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
      HotKeyRegistry registry = workerCtx.getBean(TenantRuntimes.class).sole().registry();

      appRunner(server.port(), "composite-app-1", 11).run(app1Ctx -> {
        assertThat(app1Ctx).hasNotFailed();
        appRunner(server.port(), "composite-app-2", 12).run(app2Ctx -> {
          assertThat(app2Ctx).hasNotFailed();
          Zeta zeta1 = app1Ctx.getBean(Zeta.class);
          Zeta zeta2 = app2Ctx.getBean(Zeta.class);
          HealthView health1 = app1Ctx.getBean(HealthView.class);
          HealthView health2 = app2Ctx.getBean(HealthView.class);
          CatalogService catalog1 = app1Ctx.getBean(CatalogService.class);
          CatalogService catalog2 = app2Ctx.getBean(CatalogService.class);

          Await.until(
            () -> server.sessions().size() == 2 && health1.isClusterHealthy() && health2.isClusterHealthy(),
            AWAIT_TIMEOUT
          );

          String catalogKey = "catalog:42:1";
          String featuredKey = "catalog:featured:eu";
          String orderKey = "orders:org:acme:ord-9";

          assertThat(catalog1.listProducts(42L, 1)).isEqualTo("cat=42,page=1,v=1");
          assertThat(catalog1.featured("eu")).isEqualTo("featured=eu,v=1");
          assertThat(catalog1.order("org:acme", "ord-9")).isEqualTo("order=org:acme/ord-9,v=1");
          zeta1.tag(catalogKey, 12L);
          zeta1.tag(featuredKey, 12L);
          zeta1.tag(orderKey, 12L);

          Await.until(
            () -> registry.isHot(catalogKey) && registry.isHot(featuredKey) && registry.isHot(orderKey),
            AWAIT_TIMEOUT
          );
          Await.until(
            () ->
              zeta2.detector().isClusterHot(catalogKey) &&
              zeta2.detector().isClusterHot(featuredKey) &&
              zeta2.detector().isClusterHot(orderKey) &&
              catalog2.loadCount(catalogKey) == 1 &&
              catalog2.loadCount(featuredKey) == 1 &&
              catalog2.loadCount(orderKey) == 1,
            AWAIT_TIMEOUT
          );

          // App-2 serves all three keys straight from L1 with zero additional origin loads.
          assertThat(catalog2.listProducts(42L, 1)).isEqualTo("cat=42,page=1,v=1");
          assertThat(catalog2.featured("eu")).isEqualTo("featured=eu,v=1");
          assertThat(catalog2.order("org:acme", "ord-9")).isEqualTo("order=org:acme/ord-9,v=1");
          assertThat(catalog2.loadCount(catalogKey)).isEqualTo(1);
          assertThat(catalog2.loadCount(featuredKey)).isEqualTo(1);
          assertThat(catalog2.loadCount(orderKey)).isEqualTo(1);

          assertThat(zeta2.<String>peek(catalogKey)).isEqualTo("cat=42,page=1,v=1");
          assertThat(zeta2.warm().resolve(catalogKey).matchedPattern()).isEqualTo("catalog:{0}:{1}");
          assertThat(zeta2.warm().resolve(featuredKey).matchedPattern()).isEqualTo("catalog:featured:*");
          assertThat(zeta2.warm().resolve(orderKey).matchedPattern()).isEqualTo("orders:{0}:{1}");

          // KeepWarm renews resident composite entry while HOT without changing declared hard TTL.
          Await.until(() -> {
            zeta2.getIfPresent(catalogKey);
            return catalog2.loadCount(catalogKey) >= 2;
          }, AWAIT_TIMEOUT);
          @SuppressWarnings("unchecked")
          Cache<String, CacheEntry> rawCache2 = app2Ctx.getBean("zetaCache", Cache.class);
          CacheEntry renewed = rawCache2.getIfPresent(catalogKey);
          assertThat(renewed).isNotNull();
          assertThat(renewed.getHardTtlMs()).isEqualTo(HARD_TTL_MS);

          // After cool-for elapses with no traffic, Worker broadcasts COOL, KeepWarm disarms, and entry expires with no further loads.
          Await.until(
            () ->
              !registry.isHot(catalogKey) &&
              !zeta2.detector().isClusterHot(catalogKey) &&
              !zeta2.warm().isKeepWarmArmed(catalogKey),
            AWAIT_TIMEOUT
          );
          int loadsAtCool = catalog2.loadCount(catalogKey);
          Await.until(() -> zeta2.peek(catalogKey) == null, AWAIT_TIMEOUT);
          assertThat(catalog2.loadCount(catalogKey)).isEqualTo(loadsAtCool);
        });
      });
    });
  }
}
