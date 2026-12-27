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

import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.grpc.app.DiscoveryClientWorkerDiscovery;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.config.TenantRuntime;
import io.github.hyshmily.zeta.worker.config.TenantRuntimes;
import io.github.hyshmily.zeta.worker.config.WorkerAutoConfiguration;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.client.discovery.event.HeartbeatEvent;
import org.springframework.cloud.client.discovery.event.InstanceRegisteredEvent;

/** Verifies Spring Cloud discovery push refreshes, surge-ratio gating, and redacted approachingHot previews. */
@ZetaIntegrationTest
class DiscoveryAndSurgeE2ETest {

  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(6);

  @TempDir
  Path tempDir;

  static final class MutableDiscoveryClient implements DiscoveryClient {

    private final List<ServiceInstance> instances = new CopyOnWriteArrayList<>();

    void setInstances(ServiceInstance... updated) {
      instances.clear();
      instances.addAll(List.of(updated));
    }

    @Override
    public String description() {
      return "mutable-test-discovery";
    }

    @Override
    public List<ServiceInstance> getInstances(String serviceId) {
      return "zeta-worker".equals(serviceId) ? List.copyOf(instances) : List.of();
    }

    @Override
    public List<String> getServices() {
      return List.of("zeta-worker");
    }
  }

  @Test
  void discoveryClientResolvesPortMetaAndRefreshesOnSpringEvents() {
    workerRunner("worker-d0", "epoch-d0").run(w0Ctx -> {
      assertThat(w0Ctx).hasNotFailed();
      GrpcWorkerServer server0 = w0Ctx.getBean(GrpcWorkerServer.class);
      ServiceInstance inst0 = instance("d0", server0.port());

      workerRunner("worker-d1", "epoch-d1").run(w1Ctx -> {
        assertThat(w1Ctx).hasNotFailed();
        GrpcWorkerServer server1 = w1Ctx.getBean(GrpcWorkerServer.class);
        ServiceInstance inst1 = instance("d1", server1.port());

        MutableDiscoveryClient client = new MutableDiscoveryClient();
        client.setInstances(inst0);

        new ApplicationContextRunner()
          .withConfiguration(
            AutoConfigurations.of(
              ZetaRuntimeAutoConfiguration.class,
              ZetaAutoConfiguration.class,
              ZetaClusterAutoConfiguration.class,
              ZetaGrpcTransportAutoConfiguration.class
            )
          )
          .withBean(DiscoveryClient.class, () -> client)
          .withPropertyValues(
            "zeta.worker.enabled=false",
            "zeta.app-name=discovery-e2e",
            "zeta.workers[0]=discovery://zeta-worker?port-meta=" + DiscoveryClientWorkerDiscovery.DEFAULT_PORT_META,
            "zeta.transport.discovery-refresh=60s",
            "zeta.cluster.instance-id=disc-app-0",
            "zeta.cluster.node-id=21",
            "zeta.cluster.heartbeat-timeout=5000ms"
          )
          .run(appCtx -> {
            assertThat(appCtx).hasNotFailed();
            HealthView health = appCtx.getBean(HealthView.class);

            Await.until(
              () -> server0.sessions().size() == 1 && health.getAliveWorkerIds().equals(Set.of("worker-d0")),
              AWAIT_TIMEOUT
            );
            assertThat(server1.sessions().size()).isZero();

            client.setInstances(inst0, inst1);
            appCtx.publishEvent(new HeartbeatEvent(this, "v2"));
            Await.until(
              () ->
                server0.sessions().size() == 1 &&
                server1.sessions().size() == 1 &&
                health.getAliveWorkerIds().equals(Set.of("worker-d0", "worker-d1")),
              AWAIT_TIMEOUT
            );

            client.setInstances(inst0);
            appCtx.publishEvent(new InstanceRegisteredEvent<>(this, "v3"));
            Await.until(
              () -> server1.sessions().size() == 0 && health.getAliveWorkerIds().equals(Set.of("worker-d0")),
              AWAIT_TIMEOUT
            );
          });
      });
    });
  }

  @Test
  void surgeRulePromotesSpikingKeyKeepsSteadyColdAndEndpointListsRedactedApproaching() {
    new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withBean(FrameSender.class, () -> frame -> 1)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=surge-e2e",
        "zeta.transport.port=0",
        "zeta.worker.node-id=worker-surge",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-surge"),
        "zeta.worker.window=1s",
        "zeta.monitor.redact-keys=true",
        "management.endpoints.web.exposure.include=zeta",
        "zeta.worker.rules[0].id=surge",
        "zeta.worker.rules[0].match=api:*",
        "zeta.worker.rules[0].hot-qps=50",
        "zeta.worker.rules[0].surge-ratio=5.0",
        "zeta.worker.rules[0].cool-qps=10",
        "zeta.worker.rules[0].cool-for=2s"
      )
      .run(workerCtx -> {
        assertThat(workerCtx).hasNotFailed();
        TenantRuntime runtime = workerCtx.getBean(TenantRuntimes.class).sole();
        ZetaWorkerEndpoint endpoint = workerCtx.getBean(ZetaWorkerEndpoint.class);
        DetectionPipeline pipeline = runtime.pipeline();
        HotKeyRegistry registry = runtime.registry();
        WindowGeometry window = runtime.settings().window();

        long baseSlice = pipeline.sliceIndex(TimeSource.monotonicMillis());
        long windowGap = window.alignedSlices() + 1L;
        long w0 = baseSlice - 2L * windowGap;
        long w1 = baseSlice - windowGap;
        long w2 = baseSlice;

        pipeline.onReport("api:spike", 10L, w0);
        pipeline.onReport("api:steady", 40L, w0);
        pipeline.onReport("api:spike", 10L, w1);
        pipeline.onReport("api:steady", 80L, w1);
        pipeline.onReport("api:spike", 150L, w2);
        pipeline.onReport("api:steady", 80L, w2);
        pipeline.onReport("api:near", 30L, w2);
        pipeline.onReport("api:cold", 10L, w2);

        assertThat(registry.isHot("api:spike")).isTrue();
        assertThat(registry.isHot("api:steady")).isFalse();
        assertThat(registry.isHot("api:near")).isFalse();
        assertThat(registry.isHot("api:cold")).isFalse();

        Map<String, Object> summary = endpoint.info(null, null, 10);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> approaching = (List<Map<String, Object>>) summary.get("approachingHot");
        assertThat(approaching).hasSize(2);
        assertThat(approaching).allSatisfy(row -> {
          assertThat(row.get("rule")).isEqualTo("surge");
          assertThat(row.get("hotCount")).isEqualTo(50L);
          assertThat(String.valueOf(row.get("key"))).doesNotContain("api:");
        });
        assertThat(approaching.get(0).get("windowSum")).isEqualTo(80L);
        assertThat(approaching.get(1).get("windowSum")).isEqualTo(30L);
      });
  }

  private ApplicationContextRunner workerRunner(String nodeId, String epochFile) {
    return new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=discovery-e2e",
        "zeta.transport.port=0",
        "zeta.worker.node-id=" + nodeId,
        "zeta.worker.epoch-file=" + tempDir.resolve(epochFile),
        "zeta.worker.heartbeat-interval=100ms"
      );
  }

  private static ServiceInstance instance(String id, int grpcPort) {
    return new DefaultServiceInstance(
      id,
      "zeta-worker",
      "127.0.0.1",
      8080,
      false,
      Map.of(DiscoveryClientWorkerDiscovery.DEFAULT_PORT_META, String.valueOf(grpcPort))
    );
  }
}
