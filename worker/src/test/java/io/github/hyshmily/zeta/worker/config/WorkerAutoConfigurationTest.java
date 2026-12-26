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

import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.HotSnapshotPublisher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerHeartbeatProducer;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Auto-configuration conditions, flattened property binding, identity resolution, and normalized meters. */
@ZetaIntegrationTest
class WorkerAutoConfigurationTest {

  @TempDir
  Path tempDir;

  @Configuration(proxyBeanMethods = false)
  static class MeterRegistryConfig {

    @Bean(destroyMethod = "close")
    MeterRegistry meterRegistry() {
      return new SimpleMeterRegistry();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class CustomOverridesConfig {

    static final FrameSender CUSTOM_SENDER = frame -> 1;

    @Bean
    WorkerIdentity customIdentity() {
      return new WorkerIdentity("override-node", 42L);
    }

    @Bean
    FrameSender customFrameSender() {
      return CUSTOM_SENDER;
    }
  }

  private ApplicationContextRunner baseRunner(String epochName) {
    return new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(WorkerAutoConfiguration.class))
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=order",
        "zeta.transport.port=0",
        "zeta.worker.node-id=worker-test",
        "zeta.worker.epoch-file=" + tempDir.resolve(epochName),
        "zeta.worker.defaults.hot-qps=10",
        "zeta.worker.defaults.cool-qps=1",
        "zeta.worker.defaults.cool-for=2s"
      );
  }

  @Test
  void backsOffWhenWorkerEnabledPropertyIsAbsentOrFalse() {
    ApplicationContextRunner absent = new ApplicationContextRunner().withUserConfiguration(
      WorkerAutoConfiguration.class
    );
    absent.run(context -> {
      assertThat(context).hasNotFailed();
      assertThat(context).doesNotHaveBean(WorkerBroadcaster.class);
      assertThat(context).doesNotHaveBean(ReportConsumer.class);
      assertThat(context).doesNotHaveBean(DecisionDispatcher.class);
      assertThat(context).doesNotHaveBean(CoolingScheduler.class);
      assertThat(context).doesNotHaveBean(DetectionPipeline.class);
      assertThat(context).doesNotHaveBean(GrpcWorkerServer.class);
      assertThat(context).doesNotHaveBean(ZetaWorkerEndpoint.class);
    });

    absent
      .withPropertyValues("zeta.worker.enabled=false")
      .run(context -> {
        assertThat(context).hasNotFailed();
        assertThat(context).doesNotHaveBean(WorkerBroadcaster.class);
        assertThat(context).doesNotHaveBean(GrpcWorkerServer.class);
      });
  }

  @Test
  void bindsFlattenedPropertiesAndRegistersNormalizedMeters() {
    baseRunner("epoch-enabled")
      .withUserConfiguration(MeterRegistryConfig.class)
      .withPropertyValues(
        "zeta.worker.broadcast-rate.hot=1200",
        "zeta.worker.broadcast-rate.cool=1500",
        "zeta.worker.heartbeat-interval=2s",
        "zeta.worker.shutdown-drain-delay=3s",
        "zeta.transport.auth-tokens[0]=tok-1",
        "zeta.transport.auth-tokens[1]=tok-2",
        "zeta.monitor.redact-keys=true",
        "management.endpoints.web.exposure.include=health,zeta"
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        assertThat(context).hasSingleBean(DetectionSettings.class);
        assertThat(context).hasSingleBean(DetectionPipeline.class);
        assertThat(context).hasSingleBean(CoolingScheduler.class);
        assertThat(context).hasSingleBean(DecisionDispatcher.class);
        assertThat(context).hasSingleBean(WorkerBroadcaster.class);
        assertThat(context).hasSingleBean(ReportConsumer.class);
        assertThat(context).hasSingleBean(WorkerHeartbeatProducer.class);
        assertThat(context).hasSingleBean(HotSnapshotPublisher.class);
        assertThat(context).hasSingleBean(GrpcWorkerServer.class);
        assertThat(context).hasSingleBean(WorkerConfigReloader.class);
        assertThat(context).hasSingleBean(WorkerGracefulShutdown.class);
        assertThat(context).hasBean("zetaWorkerEndpoint");
        GrpcWorkerServer server = context.getBean(GrpcWorkerServer.class);
        assertThat(server.port()).isPositive();
        assertThat(server.verifyAuthToken("tok-1")).isTrue();
        assertThat(server.verifyAuthToken("tok-2")).isTrue();
        assertThat(server.verifyAuthToken("tok-3")).isFalse();

        WorkerProperties props = context.getBean(WorkerProperties.class);
        assertThat(props.getBroadcastRate().getHot()).isEqualTo(1_200);
        assertThat(props.getBroadcastRate().getCool()).isEqualTo(1_500);
        assertThat(props.getHeartbeatInterval()).isEqualTo(Duration.ofSeconds(2));
        assertThat(props.getShutdownDrainDelay()).isEqualTo(Duration.ofSeconds(3));

        MeterRegistry registry = context.getBean(MeterRegistry.class);
        assertThat(registry.find("zeta.worker.sessions.active").gauge()).isNotNull();
        assertThat(registry.find("zeta.worker.sessions.dropped").functionCounter()).isNotNull();
        assertThat(registry.find("zeta.worker.sessions.opened").functionCounter()).isNotNull();
      });
  }

  @Test
  void resolvesWorkerIdInFallbackOrderAndSkipsDockerContainerIdOutsideKubernetes() {
    assertThat(
      WorkerAutoConfiguration.resolveWorkerId("explicit", Map.of("INSTANCE_ID", "inst", "HOSTNAME", "host")::get)
    ).isEqualTo("explicit");
    assertThat(
      WorkerAutoConfiguration.resolveWorkerId("", Map.of("INSTANCE_ID", "inst", "HOSTNAME", "host")::get)
    ).isEqualTo("inst");
    assertThat(WorkerAutoConfiguration.resolveWorkerId("", Map.of("HOSTNAME", "zeta-worker-0")::get)).isEqualTo(
      "zeta-worker-0"
    );
    assertThat(
      WorkerAutoConfiguration.resolveWorkerId(
        "",
        Map.of("HOSTNAME", "a1b2c3d4e5f6", "KUBERNETES_SERVICE_HOST", "10.96.0.1")::get
      )
    ).isEqualTo("a1b2c3d4e5f6");
    assertThat(WorkerAutoConfiguration.resolveWorkerId("", Map.of("HOSTNAME", "a1b2c3d4e5f6")::get))
      .startsWith("worker-")
      .hasSize(15);
    assertThat(WorkerAutoConfiguration.resolveWorkerId("", key -> null)).startsWith("worker-").hasSize(15);
  }

  @Test
  void startsWithDefaultsWhenDetectionIsDisabled() {
    new ApplicationContextRunner()
      .withUserConfiguration(WorkerAutoConfiguration.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=order",
        "zeta.transport.port=0",
        "zeta.worker.node-id=worker-disabled",
        "zeta.worker.epoch-file=" + tempDir.resolve("epoch-disabled"),
        "zeta.worker.detection-enabled=false"
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        assertThat(context.getBean(DetectionPipeline.class).enabled()).isFalse();
        assertThat(context.getBean(DetectionSettings.class).enabled()).isFalse();
      });
  }

  @Test
  void honorsUserSuppliedIdentityAndFrameSenderBeans() {
    baseRunner("epoch-override")
      .withUserConfiguration(CustomOverridesConfig.class)
      .run(context -> {
        assertThat(context).hasNotFailed();
        WorkerIdentity identity = context.getBean(WorkerIdentity.class);
        assertThat(identity.nodeId()).isEqualTo("override-node");
        assertThat(identity.epoch()).isEqualTo(42L);
        assertThat(context.getBean(FrameSender.class)).isSameAs(CustomOverridesConfig.CUSTOM_SENDER);
      });
  }

  @Test
  void skipsActuatorEndpointWhenActuatorEndpointClassIsAbsentOrUnexposed() {
    baseRunner("epoch-no-actuator")
      .withClassLoader(new FilteredClassLoader(Endpoint.class))
      .run(context -> {
        assertThat(context).hasNotFailed();
        assertThat(context).hasSingleBean(DetectionPipeline.class);
        assertThat(context).doesNotHaveBean("zetaWorkerEndpoint");
        assertThat(context).doesNotHaveBean(ZetaWorkerEndpoint.class);
      });

    baseRunner("epoch-unexposed")
      .withPropertyValues("management.endpoints.web.exposure.include=health")
      .run(context -> {
        assertThat(context).hasNotFailed();
        assertThat(context).doesNotHaveBean("zetaWorkerEndpoint");
      });
  }
}
