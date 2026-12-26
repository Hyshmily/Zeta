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

import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.grpc.stub.ServerCallStreamObserver;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;

/** Bean graph, auto-configuration registration, and two-phase shutdown tests for the Worker. */
@ZetaIntegrationTest
class WorkerContextTest {

  @TempDir
  Path tempDir;

  private ApplicationContextRunner runner(String epochName) {
    return new ApplicationContextRunner()
      .withUserConfiguration(WorkerAutoConfiguration.class)
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.app-name=order",
        "zeta.transport.port=0",
        "zeta.worker.epoch-file=" + tempDir.resolve(epochName),
        "zeta.worker.defaults.hot-qps=10",
        "zeta.worker.defaults.cool-qps=1",
        "zeta.worker.defaults.cool-for=2s"
      );
  }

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
  void workerContextStartsAndBroadcastsOverTheStreamWithoutAppReporter() {
    runner("epoch-main").run(context -> {
      assertThat(context).hasNotFailed();
      assertThat(context).hasSingleBean(WorkerBroadcaster.class);
      assertThat(context).hasSingleBean(ReportConsumer.class);
      assertThat(context).hasSingleBean(DecisionDispatcher.class);
      assertThat(context).hasSingleBean(CoolingScheduler.class);
      assertThat(context).hasSingleBean(DetectionPipeline.class);
      assertThat(context).hasSingleBean(FrameSender.class);
      assertThat(context.getBean(GrpcWorkerServer.class).port()).isPositive();
      assertThat(context).doesNotHaveBean(KeyReporter.class);
    });
  }

  @Test
  void theEndpointStopsAcceptingBeforeThePlanesDrainAndClosesAfterThem() {
    RecordingObserver first = new RecordingObserver();
    RecordingObserver second = new RecordingObserver();

    runner("epoch-shutdown").run(context -> {
      assertThat(context).hasNotFailed();
      GrpcWorkerServer server = context.getBean(GrpcWorkerServer.class);
      WorkerGracefulShutdown shutdown = context.getBean(WorkerGracefulShutdown.class);
      WorkerAutoConfiguration.WorkerScheduling scheduling = context.getBean(
        WorkerAutoConfiguration.WorkerScheduling.class
      );
      WorkerConfigReloader reloader = context.getBean(WorkerConfigReloader.class);
      DecisionDispatcher dispatcher = context.getBean(DecisionDispatcher.class);
      CoolingScheduler cooling = context.getBean(CoolingScheduler.class);
      SmartLifecycle endpoint = (SmartLifecycle) context.getBean("grpcServerLifecycle");

      assertThat(reloader.getPhase()).isLessThan(dispatcher.getPhase());
      assertThat(dispatcher.getPhase()).isLessThan(cooling.getPhase());
      assertThat(cooling.getPhase()).isLessThan(endpoint.getPhase());
      assertThat(endpoint.getPhase()).isLessThan(scheduling.getPhase());
      assertThat(scheduling.getPhase()).isLessThan(shutdown.getPhase());

      server.sessions().open("instance-1", first, null, 8, 1024, Runnable::run);
      endpoint.stop();
      assertThat(first.completed).isFalse();
      server.sessions().open("instance-2", second, null, 8, 1024, Runnable::run);
      assertThat(second.completed).isFalse();
      assertThat(server.sessions().size()).isEqualTo(2);
    });

    assertThat(first.completed).isTrue();
    assertThat(second.completed).isTrue();
  }

  @Test
  void workerIdentityUsesTheConfiguredNodeId() {
    WorkerProperties properties = new WorkerProperties();
    properties.setNodeId("worker-a");
    properties.setWindow(Duration.ofSeconds(1));
    properties.setEpochFile(tempDir.resolve("epoch-worker-a").toString());
    WorkerAutoConfiguration config = new WorkerAutoConfiguration(properties);

    WorkerIdentity identity = config.workerIdentity();
    assertThat(identity.nodeId()).isEqualTo("worker-a");
  }

  private static final class RecordingObserver extends ServerCallStreamObserver<WireFrame> {

    private boolean completed;

    @Override
    public void onNext(WireFrame value) {}

    @Override
    public void onError(Throwable t) {}

    @Override
    public void onCompleted() {
      completed = true;
    }

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public void setOnCancelHandler(Runnable onCancelHandler) {}

    @Override
    public void setCompression(String compression) {}

    @Override
    public boolean isReady() {
      return true;
    }

    @Override
    public void setOnReadyHandler(Runnable onReadyHandler) {}

    @Override
    public void request(int count) {}

    @Override
    public void setMessageCompression(boolean enable) {}

    @Override
    public void disableAutoInboundFlowControl() {}
  }
}
