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
package io.github.hyshmily.zeta.transport.grpc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.sync.SyncType;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcAppLinks;
import io.github.hyshmily.zeta.transport.grpc.app.TransportTestAccess;
import io.github.hyshmily.zeta.transport.grpc.app.ZetaGrpcTransportAutoConfiguration;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServerTestAccess;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.discovery.DiscoveryClient;
import org.springframework.cloud.client.discovery.event.HeartbeatEvent;
import org.springframework.cloud.client.discovery.event.InstanceRegisteredEvent;

/** Zero-socket and in-process tests for {@link ZetaGrpcTransportAutoConfiguration}. */
@ZetaIntegrationTest
class ZetaGrpcTransportAutoConfigurationTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(
      ZetaGrpcTransportAutoConfiguration.class,
      ZetaClusterAutoConfiguration.class,
      ZetaRuntimeAutoConfiguration.class,
      ZetaAutoConfiguration.class
    )
  );

  private final ApplicationContextRunner standalone = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(
      ZetaClusterAutoConfiguration.class,
      ZetaRuntimeAutoConfiguration.class,
      ZetaAutoConfiguration.class
    )
  );

  @Test
  void withoutStreamTransportReportPlaneStaysUnwired() {
    standalone.withPropertyValues("zeta.app-name=order", "zeta.cluster.instance-id=app-1").run(context -> {
      assertThat(context).hasNotFailed();
      assertThat(context).doesNotHaveBean(ReportSink.class);
    });
  }

  @Test
  @SuppressWarnings("unchecked")
  void syncFrameOnInProcessDownlinkReachesCacheSyncListenerAfterGreeting() throws Exception {
    String serverName = InProcessServerBuilder.generateName();
    List<ManagedChannel> channels = new CopyOnWriteArrayList<>();
    ExecutorService callExecutor = Executors.newFixedThreadPool(2, new ZetaThreadFactory("zeta-test-cfg-app"));
    ScheduledExecutorService reconnector = Executors.newSingleThreadScheduledExecutor(
      new ZetaThreadFactory("zeta-test-cfg-rec")
    );
    try (GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, tuning(), "order", null, null)) {
      WireFrame greeting = WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(1L, "worker-0", 1L));
      server.onSessionOpened(tenant -> greeting, null);
      server.start();
      SyncReceiver listener = mock(SyncReceiver.class);
      AtomicReference<WireFrame> received = new AtomicReference<>();
      doAnswer(invocation -> {
        received.set(invocation.getArgument(0));
        return null;
      })
        .when(listener)
        .onFrame(any(WireFrame.class));

      runner
        .withBean(SyncReceiver.class, () -> listener, bd -> bd.setPrimary(true))
        .withBean(WorkerDiscovery.class, () -> () -> List.of(new WorkerEndpoint(serverName, 1)))
        .withInitializer(context ->
          ((org.springframework.context.support.GenericApplicationContext) context).registerBean(
            "grpcAppLinks",
            GrpcAppLinks.class,
            () ->
              TransportTestAccess.createLinks(
                "order",
                context.getBean(NodeIdentity.class),
                () -> List.of(new WorkerEndpoint(serverName, 1)),
                context.getBean("grpcDownlinkDispatcher", Consumer.class),
                tuning(),
                0L,
                null,
                (endpoint, downlink) -> {
                  ManagedChannel channel = InProcessChannelBuilder.forName(endpoint.host())
                    .executor(callExecutor)
                    .maxInboundMessageSize(tuning().maxInboundMessageBytes())
                    .intercept(
                      MetadataUtils.newAttachHeadersInterceptor(
                        TransportMethods.handshakeHeaders("order", ZetaAppProperties.DEFAULT_GROUP, "app-1")
                      )
                    )
                    .build();
                  channels.add(channel);
                  return TransportTestAccess.forChannel(
                    channel,
                    downlink,
                    reconnector,
                    tuning().maxInboundMessageBytes()
                  );
                },
                reconnector,
                callExecutor
              ),
            bd -> bd.setDestroyMethodName("close")
          )
        )
        .withPropertyValues("zeta.app-name=order", "zeta.cluster.instance-id=app-1", "zeta.cluster.enabled=true")
        .run(context -> {
          assertThat(context).hasNotFailed();
          GrpcAppLinks links = context.getBean(GrpcAppLinks.class);
          Await.until(() -> server.sessions().size() == 1 && links.transport("worker-0") != null);
          server.broadcast(WireCodec.encodeSync("peer-1", 1L, SyncType.INVALIDATE, 1L, 7L, "cache-key"));
          Await.until(() -> received.get() != null);
          assertThat(((WireCodec.SingleSync) WireCodec.decodeSync(received.get(), "app-1")).event().key()).isEqualTo(
            "cache-key"
          );
        });
    } finally {
      for (ManagedChannel channel : channels) {
        channel.shutdownNow();
        channel.awaitTermination(2, TimeUnit.SECONDS);
      }
      reconnector.shutdownNow();
      callExecutor.shutdownNow();
      reconnector.awaitTermination(2, TimeUnit.SECONDS);
      callExecutor.awaitTermination(2, TimeUnit.SECONDS);
    }
  }

  @Test
  void malformedWorkerAddressFailsStartup() {
    runner
      .withPropertyValues("zeta.app-name=order", "zeta.cluster.enabled=true", "zeta.workers[0]=::1:9090")
      .run(context -> assertThat(context).hasFailed());
  }

  @Test
  void outOfRangeGrpcPortFailsStartupThroughBeanValidation() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.enabled=true",
        "zeta.transport.port=70000",
        "zeta.workers[0]=127.0.0.1:9090"
      )
      .run(context -> assertThat(context).hasFailed());
  }

  @Test
  void nonPositiveKeepAliveIntervalFailsStartupThroughBeanValidation() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.enabled=true",
        "zeta.transport.keep-alive-time=0s",
        "zeta.workers[0]=127.0.0.1:9090"
      )
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasStackTraceContaining("zeta.transport.keep-alive-time");
      });
  }

  @Test
  void keepAliveBelowNettyFloorFailsStartupInsteadOfBeingRaised() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.enabled=true",
        "zeta.transport.keep-alive-time=2s",
        "zeta.workers[0]=127.0.0.1:9090"
      )
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasStackTraceContaining("zeta.transport.keep-alive-time");
      });
  }

  @Test
  void maxFrameSizeAboveCeilingFailsStartupThroughBeanValidation() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.enabled=true",
        "zeta.transport.max-frame-size=128MB",
        "zeta.workers[0]=127.0.0.1:9090"
      )
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasStackTraceContaining("max-frame-size");
      });
  }

  @Test
  void enabledClusterWithoutEndpointsFailsNamingZetaWorkers() {
    runner
      .withPropertyValues("zeta.app-name=order", "zeta.cluster.instance-id=app-1", "zeta.cluster.enabled=true")
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasMessageContaining("zeta.workers").hasMessageContaining("dns://");
      });
  }

  @Test
  void mixedStaticAndDnsWorkersFailStartup() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.enabled=true",
        "zeta.workers[0]=127.0.0.1:9090",
        "zeta.workers[1]=dns://zeta-worker"
      )
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasMessageContaining("Do not mix");
      });
  }

  @Test
  void customWorkerDiscoveryBeanActivatesTransportWithoutZetaWorkers() throws Exception {
    WorkerDiscovery custom = () -> List.of(new WorkerEndpoint("127.0.0.1", 65001));
    List<ManagedChannel> channels = new CopyOnWriteArrayList<>();
    try {
      runner
        .withBean(WorkerDiscovery.class, () -> custom)
        .withPropertyValues("zeta.app-name=order", "zeta.cluster.instance-id=app-1")
        .withInitializer(context ->
          ((org.springframework.context.support.GenericApplicationContext) context).registerBean(
            "grpcAppLinks",
            GrpcAppLinks.class,
            () ->
              TransportTestAccess.createLinks(
                "order",
                context.getBean(NodeIdentity.class),
                context.getBean(WorkerDiscovery.class),
                frame -> {},
                tuning(),
                0L,
                null,
                (ep, dl) -> {
                  ManagedChannel channel = InProcessChannelBuilder.forName("unused-discovery-test")
                    .directExecutor()
                    .build();
                  channels.add(channel);
                  return TransportTestAccess.forChannel(channel, dl, null, tuning().maxInboundMessageBytes());
                },
                null,
                null
              ),
            bd -> bd.setDestroyMethodName("close")
          )
        )
        .run(context -> {
          assertThat(context).hasNotFailed();
          assertThat(context).hasSingleBean(WorkerDiscovery.class);
          assertThat(context.getBean(WorkerDiscovery.class)).isSameAs(custom);
          assertThat(context).hasSingleBean(ReportSink.class);
        });
    } finally {
      for (ManagedChannel channel : channels) {
        channel.shutdownNow();
        channel.awaitTermination(2, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void discoveryUriWithoutDiscoveryClientBeanFailsFast() {
    runner
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.instance-id=app-1",
        "zeta.cluster.enabled=true",
        "zeta.workers[0]=discovery://zeta-worker"
      )
      .run(context -> {
        assertThat(context).hasFailed();
        assertThat(context.getStartupFailure()).hasMessageContaining("DiscoveryClient");
      });
  }

  @Test
  void discoveryUriWiresDiscoveryClientAndBridgesSpringCloudEvents() {
    DiscoveryClient client = mock(DiscoveryClient.class);
    when(client.getInstances("zeta-worker")).thenReturn(
      List.of(
        new DefaultServiceInstance("i1", "zeta-worker", "10.0.0.1", 8080, false, Map.of("zeta.grpc.port", "9191"))
      )
    );
    GrpcAppLinks stubLinks = mock(GrpcAppLinks.class);

    runner
      .withBean(DiscoveryClient.class, () -> client)
      .withBean(GrpcAppLinks.class, () -> stubLinks)
      .withPropertyValues(
        "zeta.app-name=order",
        "zeta.cluster.instance-id=app-1",
        "zeta.cluster.enabled=true",
        "zeta.workers[0]=discovery://zeta-worker"
      )
      .run(context -> {
        assertThat(context).hasNotFailed();
        WorkerDiscovery discovery = context.getBean(WorkerDiscovery.class);
        assertThat(discovery.isDynamic()).isTrue();
        assertThat(discovery.resolve()).containsExactly(new WorkerEndpoint("10.0.0.1", 9191));

        AtomicInteger notifications = new AtomicInteger();
        try (AutoCloseable sub = discovery.subscribe(notifications::incrementAndGet)) {
          context.publishEvent(new HeartbeatEvent(client, 1L));
          context.publishEvent(new InstanceRegisteredEvent<>(client, Map.of()));
          assertThat(notifications.get()).isEqualTo(2);
        }
      });
  }

  private static TransportTuning tuning() {
    return new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 7_500L, 0L);
  }
}
