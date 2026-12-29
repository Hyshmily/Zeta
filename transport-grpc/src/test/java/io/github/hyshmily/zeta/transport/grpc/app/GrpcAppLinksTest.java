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
package io.github.hyshmily.zeta.transport.grpc.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServerTestAccess;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** In-process tests for {@link GrpcAppLinks} discovery diffing, binding, retirement, and executor ownership. */
@ZetaIntegrationTest
class GrpcAppLinksTest {

  private final List<ManagedChannel> channels = new CopyOnWriteArrayList<>();
  private final List<GrpcWorkerServer> servers = new CopyOnWriteArrayList<>();
  private final List<String> removedNodes = new CopyOnWriteArrayList<>();
  private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
    new ZetaThreadFactory("zeta-test-links-sched")
  );
  private final ExecutorService callExecutor = Executors.newFixedThreadPool(
    2,
    new ZetaThreadFactory("zeta-test-links-call")
  );
  private GrpcAppLinks links;

  @AfterEach
  void tearDown() {
    if (links != null) {
      links.close();
    }
    for (ManagedChannel channel : channels) {
      channel.shutdownNow();
      awaitChannel(channel);
    }
    servers.forEach(GrpcWorkerServer::close);
    scheduler.shutdownNow();
    callExecutor.shutdownNow();
    awaitExecutor(scheduler);
    awaitExecutor(callExecutor);
  }

  @Test
  void newWorkerGetsStreamAndRemovedWorkerLosesIt() {
    String firstName = InProcessServerBuilder.generateName();
    String secondName = InProcessServerBuilder.generateName();
    GrpcWorkerServer first = startServer(firstName, "zeta-worker-0");
    GrpcWorkerServer second = startServer(secondName, "zeta-worker-1");

    ScriptedDiscovery discovery = new ScriptedDiscovery();
    discovery.endpoints = List.of(endpoint(firstName, 1));
    links = createLinks(discovery, 0L, inProcessFactory(), scheduler, callExecutor);
    links.start();

    Await.until(() -> links.transport("zeta-worker-0") != null);
    assertThat(links.snapshot()).hasSize(1);

    discovery.endpoints = List.of(endpoint(firstName, 1), endpoint(secondName, 2));
    links.refresh();
    assertThat(links.snapshot()).hasSize(2);
    Await.until(() -> links.transport("zeta-worker-1") != null && links.transport("zeta-worker-1").isConnected());
    Await.until(() -> first.sessions().size() == 1 && second.sessions().size() == 1);

    discovery.endpoints = List.of(endpoint(secondName, 2));
    links.refresh();
    assertThat(links.transport("zeta-worker-0")).isNull();
    assertThat(links.transport("zeta-worker-1")).isNotNull();
    assertThat(links.snapshot()).hasSize(1);
    Await.until(() -> first.sessions().size() == 0);
    assertThat(removedNodes).containsExactly("zeta-worker-0");
  }

  @Test
  void emptyAnswerKeepsLiveStreamsAndStartIsIdempotent() {
    String name = InProcessServerBuilder.generateName();
    startServer(name, "zeta-worker-0");
    ScriptedDiscovery discovery = new ScriptedDiscovery();
    discovery.endpoints = List.of(endpoint(name, 1));
    links = createLinks(discovery, 0L, inProcessFactory(), scheduler, callExecutor);
    links.start();
    links.start();
    Await.until(() -> links.transport("zeta-worker-0") != null);

    discovery.endpoints = List.of();
    links.refresh();

    assertThat(links.transport("zeta-worker-0")).isNotNull();
    assertThat(links.snapshot()).hasSize(1);
    Await.until(() -> links.transport("zeta-worker-0").isConnected());
    assertThat(removedNodes).isEmpty();
  }

  @Test
  void endpointAddressChangeRebuildsStreamAndEvictsOldBinding() {
    String firstName = InProcessServerBuilder.generateName();
    String secondName = InProcessServerBuilder.generateName();
    GrpcWorkerServer first = startServer(firstName, "zeta-worker-0");
    GrpcWorkerServer second = startServer(secondName, "zeta-worker-0");

    ScriptedDiscovery discovery = new ScriptedDiscovery();
    discovery.endpoints = List.of(endpoint(firstName, 1));
    links = createLinks(discovery, 0L, inProcessFactory(), scheduler, callExecutor);
    links.start();
    Await.until(() -> first.sessions().size() == 1 && links.transport("zeta-worker-0") != null);
    GrpcTransport old = links.transport("zeta-worker-0");

    discovery.endpoints = List.of(endpoint(secondName, 2));
    links.refresh();
    Await.until(() -> first.sessions().size() == 0 && second.sessions().size() == 1);
    Await.until(() -> {
      GrpcTransport replacement = links.transport("zeta-worker-0");
      return replacement != null && replacement != old && replacement.isConnected();
    });
    assertThat(removedNodes).containsExactly("zeta-worker-0");
  }

  @Test
  void failedConnectDropsAlignmentMarkerAndStartFailureClosesOpenedLinks() {
    String firstName = InProcessServerBuilder.generateName();
    String secondName = InProcessServerBuilder.generateName();
    GrpcWorkerServer first = startServer(firstName, "w-0");
    startServer(secondName, "w-0");

    AtomicInteger attempts = new AtomicInteger();
    BiFunction<WorkerEndpoint, Consumer<WireFrame>, GrpcTransport> base = inProcessFactory();
    BiFunction<WorkerEndpoint, Consumer<WireFrame>, GrpcTransport> flaky = (ep, dl) -> {
      if (attempts.incrementAndGet() == 2) {
        throw new IllegalStateException("connect boom");
      }
      return base.apply(ep, dl);
    };

    ScriptedDiscovery discovery = new ScriptedDiscovery();
    discovery.endpoints = List.of(endpoint(firstName, 1));
    links = createLinks(discovery, 0L, flaky, scheduler, callExecutor);
    links.start();
    Await.until(() -> first.sessions().size() == 1 && links.transport("w-0") != null);

    // Replacing the endpoint fails on attempt 2, so reverting to firstName must reconnect instead of skipping.
    discovery.endpoints = List.of(endpoint(secondName, 2));
    assertThatThrownBy(links::refresh).isInstanceOf(IllegalStateException.class);
    assertThat(links.transport("w-0")).isNull();

    discovery.endpoints = List.of(endpoint(firstName, 1));
    links.refresh();
    Await.until(() -> links.transport("w-0") != null);
    Await.until(() -> links.transport("w-0").isConnected());

    // Start failure on second endpoint closes already opened first endpoint and propagates.
    AtomicInteger startAttempts = new AtomicInteger();
    GrpcAppLinks failingStart = createLinks(
      () -> List.of(endpoint(firstName, 1), endpoint(secondName, 2)),
      0L,
      (ep, dl) -> {
        if (startAttempts.incrementAndGet() == 2) {
          throw new IllegalStateException("second failed");
        }
        return base.apply(ep, dl);
      },
      scheduler,
      callExecutor
    );
    assertThatThrownBy(failingStart::start).isInstanceOf(IllegalStateException.class);
    assertThat(failingStart.snapshot()).isEmpty();
  }

  @Test
  void callerOwnedExecutorsSurviveCloseAndColdStartBacksOff() {
    ManualScheduledExecutor manual = new ManualScheduledExecutor();
    ScriptedDiscovery discovery = new ScriptedDiscovery();
    String name = InProcessServerBuilder.generateName();
    startServer(name, "zeta-worker-0");

    links = createLinks(discovery, 10_000L, inProcessFactory(), manual, callExecutor);
    links.start();
    assertThat(manual.recordedDelaysMillis()).containsExactly(1_000L);

    manual.runNext();
    manual.runNext();
    manual.runNext();
    manual.runNext();
    assertThat(manual.recordedDelaysMillis()).containsExactly(1_000L, 2_000L, 4_000L, 8_000L, 10_000L);

    discovery.endpoints = List.of(endpoint(name, 1));
    manual.runNext();
    assertThat(manual.recordedDelaysMillis().get(manual.recordedDelaysMillis().size() - 1)).isEqualTo(10_000L);
    Await.until(() -> links.transport("zeta-worker-0") != null);
    Await.until(() -> links.transport("zeta-worker-0").isConnected());

    links.close();
    assertThat(manual.isShutdown()).isFalse();
    assertThat(callExecutor.isShutdown()).isFalse();
    assertThat(scheduler.isShutdown()).isFalse();
  }

  @Test
  void closeBeforeStartIsNoOpAndRemovalCallbackFailureDoesNotAbortRefresh() {
    ScriptedDiscovery discovery = new ScriptedDiscovery();
    GrpcAppLinks unopened = createLinks(discovery, 0L, inProcessFactory(), scheduler, callExecutor);
    unopened.close();
    unopened.start();
    assertThat(unopened.snapshot()).isEmpty();

    String firstName = InProcessServerBuilder.generateName();
    String secondName = InProcessServerBuilder.generateName();
    startServer(firstName, "w-0");
    startServer(secondName, "w-1");
    discovery.endpoints = List.of(endpoint(firstName, 1));
    links = GrpcAppLinks.create(
      "app-1",
      ZetaAppProperties.DEFAULT_GROUP,
      NodeIdentity.resolve("instance-1", 1),
      discovery,
      () -> PrefixSubscription.WILDCARD,
      frame -> {},
      tuning(),
      0L,
      nodeId -> {
        throw new IllegalStateException("health callback boom");
      },
      inProcessFactory(),
      scheduler,
      callExecutor
    );
    links.start();
    Await.until(() -> links.transport("w-0") != null);

    discovery.endpoints = List.of(endpoint(secondName, 2));
    links.refresh();
    assertThat(links.transport("w-0")).isNull();
    Await.until(() -> links.transport("w-1") != null);
  }

  @Test
  void workerRestartWithNewNodeIdRebindsConnectionAndEvictsOldNode() {
    String serverName = InProcessServerBuilder.generateName();
    GrpcWorkerServer first = startServer(serverName, "w-old");
    ScriptedDiscovery discovery = new ScriptedDiscovery();
    discovery.endpoints = List.of(endpoint(serverName, 1));
    links = createLinks(discovery, 0L, inProcessFactory(), scheduler, callExecutor);
    links.start();
    Await.until(() -> links.transport("w-old") != null);
    GrpcTransport old = links.transport("w-old");

    first.close();
    servers.remove(first);
    startServer(serverName, "w-new");

    Await.until(() -> links.transport("w-new") != null);
    assertThat(links.transport("w-old")).isNull();
    assertThat(links.transport("w-new")).isSameAs(old);
    // notifyRemoved runs strictly outside refreshLock after byNodeId is updated.
    Await.until(() -> removedNodes.contains("w-old"));
    assertThat(removedNodes).containsExactly("w-old");
    assertThat(links.snapshot()).hasSize(1);
  }

  @Test
  void pushSubscriptionCoalescesBurstsAndClosesOnShutdown() {
    String firstName = InProcessServerBuilder.generateName();
    String secondName = InProcessServerBuilder.generateName();
    startServer(firstName, "w-0");
    startServer(secondName, "w-1");

    ManualScheduledExecutor manual = new ManualScheduledExecutor();
    PushDiscovery discovery = new PushDiscovery(List.of(endpoint(firstName, 1)));
    links = createLinks(discovery, 0L, inProcessFactory(), manual, callExecutor);
    links.start();
    assertThat(discovery.subscribed.get()).isEqualTo(1);
    assertThat(discovery.closed.get()).isZero();
    Await.until(() -> links.transport("w-0") != null);

    discovery.endpoints = List.of(endpoint(firstName, 1), endpoint(secondName, 2));
    discovery.fire();
    discovery.fire();
    discovery.fire();
    assertThat(manual.pendingCount()).isEqualTo(1);
    manual.runNext();
    Await.until(() -> links.transport("w-1") != null);

    links.close();
    assertThat(discovery.closed.get()).isEqualTo(1);
    discovery.fire();
    assertThat(manual.pendingCount()).isZero();
  }

  private GrpcAppLinks createLinks(
    WorkerDiscovery discovery,
    long refreshMillis,
    BiFunction<WorkerEndpoint, Consumer<WireFrame>, GrpcTransport> factory,
    ScheduledExecutorService sched,
    ExecutorService calls
  ) {
    return GrpcAppLinks.create(
      "app-1",
      ZetaAppProperties.DEFAULT_GROUP,
      NodeIdentity.resolve("instance-1", 1),
      discovery,
      () -> PrefixSubscription.WILDCARD,
      frame -> {},
      tuning(),
      refreshMillis,
      removedNodes::add,
      factory,
      sched,
      calls
    );
  }

  private BiFunction<WorkerEndpoint, Consumer<WireFrame>, GrpcTransport> inProcessFactory() {
    return (endpoint, downlink) -> {
      ManagedChannel channel = InProcessChannelBuilder.forName(endpoint.host())
        .executor(callExecutor)
        .maxInboundMessageSize(tuning().maxInboundMessageBytes())
        .intercept(
          MetadataUtils.newAttachHeadersInterceptor(
            TransportMethods.handshakeHeaders("app-1", ZetaAppProperties.DEFAULT_GROUP, "instance-1")
          )
        )
        .build();
      channels.add(channel);
      return GrpcTransport.forChannel(
        channel,
        downlink,
        PrefixSubscription.WILDCARD,
        scheduler,
        tuning().maxInboundMessageBytes()
      );
    };
  }

  private GrpcWorkerServer startServer(String serverName, String nodeId) {
    GrpcWorkerServer server = GrpcWorkerServerTestAccess.inProcess(serverName, tuning(), "app-1", callExecutor, null);
    WireFrame greeting = WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(0L, nodeId, 1L));
    server.onSessionOpened(ignored -> greeting, null);
    try {
      server.start();
    } catch (Exception e) {
      throw new IllegalStateException("Cannot start in-process server", e);
    }
    servers.add(server);
    return server;
  }

  private static WorkerEndpoint endpoint(String serverName, int syntheticPort) {
    return new WorkerEndpoint(serverName, syntheticPort);
  }

  private static TransportTuning tuning() {
    return new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 22_500L, 0L);
  }

  private static void awaitChannel(ManagedChannel channel) {
    try {
      channel.awaitTermination(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static void awaitExecutor(ExecutorService executor) {
    try {
      executor.awaitTermination(2, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static final class ScriptedDiscovery implements WorkerDiscovery {

    private volatile List<WorkerEndpoint> endpoints = List.of();

    @Override
    public List<WorkerEndpoint> resolve() {
      return endpoints;
    }
  }

  private static final class PushDiscovery implements WorkerDiscovery {

    private final AtomicInteger subscribed = new AtomicInteger();
    private final AtomicInteger closed = new AtomicInteger();
    private volatile List<WorkerEndpoint> endpoints;
    private volatile Runnable callback = () -> {};

    private PushDiscovery(List<WorkerEndpoint> initial) {
      this.endpoints = initial;
    }

    @Override
    public List<WorkerEndpoint> resolve() {
      return endpoints;
    }

    @Override
    public boolean isDynamic() {
      return false;
    }

    @Override
    public AutoCloseable subscribe(Runnable onChange) {
      subscribed.incrementAndGet();
      callback = onChange;
      return closed::incrementAndGet;
    }

    private void fire() {
      callback.run();
    }
  }
}
