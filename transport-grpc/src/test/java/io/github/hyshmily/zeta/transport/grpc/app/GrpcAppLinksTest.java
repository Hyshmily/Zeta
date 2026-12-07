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

import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.util.NodeIdentity;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the diff the discovery loop performs, against real loopback streams: a new Worker gets a
 * stream, a removed Worker loses it promptly and its health record is dropped, and a transient empty
 * answer keeps every live stream untouched.
 */
class GrpcAppLinksTest {

  private final List<GrpcWorkerServer> servers = new CopyOnWriteArrayList<>();
  private final List<String> removedNodes = new CopyOnWriteArrayList<>();
  private GrpcAppLinks links;

  @AfterEach
  void tearDown() {
    if (links != null) {
      links.close();
    }
    servers.forEach(GrpcWorkerServer::close);
  }

  @Test
  void aNewWorkerGetsAStreamAndARemovedWorkerLosesIt() {
    GrpcWorkerServer first = start();
    GrpcWorkerServer second = start();

    ScriptedDiscovery discovery = new ScriptedDiscovery();
    discovery.endpoints = List.of(endpoint(first, "zeta-worker-0"));
    links = links(discovery);
    assertThat(links.transport("zeta-worker-0")).isNotNull();
    assertThat(links.snapshot()).hasSize(1);

    // Scale out: the second Worker appears in the discovery.
    discovery.endpoints = List.of(endpoint(first, "zeta-worker-0"), endpoint(second, "zeta-worker-1"));
    links.refresh();
    assertThat(links.transport("zeta-worker-0")).isNotNull();
    assertThat(links.transport("zeta-worker-1")).isNotNull();
    assertThat(links.snapshot()).hasSize(2);
    await(() -> links.transport("zeta-worker-1").isConnected());
    await(() -> first.sessions().size() == 1);
    await(() -> second.sessions().size() == 1);

    // Scale in: the first Worker disappears from the discovery.
    discovery.endpoints = List.of(endpoint(second, "zeta-worker-1"));
    links.refresh();
    assertThat(links.transport("zeta-worker-0")).isNull();
    assertThat(links.transport("zeta-worker-1")).isNotNull();
    assertThat(links.snapshot()).hasSize(1);
    // The closed stream deregisters its session on the Worker side.
    await(() -> first.sessions().size() == 0);
    assertThat(removedNodes).containsExactly("zeta-worker-0");
  }

  @Test
  void anEmptyAnswerKeepsTheLiveStreams() {
    GrpcWorkerServer server = start();
    ScriptedDiscovery discovery = new ScriptedDiscovery();
    discovery.endpoints = List.of(endpoint(server, "zeta-worker-0"));
    links = links(discovery);

    discovery.endpoints = List.of();
    links.refresh();

    assertThat(links.transport("zeta-worker-0")).isNotNull();
    assertThat(links.snapshot()).hasSize(1);
    await(() -> links.transport("zeta-worker-0").isConnected());
    assertThat(removedNodes).isEmpty();
  }

  private GrpcAppLinks links(ScriptedDiscovery discovery) {
    GrpcAppLinks created = GrpcAppLinks.create(
      "app-1",
      identity(),
      discovery,
      frame -> {},
      tuning(),
      0L,
      removedNodes::add
    );
    created.start();
    return created;
  }

  private GrpcWorkerServer start() {
    GrpcWorkerServer server = new GrpcWorkerServer(0, tuning(), "app-1");
    try {
      server.start();
    } catch (Exception e) {
      throw new IllegalStateException("Cannot start the test server", e);
    }
    servers.add(server);
    return server;
  }

  private static TransportTuning tuning() {
    return new TransportTuning(1 << 20, 64, 1 << 20, 256 * 1024, 30_000L, 10_000L, true, 22_500L);
  }

  private static WorkerEndpoint endpoint(GrpcWorkerServer server, String nodeId) {
    return new WorkerEndpoint(nodeId, "127.0.0.1", server.port());
  }

  private static NodeIdentity identity() {
    return NodeIdentity.resolve("instance-1", 1);
  }

  private static void await(BooleanSupplier condition) {
    long deadline = System.nanoTime() + 5_000_000_000L;
    while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
      try {
        Thread.sleep(20);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  @FunctionalInterface
  private interface BooleanSupplier {
    boolean getAsBoolean();
  }

  /** A discovery whose answer the test rewrites between refreshes. */
  private static final class ScriptedDiscovery implements WorkerDiscovery {

    private volatile List<WorkerEndpoint> endpoints = List.of();

    @Override
    public List<WorkerEndpoint> resolve() {
      return endpoints;
    }
  }
}
