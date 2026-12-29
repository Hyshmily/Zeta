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
package io.github.hyshmily.zeta.it.testkit;

import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.inprocess.InProcessServerBuilder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/** Declarative in-process full-stack harness wiring real {@link E2EWorker}s and {@link E2EApp}s. */
public final class ZetaE2ECluster implements AutoCloseable {

  public static final TransportTuning DEFAULT_TUNING = new TransportTuning(
    4 * 1024 * 1024,
    64,
    1024 * 1024,
    256 * 1024,
    30_000L,
    10_000L,
    true,
    22_500L,
    0L
  );

  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);

  private final AtomicReference<List<WorkerEndpoint>> discoveredEndpoints = new AtomicReference<>(List.of());
  private final List<E2EWorker> workers = new CopyOnWriteArrayList<>();
  private final List<E2EApp> apps = new CopyOnWriteArrayList<>();
  private final AtomicBoolean started = new AtomicBoolean();
  private final AtomicBoolean closed = new AtomicBoolean();
  private final ScheduledExecutorService reconnector;
  private final ExecutorService workerDrainExecutor;
  private final ExecutorService workerCallExecutor;
  private final ExecutorService appCallExecutor;
  private final String appName;

  private ZetaE2ECluster(Builder builder) {
    this.appName = builder.appName;
    int workerThreads = Math.max(2, Math.min(4, Math.max(1, builder.workerCount) * 2));
    int drainThreads = Math.max(1, Math.min(4, Math.max(1, builder.workerCount)));
    int appThreads = Math.max(2, Math.min(4, Math.max(1, builder.appCount)));
    this.reconnector = Executors.newSingleThreadScheduledExecutor(new ZetaThreadFactory("zeta-e2e-reconnector"));
    this.appCallExecutor = Executors.newFixedThreadPool(appThreads, new ZetaThreadFactory("zeta-e2e-grpc-app"));
    this.workerCallExecutor = Executors.newFixedThreadPool(
      workerThreads,
      new ZetaThreadFactory("zeta-e2e-grpc-worker")
    );
    this.workerDrainExecutor = Executors.newFixedThreadPool(drainThreads, new ZetaThreadFactory("zeta-e2e-grpc-drain"));

    List<WorkerEndpoint> endpoints = new ArrayList<>(builder.workerCount);
    for (int w = 0; w < builder.workerCount; w++) {
      String nodeId = "worker-" + w;
      String serverName = InProcessServerBuilder.generateName();
      E2EWorker.Spec spec = new E2EWorker.Spec(nodeId, serverName, builder.appName, w + 1L);
      builder.workerCustomizer.accept(w, spec);
      E2EWorker worker = new E2EWorker(spec, w + 1, workerCallExecutor, workerDrainExecutor);
      workers.add(worker);
      endpoints.add(worker.endpoint());
    }
    discoveredEndpoints.set(List.copyOf(endpoints));

    WorkerDiscovery discovery = discoveredEndpoints::get;
    for (int a = 0; a < builder.appCount; a++) {
      String instanceId = "app-" + a;
      E2EApp.Spec spec = new E2EApp.Spec(instanceId, builder.appName, a);
      spec.syncTargets(builder.syncTargets);
      spec.discoveryRefreshMs(builder.discoveryRefreshMs);
      builder.appCustomizer.accept(a, spec);
      apps.add(new E2EApp(spec, discovery, reconnector, appCallExecutor));
    }
  }

  /** Creates a new builder with default single-tenant settings. */
  public static Builder builder() {
    return new Builder();
  }

  /** Starts every configured Worker first and then starts every configured App; idempotent. */
  public ZetaE2ECluster start() {
    if (closed.get()) {
      throw new IllegalStateException("ZetaE2ECluster is closed");
    }
    if (!started.compareAndSet(false, true)) {
      return this;
    }
    try {
      for (E2EWorker worker : workers) {
        worker.start();
      }
      for (E2EApp app : apps) {
        app.start();
      }
      return this;
    } catch (Throwable e) {
      close();
      throw e;
    }
  }

  /** Adds and starts a new Worker dynamically without updating discovery until requested. */
  public E2EWorker startWorker(Consumer<E2EWorker.Spec> customizer) {
    int idx = workers.size();
    String nodeId = "worker-" + idx;
    String serverName = InProcessServerBuilder.generateName();
    E2EWorker.Spec spec = new E2EWorker.Spec(nodeId, serverName, appName, 1L);
    customizer.accept(spec);
    E2EWorker worker = new E2EWorker(spec, idx + 1, workerCallExecutor, workerDrainExecutor).start();
    workers.add(worker);
    return worker;
  }

  /** Adds and starts a new App dynamically wired to the cluster's shared discovery and executors. */
  public E2EApp startApp(String instanceId, int nodeId, Consumer<E2EApp.Spec> customizer) {
    E2EApp.Spec spec = new E2EApp.Spec(instanceId, appName, nodeId);
    customizer.accept(spec);
    E2EApp app = new E2EApp(spec, discoveredEndpoints::get, reconnector, appCallExecutor).start();
    apps.add(app);
    return app;
  }

  /** Starts a replacement Worker bound to the same node id and server name with a new epoch. */
  public E2EWorker startReplacementWorker(int workerIdx, long newEpoch, Consumer<E2EWorker.Spec> customizer) {
    E2EWorker previous = workers.get(workerIdx);
    E2EWorker.Spec spec = new E2EWorker.Spec(previous.nodeId(), previous.serverName(), previous.appName(), newEpoch);
    customizer.accept(spec);
    E2EWorker replacement = new E2EWorker(spec, workerIdx + 1, workerCallExecutor, workerDrainExecutor).start();
    workers.set(workerIdx, replacement);
    return replacement;
  }

  /** Replaces the discovery endpoint list observed by all cluster Apps. */
  public void publishEndpoints(List<WorkerEndpoint> endpoints) {
    discoveredEndpoints.set(List.copyOf(endpoints));
  }

  /** Waits until every live Worker holds a session for every App and every link reports connected. */
  public void awaitConnected() {
    awaitConnected(CONNECT_TIMEOUT);
  }

  /** Waits up to {@code timeout} for the full Worker-App mesh to connect. */
  public void awaitConnected(Duration timeout) {
    Await.until(this::isMeshConnected, timeout);
  }

  /** Waits until every App sees all Workers alive and reports a healthy cluster. */
  public void awaitAllHealthy() {
    awaitAllHealthy(CONNECT_TIMEOUT);
  }

  /** Waits up to {@code timeout} until every App sees every Worker alive. */
  public void awaitAllHealthy(Duration timeout) {
    Await.until(this::isAllHealthy, timeout);
  }

  public E2EWorker worker(int idx) {
    return workers.get(idx);
  }

  public E2EApp app(int idx) {
    return apps.get(idx);
  }

  public List<E2EWorker> workers() {
    return List.copyOf(workers);
  }

  public List<E2EApp> apps() {
    return List.copyOf(apps);
  }

  public String appName() {
    return appName;
  }

  public ScheduledExecutorService reconnector() {
    return reconnector;
  }

  public ExecutorService appCallExecutor() {
    return appCallExecutor;
  }

  /** Closes Apps first, then Workers, then shared bounded executors. Idempotent. */
  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    for (int i = apps.size() - 1; i >= 0; i--) {
      apps.get(i).close();
    }
    for (int i = workers.size() - 1; i >= 0; i--) {
      workers.get(i).close();
    }
    boolean interrupted = false;
    interrupted |= shutdownExecutor(reconnector);
    interrupted |= shutdownExecutor(appCallExecutor);
    interrupted |= shutdownExecutor(workerCallExecutor);
    interrupted |= shutdownExecutor(workerDrainExecutor);
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private boolean isMeshConnected() {
    for (E2EWorker worker : workers) {
      if (worker.server().sessions().size() != apps.size()) {
        return false;
      }
    }
    for (E2EApp app : apps) {
      for (E2EWorker worker : workers) {
        GrpcTransport transport = app.links().transport(worker.nodeId());
        if (transport == null || !transport.isConnected()) {
          return false;
        }
      }
    }
    return true;
  }

  private boolean isAllHealthy() {
    for (E2EApp app : apps) {
      if (!app.clusterHealth().isClusterHealthy() || app.clusterHealth().getAliveWorkerIds().size() != workers.size()) {
        return false;
      }
    }
    return true;
  }

  private static boolean shutdownExecutor(ExecutorService executor) {
    executor.shutdownNow();
    try {
      executor.awaitTermination(2L, TimeUnit.SECONDS);
      return false;
    } catch (InterruptedException e) {
      return true;
    }
  }

  /** Fluent builder for {@link ZetaE2ECluster}. */
  public static final class Builder {

    private BiConsumer<Integer, E2EWorker.Spec> workerCustomizer = (idx, spec) -> {};
    private BiConsumer<Integer, E2EApp.Spec> appCustomizer = (idx, spec) -> {};
    private long discoveryRefreshMs;
    private String appName = "zeta-e2e";
    private int syncTargets = 1;
    private int workerCount = 1;
    private int appCount = 1;

    private Builder() {}

    public Builder workers(int workerCount) {
      if (workerCount < 0) {
        throw new IllegalArgumentException("workerCount must be >= 0, got " + workerCount);
      }
      this.workerCount = workerCount;
      return this;
    }

    public Builder apps(int appCount) {
      if (appCount < 1) {
        throw new IllegalArgumentException("appCount must be >= 1, got " + appCount);
      }
      this.appCount = appCount;
      return this;
    }

    public Builder appName(String appName) {
      this.appName = Objects.requireNonNull(appName, "appName");
      return this;
    }

    public Builder syncTargets(int syncTargets) {
      if (syncTargets < 1) {
        throw new IllegalArgumentException("syncTargets must be >= 1, got " + syncTargets);
      }
      this.syncTargets = syncTargets;
      return this;
    }

    public Builder discoveryRefreshMs(long discoveryRefreshMs) {
      this.discoveryRefreshMs = discoveryRefreshMs;
      return this;
    }

    public Builder customizeWorker(BiConsumer<Integer, E2EWorker.Spec> customizer) {
      this.workerCustomizer = Objects.requireNonNull(customizer, "customizer");
      return this;
    }

    public Builder customizeApp(BiConsumer<Integer, E2EApp.Spec> customizer) {
      this.appCustomizer = Objects.requireNonNull(customizer, "customizer");
      return this;
    }

    public ZetaE2ECluster build() {
      return new ZetaE2ECluster(this);
    }

    public ZetaE2ECluster start() {
      return build().start();
    }
  }
}
