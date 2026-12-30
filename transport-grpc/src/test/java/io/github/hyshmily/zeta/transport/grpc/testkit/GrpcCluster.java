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
package io.github.hyshmily.zeta.transport.grpc.testkit;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.sync.Await;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcAppLinks;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcReportSink;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcSyncSink;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import io.github.hyshmily.zeta.transport.grpc.app.TransportTestAccess;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServerTestAccess;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.MetadataUtils;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/** In-process mesh of {@link GrpcWorkerServer} endpoints and {@link GrpcAppLinks} clients. */
public final class GrpcCluster implements AutoCloseable {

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

  private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(3);
  private static final Duration EXECUTOR_TIMEOUT = Duration.ofSeconds(2);
  private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(5);

  private final List<GrpcTransport> openedTransports = new CopyOnWriteArrayList<>();
  private final List<ManagedChannel> channels = new CopyOnWriteArrayList<>();
  private final AtomicBoolean started = new AtomicBoolean();
  private final AtomicBoolean closed = new AtomicBoolean();
  private final List<BlockingQueue<WireFrame>> appInboxes;
  private final ScheduledExecutorService reconnector;
  private final ExecutorService workerDrainExecutor;
  private final ExecutorService workerCallExecutor;
  private final ExecutorService appCallExecutor;
  private final ManagedChannel[][] channelMatrix;
  private final List<GrpcWorkerServer> workers;
  private final List<WorkerEndpoint> endpoints;
  private final List<GrpcReportSink> reportSinks;
  private final List<GrpcAppLinks> appLinks;
  private final List<GrpcSyncSink> syncSinks;
  private final List<NodeIdentity> identities;
  private final List<String> appInstanceIds;
  private final List<String> workerNodeIds;
  private final List<String> serverNames;
  private final TransportTuning tuning;
  private final String tenant;
  private final int syncTargets;
  private final int workerCount;
  private final int appCount;

  private GrpcCluster(Builder builder) {
    this.workerCount = builder.workers;
    this.appCount = builder.apps;
    this.tenant = builder.tenant;
    this.syncTargets = builder.syncTargets;
    this.tuning = builder.tuning;

    this.workerNodeIds = resolveIds(workerCount, builder.workerNodeIdOverrides, "worker-", "worker nodeId");
    this.appInstanceIds = resolveIds(appCount, builder.appInstanceIdOverrides, "app-", "app instanceId");
    this.serverNames = new ArrayList<>(workerCount);
    this.endpoints = new ArrayList<>(workerCount);
    for (int w = 0; w < workerCount; w++) {
      String serverName = InProcessServerBuilder.generateName();
      serverNames.add(serverName);
      // WorkerEndpoint requires a port in [1, 65535]; the in-process factory dials serverName directly.
      endpoints.add(new WorkerEndpoint(serverName, w + 1));
    }

    this.reconnector = Executors.newSingleThreadScheduledExecutor(new ZetaThreadFactory("zeta-test-reconnector"));
    this.appCallExecutor = Executors.newFixedThreadPool(
      Math.max(2, Math.min(4, appCount)),
      new ZetaThreadFactory("zeta-test-grpc-app")
    );
    this.workerCallExecutor = Executors.newFixedThreadPool(
      Math.max(2, Math.min(4, workerCount * 2)),
      new ZetaThreadFactory("zeta-test-grpc-worker")
    );
    this.workerDrainExecutor = Executors.newFixedThreadPool(
      Math.max(1, Math.min(4, workerCount)),
      new ZetaThreadFactory("zeta-test-grpc-drain")
    );

    this.channelMatrix = new ManagedChannel[appCount][workerCount];

    this.workers = buildWorkers(builder);
    this.appInboxes = new ArrayList<>(appCount);
    this.identities = new ArrayList<>(appCount);
    this.appLinks = new ArrayList<>(appCount);
    this.reportSinks = new ArrayList<>(appCount);
    this.syncSinks = new ArrayList<>(appCount);
    buildApps(builder);
  }

  /** Creates a new cluster builder with default topology settings. */
  public static Builder builder() {
    return new Builder();
  }

  /** Creates an unstarted cluster matching {@code topology}. */
  public static GrpcCluster from(GrpcTopology topology) {
    Objects.requireNonNull(topology, "topology must not be null");
    return builder()
      .workers(topology.workers())
      .apps(topology.apps())
      .tenant(topology.tenant())
      .syncTargets(topology.syncTargets())
      .build();
  }

  /** Starts all Worker endpoints and then opens every App's links; idempotent. */
  public GrpcCluster start() {
    if (closed.get()) {
      throw new IllegalStateException("GrpcCluster is closed");
    }
    if (!started.compareAndSet(false, true)) {
      return this;
    }
    try {
      for (GrpcWorkerServer worker : workers) {
        worker.start();
      }
      for (GrpcAppLinks links : appLinks) {
        links.start();
      }
      return this;
    } catch (IOException e) {
      close();
      throw new UncheckedIOException("Failed to start in-process gRPC cluster", e);
    } catch (Throwable e) {
      close();
      throw e;
    }
  }

  /** Waits up to 5 seconds until every Worker sees all App sessions and every transport is connected. */
  public void awaitConnected() {
    awaitConnected(CONNECT_TIMEOUT);
  }

  /** Waits up to {@code timeout} until every Worker sees all App sessions and every transport is connected. */
  public void awaitConnected(Duration timeout) {
    Await.until(this::isMeshConnected, timeout);
  }

  public int workerCount() {
    return workerCount;
  }

  public int appCount() {
    return appCount;
  }

  public String tenant() {
    return tenant;
  }

  public int syncTargets() {
    return syncTargets;
  }

  public TransportTuning tuning() {
    return tuning;
  }

  public GrpcWorkerServer worker(int workerIdx) {
    return workers.get(workerIdx);
  }

  public String workerNodeId(int workerIdx) {
    return workerNodeIds.get(workerIdx);
  }

  public String serverName(int workerIdx) {
    return serverNames.get(workerIdx);
  }

  public WorkerEndpoint endpoint(int workerIdx) {
    return endpoints.get(workerIdx);
  }

  public List<WorkerEndpoint> endpoints() {
    return List.copyOf(endpoints);
  }

  public String appInstanceId(int appIdx) {
    return appInstanceIds.get(appIdx);
  }

  public NodeIdentity identity(int appIdx) {
    return identities.get(appIdx);
  }

  public GrpcAppLinks links(int appIdx) {
    return appLinks.get(appIdx);
  }

  public GrpcReportSink reportSink(int appIdx) {
    return reportSinks.get(appIdx);
  }

  public GrpcSyncSink syncSink(int appIdx) {
    return syncSinks.get(appIdx);
  }

  public @Nullable GrpcTransport transport(int appIdx, int workerIdx) {
    return appLinks.get(appIdx).transport(workerNodeIds.get(workerIdx));
  }

  public @Nullable ManagedChannel channel(int appIdx, int workerIdx) {
    return channelMatrix[appIdx][workerIdx];
  }

  public BlockingQueue<WireFrame> appInbox(int appIdx) {
    return appInboxes.get(appIdx);
  }

  /** Closes transports, channels, servers, fault interceptors, and cluster executors in fixed order. */
  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    boolean interrupted = false;

    for (GrpcAppLinks links : appLinks) {
      links.close();
    }
    for (GrpcTransport transport : openedTransports) {
      transport.close();
    }

    for (ManagedChannel channel : channels) {
      channel.shutdown();
    }
    long deadline = System.nanoTime() + SHUTDOWN_TIMEOUT.toNanos();
    for (ManagedChannel channel : channels) {
      interrupted |= awaitChannel(channel, deadline);
    }

    for (GrpcWorkerServer worker : workers) {
      worker.close();
    }

    interrupted |= shutdownExecutor(reconnector);
    interrupted |= shutdownExecutor(appCallExecutor);
    interrupted |= shutdownExecutor(workerCallExecutor);
    interrupted |= shutdownExecutor(workerDrainExecutor);

    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private boolean isMeshConnected() {
    for (GrpcWorkerServer worker : workers) {
      if (worker.sessions().size() != appCount) {
        return false;
      }
    }
    for (int a = 0; a < appCount; a++) {
      for (int w = 0; w < workerCount; w++) {
        GrpcTransport transport = transport(a, w);
        if (transport == null || !transport.isConnected()) {
          return false;
        }
      }
    }
    return true;
  }

  private List<GrpcWorkerServer> buildWorkers(Builder builder) {
    List<GrpcWorkerServer> built = new ArrayList<>(workerCount);
    for (int w = 0; w < workerCount; w++) {
      String serverName = serverNames.get(w);
      GrpcWorkerServer worker = GrpcWorkerServerTestAccess.inProcess(
        serverName,
        tuning,
        tenant,
        workerCallExecutor,
        workerDrainExecutor
      );
      for (Map.Entry<WireFrame.Tag, Consumer<WireFrame>> entry : builder.globalWorkerHandlers.entrySet()) {
        worker.on(entry.getKey(), (ignored, frame) -> entry.getValue().accept(frame));
      }
      for (Map.Entry<WireFrame.Tag, Consumer<WireFrame>> entry : builder.workerHandlers
        .getOrDefault(w, Map.of())
        .entrySet()) {
        worker.on(entry.getKey(), (ignored, frame) -> entry.getValue().accept(frame));
      }
      SessionHook hook = builder.workerSessionHooks.get(w);
      if (hook != null) {
        Consumer<FrameSender.Target> onOpened = hook.onOpened();
        worker.onSessionOpened(
          hook.greeting() == null ? null : ignored -> hook.greeting().get(),
          onOpened == null ? null : (ignored, target) -> onOpened.accept(target)
        );
      } else {
        WireFrame greeting = WireCodec.encodeHeartbeat(new WorkerHeartbeatMessage(0L, workerNodeIds.get(w), 1L));
        worker.onSessionOpened(ignored -> greeting, null);
      }
      built.add(worker);
    }
    return built;
  }

  private void buildApps(Builder builder) {
    Map<WorkerEndpoint, Integer> workerIndexByEndpoint = new HashMap<>();
    for (int w = 0; w < workerCount; w++) {
      workerIndexByEndpoint.put(endpoints.get(w), w);
    }
    List<WorkerEndpoint> snapshot = List.copyOf(endpoints);

    for (int a = 0; a < appCount; a++) {
      int appIdx = a;
      String instanceId = appInstanceIds.get(appIdx);
      BlockingQueue<WireFrame> inbox = new LinkedBlockingQueue<>();
      NodeIdentity identity = NodeIdentity.resolve(instanceId, appIdx & (int) NodeIdentity.MAX_NODE_ID);

      GrpcAppLinks links = TransportTestAccess.createLinks(
        tenant,
        identity,
        () -> snapshot,
        inbox::add,
        tuning,
        0L,
        null,
        (endpoint, downlink) -> {
          Integer workerIdx = Objects.requireNonNull(
            workerIndexByEndpoint.get(endpoint),
            () -> "Unknown Worker endpoint " + endpoint
          );
          ManagedChannel channel = createChannel(appIdx, workerIdx, endpoint.host(), instanceId, builder);
          GrpcTransport transport = TransportTestAccess.forChannel(
            channel,
            downlink,
            reconnector,
            tuning.maxInboundMessageBytes()
          );
          openedTransports.add(transport);
          return transport;
        },
        reconnector,
        appCallExecutor
      );

      appInboxes.add(inbox);
      identities.add(identity);
      appLinks.add(links);
      reportSinks.add(new GrpcReportSink(links::transport));
      syncSinks.add(new GrpcSyncSink(links::snapshot, syncTargets));
    }
  }

  private ManagedChannel createChannel(
    int appIdx,
    int workerIdx,
    String serverName,
    String instanceId,
    Builder builder
  ) {
    InProcessChannelBuilder channelBuilder = InProcessChannelBuilder.forName(serverName)
      .executor(appCallExecutor)
      .maxInboundMessageSize(tuning.maxInboundMessageBytes());
    List<ClientInterceptor> extras = builder.clientInterceptors.get(linkKey(appIdx, workerIdx));
    if (extras != null) {
      // Register extra interceptors before default metadata headers so they see and mutate those headers.
      for (ClientInterceptor extra : extras) {
        channelBuilder.intercept(extra);
      }
    }
    channelBuilder.intercept(
      MetadataUtils.newAttachHeadersInterceptor(
        TransportMethods.handshakeHeaders(tenant, ZetaAppProperties.DEFAULT_GROUP, instanceId)
      )
    );
    ManagedChannel channel = channelBuilder.build();
    channelMatrix[appIdx][workerIdx] = channel;
    channels.add(channel);
    return channel;
  }

  private static List<String> resolveIds(int count, Map<Integer, String> overrides, String prefix, String role) {
    for (Integer index : overrides.keySet()) {
      if (index < 0 || index >= count) {
        throw new IllegalArgumentException(role + " index out of bounds: " + index + " (count=" + count + ")");
      }
    }
    List<String> resolved = new ArrayList<>(count);
    Set<String> seen = new HashSet<>();
    for (int i = 0; i < count; i++) {
      String id = overrides.getOrDefault(i, prefix + i);
      if (id.isBlank()) {
        throw new IllegalArgumentException(role + " must not be blank");
      }
      if (!seen.add(id)) {
        throw new IllegalArgumentException("Duplicate " + role + ": " + id);
      }
      resolved.add(id);
    }
    return resolved;
  }

  private static boolean awaitChannel(ManagedChannel channel, long deadlineNanos) {
    if (channel.isTerminated()) {
      return false;
    }
    long remaining = deadlineNanos - System.nanoTime();
    try {
      if (remaining <= 0L || !channel.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
        channel.shutdownNow();
        channel.awaitTermination(EXECUTOR_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
      }
      return false;
    } catch (InterruptedException e) {
      channel.shutdownNow();
      return true;
    }
  }

  private static boolean shutdownExecutor(ExecutorService executor) {
    executor.shutdownNow();
    try {
      executor.awaitTermination(EXECUTOR_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS);
      return false;
    } catch (InterruptedException e) {
      return true;
    }
  }

  private static long linkKey(int appIdx, int workerIdx) {
    return ((long) appIdx << 32) | (workerIdx & 0xFFFF_FFFFL);
  }

  private record SessionHook(@Nullable Supplier<WireFrame> greeting, @Nullable Consumer<FrameSender.Target> onOpened) {}

  /** Programmatic builder for configuring and launching an in-process {@link GrpcCluster}. */
  public static final class Builder {

    private final Map<WireFrame.Tag, Consumer<WireFrame>> globalWorkerHandlers = new EnumMap<>(WireFrame.Tag.class);
    private final Map<Integer, Map<WireFrame.Tag, Consumer<WireFrame>>> workerHandlers = new HashMap<>();
    private final Map<Long, List<ClientInterceptor>> clientInterceptors = new HashMap<>();
    private final Map<Integer, String> appInstanceIdOverrides = new HashMap<>();
    private final Map<Integer, String> workerNodeIdOverrides = new HashMap<>();
    private final Map<Integer, SessionHook> workerSessionHooks = new HashMap<>();

    private TransportTuning tuning = DEFAULT_TUNING;
    private String tenant = "order";
    private int syncTargets = 1;
    private int workers = 1;
    private int apps = 1;

    private Builder() {}

    public Builder workers(int workers) {
      if (workers < 1) {
        throw new IllegalArgumentException("workers must be >= 1, got " + workers);
      }
      this.workers = workers;
      return this;
    }

    public Builder apps(int apps) {
      if (apps < 1) {
        throw new IllegalArgumentException("apps must be >= 1, got " + apps);
      }
      this.apps = apps;
      return this;
    }

    public Builder tenant(String tenant) {
      Objects.requireNonNull(tenant, "tenant must not be null");
      if (tenant.isBlank()) {
        throw new IllegalArgumentException("tenant must not be blank");
      }
      this.tenant = tenant;
      return this;
    }

    public Builder syncTargets(int syncTargets) {
      if (syncTargets < 1) {
        throw new IllegalArgumentException("syncTargets must be >= 1, got " + syncTargets);
      }
      this.syncTargets = syncTargets;
      return this;
    }

    public Builder tuning(TransportTuning tuning) {
      this.tuning = Objects.requireNonNull(tuning, "tuning must not be null");
      return this;
    }

    public Builder workerNodeId(int workerIdx, String nodeId) {
      workerNodeIdOverrides.put(workerIdx, Objects.requireNonNull(nodeId, "nodeId must not be null"));
      return this;
    }

    public Builder appInstanceId(int appIdx, String instanceId) {
      appInstanceIdOverrides.put(appIdx, Objects.requireNonNull(instanceId, "instanceId must not be null"));
      return this;
    }

    public Builder clientInterceptor(int appIdx, int workerIdx, ClientInterceptor interceptor) {
      clientInterceptors
        .computeIfAbsent(linkKey(appIdx, workerIdx), ignored -> new ArrayList<>())
        .add(Objects.requireNonNull(interceptor, "interceptor must not be null"));
      return this;
    }

    public Builder workerHandler(WireFrame.Tag tag, Consumer<WireFrame> handler) {
      globalWorkerHandlers.put(
        Objects.requireNonNull(tag, "tag must not be null"),
        Objects.requireNonNull(handler, "handler must not be null")
      );
      return this;
    }

    public Builder workerHandler(int workerIdx, WireFrame.Tag tag, Consumer<WireFrame> handler) {
      workerHandlers
        .computeIfAbsent(workerIdx, ignored -> new EnumMap<>(WireFrame.Tag.class))
        .put(
          Objects.requireNonNull(tag, "tag must not be null"),
          Objects.requireNonNull(handler, "handler must not be null")
        );
      return this;
    }

    public Builder workerSessionOpened(
      int workerIdx,
      @Nullable Supplier<WireFrame> greeting,
      @Nullable Consumer<FrameSender.Target> onOpened
    ) {
      workerSessionHooks.put(workerIdx, new SessionHook(greeting, onOpened));
      return this;
    }

    /** Builds an unstarted {@link GrpcCluster}. */
    public GrpcCluster build() {
      validateIndexKeys(workerSessionHooks.keySet(), workers, "worker");
      validateIndexKeys(workerHandlers.keySet(), workers, "worker");
      for (long key : clientInterceptors.keySet()) {
        int appIdx = (int) (key >>> 32);
        int workerIdx = (int) key;
        if (appIdx < 0 || appIdx >= apps || workerIdx < 0 || workerIdx >= workers) {
          throw new IllegalArgumentException(
            "clientInterceptor link index out of bounds: (" + appIdx + ", " + workerIdx + ")"
          );
        }
      }
      return new GrpcCluster(this);
    }

    /** Builds and starts a {@link GrpcCluster}. */
    public GrpcCluster start() {
      return build().start();
    }

    private static void validateIndexKeys(Set<Integer> indices, int count, String role) {
      for (Integer index : indices) {
        if (index < 0 || index >= count) {
          throw new IllegalArgumentException(role + " index out of bounds: " + index + " (count=" + count + ")");
        }
      }
    }
  }
}
