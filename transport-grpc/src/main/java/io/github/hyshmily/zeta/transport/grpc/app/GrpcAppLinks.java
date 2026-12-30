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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.ReloadableTls;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.ssl.SslBundles;

/**
 * The App's connections to every discovered Worker in its configured pool group, bound by each
 * connection's authoritative greeting heartbeat and updated when the active subscription widens.
 */
@Internal
@Slf4j
public final class GrpcAppLinks implements AutoCloseable {

  private static final long RETIRE_GRACE_SECONDS = GrpcTransport.SHUTDOWN_GRACE_SECONDS;
  private static final long COLD_START_MS = 1_000L;

  private final AtomicReference<@Nullable AutoCloseable> discoverySubscription = new AtomicReference<>();
  private final AtomicReference<@Nullable PrefixSubscription> widenedSubscription = new AtomicReference<>();
  private final BiFunction<WorkerEndpoint, Consumer<WireFrame>, GrpcTransport> transportFactory;
  private final ConcurrentMap<String, GrpcTransport> byNodeId = new ConcurrentHashMap<>();
  private final @Nullable Consumer<WorkerHeartbeatMessage> heartbeatConsumer;
  private final AtomicBoolean refreshQueued = new AtomicBoolean();
  private final ReentrantLock resolveLock = new ReentrantLock();
  private final ReentrantLock refreshLock = new ReentrantLock();
  private final AtomicBoolean started = new AtomicBoolean();
  private final AtomicBoolean closed = new AtomicBoolean();
  private final @Nullable Consumer<String> onNodeRemoved;
  private final ScheduledExecutorService scheduler;
  private final @Nullable ReloadableTls ownedTls;
  private final ExecutorService callExecutor;
  private final Consumer<WireFrame> downlink;
  private final WorkerDiscovery discovery;
  private final boolean ownsCallExecutor;
  private final boolean ownsScheduler;
  private final long refreshMillis;

  @GuardedBy("refreshLock")
  private final Set<GrpcTransport> retiring = new HashSet<>();

  @GuardedBy("refreshLock")
  private final Map<WorkerEndpoint, Link> connections = new HashMap<>();

  @GuardedBy("refreshLock")
  private final Map<WorkerEndpoint, String> boundNodeIds = new HashMap<>();

  @GuardedBy("refreshLock")
  private final Set<WorkerEndpoint> collisionWarned = new HashSet<>();

  @GuardedBy("refreshLock")
  private final Map<Link, String> pendingWorkerIds = new HashMap<>();

  @GuardedBy("refreshLock")
  private final Map<Link, List<BufferedFrame>> pendingFrames = new HashMap<>();

  private volatile GrpcTransport[] snapshot = new GrpcTransport[0];

  /**
   * Builds a production link container with dynamic auth tokens, optional TLS/mTLS, pool group
   * handshake metadata, and live subscription propagation.
   */
  static GrpcAppLinks create(
    String appName,
    String group,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    Supplier<PrefixSubscription> subscriptionSupplier,
    Consumer<WireFrame> downlink,
    Consumer<WorkerHeartbeatMessage> heartbeatConsumer,
    TransportTuning tuning,
    long refreshMillis,
    @Nullable Consumer<String> onNodeRemoved,
    Supplier<@Nullable String> authTokenSupplier,
    TransportProperties.@Nullable Tls tls,
    @Nullable SslBundles sslBundles
  ) {
    return new GrpcAppLinks(
      appName,
      group,
      identity,
      discovery,
      subscriptionSupplier,
      downlink,
      heartbeatConsumer,
      tuning,
      refreshMillis,
      onNodeRemoved,
      null,
      null,
      null,
      authTokenSupplier,
      tls,
      sslBundles
    );
  }

  /** Builds a link container with a custom transport factory and optional caller-owned executors. */
  static GrpcAppLinks create(
    String appName,
    String group,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    Supplier<PrefixSubscription> subscriptionSupplier,
    Consumer<WireFrame> downlink,
    TransportTuning tuning,
    long refreshMillis,
    @Nullable Consumer<String> onNodeRemoved,
    @Nullable BiFunction<WorkerEndpoint, Consumer<WireFrame>, GrpcTransport> transportFactory,
    @Nullable ScheduledExecutorService scheduler,
    @Nullable ExecutorService callExecutor
  ) {
    return new GrpcAppLinks(
      appName,
      group,
      identity,
      discovery,
      subscriptionSupplier,
      downlink,
      null,
      tuning,
      refreshMillis,
      onNodeRemoved,
      transportFactory,
      scheduler,
      callExecutor,
      () -> null,
      null,
      null
    );
  }

  private GrpcAppLinks(
    String appName,
    String group,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    Supplier<PrefixSubscription> subscriptionSupplier,
    Consumer<WireFrame> downlink,
    @Nullable Consumer<WorkerHeartbeatMessage> heartbeatConsumer,
    TransportTuning tuning,
    long refreshMillis,
    @Nullable Consumer<String> onNodeRemoved,
    @Nullable BiFunction<WorkerEndpoint, Consumer<WireFrame>, GrpcTransport> transportFactory,
    @Nullable ScheduledExecutorService scheduler,
    @Nullable ExecutorService callExecutor,
    Supplier<@Nullable String> authTokenSupplier,
    TransportProperties.@Nullable Tls tls,
    @Nullable SslBundles sslBundles
  ) {
    this.discovery = discovery;
    this.downlink = downlink;
    this.heartbeatConsumer = heartbeatConsumer;
    this.refreshMillis = refreshMillis;
    this.onNodeRemoved = onNodeRemoved;
    this.ownedTls =
      transportFactory == null && tls != null && tls.isEnabled() ? ReloadableTls.forClient(tls, sslBundles) : null;
    this.ownsScheduler = scheduler == null;
    this.ownsCallExecutor = callExecutor == null;
    ScheduledExecutorService resolvedScheduler = null;
    try {
      resolvedScheduler = scheduler != null ? scheduler : createScheduler(refreshMillis);
      this.scheduler = resolvedScheduler;
      this.callExecutor =
        callExecutor != null
          ? callExecutor
          : Executors.newFixedThreadPool(
              Math.max(2, Math.min(8, Runtime.getRuntime().availableProcessors())),
              new ZetaThreadFactory("zeta-grpc-app")
            );
    } catch (Throwable e) {
      if (this.ownsScheduler && resolvedScheduler != null) {
        resolvedScheduler.shutdownNow();
      }
      if (this.ownedTls != null) {
        this.ownedTls.close();
      }
      throw e;
    }
    String resolvedInstanceId = identity.instanceId();
    ReloadableTls sharedTls = this.ownedTls;
    ScheduledExecutorService linkScheduler = this.scheduler;
    ExecutorService linkCallExecutor = this.callExecutor;
    this.transportFactory =
      transportFactory != null
        ? transportFactory
        : (endpoint, listener) -> {
            PrefixSubscription supplied = subscriptionSupplier.get();
            PrefixSubscription widened = widenedSubscription.get();
            PrefixSubscription effective = widened == null ? supplied : supplied.union(widened);
            return GrpcTransport.connect(
              endpoint.host(),
              endpoint.port(),
              appName,
              group,
              resolvedInstanceId,
              effective,
              listener,
              tuning,
              linkScheduler,
              linkCallExecutor,
              authTokenSupplier,
              sharedTls
            );
          };
  }

  private static ScheduledExecutorService createScheduler(long refreshMillis) {
    ScheduledThreadPoolExecutor scheduled = new ScheduledThreadPoolExecutor(
      refreshMillis > 0L ? 2 : 1,
      new ZetaThreadFactory("zeta-transport-scheduler")
    );
    scheduled.setRemoveOnCancelPolicy(true);
    return scheduled;
  }

  /** Opens the initial streams and starts periodic discovery once. */
  public void start() {
    if (closed.get() || !started.compareAndSet(false, true)) {
      return;
    }
    try {
      if (ownedTls != null) {
        ownedTls.start();
      }
      refresh();
      AutoCloseable subscription = discovery.subscribe(this::triggerRefresh);
      if (closed.get() || !discoverySubscription.compareAndSet(null, subscription)) {
        closeQuietly(subscription);
        return;
      }
    } catch (IOException e) {
      close();
      throw new UncheckedIOException("Failed to start client TLS reload watcher", e);
    } catch (Throwable e) {
      close();
      throw e;
    }
    if (refreshMillis > 0L) {
      scheduleRefresh(byNodeId.isEmpty() ? Math.min(refreshMillis, COLD_START_MS) : refreshMillis);
    }
  }

  /** Durably widens every live and future Worker link's subscription. */
  public void updateSubscription(PrefixSubscription subscription) {
    Objects.requireNonNull(subscription, "subscription must not be null");
    PrefixSubscription merged;
    try {
      merged = Objects.requireNonNull(
        widenedSubscription.updateAndGet(existing -> existing == null ? subscription : existing.union(subscription))
      );
    } catch (IllegalArgumentException e) {
      log.warn("Ignored subscription widening: {}", e.getMessage());
      return;
    }
    for (GrpcTransport transport : snapshot) {
      transport.updateSubscription(merged);
    }
  }

  /** Returns the live connection bound to {@code nodeId}, or {@code null} when absent. */
  public @Nullable GrpcTransport transport(String nodeId) {
    return byNodeId.get(nodeId);
  }

  /** Returns the immutable array of live connections published on the last topology change. */
  public GrpcTransport[] snapshot() {
    return snapshot;
  }

  void refresh() {
    boolean added = false;
    List<String> removedNodes = null;
    List<GrpcTransport> retired = null;
    List<BufferedFrame> replayedFrames = null;
    List<GrpcTransport> addedTransports = null;
    resolveLock.lock();
    try {
      if (closed.get()) {
        return;
      }
      // Resolve before taking refreshLock so a slow lookup cannot delay close().
      List<WorkerEndpoint> resolved = discovery.resolve();
      if (resolved.isEmpty()) {
        log.debug("Worker discovery returned no endpoints; keeping {} live connection(s)", snapshot.length);
        return;
      }
      Set<WorkerEndpoint> wanted = new LinkedHashSet<>(CollectionSizing.capacity(resolved.size()));
      wanted.addAll(resolved);

      refreshLock.lock();
      try {
        if (closed.get() || (connections.size() == wanted.size() && connections.keySet().containsAll(wanted))) {
          return;
        }
        retired = new ArrayList<>();
        removedNodes = new ArrayList<>();
        replayedFrames = new ArrayList<>();
        try {
          for (Iterator<Map.Entry<WorkerEndpoint, Link>> it = connections.entrySet().iterator(); it.hasNext(); ) {
            Map.Entry<WorkerEndpoint, Link> entry = it.next();
            if (!wanted.contains(entry.getKey())) {
              it.remove();
              detach(entry.getKey(), entry.getValue(), retired, removedNodes);
            }
          }
          for (WorkerEndpoint endpoint : wanted) {
            if (connections.containsKey(endpoint)) {
              continue;
            }
            Link link = new Link(endpoint);
            connections.put(endpoint, link);
            GrpcTransport transport;
            try {
              transport = connect(endpoint, link);
            } catch (RuntimeException | Error e) {
              connections.remove(endpoint, link);
              link.state = LinkState.RETIRED;
              pendingWorkerIds.remove(link);
              pendingFrames.remove(link);
              collisionWarned.remove(endpoint);
              throw e;
            }
            link.transport = transport;
            String pendingWorkerId = pendingWorkerIds.remove(link);
            List<BufferedFrame> frames = pendingFrames.remove(link);
            if (
              pendingWorkerId != null && tryBindLocked(link, transport, pendingWorkerId, removedNodes) && frames != null
            ) {
              replayedFrames.addAll(frames);
            }
            if (addedTransports == null) {
              addedTransports = new ArrayList<>(2);
            }
            addedTransports.add(transport);
            added = true;
            log.info("Opened stream to Worker at {}:{}", endpoint.host(), endpoint.port());
          }
        } finally {
          if (!retired.isEmpty()) {
            retiring.addAll(retired);
          }
          if (added || !retired.isEmpty()) {
            publishSnapshot();
          }
        }
      } finally {
        refreshLock.unlock();
      }
    } finally {
      resolveLock.unlock();
      if (addedTransports != null) {
        // Re-read after publishSnapshot() so concurrent escalations cannot miss newly added links;
        // runs in finally so links opened before a later connect failure still get the widening.
        PrefixSubscription widened = widenedSubscription.get();
        if (widened != null) {
          for (GrpcTransport transport : addedTransports) {
            transport.updateSubscription(widened);
          }
        }
      }
      if (retired != null) {
        retire(retired);
      }
      if (removedNodes != null) {
        notifyRemoved(removedNodes);
      }
      if (replayedFrames != null) {
        replayFrames(replayedFrames);
      }
    }
  }

  private boolean bind(Link link, WireFrame frame, WorkerHeartbeatMessage heartbeat) {
    List<String> removedNodes = null;
    boolean accepted;
    String workerId = heartbeat.workerId();
    refreshLock.lock();
    try {
      if (closed.get() || link.state == LinkState.RETIRED || connections.get(link.endpoint) != link) {
        return false;
      }
      GrpcTransport transport = link.transport;
      if (transport == null) {
        if (byNodeId.get(workerId) != null) {
          rejectCollisionLocked(link, workerId);
          return false;
        }
        pendingWorkerIds.put(link, workerId);
        bufferPendingFrameLocked(link, new BufferedFrame(frame, heartbeat));
        return false;
      }
      if (boundNodeIds.get(link.endpoint) != null) {
        removedNodes = new ArrayList<>(1);
      }
      accepted = tryBindLocked(link, transport, workerId, removedNodes != null ? removedNodes : List.of());
    } finally {
      refreshLock.unlock();
    }
    if (removedNodes != null) {
      notifyRemoved(removedNodes);
    }
    return accepted;
  }

  @GuardedBy("refreshLock")
  private boolean tryBindLocked(Link link, GrpcTransport transport, String workerId, List<String> removedNodes) {
    if (closed.get() || link.state == LinkState.RETIRED || connections.get(link.endpoint) != link) {
      return false;
    }
    String previous = boundNodeIds.get(link.endpoint);
    if (workerId.equals(previous)) {
      link.boundWorkerId = workerId;
      link.state = LinkState.BOUND;
      collisionWarned.remove(link.endpoint);
      return true;
    }
    GrpcTransport existing = byNodeId.get(workerId);
    if (existing != null && existing != transport) {
      if (previous != null) {
        boundNodeIds.remove(link.endpoint);
        if (byNodeId.remove(previous, transport)) {
          removedNodes.add(previous);
        }
      }
      rejectCollisionLocked(link, workerId);
      return false;
    }
    if (previous != null && byNodeId.remove(previous, transport)) {
      removedNodes.add(previous);
    }
    byNodeId.put(workerId, transport);
    boundNodeIds.put(link.endpoint, workerId);
    collisionWarned.remove(link.endpoint);
    link.boundWorkerId = workerId;
    link.state = LinkState.BOUND;
    log.info("Bound Worker {} at {}:{}", workerId, link.endpoint.host(), link.endpoint.port());
    return true;
  }

  @GuardedBy("refreshLock")
  private void rejectCollisionLocked(Link link, String workerId) {
    link.boundWorkerId = null;
    link.state = LinkState.REJECTED;
    pendingWorkerIds.remove(link);
    pendingFrames.remove(link);
    if (collisionWarned.add(link.endpoint)) {
      log.warn(
        "Worker at {}:{} reported node id '{}' already bound to another connection; ignoring this connection",
        link.endpoint.host(),
        link.endpoint.port(),
        workerId
      );
    }
  }

  private void onFrame(Link link, WireFrame frame) {
    LinkState state = link.state;
    if (state == LinkState.RETIRED) {
      return;
    }
    byte tag = frame.tag();
    if (tag == WireFrame.TAG_BATCH) {
      try {
        WireCodec.decodeFrameBatch(frame, inner -> onFrame(link, inner));
      } catch (IllegalArgumentException e) {
        log.debug(
          "Dropped malformed TAG_BATCH frame from {}:{}: {}",
          link.endpoint.host(),
          link.endpoint.port(),
          e.getMessage()
        );
      }
      return;
    }
    if (tag == WireFrame.TAG_HEARTBEAT) {
      WorkerHeartbeatMessage heartbeat;
      try {
        heartbeat = WireCodec.decodeHeartbeat(frame);
      } catch (IllegalArgumentException e) {
        log.debug(
          "Dropped malformed TAG_HEARTBEAT frame from {}:{}: {}",
          link.endpoint.host(),
          link.endpoint.port(),
          e.getMessage()
        );
        return;
      }
      if (state == LinkState.BOUND && heartbeat.workerId().equals(link.boundWorkerId)) {
        deliverHeartbeat(frame, heartbeat);
        return;
      }
      if (!bind(link, frame, heartbeat)) {
        return;
      }
      deliverHeartbeat(frame, heartbeat);
      return;
    }
    if (state != LinkState.BOUND) {
      if (link.transport == null) {
        refreshLock.lock();
        try {
          if (
            !closed.get() &&
            link.state != LinkState.RETIRED &&
            link.state != LinkState.REJECTED &&
            pendingWorkerIds.containsKey(link)
          ) {
            bufferPendingFrameLocked(link, new BufferedFrame(frame, null));
          }
        } finally {
          refreshLock.unlock();
        }
      }
      return;
    }
    downlink.accept(frame);
  }

  private void deliverHeartbeat(WireFrame frame, WorkerHeartbeatMessage heartbeat) {
    if (heartbeatConsumer != null) {
      heartbeatConsumer.accept(heartbeat);
    } else {
      downlink.accept(frame);
    }
  }

  private void refreshLoop(long delayMs) {
    try {
      refresh();
    } catch (RuntimeException e) {
      log.warn("Worker discovery refresh failed; retrying", e);
    }
    if (closed.get()) {
      return;
    }
    long nextDelay = byNodeId.isEmpty() && delayMs < refreshMillis / 2L ? delayMs * 2L : refreshMillis;
    scheduleRefresh(nextDelay);
  }

  private void triggerRefresh() {
    if (closed.get() || !refreshQueued.compareAndSet(false, true)) {
      return;
    }
    try {
      scheduler.execute(() -> {
        refreshQueued.set(false);
        if (closed.get()) {
          return;
        }
        try {
          refresh();
        } catch (RuntimeException e) {
          log.warn("Push-triggered Worker discovery refresh failed", e);
        }
      });
    } catch (RejectedExecutionException e) {
      refreshQueued.set(false);
    }
  }

  private static void closeQuietly(@Nullable AutoCloseable subscription) {
    if (subscription == null) {
      return;
    }
    try {
      subscription.close();
    } catch (Exception e) {
      log.debug("Discovery subscription close failed", e);
    }
  }

  @SuppressWarnings("FutureReturnValueIgnored")
  private void scheduleRefresh(long delayMs) {
    try {
      scheduler.schedule(() -> refreshLoop(delayMs), delayMs, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      // Concurrent close shut the scheduler down.
    }
  }

  @GuardedBy("refreshLock")
  private void bufferPendingFrameLocked(Link link, BufferedFrame entry) {
    pendingFrames.computeIfAbsent(link, ignored -> new ArrayList<>(2)).add(entry);
  }

  @GuardedBy("refreshLock")
  private void detach(WorkerEndpoint endpoint, Link link, List<GrpcTransport> retired, List<String> removedNodes) {
    link.boundWorkerId = null;
    link.state = LinkState.RETIRED;
    pendingWorkerIds.remove(link);
    pendingFrames.remove(link);
    collisionWarned.remove(endpoint);
    GrpcTransport transport = link.transport;
    if (transport == null) {
      return;
    }
    String nodeId = boundNodeIds.remove(endpoint);
    if (nodeId != null) {
      if (byNodeId.remove(nodeId, transport)) {
        removedNodes.add(nodeId);
      }
      log.info("Closed stream to Worker {} at {}:{}", nodeId, endpoint.host(), endpoint.port());
    } else {
      log.info("Closed stream to unbound Worker at {}:{}", endpoint.host(), endpoint.port());
    }
    retired.add(transport);
  }

  @GuardedBy("refreshLock")
  private void publishSnapshot() {
    GrpcTransport[] live = new GrpcTransport[connections.size()];
    int count = 0;
    for (Link link : connections.values()) {
      GrpcTransport transport = link.transport;
      if (transport != null) {
        live[count++] = transport;
      }
    }
    snapshot = count == live.length ? live : Arrays.copyOf(live, count);
  }

  private void notifyRemoved(List<String> removedNodes) {
    if (onNodeRemoved == null || removedNodes.isEmpty()) {
      return;
    }
    for (String nodeId : removedNodes) {
      try {
        onNodeRemoved.accept(nodeId);
      } catch (RuntimeException e) {
        log.warn("Node-removal callback failed for Worker {}", nodeId, e);
      }
    }
  }

  private void replayFrames(List<BufferedFrame> frames) {
    for (BufferedFrame entry : frames) {
      try {
        if (entry.heartbeat != null) {
          deliverHeartbeat(entry.frame, entry.heartbeat);
        } else {
          downlink.accept(entry.frame);
        }
      } catch (RuntimeException e) {
        log.warn("Downlink listener failed for replayed frame tag {}", entry.frame.tag(), e);
      }
    }
  }

  private GrpcTransport connect(WorkerEndpoint endpoint, Link link) {
    return transportFactory.apply(endpoint, frame -> onFrame(link, frame));
  }

  @SuppressWarnings("FutureReturnValueIgnored")
  private void retire(List<GrpcTransport> retired) {
    if (retired.isEmpty()) {
      return;
    }
    retired.forEach(GrpcTransport::beginClose);
    try {
      scheduler.schedule(() -> forceCloseRetired(retired), RETIRE_GRACE_SECONDS, TimeUnit.SECONDS);
    } catch (RejectedExecutionException e) {
      if (!closed.get()) {
        forceCloseRetired(retired);
      }
    }
  }

  private void forceCloseRetired(List<GrpcTransport> retired) {
    retired.forEach(GrpcTransport::forceClose);
    refreshLock.lock();
    try {
      retired.forEach(retiring::remove);
    } finally {
      refreshLock.unlock();
    }
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    closeQuietly(discoverySubscription.getAndSet(null));
    if (ownsScheduler) {
      scheduler.shutdownNow();
    }

    List<GrpcTransport> toClose;
    refreshLock.lock();
    try {
      toClose = new ArrayList<>();
      for (Link link : connections.values()) {
        link.boundWorkerId = null;
        link.state = LinkState.RETIRED;
        GrpcTransport transport = link.transport;
        if (transport != null) {
          toClose.add(transport);
        }
      }
      toClose.addAll(retiring);
      pendingWorkerIds.clear();
      pendingFrames.clear();
      connections.clear();
      boundNodeIds.clear();
      collisionWarned.clear();
      byNodeId.clear();
      retiring.clear();
      snapshot = new GrpcTransport[0];
    } finally {
      refreshLock.unlock();
    }

    toClose.forEach(GrpcTransport::beginClose);

    boolean interrupted = false;
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RETIRE_GRACE_SECONDS);
    try {
      for (GrpcTransport transport : toClose) {
        interrupted |= transport.awaitClose(deadline);
      }
      if (ownsCallExecutor) {
        callExecutor.shutdown();
        try {
          if (!callExecutor.awaitTermination(2L, TimeUnit.SECONDS)) {
            callExecutor.shutdownNow();
          }
        } catch (InterruptedException e) {
          callExecutor.shutdownNow();
          interrupted = true;
        }
      }
    } finally {
      if (ownedTls != null) {
        ownedTls.close();
      }
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private record BufferedFrame(WireFrame frame, @Nullable WorkerHeartbeatMessage heartbeat) {}

  private enum LinkState {
    UNBOUND,
    BOUND,
    REJECTED,
    RETIRED,
  }

  private static final class Link {

    private final WorkerEndpoint endpoint;
    private volatile @Nullable GrpcTransport transport;
    private volatile @Nullable String boundWorkerId;
    private volatile LinkState state = LinkState.UNBOUND;

    private Link(WorkerEndpoint endpoint) {
      this.endpoint = endpoint;
    }
  }
}
