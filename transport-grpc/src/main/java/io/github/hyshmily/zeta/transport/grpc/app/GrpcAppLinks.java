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
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.*;
import java.util.concurrent.*;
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
 * The App's connections to every Worker, dialed by the discovered endpoint and addressed by the
 * node id the routing ring routes on.
 *
 * <p>A connection's node id is never configured: the Worker greets every new downlink session
 * with a heartbeat carrying its authoritative id, and the link binds that connection to the id
 * before the heartbeat reaches the health view. The routing map and the ring therefore learn a
 * Worker from the same frame, and a misconfigured id cannot silently route reports to a connection
 * nobody looks up. A connection that reports a new id replaces its old binding and evicts the old
 * id from health; a second connection claiming an id that is already bound is refused with one
 * WARN.
 *
 * <p>{@link #transport(String)} looks up a Worker in the live map, so a stream opened or closed by
 * a refresh is visible to the next send without any re-wiring. Discovery runs on a fixed cadence and
 * diffs by endpoint — a new endpoint gets a stream, a removed endpoint loses its stream promptly
 * instead of waiting for a heartbeat timeout, and a transient empty or failed resolution keeps every
 * live stream untouched. The sync sink instead reads {@link #snapshot()}, an immutable array
 * republished only when the connection set changed, because a rotation across a live view can visit
 * one Worker twice and skip another.
 *
 * <p><b>Connecting is a separate step from creating.</b> {@link #create} only builds the link
 * container; {@link #start()} opens the first streams. The App configuration creates the bean before
 * the cluster planes exist and starts it after every singleton is ready, so the downlink dispatcher
 * can cache its listeners before the first frame arrives. A restart may start the links only once;
 * closing a never-started link is a no-op over an empty map.
 *
 * <p><b>Closing a retired link never blocks the discovery thread.</b> {@link #refresh()} detaches
 * the old transport and hands it to {@link GrpcTransport#beginClose()}; a delayed task forces the
 * channel down after the grace period, so one slow shutdown cannot freeze another Worker's
 * reconnect timer on the shared scheduler.
 */
@Internal
@Slf4j
public final class GrpcAppLinks implements AutoCloseable {

  /** First retry delay while the topology is still empty; doubles up to the configured cadence. */
  private static final long COLD_START_MS = 1_000L;

  private static final long RETIRE_GRACE_SECONDS = GrpcTransport.SHUTDOWN_GRACE_SECONDS;

  private final AtomicReference<@Nullable AutoCloseable> discoverySubscription = new AtomicReference<>();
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

  /**
   * Transports already detached from the live links but not yet forced down, so {@link #close()}
   * can reclaim them: a retired channel that no refresh ever revisits must still be shut down with
   * the links. A retired transport is never re-registered, so this set and
   * {@link #connections} stay disjoint.
   */
  @GuardedBy("refreshLock")
  private final Set<GrpcTransport> retiring = new HashSet<>();

  /** Live connections keyed by the endpoint they were dialed at. */
  @GuardedBy("refreshLock")
  private final Map<WorkerEndpoint, Link> connections = new HashMap<>();

  /** Node id each live endpoint is currently bound to, learned from its greeting heartbeat. */
  @GuardedBy("refreshLock")
  private final Map<WorkerEndpoint, String> boundNodeIds = new HashMap<>();

  /** Endpoints that already logged a node-id collision, so a noisy heartbeat logs once. */
  @GuardedBy("refreshLock")
  private final Set<WorkerEndpoint> collisionWarned = new HashSet<>();

  /** Node ids from greetings delivered synchronously inside {@code connect()}, before transport publication. */
  @GuardedBy("refreshLock")
  private final Map<Link, String> pendingWorkerIds = new HashMap<>();

  /** Frames delivered synchronously inside {@code connect()} after an accepted early greeting. */
  @GuardedBy("refreshLock")
  private final Map<Link, List<WireFrame>> pendingFrames = new HashMap<>();

  /** The connections as of the last refresh that changed them; replaced, never mutated. */
  private volatile GrpcTransport[] snapshot = new GrpcTransport[0];

  /**
   * Builds a link container with dynamic auth token lookup, optional TLS/mTLS credentials, and a
   * pre-decoded heartbeat consumer so heartbeats are decoded once per frame.
   */
  static GrpcAppLinks create(
    String appName,
    NodeIdentity identity,
    WorkerDiscovery discovery,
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
      identity,
      discovery,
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

  /**
   * Builds a link container with a transport factory and caller-owned executors.
   *
   * @param appName          the tenant key sent in call metadata
   * @param identity         this instance's identity, sent in call metadata
   * @param discovery        where the Worker endpoints come from
   * @param downlink         receives every frame the Workers push
   * @param tuning           the resolved stream tuning, shared by every link
   * @param refreshMillis    the discovery cadence in milliseconds; {@code 0} resolves once
   * @param onNodeRemoved    invoked outside the refresh lock for each removed Worker id, or {@code null}
   * @param transportFactory creates one transport per endpoint, or {@code null} for {@link GrpcTransport#connect}
   * @param scheduler        caller-owned scheduler, or {@code null} to create and own one
   * @param callExecutor     caller-owned callback executor, or {@code null} to create and own one
   * @return a link container that has not connected yet
   */
  static GrpcAppLinks create(
    String appName,
    NodeIdentity identity,
    WorkerDiscovery discovery,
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
      identity,
      discovery,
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

  /** Operational collaborators are non-null; optional seams default to production implementations. */
  private GrpcAppLinks(
    String appName,
    NodeIdentity identity,
    WorkerDiscovery discovery,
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
        : (endpoint, listener) ->
            GrpcTransport.connect(
              endpoint.host(),
              endpoint.port(),
              appName,
              resolvedInstanceId,
              listener,
              tuning,
              linkScheduler,
              linkCallExecutor,
              authTokenSupplier,
              sharedTls
            );
  }

  private static ScheduledExecutorService createScheduler(long refreshMillis) {
    // Two threads when DNS discovery is enabled: a JNDI lookup can block for seconds, and a single
    // thread would freeze every Worker's reconnect timer for that long. A static list needs one.
    ScheduledThreadPoolExecutor scheduled = new ScheduledThreadPoolExecutor(
      refreshMillis > 0L ? 2 : 1,
      new ZetaThreadFactory("zeta-transport-scheduler")
    );
    scheduled.setRemoveOnCancelPolicy(true);
    return scheduled;
  }

  /**
   * Opens the first streams and starts the periodic discovery, once.
   *
   * <p>A refresh failure closes whatever was already opened and propagates: the links bean is part
   * of startup, so a broken discovery must fail the context instead of leaving half a topology
   * behind. A later call, and a call after {@link #close()}, is ignored.
   */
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
      // A Worker-less topology is a cold start, not a steady state: the first retry comes at the
      // cold-start cadence instead of a full refresh interval.
      scheduleRefresh(byNodeId.isEmpty() ? Math.min(refreshMillis, COLD_START_MS) : refreshMillis);
    }
  }

  /**
   * Returns the live connection bound to a Worker node id, or {@code null} when no stream currently
   * claims that id.
   *
   * @param nodeId the target Worker's node id
   * @return the live connection, or {@code null}
   */
  public @Nullable GrpcTransport transport(String nodeId) {
    return byNodeId.get(nodeId);
  }

  /**
   * Returns the connections as of the last refresh that changed them, for the sync sink's rotation.
   *
   * <p>The array is immutable and never {@code null}; a refresh publishes a replacement instead of
   * mutating it, so one rotation walks a fixed set of connections even while discovery adds or
   * removes another Worker.
   *
   * @return the current connections, empty before the first stream is opened
   */
  public GrpcTransport[] snapshot() {
    return snapshot;
  }

  /**
   * Re-reads the discovery and aligns the links to it.
   *
   * <p>The lookup runs before the lock: a resolver timeout must not delay {@link #close()}, which
   * takes the same lock to detach the live transports.
   *
   * <p>A retired transport is detached and registered for reclamation under the lock, and closed
   * outside it: even a graceful shutdown of one channel must not hold the lock that the next
   * discovery refresh and every send consult. {@code beginClose()} is non-blocking; a delayed task
   * forces the channel down if its streams do not finish within the grace period.
   */
  void refresh() {
    boolean added = false;
    List<String> removedNodes = new ArrayList<>();
    List<WireFrame> replayedFrames = new ArrayList<>();
    List<GrpcTransport> retired = new ArrayList<>();
    resolveLock.lock();
    try {
      if (closed.get()) {
        return;
      }
      // Resolve before taking refreshLock: a slow lookup must not delay close(), which acquires
      // refreshLock to detach live transports. resolveLock serializes refresh() diffs in order.
      List<WorkerEndpoint> resolved = discovery.resolve();
      if (resolved.isEmpty()) {
        // An empty answer is a transient outage, not a scale-down to zero: keep every live stream.
        log.debug("Worker discovery returned no endpoints; keeping {} live connection(s)", snapshot.length);
        return;
      }
      Set<WorkerEndpoint> wanted = new LinkedHashSet<>(CollectionSizing.capacity(resolved.size()));
      wanted.addAll(resolved);

      refreshLock.lock();
      try {
        try {
          if (closed.get()) {
            return;
          }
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
            // Published before connect so a greeting delivered during connect is matched to this
            // connection; a failed connect removes it again before the lock is released.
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
            List<WireFrame> frames = pendingFrames.remove(link);
            if (
              pendingWorkerId != null && tryBindLocked(link, transport, pendingWorkerId, removedNodes) && frames != null
            ) {
              replayedFrames.addAll(frames);
            }

            added = true;
            log.info("Opened stream to Worker at {}:{}", endpoint.host(), endpoint.port());
          }
        } finally {
          // Registered before the lock is released, so close() — which takes the same lock to detach
          // the live transports — either reclaims these or observes them here.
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
      // Closing, health eviction, and early-greeting replay belong outside both locks.
      retire(retired);
      notifyRemoved(removedNodes);
      replayFrames(replayedFrames);
    }
  }

  /**
   * Binds one connection to the node id its heartbeat reported, replacing the connection's previous
   * binding when the Worker restarted under a new id.
   *
   * <p>The eviction callback runs strictly outside {@link #refreshLock} so health listeners cannot
   * deadlock against discovery refreshes or {@link #close()}.
   *
   * @param link     the connection that delivered the heartbeat
   * @param frame    the greeting frame (buffered when delivered synchronously inside {@code connect()})
   * @param workerId the id the heartbeat self-reports
   * @return {@code true} when frames from this connection should be delivered now
   */
  private boolean bind(Link link, WireFrame frame, String workerId) {
    List<String> removedNodes = null;
    boolean accepted;
    refreshLock.lock();
    try {
      if (closed.get() || link.state == LinkState.RETIRED || connections.get(link.endpoint) != link) {
        return false;
      }
      GrpcTransport transport = link.transport;
      if (transport == null) {
        // Greeting delivered synchronously inside connect(): check collisions immediately and defer
        // registration and replay until connect() returns the transport.
        if (byNodeId.get(workerId) != null) {
          rejectCollisionLocked(link, workerId);
          return false;
        }
        pendingWorkerIds.put(link, workerId);
        bufferPendingFrameLocked(link, frame);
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

  /**
   * Unpacks {@link WireFrame#TAG_BATCH} bundles, binds the connection from a heartbeat with a single
   * decode, and forwards every accepted frame to the downlink dispatcher. All frames from
   * {@link LinkState#REJECTED} or {@link LinkState#RETIRED} links and non-heartbeat frames from
   * {@link LinkState#UNBOUND} links are dropped.
   */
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
      WorkerHeartbeatMessage heartbeat = WireCodec.decodeHeartbeat(frame);
      if (heartbeat == null) {
        return;
      }
      if (state == LinkState.BOUND && heartbeat.workerId().equals(link.boundWorkerId)) {
        deliverHeartbeat(frame, heartbeat);
        return;
      }
      if (!bind(link, frame, heartbeat.workerId())) {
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
            bufferPendingFrameLocked(link, frame);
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

  /**
   * Runs one discovery refresh and schedules the next.
   *
   * <p>While the topology is empty the delay doubles from {@link #COLD_START_MS} up to the configured
   * cadence: an App that starts before its first Worker pod exists reaches the cluster in seconds
   * instead of spending a whole refresh interval with no connection at all, and a resolver that
   * keeps returning nothing is asked more and more gently rather than every second.
   *
   * @param delayMs the delay this run was scheduled with
   */
  private void refreshLoop(long delayMs) {
    try {
      refresh();
    } catch (RuntimeException e) {
      log.warn("Worker discovery refresh failed; retrying", e);
    }
    if (closed.get()) {
      return;
    }
    long nextDelay = byNodeId.isEmpty()
      ? delayMs >= refreshMillis / 2L
        ? refreshMillis
        : delayMs * 2L
      : refreshMillis;
    scheduleRefresh(nextDelay);
  }

  /** Coalesces push notifications from discovery onto the transport scheduler. */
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

  /** The scheduled handle is intentionally dropped: close() shuts the scheduler down. */
  @SuppressWarnings("FutureReturnValueIgnored")
  private void scheduleRefresh(long delayMs) {
    try {
      scheduler.schedule(() -> refreshLoop(delayMs), delayMs, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      // A concurrent close shut the scheduler down; the maps and the executor are already gone.
    }
  }

  @GuardedBy("refreshLock")
  private void bufferPendingFrameLocked(Link link, WireFrame frame) {
    pendingFrames.computeIfAbsent(link, ignored -> new ArrayList<>(2)).add(frame);
  }

  /** Detaches one already-removed link under the refresh lock and records its bound node id for health eviction. */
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

  /** Replaces the published connection array; called under the refresh lock. */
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

  private void replayFrames(List<WireFrame> frames) {
    for (WireFrame frame : frames) {
      try {
        downlink.accept(frame);
      } catch (RuntimeException e) {
        log.warn("Downlink listener failed for replayed frame tag {}", frame.tag(), e);
      }
    }
  }

  private GrpcTransport connect(WorkerEndpoint endpoint, Link link) {
    return transportFactory.apply(endpoint, frame -> onFrame(link, frame));
  }

  /**
   * Detaches and closes transports already removed from the live map, without blocking the caller.
   * The delayed force-close handle is intentionally dropped: close() reclaims retired transports.
   *
   * @param retired transports already removed from the live map and registered for reclamation
   */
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

  /** Stops the scheduler and closes every connection under one shared grace period; idempotent. */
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
      // A transport retired by an earlier refresh is no longer in the live map; it is still this
      // container's channel and must be shut down here rather than left to its delayed task.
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
      // Restored only after every channel and the executor are down: setting it earlier makes the
      // remaining blocking waits throw immediately and leaves channels to the delayed force-close.
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Lifecycle state of one dialed connection. */
  private enum LinkState {
    /** Dialed, awaiting the first valid greeting heartbeat. */
    UNBOUND,
    /** Bound to a unique Worker node id in {@link #byNodeId}. */
    BOUND,
    /** Rejected because its greeting heartbeat collided with another live connection's node id. */
    REJECTED,
    /** Detached or closed; terminal and never cleared. */
    RETIRED,
  }

  /** One dialed connection; its node id is learned from the greeting heartbeat on that stream. */
  private static final class Link {

    private final WorkerEndpoint endpoint;

    /** Set once after connect() returns; read by callbacks on gRPC threads. */
    private volatile @Nullable GrpcTransport transport;

    /** Bound Worker id cached for lock-free steady-state heartbeat checks. */
    private volatile @Nullable String boundWorkerId;

    /**
     * Current lifecycle state. Transitions from {@link LinkState#UNBOUND} to {@link LinkState#BOUND}
     * or {@link LinkState#REJECTED} on a greeting heartbeat, and to {@link LinkState#RETIRED} on
     * detach or close (never cleared).
     */
    private volatile LinkState state = LinkState.UNBOUND;

    private Link(WorkerEndpoint endpoint) {
      this.endpoint = endpoint;
    }
  }
}
