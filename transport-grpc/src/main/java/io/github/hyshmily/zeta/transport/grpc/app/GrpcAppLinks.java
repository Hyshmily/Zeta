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
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.CollectionSizing;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;

/**
 * The App's connections to every Worker, addressed by the node id the routing ring routes on, and
 * kept in step with whatever the {@link WorkerDiscovery} currently reports.
 *
 * <p>{@link #byNodeId()} is the live map: the report sink looks a Worker up in it, so a stream
 * opened or closed by a refresh is visible to the next send without any re-wiring. Discovery runs on
 * a fixed cadence and diffs — a new Worker gets a stream, a removed Worker loses its stream promptly
 * instead of waiting for a heartbeat timeout, and a transient empty or failed resolution keeps every
 * live stream untouched. The sync sink instead reads {@link #snapshot()}, an immutable array
 * republished only when the map changed, because a rotation across a live view can visit one Worker
 * twice and skip another.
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

  private final ConcurrentMap<String, GrpcTransport> byNodeId = new ConcurrentHashMap<>();
  private final ReentrantLock refreshLock = new ReentrantLock();
  private final AtomicBoolean started = new AtomicBoolean();
  private final AtomicBoolean closed = new AtomicBoolean();
  private final ScheduledExecutorService scheduler;
  private final TransportMethods.Hello hello;
  private final Consumer<WireFrame> downlink;
  private final ExecutorService callExecutor;
  private final WorkerDiscovery discovery;
  private final TransportTuning tuning;
  private final long refreshMillis;

  /**
   * Transports already detached from {@link #byNodeId} but not yet forced down, so
   * {@link #close()} can reclaim them: a retired channel that no refresh ever revisits must still
   * be shut down with the links. A retired transport is never re-registered, so this set and
   * {@link #byNodeId} stay disjoint.
   */
  @GuardedBy("refreshLock")
  private final Set<GrpcTransport> retiring = new HashSet<>();

  @GuardedBy("refreshLock")
  private final Map<String, WorkerEndpoint> endpoints = new HashMap<>();

  /** The connections as of the last refresh that changed them; replaced, never mutated. */
  private volatile GrpcTransport[] snapshot = new GrpcTransport[0];

  /**
   * Opens the links and starts them immediately; {@link #start()} is idempotent.
   *
   * @param appName   the tenant key sent in every handshake
   * @param identity  this instance's identity, sent in every handshake
   * @param discovery where the Worker endpoints come from
   * @param downlink  receives every frame the Workers push
   * @param tuning    the resolved stream tuning, shared by every link
   * @return the live links
   */
  public static GrpcAppLinks open(
    String appName,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    Consumer<WireFrame> downlink,
    TransportTuning tuning
  ) {
    return open(appName, identity, discovery, downlink, tuning, 0L);
  }

  /**
   * Opens the links and starts the discovery loop on the given cadence.
   *
   * @param appName        the tenant key sent in every handshake
   * @param identity       this instance's identity, sent in every handshake
   * @param discovery      where the Worker endpoints come from
   * @param downlink       receives every frame the Workers push
   * @param tuning         the resolved stream tuning, shared by every link
   * @param refreshMillis the discovery cadence in milliseconds; {@code 0} resolves once and never
   *                      again
   * @return the live links
   */
  public static GrpcAppLinks open(
    String appName,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    Consumer<WireFrame> downlink,
    TransportTuning tuning,
    long refreshMillis
  ) {
    GrpcAppLinks links = create(appName, identity, discovery, downlink, tuning, refreshMillis);
    links.start();
    return links;
  }

  /**
   * Builds a link container without opening a single channel.
   *
   * @param appName        the tenant key sent in every handshake
   * @param identity       this instance's identity, sent in every handshake
   * @param discovery      where the Worker endpoints come from
   * @param downlink       receives every frame the Workers push
   * @param tuning         the resolved stream tuning, shared by every link
   * @param refreshMillis the discovery cadence in milliseconds; {@code 0} resolves once and never
   *                      again
   * @return a link container that has not connected yet
   */
  static GrpcAppLinks create(
    String appName,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    Consumer<WireFrame> downlink,
    TransportTuning tuning,
    long refreshMillis
  ) {
    return new GrpcAppLinks(appName, identity, discovery, downlink, tuning, refreshMillis);
  }

  /** Every argument is non-null by construction: the only caller resolves them from typed beans. */
  private GrpcAppLinks(
    String appName,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    Consumer<WireFrame> downlink,
    TransportTuning tuning,
    long refreshMillis
  ) {
    this.discovery = discovery;
    this.downlink = downlink;
    this.tuning = tuning;
    this.refreshMillis = refreshMillis;
    this.hello = new TransportMethods.Hello(appName, identity.instanceId());
    // Two threads when DNS discovery is enabled: a JNDI lookup can block for seconds, and a single
    // thread would freeze every Worker's reconnect timer for that long. A static list needs one.
    this.scheduler = Executors.newScheduledThreadPool(
      refreshMillis > 0L ? 2 : 1,
      new ZetaThreadFactory("zeta-transport-scheduler")
    );
    this.callExecutor = Executors.newFixedThreadPool(
      Math.max(2, Math.min(4, Runtime.getRuntime().availableProcessors())),
      new ZetaThreadFactory("zeta-grpc-app")
    );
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
      refresh();
    } catch (RuntimeException e) {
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
   * Returns the live connections keyed by node id. Iteration and lookups are weakly consistent:
   * a stream added by a later refresh is picked up by the next send, never by the one in flight.
   *
   * @return the live map, never {@code null}
   */
  public Map<String, GrpcTransport> byNodeId() {
    return byNodeId;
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
  public void refresh() {
    if (closed.get()) {
      return;
    }
    // Resolve before taking the lock: a JNDI SRV lookup blocks in the resolver for its initial
    // timeout plus retries, and this lock is what close() needs to detach the live transports. The
    // scheduled refresh is single-threaded, so only one diff is ever applied at a time.
    List<WorkerEndpoint> resolved = discovery.resolve();
    if (resolved.isEmpty()) {
      // An empty answer is a transient outage, not a scale-down to zero: keep every live stream.
      log.debug("Worker discovery returned no endpoints; keeping {} live stream(s)", byNodeId.size());
      return;
    }
    Map<String, WorkerEndpoint> wanted = new HashMap<>(CollectionSizing.capacity(resolved.size()));
    for (WorkerEndpoint endpoint : resolved) {
      wanted.putIfAbsent(endpoint.nodeId(), endpoint);
    }

    List<GrpcTransport> retired = new ArrayList<>();
    boolean added = false;
    refreshLock.lock();
    try {
      if (closed.get()) {
        return;
      }
      endpoints
        .keySet()
        .removeIf(nodeId -> {
          if (wanted.containsKey(nodeId)) {
            return false;
          }
          detachTransport(nodeId, retired);
          return true;
        });
      for (WorkerEndpoint endpoint : wanted.values()) {
        WorkerEndpoint current = endpoints.get(endpoint.nodeId());
        if (current != null && current.equals(endpoint)) {
          continue;
        }

        if (current != null) {
          // Drop the alignment marker with the transport it describes: a failed connect below must
          // leave the node looking unaligned, or a later refresh that returns the previous address
          // matches this stale entry, skips the reconnect and never rebuilds the stream.
          endpoints.remove(endpoint.nodeId());
          detachTransport(endpoint.nodeId(), retired);
        }
        // Connect before recording the endpoint: a transport that cannot even be built must be
        // retried on the next refresh instead of looking already aligned.
        GrpcTransport transport = connect(endpoint);
        endpoints.put(endpoint.nodeId(), endpoint);
        byNodeId.put(endpoint.nodeId(), transport);
        added = true;
        log.info("Opened stream to Worker {} at {}:{}", endpoint.nodeId(), endpoint.host(), endpoint.port());
      }
      if (!retired.isEmpty()) {
        // Registered before the lock is released, so close() — which takes the same lock to detach
        // the live transports — either reclaims these or observes them here.
        retiring.addAll(retired);
      }
      // Publish a new array only when this pass changed the map: a rotation must never observe a
      // half-applied diff, and a no-op refresh must not allocate.
      if (added || !retired.isEmpty()) {
        snapshot = byNodeId.values().toArray(GrpcTransport[]::new);
      }
    } finally {
      refreshLock.unlock();
    }
    // Even a failed connect in this pass must not leak a detached predecessor: closing belongs to
    // this call, not to the success path.
    retire(retired);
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
    scheduleRefresh(byNodeId.isEmpty() ? Math.min(refreshMillis, delayMs * 2) : refreshMillis);
  }

  private void scheduleRefresh(long delayMs) {
    try {
      scheduler.schedule(() -> refreshLoop(delayMs), delayMs, TimeUnit.MILLISECONDS);
    } catch (RejectedExecutionException e) {
      // A concurrent close shut the scheduler down; the maps and the executor are already gone.
    }
  }

  private void detachTransport(String nodeId, List<GrpcTransport> retired) {
    GrpcTransport old = byNodeId.remove(nodeId);
    if (old != null) {
      retired.add(old);
      log.info("Closed stream to Worker {}", nodeId);
    }
  }

  private GrpcTransport connect(WorkerEndpoint endpoint) {
    return GrpcTransport.connect(endpoint.host(), endpoint.port(), hello, downlink, tuning, scheduler, callExecutor);
  }

  /**
   * Detaches and closes transports already removed from the live map, without blocking the caller.
   *
   * @param retired transports already removed from the live map and registered for reclamation
   */
  private void retire(List<GrpcTransport> retired) {
    if (retired.isEmpty()) {
      return;
    }
    for (GrpcTransport transport : retired) {
      transport.beginClose();
    }
    try {
      scheduler.schedule(() -> forceCloseRetired(retired), RETIRE_GRACE_SECONDS, TimeUnit.SECONDS);
    } catch (RejectedExecutionException e) {
      forceCloseRetired(retired);
    }
  }

  private void forceCloseRetired(List<GrpcTransport> retired) {
    retired.forEach(GrpcTransport::forceClose);
    refreshLock.lock();
    try {
      retiring.removeAll(retired);
    } finally {
      refreshLock.unlock();
    }
  }

  /** Returns {@code true} when at least one Worker stream is up. */
  public boolean anyConnected() {
    for (GrpcTransport transport : snapshot) {
      if (transport.isConnected()) {
        return true;
      }
    }
    return false;
  }

  /** Stops the scheduler and closes every connection under one shared grace period; idempotent. */
  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    scheduler.shutdownNow();
    List<GrpcTransport> toClose;
    refreshLock.lock();
    try {
      toClose = new ArrayList<>(byNodeId.values());
      // A transport retired by an earlier refresh is no longer in the live map; it is still this
      // container's channel and must be shut down here rather than left to its delayed task.
      toClose.addAll(retiring);
      byNodeId.clear();
      retiring.clear();
      endpoints.clear();
      snapshot = new GrpcTransport[0];
    } finally {
      refreshLock.unlock();
    }

    for (GrpcTransport transport : toClose) {
      transport.beginClose();
    }

    boolean interrupted = false;
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RETIRE_GRACE_SECONDS);
    try {
      for (GrpcTransport transport : toClose) {
        interrupted |= transport.awaitClose(deadline);
      }

      callExecutor.shutdown();
      try {
        if (!callExecutor.awaitTermination(2L, TimeUnit.SECONDS)) {
          callExecutor.shutdownNow();
        }
      } catch (InterruptedException e) {
        callExecutor.shutdownNow();
        interrupted = true;
      }
    } finally {
      // Restored only after every channel and the executor are down: setting it earlier makes the
      // remaining blocking waits throw immediately and leaves channels to the delayed force-close.
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
