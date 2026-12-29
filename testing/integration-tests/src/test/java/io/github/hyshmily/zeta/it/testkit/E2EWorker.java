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

import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServerTestAccess;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.HotKeyRule;
import io.github.hyshmily.zeta.worker.detection.rule.MatchType;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.HotSnapshotPublisher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerHeartbeatProducer;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.lifecycle.WorkerLifecycle;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.grpc.inprocess.InProcessServerBuilder;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** In-process full Worker node wired with real detection, cooling, dispatch, and gRPC server planes. */
public final class E2EWorker implements AutoCloseable {

  public static final HotKeyRule DEFAULT_RULE = new HotKeyRule(
    "default",
    MatchType.REGEX,
    ".*",
    0,
    0,
    5L,
    1L,
    500L,
    100L,
    null
  );

  private final AtomicBoolean closed = new AtomicBoolean();
  private final WorkerHeartbeatProducer heartbeatProducer;
  private final HotSnapshotPublisher snapshotPublisher;
  private final SimpleMeterRegistry meterRegistry;
  private final WorkerDetectionMetrics metrics;
  private final SlidingWindowDetector detector;
  private final CoolingScheduler coolingScheduler;
  private final WorkerBroadcaster broadcaster;
  private final DecisionDispatcher dispatcher;
  private final DetectionPipeline pipeline;
  private final WorkerLifecycle lifecycle;
  private final WorkerIdentity identity;
  private final HotKeyRegistry registry;
  private final ReportConsumer consumer;
  private final WorkerEndpoint endpoint;
  private final GrpcWorkerServer server;
  private final ScheduledExecutorService heartbeatScheduler;
  private final CoolingWheels wheels;
  private final RuleResolver rules;
  private final String serverName;
  private final RuleSet ruleSet;
  private final String appName;

  E2EWorker(Spec spec, int syntheticPort, ExecutorService callExecutor, ExecutorService drainExecutor) {
    this.appName = spec.appName;
    this.ruleSet = spec.ruleSet;
    this.serverName = spec.serverName;
    this.identity = new WorkerIdentity(spec.nodeId, spec.epoch);
    this.endpoint = new WorkerEndpoint(spec.serverName, syntheticPort);
    this.meterRegistry = new SimpleMeterRegistry();
    this.metrics = new WorkerDetectionMetrics(meterRegistry);

    int admitThreshold =
      spec.maxTrackedKeys > 0L ? SlidingWindowDetector.admitThresholdFor(spec.ruleSet.minHotCount()) : 0;
    this.detector = new SlidingWindowDetector(spec.geometry, spec.maxTrackedKeys, admitThreshold);
    this.rules = new RuleResolver(spec.ruleSet, spec.maxActiveHotKeys, metrics);
    this.wheels = new CoolingWheels(spec.coolingThreads);
    this.registry = new HotKeyRegistry(
      spec.maxActiveHotKeys,
      metrics,
      new AtomicLong(0L),
      detector::windowSumAt,
      wheels
    );

    this.server = GrpcWorkerServerTestAccess.create(
      spec.tuning,
      spec.appName,
      () -> InProcessServerBuilder.forName(spec.serverName),
      callExecutor,
      drainExecutor
    );

    SessionRegistry sessions = server.sessions();
    long liveCapacity = (long) spec.maxActiveHotKeys + spec.hotQueueCapacity + spec.coolQueueCapacity;
    long maxAcceptedEntries = Math.max(65_536L, 4L * liveCapacity);
    this.broadcaster = new WorkerBroadcaster(sessions, identity, metrics, spec.maxDecisionAgeMs, maxAcceptedEntries);
    this.dispatcher = new DecisionDispatcher(
      spec.hotQueueCapacity,
      spec.coolQueueCapacity,
      spec.hotRate,
      spec.coolRate,
      spec.hotBurst,
      spec.coolBurst,
      spec.maxDecisionAgeMs,
      broadcaster,
      metrics,
      registry::abort,
      registry::isCurrent
    );
    this.coolingScheduler = new CoolingScheduler(wheels, registry, dispatcher);
    this.metrics.bindMeters(
      detector::activeWindows,
      detector::staleEvictions,
      detector::capacityEvictions,
      detector::rejectedNewKeys,
      registry::size,
      registry::capacity,
      registry::rejected,
      dispatcher::hotDepth,
      dispatcher::coolDepth,
      wheels::scheduledCount
    );
    this.pipeline = new DetectionPipeline(detector, rules, registry, dispatcher, spec.retentionMs, spec.enabled);
    this.heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(
      new ZetaThreadFactory("zeta-e2e-worker-heartbeat")
    );
    this.heartbeatProducer = new WorkerHeartbeatProducer(sessions, identity);
    this.lifecycle = new WorkerLifecycle(
      spec.appName,
      spec.warmupDurationMs,
      heartbeatScheduler,
      callExecutor,
      heartbeatProducer::sendHeartbeat,
      keepPromoting -> {
        if (server.sessions().size() > 0) {
          metrics.countWarmupPromoted(pipeline.promoteWarmKeys(keepPromoting));
        }
      }
    );
    this.metrics.bindLifecycleState(this.lifecycle::state);
    this.consumer = new ReportConsumer(pipeline, identity.epoch(), metrics, null, this.lifecycle);
    this.snapshotPublisher = new HotSnapshotPublisher(
      registry,
      broadcaster,
      identity,
      spec.tuning.maxInboundMessageBytes()
    );

    server.on(WireFrame.Tag.REPORT, (tenant, frame) -> consumer.onFrame(frame));
    server.on(WireFrame.Tag.SYNC, (tenant, frame) -> {
      WireCodec.SyncRoute route;
      try {
        route = WireCodec.peekSyncRoute(frame, server.currentPeerInstanceId());
      } catch (IllegalArgumentException e) {
        return;
      }
      switch (route.kind()) {
        case ALL -> sessions.sendAll(frame, route.originInstance());
        case KEY -> sessions.sendKey(Objects.requireNonNull(route.target()), frame, route.originInstance());
        case PREFIX -> sessions.sendPrefix(Objects.requireNonNull(route.target()), frame, route.originInstance());
      }
    });
    dispatcher.setSnapshotPublisher(snapshotPublisher::publishAll);
    server.onSessionOpened(
      tenant -> {
        lifecycle.armWarmup();
        return heartbeatProducer.heartbeatFrame(lifecycle.state());
      },
      (tenant, target) -> dispatcher.submitSnapshot(target)
    );
    server.onSubscriptionWidened((tenant, target) -> dispatcher.submitSnapshot(target));
  }

  /** Starts the dispatcher, cooling wheels, periodic heartbeats, and gRPC endpoint in Spring phase order. */
  public E2EWorker start() {
    dispatcher.start();
    coolingScheduler.start();
    try {
      server.start();
    } catch (IOException e) {
      coolingScheduler.stop();
      dispatcher.stop();
      server.close();
      meterRegistry.close();
      heartbeatScheduler.shutdownNow();
      throw new UncheckedIOException("Failed to start in-process E2EWorker " + identity.nodeId(), e);
    }
    var unused = heartbeatScheduler.scheduleAtFixedRate(this::sendHeartbeat, 50L, 50L, TimeUnit.MILLISECONDS);
    return this;
  }

  /** Phase 1 of Worker graceful shutdown: refuses new streams and inbound frames while keeping downlinks open. */
  public void stopAccepting() {
    server.stopAccepting();
  }

  /** Marks this Worker as draining and broadcasts an immediate draining heartbeat. */
  public void markDraining() {
    lifecycle.markDraining();
  }

  /** Runs the full two-phase Worker shutdown sequence and releases the meter registry. */
  public void shutdownTwoPhase() {
    close();
  }

  /** Broadcasts a heartbeat carrying this Worker's node id and epoch to all connected sessions. */
  public void sendHeartbeat() {
    heartbeatProducer.sendHeartbeat(lifecycle.state());
  }

  /** Returns the cumulative count for a Micrometer counter name, or {@code 0} when unregistered. */
  public long counter(String name) {
    Counter counter = meterRegistry.find(name).counter();
    return counter == null ? 0L : Math.round(counter.count());
  }

  /** Returns the cumulative count for a tagged Micrometer counter, or {@code 0} when unregistered. */
  public long counter(String name, String tagKey, String tagValue) {
    Counter counter = meterRegistry.find(name).tag(tagKey, tagValue).counter();
    return counter == null ? 0L : Math.round(counter.count());
  }

  public WorkerLifecycle lifecycle() {
    return lifecycle;
  }

  public WorkerHeartbeatProducer heartbeatProducer() {
    return heartbeatProducer;
  }

  public HotSnapshotPublisher snapshotPublisher() {
    return snapshotPublisher;
  }

  public SimpleMeterRegistry meterRegistry() {
    return meterRegistry;
  }

  public DecisionDispatcher dispatcher() {
    return dispatcher;
  }

  public CoolingScheduler coolingScheduler() {
    return coolingScheduler;
  }

  public SlidingWindowDetector detector() {
    return detector;
  }

  public WorkerBroadcaster broadcaster() {
    return broadcaster;
  }

  public DetectionPipeline pipeline() {
    return pipeline;
  }

  public HotKeyRegistry registry() {
    return registry;
  }

  public ReportConsumer consumer() {
    return consumer;
  }

  public WorkerIdentity identity() {
    return identity;
  }

  public WorkerEndpoint endpoint() {
    return endpoint;
  }

  public GrpcWorkerServer server() {
    return server;
  }

  public RuleResolver rules() {
    return rules;
  }

  public RuleSet ruleSet() {
    return ruleSet;
  }

  public String ruleSetHash() {
    return ruleSet.hash();
  }

  public String serverName() {
    return serverName;
  }

  public String nodeId() {
    return identity.nodeId();
  }

  public String appName() {
    return appName;
  }

  public long epoch() {
    return identity.epoch();
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    try {
      lifecycle.close();
      heartbeatScheduler.shutdownNow();
      server.stopAccepting();
      coolingScheduler.stop();
      dispatcher.stop();
      server.close();
    } finally {
      meterRegistry.close();
    }
  }

  /** Configurable specification for constructing an {@link E2EWorker}. */
  public static final class Spec {

    TransportTuning tuning = ZetaE2ECluster.DEFAULT_TUNING;
    RuleSet ruleSet = RuleSet.of(List.of(), DEFAULT_RULE);
    WindowGeometry geometry = WindowGeometry.of(1_000L, 16);
    long maxDecisionAgeMs = 30_000L;
    long maxTrackedKeys = 10_000L;
    long retentionMs = 60_000L;
    long warmupDurationMs = 0L;
    int coolQueueCapacity = 1_024;
    int hotQueueCapacity = 1_024;
    int maxActiveHotKeys = 1_000;
    boolean enabled = true;
    int coolBurst = 1_024;
    int hotBurst = 1_024;
    int coolRate = 10_000;
    int hotRate = 10_000;
    int coolingThreads = 1;
    String serverName;
    String appName;
    String nodeId;
    long epoch;

    public Spec(String nodeId, String serverName, String appName, long epoch) {
      this.epoch = epoch;
      this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
      this.appName = Objects.requireNonNull(appName, "appName");
      this.serverName = Objects.requireNonNull(serverName, "serverName");
    }

    public Spec ruleSet(RuleSet ruleSet) {
      this.ruleSet = Objects.requireNonNull(ruleSet, "ruleSet");
      return this;
    }

    public Spec geometry(WindowGeometry geometry) {
      this.geometry = Objects.requireNonNull(geometry, "geometry");
      return this;
    }

    public Spec tuning(TransportTuning tuning) {
      this.tuning = Objects.requireNonNull(tuning, "tuning");
      return this;
    }

    public Spec epoch(long epoch) {
      this.epoch = epoch;
      return this;
    }

    public Spec enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    public Spec maxActiveHotKeys(int maxActiveHotKeys) {
      this.maxActiveHotKeys = maxActiveHotKeys;
      return this;
    }

    public Spec warmupDurationMs(long warmupDurationMs) {
      this.warmupDurationMs = warmupDurationMs;
      return this;
    }
  }
}
