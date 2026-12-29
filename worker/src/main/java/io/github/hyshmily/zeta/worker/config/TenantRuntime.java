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

import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingTarget;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.RuleAdmin;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.rule.ShadowTracker;
import io.github.hyshmily.zeta.worker.detection.rule.SliceTotalWindow;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.HotSnapshotPublisher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerHeartbeatProducer;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.github.hyshmily.zeta.worker.lifecycle.WorkerLifecycle;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.github.hyshmily.zeta.worker.snapshot.HotspotReplayer;
import io.github.hyshmily.zeta.worker.snapshot.SnapshotAdmin;
import io.github.hyshmily.zeta.worker.snapshot.SnapshotSettings;
import io.github.hyshmily.zeta.worker.snapshot.SnapshotStore;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.file.Path;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Isolated detection, dispatch, reload, and observability runtime owned by one Worker tenant.
 *
 * <p>Single-tenant and multi-tenant modes both construct {@code TenantRuntime} through
 * {@link #create}; only the gRPC server, node identity, cooling wheels, and schedulers are shared.
 */
@Internal
@Slf4j
public final class TenantRuntime {

  private final WorkerHeartbeatProducer heartbeat;
  private final SlidingWindowDetector detector;
  private final WorkerDetectionMetrics metrics;
  private final WorkerConfigReloader reloader;
  private final HotSnapshotPublisher snapshots;
  private final SliceTotalWindow trafficWindow;
  private final DecisionDispatcher dispatcher;
  private final WorkerBroadcaster broadcaster;
  private final ReportConsumer reportConsumer;
  private final SnapshotStore snapshotStore;
  private final SnapshotAdmin snapshotAdmin;
  private final DetectionPipeline pipeline;
  private final DetectionSettings settings;
  private final SnapshotSettings snapshot;
  private final WorkerLifecycle lifecycle;
  private final HotspotReplayer replayer;
  private final SessionRegistry sessions;
  private final HotKeyRegistry registry;
  private final ShadowTracker shadow;
  private final RuleResolver rules;
  private final RuleAdmin ruleAdmin;
  private final String appName;

  private TenantRuntime(
    String appName,
    DetectionSettings settings,
    SlidingWindowDetector detector,
    WorkerDetectionMetrics metrics,
    RuleResolver rules,
    RuleAdmin ruleAdmin,
    ShadowTracker shadow,
    HotKeyRegistry registry,
    WorkerBroadcaster broadcaster,
    DecisionDispatcher dispatcher,
    DetectionPipeline pipeline,
    SliceTotalWindow trafficWindow,
    ReportConsumer reportConsumer,
    WorkerLifecycle lifecycle,
    WorkerHeartbeatProducer heartbeat,
    HotSnapshotPublisher snapshots,
    WorkerConfigReloader reloader,
    SessionRegistry sessions,
    SnapshotStore snapshotStore,
    HotspotReplayer replayer,
    SnapshotAdmin snapshotAdmin,
    SnapshotSettings snapshot
  ) {
    this.appName = appName;
    this.settings = settings;
    this.detector = detector;
    this.metrics = metrics;
    this.rules = rules;
    this.ruleAdmin = ruleAdmin;
    this.shadow = shadow;
    this.registry = registry;
    this.broadcaster = broadcaster;
    this.dispatcher = dispatcher;
    this.pipeline = pipeline;
    this.trafficWindow = trafficWindow;
    this.reportConsumer = reportConsumer;
    this.lifecycle = lifecycle;
    this.heartbeat = heartbeat;
    this.snapshots = snapshots;
    this.reloader = reloader;
    this.sessions = sessions;
    this.snapshotStore = snapshotStore;
    this.replayer = replayer;
    this.snapshotAdmin = snapshotAdmin;
    this.snapshot = snapshot;
  }

  static TenantRuntime create(
    TenantRuntimes.TenantPlan plan,
    int maxFrameBytes,
    WorkerIdentity identity,
    GrpcWorkerServer server,
    FrameSender sender,
    CoolingWheels wheels,
    @Nullable MeterRegistry meterRegistry,
    ScheduledExecutorService controlScheduler,
    ScheduledExecutorService sweepScheduler,
    boolean checkServerSessionsOnActivation
  ) {
    String appName = plan.tenant();
    DetectionSettings settings = plan.settings();
    RuleSet ruleSet = settings.ruleSet();
    WindowGeometry window = settings.window();
    long warmupMs = settings.warmupDurationMs();
    log.info(
      "Worker tenant '{}': enabled={}, window={}ms/{} (slice {}ms), warmupMs={}, maxTrackedKeys={}, maxHotKeys={}, rules={}, rulesHash={}, minHotCount={}",
      appName,
      settings.enabled(),
      window.windowMs(),
      window.alignedSlices(),
      window.sliceMs(),
      warmupMs,
      settings.maxTrackedKeys(),
      settings.maxHotKeys(),
      ruleSet.rules().size(),
      ruleSet.hash(),
      ruleSet.minHotCount()
    );

    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meterRegistry, appName);
    int admitThreshold =
      settings.maxTrackedKeys() > 0L ? SlidingWindowDetector.admitThresholdFor(ruleSet.admitMinHotCount()) : 0;
    SlidingWindowDetector detector = new SlidingWindowDetector(window, settings.maxTrackedKeys(), admitThreshold);
    ShadowTracker shadow = new ShadowTracker(settings.maxHotKeys());
    RuleResolver rules = new RuleResolver(
      ruleSet,
      settings.maxHotKeys(),
      metrics,
      window,
      reloaded ->
        detector.setAdmitThreshold(
          settings.maxTrackedKeys() > 0L ? SlidingWindowDetector.admitThresholdFor(reloaded.admitMinHotCount()) : 0
        ),
      settings.maxTrackedKeys(),
      shadow
    );
    RuleAdmin ruleAdmin = new RuleAdmin(rules, (payload, order) ->
      DetectionSettings.resolveSingleRule(window, DetectionSettings.parseRuleSpec(payload), order)
    );

    AtomicLong decisionVersion = new AtomicLong(0L);
    HotKeyRegistry registry = new HotKeyRegistry(
      settings.maxHotKeys(),
      metrics,
      decisionVersion,
      detector::windowSumAt,
      wheels
    );

    int queueCapacity = Math.max(DetectionSettings.MIN_QUEUE_CAPACITY, settings.maxHotKeys());
    long liveCapacity = (long) settings.maxHotKeys() + 2L * queueCapacity;
    long maxAcceptedEntries = Math.max(65_536L, 4L * liveCapacity);
    WorkerBroadcaster broadcaster = new WorkerBroadcaster(
      sender,
      identity,
      metrics,
      DetectionSettings.MAX_DECISION_AGE_MS,
      maxAcceptedEntries
    );

    DecisionDispatcher dispatcher = new DecisionDispatcher(
      queueCapacity,
      queueCapacity,
      settings.maxHotBroadcastsPerSecond(),
      settings.maxCoolBroadcastsPerSecond(),
      DetectionSettings.HOT_BURST,
      DetectionSettings.COOL_BURST,
      DetectionSettings.MAX_DECISION_AGE_MS,
      broadcaster,
      metrics,
      registry::abort,
      registry::isCurrent
    );

    rules.attachCoolingTarget(new CoolingTarget(registry, dispatcher));

    SliceTotalWindow trafficWindow = new SliceTotalWindow(window);
    SessionRegistry sessions = server.sessions(appName);
    // Promotion is gated on a real subscriber of the key: with zero sessions a broadcast would
    // accept no version and leave a ghost HOT lease that snapshots omit and later reports never
    // re-promote.
    Predicate<String> hasPipelineSubscriber = checkServerSessionsOnActivation
      ? sessions::hasSubscriberFor
      : sender::hasSubscriberFor;
    Predicate<String> hasReplaySubscriber = checkServerSessionsOnActivation
      ? sessions::hasSubscriberFor
      : sender::hasSubscriberFor;
    DetectionPipeline pipeline = new DetectionPipeline(
      detector,
      rules,
      registry,
      dispatcher,
      shadow,
      hasPipelineSubscriber,
      settings.retentionMs(),
      settings.enabled()
    );
    WorkerHeartbeatProducer heartbeat = new WorkerHeartbeatProducer(sender, identity);
    BooleanSupplier hasReceivers = checkServerSessionsOnActivation ? () -> sessions.size() > 0 : () -> true;
    WorkerLifecycle lifecycle = new WorkerLifecycle(
      appName,
      warmupMs,
      controlScheduler,
      sweepScheduler,
      heartbeat::sendHeartbeat,
      keepPromoting -> {
        if (hasReceivers.getAsBoolean()) {
          metrics.countWarmupPromoted(pipeline.promoteWarmKeys(keepPromoting));
        }
      }
    );
    ReportConsumer reportConsumer = new ReportConsumer(pipeline, identity.epoch(), metrics, trafficWindow, lifecycle);
    HotSnapshotPublisher snapshots = new HotSnapshotPublisher(registry, broadcaster, identity, maxFrameBytes);
    WorkerConfigReloader reloader = new WorkerConfigReloader(
      plan.rulesPath(),
      window,
      rules,
      plan.baseDefaults(),
      plan.baseRules(),
      tokens -> server.updateAuthTokens(appName, tokens),
      plan.access().authTokens(),
      identities -> server.updateAllowedClientIdentities(appName, identities),
      plan.access().allowedClientIdentities(),
      plan.seeded(),
      plan.initialFingerprint()
    );

    SnapshotSettings snap = plan.snapshot();
    Path snapshotDir = SnapshotStore.defaultDir(snap.dir(), snap.epochFile());
    Path snapshotFile = SnapshotStore.snapshotFile(snapshotDir, identity.nodeId(), appName);
    SnapshotStore snapshotStore = new SnapshotStore(
      appName,
      identity.nodeId(),
      identity.epoch(),
      window,
      registry,
      detector,
      metrics,
      snapshotFile,
      snap.enabled(),
      snap.maxEntries()
    );
    HotspotReplayer replayer = new HotspotReplayer(
      identity.nodeId(),
      appName,
      rules,
      registry,
      dispatcher,
      metrics,
      sweepScheduler,
      snapshotStore,
      sessions::size,
      hasReplaySubscriber,
      lifecycle::isPromoteEnabled,
      settings.maxHotKeys(),
      snap
    );
    lifecycle.onActivated(replayer::triggerStartupReplayIfReady);
    SnapshotAdmin snapshotAdmin = new SnapshotAdmin(appName, snapshotStore, replayer, registry, snap);

    metrics.bindMeters(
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
    metrics.bindTrafficWindow(() -> trafficWindow.sumAt(TimeSource.monotonicMillis()));
    metrics.bindLifecycleState(lifecycle::state);
    metrics.bindShadowCapacityRejected(shadow::rejected);
    metrics.bindReplayMeters(replayer::queued, registry::replayHoldCount);

    return new TenantRuntime(
      appName,
      settings,
      detector,
      metrics,
      rules,
      ruleAdmin,
      shadow,
      registry,
      broadcaster,
      dispatcher,
      pipeline,
      trafficWindow,
      reportConsumer,
      lifecycle,
      heartbeat,
      snapshots,
      reloader,
      sessions,
      snapshotStore,
      replayer,
      snapshotAdmin,
      snap
    );
  }

  ZetaWorkerEndpoint.TenantView endpointView(GrpcWorkerServer server, CoolingWheels wheels) {
    return new ZetaWorkerEndpoint.TenantView(
      appName,
      rules,
      settings.window(),
      registry,
      wheels,
      detector,
      sessions,
      () -> trafficWindow.sumAt(TimeSource.monotonicMillis()),
      reloader,
      token -> server.verifyAuthToken(appName, token),
      lifecycle,
      shadow,
      ruleAdmin,
      snapshotAdmin
    );
  }

  public String appName() {
    return appName;
  }

  public DetectionSettings settings() {
    return settings;
  }

  public SlidingWindowDetector detector() {
    return detector;
  }

  public WorkerDetectionMetrics metrics() {
    return metrics;
  }

  public RuleResolver rules() {
    return rules;
  }

  public RuleAdmin ruleAdmin() {
    return ruleAdmin;
  }

  public ShadowTracker shadow() {
    return shadow;
  }

  public HotKeyRegistry registry() {
    return registry;
  }

  public WorkerBroadcaster broadcaster() {
    return broadcaster;
  }

  public DecisionDispatcher dispatcher() {
    return dispatcher;
  }

  public DetectionPipeline pipeline() {
    return pipeline;
  }

  public SliceTotalWindow trafficWindow() {
    return trafficWindow;
  }

  public ReportConsumer reportConsumer() {
    return reportConsumer;
  }

  public WorkerLifecycle lifecycle() {
    return lifecycle;
  }

  public WorkerHeartbeatProducer heartbeat() {
    return heartbeat;
  }

  public HotSnapshotPublisher snapshots() {
    return snapshots;
  }

  public WorkerConfigReloader reloader() {
    return reloader;
  }

  public SessionRegistry sessions() {
    return sessions;
  }

  public SnapshotStore snapshotStore() {
    return snapshotStore;
  }

  public HotspotReplayer replayer() {
    return replayer;
  }

  public SnapshotAdmin snapshotAdmin() {
    return snapshotAdmin;
  }

  public long snapshotExportIntervalMs() {
    return snapshot.exportIntervalMs();
  }

  void exportSnapshotOnShutdown() {
    if (snapshotStore.isFileEnabled() && snapshot.exportOnShutdown()) {
      snapshotStore.exportQuietly(true);
    }
  }
}
