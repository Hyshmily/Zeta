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

import io.github.hyshmily.zeta.sync.worker.WorkerState;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingTarget;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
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
import io.micrometer.core.instrument.MeterRegistry;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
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
  private final DetectionPipeline pipeline;
  private final DetectionSettings settings;
  private final WorkerLifecycle lifecycle;
  private final SessionRegistry sessions;
  private final HotKeyRegistry registry;
  private final RuleResolver rules;
  private final byte[] tenantField;
  private final String appName;

  private TenantRuntime(
    String appName,
    DetectionSettings settings,
    SlidingWindowDetector detector,
    WorkerDetectionMetrics metrics,
    RuleResolver rules,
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
    SessionRegistry sessions
  ) {
    this.appName = appName;
    this.settings = settings;
    this.detector = detector;
    this.metrics = metrics;
    this.rules = rules;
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
    this.tenantField = WireCodec.encodedNullableString(appName);
  }

  static TenantRuntime create(
    TenantRuntimes.TenantPlan plan,
    int maxFrameBytes,
    WorkerIdentity identity,
    GrpcWorkerServer server,
    FrameSender sender,
    CoolingWheels wheels,
    @Nullable MeterRegistry meterRegistry,
    @Nullable ScheduledExecutorService controlScheduler,
    @Nullable Executor activationExecutor,
    boolean checkServerSessionsOnActivation
  ) {
    String appName = plan.tenant();
    DetectionSettings settings = plan.settings();
    RuleSet ruleSet = settings.ruleSet();
    WindowGeometry window = settings.window();
    long effectiveWarmupMs = controlScheduler != null && activationExecutor != null ? settings.warmupDurationMs() : 0L;
    log.info(
      "Worker tenant '{}': enabled={}, window={}ms/{} (slice {}ms), warmupMs={}, maxTrackedKeys={}, maxHotKeys={}, rules={}, rulesHash={}, minHotCount={}",
      appName,
      settings.enabled(),
      window.windowMs(),
      window.alignedSlices(),
      window.sliceMs(),
      effectiveWarmupMs,
      settings.maxTrackedKeys(),
      settings.maxHotKeys(),
      ruleSet.rules().size(),
      ruleSet.hash(),
      ruleSet.minHotCount()
    );

    WorkerDetectionMetrics metrics = new WorkerDetectionMetrics(meterRegistry, appName);
    int admitThreshold =
      settings.maxTrackedKeys() > 0L ? SlidingWindowDetector.admitThresholdFor(ruleSet.minHotCount()) : 0;
    SlidingWindowDetector detector = new SlidingWindowDetector(window, settings.maxTrackedKeys(), admitThreshold);
    RuleResolver rules = new RuleResolver(
      ruleSet,
      settings.maxHotKeys(),
      metrics,
      window,
      reloaded ->
        detector.setAdmitThreshold(
          settings.maxTrackedKeys() > 0L ? SlidingWindowDetector.admitThresholdFor(reloaded.minHotCount()) : 0
        ),
      settings.maxTrackedKeys()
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
      appName,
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
    DetectionPipeline pipeline = new DetectionPipeline(
      detector,
      rules,
      registry,
      dispatcher,
      settings.retentionMs(),
      settings.enabled()
    );
    SessionRegistry sessions = server.sessions(appName);
    WorkerState initialState = effectiveWarmupMs == 0L ? WorkerState.ACTIVE : WorkerState.WARMING;
    AtomicReference<@Nullable WorkerLifecycle> lifecycleRef = new AtomicReference<>();
    WorkerHeartbeatProducer heartbeat = new WorkerHeartbeatProducer(sender, identity, appName, () -> {
      WorkerLifecycle current = lifecycleRef.get();
      return current != null ? current.state() : initialState;
    });
    BooleanSupplier hasReceivers = checkServerSessionsOnActivation ? () -> sessions.size() > 0 : () -> true;
    ScheduledExecutorService lifecycleControl = controlScheduler != null ? controlScheduler : NoOpScheduler.INSTANCE;
    Executor lifecycleActivation = activationExecutor != null ? activationExecutor : Runnable::run;
    WorkerLifecycle lifecycle = new WorkerLifecycle(
      appName,
      effectiveWarmupMs,
      lifecycleControl,
      lifecycleActivation,
      heartbeat::sendHeartbeat,
      () -> {
        WorkerLifecycle current = lifecycleRef.get();
        if (current != null && hasReceivers.getAsBoolean()) {
          metrics.countWarmupPromoted(pipeline.promoteWarmKeys(current::isPromoteEnabled));
        }
      }
    );
    lifecycleRef.set(lifecycle);
    ReportConsumer reportConsumer = new ReportConsumer(
      pipeline,
      identity.epoch(),
      metrics,
      appName,
      trafficWindow,
      lifecycle
    );
    HotSnapshotPublisher snapshots = new HotSnapshotPublisher(registry, broadcaster, identity, appName, maxFrameBytes);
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

    return new TenantRuntime(
      appName,
      settings,
      detector,
      metrics,
      rules,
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
      sessions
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
      lifecycle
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

  public byte[] tenantField() {
    return tenantField;
  }

  /** Placeholder scheduler used only when warm-up is disabled; spawns no threads and rejects scheduling. */
  private static final class NoOpScheduler implements ScheduledExecutorService {

    static final ScheduledExecutorService INSTANCE = new NoOpScheduler();

    @Override
    public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public void shutdown() {}

    @Override
    public List<Runnable> shutdownNow() {
      return List.of();
    }

    @Override
    public boolean isShutdown() {
      return true;
    }

    @Override
    public boolean isTerminated() {
      return true;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) {
      return true;
    }

    @Override
    public <T> Future<T> submit(Callable<T> task) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public <T> Future<T> submit(Runnable task, T result) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public Future<?> submit(Runnable task) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public <T> T invokeAny(Collection<? extends Callable<T>> tasks) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }

    @Override
    public void execute(Runnable command) {
      throw new UnsupportedOperationException("Warm-up scheduler is not configured");
    }
  }
}
