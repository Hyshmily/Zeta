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
package io.github.hyshmily.zeta.worker.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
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
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.jspecify.annotations.Nullable;
import org.springframework.context.SmartLifecycle;

/**
 * Reusable in-process Worker assembly backed by recording sinks and Micrometer counters.
 *
 * <p>{@code WorkerBroadcaster.Delivery} and the {@code LongSupplier nanoSource} constructors on
 * {@link CoolingScheduler}, {@link DecisionDispatcher}, and {@link WorkerDetectionMetrics} are
 * package-private in production packages. This harness verifies delivery outcomes via the Micrometer
 * ledger counters and exposes configured {@link VirtualClock} / {@code nanoSource} references
 * without leaving {@code testkit} or using reflection.
 */
public final class WorkerHarness implements AutoCloseable {

  /** Spring lifecycle step name for {@code WorkerScheduling} ({@link SmartLifecycle#DEFAULT_PHASE}). */
  public static final String PHASE_WORKER_SCHEDULING = "workerScheduling";
  /** Spring lifecycle step name for {@code grpcServerLifecycle} ({@code MAX_VALUE - 5}). */
  public static final String PHASE_GRPC_SERVER_LIFECYCLE = "grpcServerLifecycle";
  /** Spring lifecycle step name for {@link CoolingScheduler} ({@code MAX_VALUE - 10}). */
  public static final String PHASE_COOLING_SCHEDULER = "coolingScheduler";
  /** Spring lifecycle step name for {@link DecisionDispatcher} ({@code MAX_VALUE - 20}). */
  public static final String PHASE_DECISION_DISPATCHER = "decisionDispatcher";
  /** Spring bean destroy step name for {@code grpcWorkerServer} ({@code destroyMethod = "close"}). */
  public static final String PHASE_GRPC_WORKER_SERVER = "grpcWorkerServer";

  /**
   * Public mirror of {@code WorkerBroadcaster.Delivery} outcomes backed by {@link WorkerDetectionMetrics}.
   * Note that {@link #FAILED} reads {@link WorkerDetectionMetrics#METRIC_DECISIONS} with
   * {@code outcome=dropped}, which also counts queue-saturation refusals and shutdown drops.
   */
  public enum Delivery {
    SENT,
    UNDELIVERED,
    FAILED,
    ELIDED,
    SUPERSEDED,
    EXPIRED,
  }

  private final @Nullable AutoCloseable grpcWorkerServerClose;
  private final @Nullable SmartLifecycle grpcServerLifecycle;
  private final @Nullable SmartLifecycle workerScheduling;
  private final WorkerHeartbeatProducer heartbeatProducer;
  private final HotSnapshotPublisher snapshotPublisher;
  private final RecordingMembershipSink membershipSink;
  private final RecordingDecisionSink decisionSink;
  private final WorkerDetectionMetrics metrics;
  private final SlidingWindowDetector detector;
  private final WorkerBroadcaster broadcaster;
  private final @Nullable VirtualClock virtualClock;
  private final AtomicBoolean closed = new AtomicBoolean();
  private final DecisionDispatcher dispatcher;
  private final DetectionPipeline pipeline;
  private final AtomicLong decisionVersion;
  private final CoolingScheduler scheduler;
  private final MeterRegistry meterRegistry;
  private final HotKeyRegistry registry;
  private final WindowGeometry geometry;
  private final LongSupplier nanoSource;
  private final ReportConsumer consumer;
  private final WorkerIdentity identity;
  private final boolean ownsRegistry;
  private final CoolingWheels wheels;
  private final RuleResolver rules;
  private final RuleSet ruleSet;

  private WorkerHarness(Builder builder) {
    this.virtualClock = builder.virtualClock;
    this.nanoSource = builder.resolvedNanoSource();
    this.geometry = builder.geometry;
    this.ruleSet = builder.ruleSet;
    this.ownsRegistry = builder.meterRegistry == null;
    this.meterRegistry = builder.meterRegistry != null ? builder.meterRegistry : new SimpleMeterRegistry();
    this.metrics = new WorkerDetectionMetrics(this.meterRegistry);
    this.decisionVersion = new AtomicLong(0L);
    int admitThreshold =
      builder.maxTrackedKeys > 0L ? SlidingWindowDetector.admitThresholdFor(ruleSet.minHotCount()) : 0;
    this.detector = new SlidingWindowDetector(geometry, builder.maxTrackedKeys, admitThreshold);
    this.rules = new RuleResolver(ruleSet, builder.maxActiveHotKeys, metrics);
    this.wheels = new CoolingWheels(builder.coolingThreads);
    this.registry = new HotKeyRegistry(
      builder.maxActiveHotKeys,
      metrics,
      decisionVersion,
      detector::windowSumAt,
      wheels
    );
    this.identity = new WorkerIdentity(builder.nodeId, builder.workerEpoch);
    this.decisionSink = builder.decisionSink;
    this.membershipSink = builder.membershipSink;
    long liveCapacity = (long) builder.maxActiveHotKeys + builder.hotQueueCapacity + builder.coolQueueCapacity;
    long maxAcceptedEntries =
      builder.maxAcceptedEntries > 0L ? builder.maxAcceptedEntries : Math.max(65_536L, 4L * liveCapacity);
    this.broadcaster = new WorkerBroadcaster(
      decisionSink,
      identity,
      builder.appName,
      metrics,
      builder.maxDecisionAgeMs,
      maxAcceptedEntries
    );
    this.dispatcher = new DecisionDispatcher(
      builder.hotQueueCapacity,
      builder.coolQueueCapacity,
      builder.hotRate,
      builder.coolRate,
      builder.hotBurst,
      builder.coolBurst,
      builder.maxDecisionAgeMs,
      broadcaster,
      metrics,
      registry::abort,
      registry::isCurrent
    );
    this.scheduler = new CoolingScheduler(wheels, registry, dispatcher);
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
    this.pipeline = new DetectionPipeline(detector, rules, registry, dispatcher, builder.retentionMs, builder.enabled);
    this.consumer = new ReportConsumer(pipeline, identity.epoch(), metrics, builder.appName);
    this.heartbeatProducer = new WorkerHeartbeatProducer(membershipSink, identity, builder.appName);
    this.snapshotPublisher = new HotSnapshotPublisher(
      registry,
      broadcaster,
      identity,
      builder.appName,
      builder.maxInboundMessageBytes
    );
    this.workerScheduling = builder.workerScheduling;
    this.grpcServerLifecycle = builder.grpcServerLifecycle;
    this.grpcWorkerServerClose = builder.grpcWorkerServerClose;
  }

  /** Creates a new builder with fast, deterministic defaults. */
  public static Builder builder() {
    return new Builder();
  }

  /** Starts lifecycle components in ascending Spring {@link SmartLifecycle} phase order. */
  public WorkerHarness start() {
    dispatcher.start();
    scheduler.start();
    if (grpcServerLifecycle != null) {
      grpcServerLifecycle.start();
    }
    if (workerScheduling != null) {
      workerScheduling.start();
    }
    return this;
  }

  /** Shuts down components in Spring's descending {@link SmartLifecycle} and destroy order. */
  public void shutdownInSpringPhaseOrder() {
    shutdownInSpringPhaseOrder(null);
  }

  /**
   * Shuts down components once in Spring's descending {@link SmartLifecycle} and destroy order:
   * {@code workerScheduling} ({@code MAX_VALUE}) -> {@code grpcServerLifecycle}
   * ({@code MAX_VALUE - 5}) -> {@code coolingScheduler} ({@code MAX_VALUE - 10}) ->
   * {@code decisionDispatcher} ({@code MAX_VALUE - 20}) -> {@code grpcWorkerServer.close()}.
   *
   * @param phaseLog optional list receiving each completed step name in execution order
   */
  public void shutdownInSpringPhaseOrder(@Nullable List<String> phaseLog) {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    try {
      stopStep(workerScheduling, PHASE_WORKER_SCHEDULING, phaseLog);
      stopStep(grpcServerLifecycle, PHASE_GRPC_SERVER_LIFECYCLE, phaseLog);
      scheduler.stop();
      record(phaseLog, PHASE_COOLING_SCHEDULER);
      dispatcher.stop();
      record(phaseLog, PHASE_DECISION_DISPATCHER);
      closeQuietly(grpcWorkerServerClose);
      record(phaseLog, PHASE_GRPC_WORKER_SERVER);
    } finally {
      if (ownsRegistry) {
        meterRegistry.close();
      }
    }
  }

  @Override
  public void close() {
    shutdownInSpringPhaseOrder();
  }

  /** Returns the fingerprint of the configured {@link RuleSet}. */
  public String ruleSetHash() {
    return ruleSet.hash();
  }

  /** Returns the cumulative Micrometer count for {@code outcome} and {@code kind}. */
  public long deliveryCount(Delivery outcome, DecisionKind kind) {
    String kindTag = kind == DecisionKind.HOT ? "hot" : "cool";
    String outcomeTag = switch (outcome) {
      case SENT -> "sent";
      case UNDELIVERED -> "undelivered";
      case FAILED -> "dropped";
      case ELIDED -> "elided";
      case SUPERSEDED -> "superseded";
      case EXPIRED -> "expired";
    };
    FunctionCounter counter = meterRegistry
      .find(WorkerDetectionMetrics.METRIC_DECISIONS)
      .tag("kind", kindTag)
      .tag("outcome", outcomeTag)
      .functionCounter();
    return counter == null ? 0L : Math.round(counter.count());
  }

  /** Asserts that {@code outcome} for {@code kind} has exact cumulative count {@code expected}. */
  public WorkerHarness assertDelivery(Delivery outcome, DecisionKind kind, long expected) {
    assertThat(deliveryCount(outcome, kind)).as("delivery count for %s %s", outcome, kind).isEqualTo(expected);
    return this;
  }

  /** Asserts that {@link Delivery#SENT} for {@code kind} has exact cumulative count {@code expected}. */
  public WorkerHarness assertSent(DecisionKind kind, long expected) {
    return assertDelivery(Delivery.SENT, kind, expected);
  }

  /** Asserts that {@link Delivery#FAILED} for {@code kind} has exact cumulative count {@code expected}. */
  public WorkerHarness assertFailed(DecisionKind kind, long expected) {
    return assertDelivery(Delivery.FAILED, kind, expected);
  }

  public WindowGeometry geometry() {
    return geometry;
  }

  public RuleSet ruleSet() {
    return ruleSet;
  }

  public SlidingWindowDetector detector() {
    return detector;
  }

  public RuleResolver rules() {
    return rules;
  }

  public CoolingWheels wheels() {
    return wheels;
  }

  public HotKeyRegistry registry() {
    return registry;
  }

  public AtomicLong decisionVersion() {
    return decisionVersion;
  }

  public WorkerIdentity identity() {
    return identity;
  }

  public WorkerDetectionMetrics metrics() {
    return metrics;
  }

  public MeterRegistry meterRegistry() {
    return meterRegistry;
  }

  public RecordingDecisionSink decisionSink() {
    return decisionSink;
  }

  public RecordingMembershipSink membershipSink() {
    return membershipSink;
  }

  public WorkerBroadcaster broadcaster() {
    return broadcaster;
  }

  public DecisionDispatcher dispatcher() {
    return dispatcher;
  }

  public CoolingScheduler scheduler() {
    return scheduler;
  }

  public DetectionPipeline pipeline() {
    return pipeline;
  }

  public ReportConsumer consumer() {
    return consumer;
  }

  public WorkerHeartbeatProducer heartbeatProducer() {
    return heartbeatProducer;
  }

  public HotSnapshotPublisher snapshotPublisher() {
    return snapshotPublisher;
  }

  public @Nullable VirtualClock virtualClock() {
    return virtualClock;
  }

  public LongSupplier nanoSource() {
    return nanoSource;
  }

  private static void stopStep(@Nullable SmartLifecycle lifecycle, String phaseName, @Nullable List<String> phaseLog) {
    if (lifecycle != null) {
      lifecycle.stop();
    }
    record(phaseLog, phaseName);
  }

  private static void closeQuietly(@Nullable AutoCloseable closeable) {
    if (closeable == null) {
      return;
    }
    try {
      closeable.close();
    } catch (Exception e) {
      throw new IllegalStateException("Failed closing grpcWorkerServer hook", e);
    }
  }

  private static void record(@Nullable List<String> phaseLog, String phaseName) {
    if (phaseLog != null) {
      phaseLog.add(phaseName);
    }
  }

  /** Fluent builder for {@link WorkerHarness}. */
  public static final class Builder {

    private static final HotKeyRule DEFAULT_RULE = new HotKeyRule(
      "default",
      MatchType.REGEX,
      ".*",
      0,
      0,
      10L,
      2L,
      1_000L,
      200L,
      null
    );

    private RecordingMembershipSink membershipSink = new RecordingMembershipSink();
    private RecordingDecisionSink decisionSink = new RecordingDecisionSink();
    private RuleSet ruleSet = RuleSet.of(List.of(), DEFAULT_RULE);
    private WindowGeometry geometry = WindowGeometry.of(1_000L, 16);
    private @Nullable AutoCloseable grpcWorkerServerClose;
    private @Nullable SmartLifecycle grpcServerLifecycle;
    private int maxInboundMessageBytes = 8 * 1024 * 1024;
    private @Nullable SmartLifecycle workerScheduling;
    private @Nullable MeterRegistry meterRegistry;
    private @Nullable VirtualClock virtualClock;
    private @Nullable LongSupplier nanoSource;
    private long maxDecisionAgeMs = 30_000L;
    private long maxTrackedKeys = 10_000L;
    private String nodeId = "worker-test";
    private long retentionMs = 120_000L;
    private int coolQueueCapacity = 1_024;
    private int hotQueueCapacity = 1_024;
    private String appName = "test-app";
    private int maxActiveHotKeys = 1_000;
    private long stalenessThresholdMs;
    private boolean enabled = true;
    private int coolBurst = 1_024;
    private int hotBurst = 1_024;
    private int coolRate = 10_000;
    private int hotRate = 10_000;
    private long maxAcceptedEntries;
    private int coolingThreads = 1;
    private long workerEpoch = 1L;
    private boolean autoStart;

    public Builder geometry(WindowGeometry geometry) {
      this.geometry = Objects.requireNonNull(geometry, "geometry");
      return this;
    }

    public Builder ruleSet(RuleSet ruleSet) {
      this.ruleSet = Objects.requireNonNull(ruleSet, "ruleSet");
      return this;
    }

    public Builder maxTrackedKeys(long maxTrackedKeys) {
      this.maxTrackedKeys = maxTrackedKeys;
      return this;
    }

    public Builder maxActiveHotKeys(int maxActiveHotKeys) {
      this.maxActiveHotKeys = maxActiveHotKeys;
      return this;
    }

    public Builder coolingThreads(int coolingThreads) {
      this.coolingThreads = coolingThreads;
      return this;
    }

    public Builder retentionMs(long retentionMs) {
      this.retentionMs = retentionMs;
      return this;
    }

    public Builder enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    public Builder nodeId(String nodeId) {
      this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
      return this;
    }

    public Builder appName(String appName) {
      this.appName = Objects.requireNonNull(appName, "appName");
      return this;
    }

    public Builder workerEpoch(long workerEpoch) {
      this.workerEpoch = workerEpoch;
      return this;
    }

    public Builder stalenessThresholdMs(long stalenessThresholdMs) {
      this.stalenessThresholdMs = stalenessThresholdMs;
      return this;
    }

    public Builder hotQueueCapacity(int hotQueueCapacity) {
      this.hotQueueCapacity = hotQueueCapacity;
      return this;
    }

    public Builder coolQueueCapacity(int coolQueueCapacity) {
      this.coolQueueCapacity = coolQueueCapacity;
      return this;
    }

    public Builder hotRate(int hotRate) {
      this.hotRate = hotRate;
      return this;
    }

    public Builder coolRate(int coolRate) {
      this.coolRate = coolRate;
      return this;
    }

    public Builder hotBurst(int hotBurst) {
      this.hotBurst = hotBurst;
      return this;
    }

    public Builder coolBurst(int coolBurst) {
      this.coolBurst = coolBurst;
      return this;
    }

    public Builder maxDecisionAgeMs(long maxDecisionAgeMs) {
      this.maxDecisionAgeMs = maxDecisionAgeMs;
      return this;
    }

    public Builder maxAcceptedEntries(long maxAcceptedEntries) {
      this.maxAcceptedEntries = maxAcceptedEntries;
      return this;
    }

    public Builder maxInboundMessageBytes(int maxInboundMessageBytes) {
      this.maxInboundMessageBytes = maxInboundMessageBytes;
      return this;
    }

    public Builder meterRegistry(@Nullable MeterRegistry meterRegistry) {
      this.meterRegistry = meterRegistry;
      return this;
    }

    public Builder decisionSink(RecordingDecisionSink decisionSink) {
      this.decisionSink = Objects.requireNonNull(decisionSink, "decisionSink");
      return this;
    }

    public Builder membershipSink(RecordingMembershipSink membershipSink) {
      this.membershipSink = Objects.requireNonNull(membershipSink, "membershipSink");
      return this;
    }

    public Builder virtualClock(@Nullable VirtualClock virtualClock) {
      this.virtualClock = virtualClock;
      return this;
    }

    public Builder nanoSource(@Nullable LongSupplier nanoSource) {
      this.nanoSource = nanoSource;
      return this;
    }

    public Builder workerScheduling(@Nullable SmartLifecycle workerScheduling) {
      this.workerScheduling = workerScheduling;
      return this;
    }

    public Builder grpcServerLifecycle(@Nullable SmartLifecycle grpcServerLifecycle) {
      this.grpcServerLifecycle = grpcServerLifecycle;
      return this;
    }

    public Builder grpcWorkerServerClose(@Nullable AutoCloseable grpcWorkerServerClose) {
      this.grpcWorkerServerClose = grpcWorkerServerClose;
      return this;
    }

    public Builder autoStart(boolean autoStart) {
      this.autoStart = autoStart;
      return this;
    }

    public WorkerHarness build() {
      WorkerHarness harness = new WorkerHarness(this);
      return autoStart ? harness.start() : harness;
    }

    private LongSupplier resolvedNanoSource() {
      if (nanoSource != null) {
        return nanoSource;
      }
      return virtualClock != null ? virtualClock.nanoSource() : System::nanoTime;
    }
  }
}
