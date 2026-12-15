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

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.executor.PeriodicScheduler;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.RuleResolver;
import io.github.hyshmily.zeta.worker.detection.rule.RuleSet;
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.detection.window.WindowGeometry;
import io.github.hyshmily.zeta.worker.dispatch.DecisionDispatcher;
import io.github.hyshmily.zeta.worker.dispatch.HotSnapshotPublisher;
import io.github.hyshmily.zeta.worker.dispatch.WorkerBroadcaster;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerEpochStore;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerHeartbeatProducer;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.dispatch.ingest.ReportConsumer;
import io.github.hyshmily.zeta.worker.endpoint.HotKeyEndpoint;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Auto-configuration for the standalone hot-key Worker.
 *
 * <p>Activates when {@code zeta.worker.enabled=true}. The Worker
 * consumes per-key access counts reported by application instances, evaluates them against one
 * sliding window and an ordered rule set, and broadcasts HOT / COOL decisions back to every
 * instance (design decisions: worker pipeline).
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "true")
@EnableConfigurationProperties({ WorkerProperties.class, ZetaAppProperties.class, TransportProperties.class })
@RequiredArgsConstructor
@Slf4j
public class WorkerAutoConfiguration {

  private final WorkerProperties properties;

  /**
   * Dedicated single-thread scheduler for the Worker <b>control plane</b>: heartbeat emission.
   *
   * <p>The heartbeat has its own connection factory so data-plane congestion cannot block it. The
   * repair sweep walks the window table and the HOT set on the data-plane scheduler, so a long sweep
   * cannot delay a heartbeat — and a late heartbeat makes an App drop a healthy Worker from the ring.
   *
   * @return the control-plane scheduler
   */
  @Bean(name = "workerControlScheduler", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "workerControlScheduler")
  public ScheduledExecutorService workerControlScheduler() {
    return new PeriodicScheduler(1, new ZetaThreadFactory("zeta-worker-control"));
  }

  /**
   * Dedicated single-thread scheduler for the Worker's data-plane housekeeping: the repair sweep.
   *
   * <p>One thread for one periodic task. The application's shared {@code hotKeyScheduler} is an
   * eight-thread pool that a Worker has nothing else to run on, and it belongs to a process that owns
   * an L1 table and an access counter.
   *
   * @return the data-plane scheduler
   */
  @Bean(name = "workerSweepScheduler", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "workerSweepScheduler")
  public ScheduledExecutorService workerSweepScheduler() {
    return new PeriodicScheduler(1, new ZetaThreadFactory("zeta-worker-sweep"));
  }

  /**
   * Validates the {@code detection} block once and resolves it into runtime objects.
   *
   * <p>Every violation is collected and thrown together, so a misconfiguration fails startup with
   * the full list instead of one problem per restart.
   *
   * @return the resolved detection settings
   */
  @Bean
  @ConditionalOnMissingBean
  public DetectionSettings detectionSettings() {
    DetectionSettings settings = DetectionSettings.of(properties);
    RuleSet ruleSet = settings.ruleSet();
    log.info(
      "Worker detection: enabled={}, window={}ms/{} (slice {}ms), rules={}, rulesHash={}, minHotCount={}, maxActiveHotKeys={}",
      settings.enabled(),
      settings.window().windowMs(),
      settings.window().alignedSlices(),
      settings.window().sliceMs(),
      ruleSet.rules().size(),
      ruleSet.hash(),
      ruleSet.minHotCount(),
      settings.maxActiveHotKeys()
    );
    return settings;
  }

  /**
   * The aligned window geometry, exposed for the endpoint.
   *
   * @param settings the resolved detection settings
   * @return the geometry
   */
  @Bean
  @ConditionalOnMissingBean
  public WindowGeometry windowGeometry(DetectionSettings settings) {
    return settings.window();
  }

  /**
   * Creates the sliding-window detector.
   *
   * <p>The single-hit gate is armed only when no rule can promote a key from one access: a
   * structure that folds a first hit into one bit is sound only while the smallest threshold any
   * rule declares — exact rules included, since they are matched before the floor — is above the
   * two accesses a returning key carries into its window.
   *
   * @param settings the resolved detection settings
   * @return the shared window table
   */
  @Bean
  @ConditionalOnMissingBean
  public SlidingWindowDetector slidingWindowDetector(DetectionSettings settings) {
    boolean absorbSingleHits = properties.getMaxTrackedKeys() > 0L && settings.ruleSet().minPromotableCount() > 2L;
    return new SlidingWindowDetector(settings.window(), properties.getMaxTrackedKeys(), absorbSingleHits);
  }

  /**
   * Creates the rule resolver over the validated snapshot.
   *
   * @param settings the resolved detection settings
   * @param metrics  detection meters (used for the per-rule match counters)
   * @return the resolver
   */
  @Bean
  @ConditionalOnMissingBean
  public RuleResolver ruleResolver(DetectionSettings settings, WorkerDetectionMetrics metrics) {
    return new RuleResolver(settings.ruleSet(), settings.maxActiveHotKeys(), metrics);
  }

  /**
   * Detection-plane meters. The gauges and cumulative function counters bind later, in
   * {@link #workerDetectionMeterBinder}, because they read components that need these meters.
   *
   * @param meterRegistry provider for the registry; absent when the context holds none
   * @return the meters (meter-less without a registry)
   */
  @Bean
  @ConditionalOnMissingBean
  public WorkerDetectionMetrics workerDetectionMetrics(ObjectProvider<MeterRegistry> meterRegistry) {
    return new WorkerDetectionMetrics(meterRegistry.getIfAvailable());
  }

  /**
   * Worker-wide causal decision-version allocator: one counter for the whole Worker, so promotion
   * and cool-down versions are comparable for every key.
   *
   * @return a fresh counter
   */
  @Bean(name = "workerDecisionVersionCounter")
  @ConditionalOnMissingBean(name = "workerDecisionVersionCounter")
  public AtomicLong workerDecisionVersionCounter() {
    return new AtomicLong(0L);
  }

  /**
   * The authoritative HOT set.
   *
   * @param settings        the resolved detection settings
   * @param metrics         detection meters
   * @param decisionVersion the shared version allocator
   * @param detector        the window table, read by the LOW_QPS cool-down
   * @param wheels          the cool-down wheels the entries are scheduled on
   * @return the registry
   */
  @Bean
  @ConditionalOnMissingBean
  public HotKeyRegistry hotKeyRegistry(
    DetectionSettings settings,
    WorkerDetectionMetrics metrics,
    @Qualifier("workerDecisionVersionCounter") AtomicLong decisionVersion,
    SlidingWindowDetector detector,
    CoolingWheels wheels
  ) {
    return new HotKeyRegistry(settings.maxActiveHotKeys(), metrics, decisionVersion, detector::windowSumAt, wheels);
  }

  /**
   * The striped cool-down wheels: one independent timer wheel and one advancing thread per
   * configured cooling thread, partitioned by key hash.
   *
   * @param settings the resolved detection settings (wheel count)
   * @return the wheel set
   */
  @Bean
  @ConditionalOnMissingBean
  public CoolingWheels coolingWheels(DetectionSettings settings) {
    return new CoolingWheels(settings.coolingThreads());
  }

  /**
   * Single submission point for Worker decisions: two bounded queues, one drain thread.
   *
   * @param settings    the validated detection snapshot providing both send rates
   * @param broadcaster the send funnel every decision goes through
   * @param metrics     detection meters
   * @param registry    the HOT set: an undelivered HOT returns its seat, and a queued HOT whose
   *                    promotion is gone is dropped
   * @return the dispatcher
   */
  @Bean
  @ConditionalOnMissingBean
  public DecisionDispatcher decisionDispatcher(
    DetectionSettings settings,
    WorkerBroadcaster broadcaster,
    WorkerDetectionMetrics metrics,
    HotKeyRegistry registry
  ) {
    WorkerProperties.Broadcast broadcast = properties.getBroadcast();
    return new DecisionDispatcher(
      broadcast.getHotQueueCapacity(),
      broadcast.getCoolQueueCapacity(),
      settings.maxHotBroadcastsPerSecond(),
      settings.maxCoolBroadcastsPerSecond(),
      broadcast.getHotBurst(),
      broadcast.getCoolBurst(),
      broadcast.getMaxDecisionAgeMs(),
      broadcaster,
      metrics,
      registry::abort,
      registry::isCurrent
    );
  }

  /**
   * Cool-down threads over the striped wheels.
   *
   * @param wheels      the striped wheels (one advancing thread each)
   * @param registry    the HOT set the checks drive
   * @param dispatcher  the submission point for COOL decisions
   * @return the scheduler
   */
  @Bean
  @ConditionalOnMissingBean
  public CoolingScheduler coolingScheduler(
    CoolingWheels wheels,
    HotKeyRegistry registry,
    DecisionDispatcher dispatcher
  ) {
    return new CoolingScheduler(wheels, registry, dispatcher);
  }

  /**
   * Binds the gauges and cumulative function counters after every singleton exists, so a
   * caller-supplied {@code CoolingScheduler} cannot silently lose the meters that read the detector,
   * registry and queues.
   *
   * <p>The queue-depth and wheel-count suppliers are method references created here.
   * {@link WorkerDetectionMetrics#bindMeters} therefore registers those three gauges with a strong
   * reference: Micrometer's default weak reference would let a young collection clear the supplier
   * and leave the gauge reading {@code NaN}.
   *
   * @param metrics    detection meters
   * @param detector   the window table
   * @param registry   the HOT set
   * @param dispatcher the decision queues
   * @param wheels     the cool-down wheels
   * @return a callback invoked once after singleton instantiation
   */
  @Bean
  public SmartInitializingSingleton workerDetectionMeterBinder(
    WorkerDetectionMetrics metrics,
    SlidingWindowDetector detector,
    HotKeyRegistry registry,
    DecisionDispatcher dispatcher,
    CoolingWheels wheels
  ) {
    return () ->
      metrics.bindMeters(detector, registry, dispatcher::hotDepth, dispatcher::coolDepth, wheels::scheduledCount);
  }

  /**
   * The detection entry point the report consumer calls.
   *
   * @param detector    the window table
   * @param rules       the rule resolver
   * @param registry    the HOT set
   * @param dispatcher  the decision submission point
   * @param settings    the resolved detection settings (retention threshold and enablement)
   * @return the pipeline
   */
  @Bean
  @ConditionalOnMissingBean
  public DetectionPipeline detectionPipeline(
    SlidingWindowDetector detector,
    RuleResolver rules,
    HotKeyRegistry registry,
    DecisionDispatcher dispatcher,
    DetectionSettings settings
  ) {
    return new DetectionPipeline(detector, rules, registry, dispatcher, settings.retentionMs(), settings.enabled());
  }

  /**
   * Report consumer – the report ingest entry point.
   *
   * @param pipeline      the detection entry point
   * @param identity      this process's immutable node id and epoch
   * @param metrics       detection meters
   * @param appProperties the tenant this Worker serves
   * @return a new {@link ReportConsumer}
   */
  @Bean
  @ConditionalOnMissingBean
  public ReportConsumer reportConsumer(
    DetectionPipeline pipeline,
    WorkerIdentity identity,
    WorkerDetectionMetrics metrics,
    ZetaAppProperties appProperties
  ) {
    return new ReportConsumer(
      pipeline,
      identity.epoch(),
      properties.getReportConsumer().getStalenessThresholdMs(),
      metrics,
      appProperties.getAppName()
    );
  }

  /**
   * The repair task: reclaim idle windows, then re-link overdue cool-downs.
   *
   * @param pipeline the detection pipeline
   * @return the task
   */
  @Bean
  @ConditionalOnMissingBean
  public SweepTask sweepTask(DetectionPipeline pipeline) {
    return new SweepTask(pipeline);
  }

  /** Scheduled housekeeping; the schedule lives in {@link #workerScheduling}. */
  public static final class SweepTask {

    private final DetectionPipeline pipeline;

    SweepTask(DetectionPipeline pipeline) {
      this.pipeline = pipeline;
    }

    /** Runs one sweep and logs the number of overdue checks it re-linked. */
    public void sweep() {
      try {
        int repaired = pipeline.sweep();
        if (repaired > 0) {
          log.debug("Detection sweep re-linked {} overdue cool-down check(s)", repaired);
        }
      } catch (Exception e) {
        log.error("Scheduled detection sweep failed", e);
      }
    }
  }

  /**
   * Publishes HOT / COOL decisions to all application instances.
   *
   * <p>One send per decision, fire-and-forget: no repeat chain and no periodic re-emission. A lost
   * decision is absorbed by the cluster's coarse backstops (the App's hard TTL, the local TopK's
   * TTL authority when the Worker is down), not repaired per key.
   *
   * @param frameSender     hands one encoded frame to the tenant's sessions
   * @param identity        this process's node id and epoch, stamped on every decision
   * @param appProperties   shared {@code zeta.app-name} the frame is addressed to
   * @param metrics         detection meters
   * @param settings        the resolved detection settings
   * @return a new {@link WorkerBroadcaster}
   */
  @Bean
  @ConditionalOnMissingBean
  public WorkerBroadcaster workerBroadcaster(
    FrameSender frameSender,
    WorkerIdentity identity,
    ZetaAppProperties appProperties,
    WorkerDetectionMetrics metrics,
    DetectionSettings settings
  ) {
    // Every live HOT seat has a record, and a COOL dropped before the funnel leaves its record
    // behind. Four times the seat plus queue sizes keeps the cache above the number of keys the
    // detection plane can hold concurrently; the floor keeps small deployments comfortably bounded.
    long liveCapacity =
      (long) settings.maxActiveHotKeys() +
      properties.getBroadcast().getHotQueueCapacity() +
      properties.getBroadcast().getCoolQueueCapacity();
    long maxAcceptedEntries = Math.max(65_536L, 4L * liveCapacity);
    return new WorkerBroadcaster(
      frameSender,
      identity,
      appProperties.getAppName(),
      metrics,
      properties.getBroadcast().getMaxDecisionAgeMs(),
      maxAcceptedEntries
    );
  }

  /**
   * Starts every periodic Worker task once the context is fully refreshed, and cancels them on
   * shutdown.
   *
   * <p>Two tasks: the repair sweep on the data plane (long, in-memory walks) and the heartbeat
   * on the control plane.
   *
   * @param sweepTask         the window-reclamation and timer-repair sweep
   * @param heartbeatProducer the structured heartbeat sender
   * @param settings          the resolved detection settings (sweep cadence)
   * @param controlScheduler  the control-plane scheduler
   * @param dataPlaneScheduler the scheduler for the repair sweep
   * @return the lifecycle that owns every schedule
   */
  @Bean
  @ConditionalOnMissingBean
  public WorkerScheduling workerScheduling(
    SweepTask sweepTask,
    WorkerHeartbeatProducer heartbeatProducer,
    DetectionSettings settings,
    @Qualifier("workerControlScheduler") ScheduledExecutorService controlScheduler,
    @Qualifier("workerSweepScheduler") ScheduledExecutorService dataPlaneScheduler
  ) {
    long sweepInterval = settings.sweepIntervalMs();
    long heartbeatInterval = properties.getHeartbeat().getPingIntervalMs();
    return new WorkerScheduling(
      List.of(
        // first sweep one full interval after startup, never during it
        new WorkerScheduling.Task(dataPlaneScheduler, sweepTask::sweep, sweepInterval, sweepInterval, false),
        // First heartbeat immediately: the periodic grid is anchored at startup and a session already
        // connected hears this incarnation at once. A session that connects later learns it from the
        // heartbeat onSessionOpened sends, not from this tick. Fixed rate keeps a slow send from
        // stretching the period.
        new WorkerScheduling.Task(controlScheduler, heartbeatProducer::sendHeartbeat, 0L, heartbeatInterval, true)
      )
    );
  }

  /**
   * Owns the Worker's periodic tasks: starts them on {@link #start()} (context refreshed, every
   * bean published) and cancels them on {@link #stop()}.
   *
   * <p>{@link SmartLifecycle} rather than {@code @Scheduled}: a starter must not enable scheduling
   * in the host application, and the futures have to be cancellable.
   */
  public static final class WorkerScheduling implements SmartLifecycle {

    /**
     * One periodic task bound to the scheduler of its plane.
     *
     * @param scheduler      the pool the task runs on
     * @param body           the work
     * @param initialDelayMs delay before the first run; {@code periodMs <= 0} makes it one-shot
     * @param periodMs       period between runs, {@code <= 0} for a one-shot task
     * @param fixedRate      {@code true} schedules from the previous start (no drift from the run
     *                       time); {@code false} waits the period after the previous completion
     */
    record Task(
      ScheduledExecutorService scheduler,
      Runnable body,
      long initialDelayMs,
      long periodMs,
      boolean fixedRate
    ) {}

    @GuardedBy("this")
    private final List<ScheduledFuture<?>> futures = new ArrayList<>();

    private final List<Task> tasks;

    private volatile boolean running;

    WorkerScheduling(List<Task> tasks) {
      this.tasks = tasks;
    }

    @Override
    public synchronized void start() {
      if (running) {
        return;
      }

      running = true;
      for (Task task : tasks) {
        try {
          futures.add(schedule(task));
        } catch (Exception e) {
          // A Worker whose heartbeat or repair sweep cannot be scheduled is not a degraded Worker:
          // it either never joins the ring or silently leaks cool-down checks. Fail startup instead
          // of reporting isRunning=true with a dead capability.
          stop();
          throw new IllegalStateException(
            "Failed to schedule worker task (initialDelayMs=" +
              task.initialDelayMs() +
              ", periodMs=" +
              task.periodMs() +
              ")",
            e
          );
        }
      }
    }

    /** Schedules one task with its cadence; {@code periodMs <= 0} means one-shot. */
    private static ScheduledFuture<?> schedule(Task task) {
      ScheduledExecutorService scheduler = task.scheduler();
      return task.periodMs() <= 0
        ? scheduler.schedule(task.body(), task.initialDelayMs(), TimeUnit.MILLISECONDS)
        : task.fixedRate()
          ? scheduler.scheduleAtFixedRate(task.body(), task.initialDelayMs(), task.periodMs(), TimeUnit.MILLISECONDS)
          : scheduler.scheduleWithFixedDelay(
              task.body(),
              task.initialDelayMs(),
              task.periodMs(),
              TimeUnit.MILLISECONDS
            );
    }

    @Override
    public synchronized void stop() {
      running = false;
      for (ScheduledFuture<?> future : futures) {
        future.cancel(false);
      }
      futures.clear();
    }

    @Override
    public boolean isRunning() {
      return running;
    }

    /**
     * Starts last, after report consumers at {@code MAX_VALUE - 5}, and stops first, so heartbeats
     * cease before the consumers drain in-flight reports.
     */
    @Override
    public int getPhase() {
      return DEFAULT_PHASE;
    }
  }

  /**
   * This process's immutable identity: the node id plus the restart-detection epoch, incremented on
   * every start and persisted in {@code zeta.worker.epoch-file}.
   *
   * <p>The node id is resolved once, in order: {@code zeta.worker.node-id}, {@code INSTANCE_ID}
   * (the deployment-supplied identity: Kubernetes downward API, Nomad meta, ...). Only when both are
   * blank does {@link NodeIdentity#resolve(String, Integer)} generate a random id; that path is
   * logged at WARN because the default epoch file name changes on every restart — epoch persistence
   * resets, and the id Apps address this Worker by no longer matches their configuration.
   *
   * <p>A Worker reads no {@code zeta.local.*} identity: it serves applications, not an instance
   * (design decisions: scheduling).
   *
   * @return the identity every sender stamps
   */
  @Bean
  @ConditionalOnMissingBean
  public WorkerIdentity workerIdentity() {
    String configured = properties.getNodeId();
    if (configured == null || configured.isBlank()) {
      configured = System.getenv("INSTANCE_ID");
    }
    if (configured == null || configured.isBlank()) {
      log.warn(
        "Neither zeta.worker.node-id nor INSTANCE_ID is set: the Worker id is generated per start. " +
          "Epoch persistence resets on every restart, and an App that lists this Worker by node id " +
          "stops matching it; set zeta.worker.node-id (or INSTANCE_ID) to a stable value."
      );
    }
    NodeIdentity nodeIdentity = NodeIdentity.resolve(configured, null);
    // The heartbeat identity and the decision stamp must be the same text; a padded
    // INSTANCE_ID would otherwise enter the health view differently from the decision node.
    String workerId = nodeIdentity.instanceId().trim();
    String epochFile = properties.getEpochFile();
    Path epochPath = epochFile == null || epochFile.isBlank() ? null : Path.of(epochFile);
    return new WorkerIdentity(workerId, WorkerEpochStore.initEpoch(workerId, epochPath));
  }

  /**
   * Actuator support, isolated in its own configuration so the optional dependency is never
   * referenced from a top-level {@code @Bean} signature. A missing Actuator classpath or an AOT
   * scan therefore never links {@link HotKeyEndpoint}.
   */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(name = "org.springframework.boot.actuate.endpoint.annotation.Endpoint")
  static class ActuatorConfiguration {

    /**
     * Actuator endpoint for the detection plane.
     *
     * <p>Declared explicitly because {@code @Endpoint} is not a stereotype. The explicit bean name
     * keeps it distinct from the App-side {@code ZetaEndpoint} bean. The shipped
     * {@code application.yml} exposes only {@code health}; an operator opts in by adding
     * {@code hotkeyworker} to the web exposure include and mapping its path. The endpoint echoes the
     * queried key verbatim unless {@code zeta.monitor.redact-keys=true}, which renders it as a
     * process-local token.
     *
     * @param rules         the rule resolver
     * @param window        the effective window geometry
     * @param registry      the HOT set
     * @param cooling       the cool-down scheduler
     * @param detector      the window table
     * @param redactKeys    {@code zeta.monitor.redact-keys}: render the queried key as a token
     * @return a new {@link HotKeyEndpoint}
     */
    @Bean("hotKeyWorkerEndpoint")
    @ConditionalOnMissingBean
    public HotKeyEndpoint hotKeyEndpoint(
      RuleResolver rules,
      WindowGeometry window,
      HotKeyRegistry registry,
      CoolingScheduler cooling,
      SlidingWindowDetector detector,
      @Value("${zeta.monitor.redact-keys:false}") boolean redactKeys
    ) {
      return new HotKeyEndpoint(rules, window, registry, cooling, detector, KeyRedactor.of(!redactKeys));
    }
  }

  /**
   * Structured heartbeat producer: the Worker incarnation.
   *
   * <p>Reads the same immutable {@link WorkerIdentity} epoch that the broadcaster stamps, so the
   * values in the heartbeat and decision headers are identical, and hands the frame to the transport
   * so a data-plane stall cannot delay it.
   *
   * @param frameSender   hands one encoded heartbeat to the tenant's sessions
   * @param identity      this process's immutable node id and epoch
   * @param appProperties shared {@code zeta.app-name} stamped on the heartbeat
   * @return a new {@link WorkerHeartbeatProducer}
   */
  @Bean
  @ConditionalOnMissingBean
  public WorkerHeartbeatProducer workerHeartbeatProducer(
    FrameSender frameSender,
    WorkerIdentity identity,
    ZetaAppProperties appProperties
  ) {
    return new WorkerHeartbeatProducer(frameSender, identity, appProperties.getAppName());
  }

  /**
   * Builds the connect-time HOT snapshot a session receives when its downlink opens.
   *
   * <p>The transport's frame limit is resolved here rather than read per send: a chunk that exceeds
   * the peer's limit is refused with {@code RESOURCE_EXHAUSTED}, which resets the whole stream and
   * reconnects into the same oversize snapshot.
   *
   * @param registry      the authoritative HOT set
   * @param broadcaster   the accepted-decision ledger that proves a HOT reached the wire
   * @param identity      this process's node id and epoch, stamped on every chunk
   * @param appProperties the tenant the snapshot is addressed to
   * @param transport     the transport settings supplying the frame limit
   * @return a new {@link HotSnapshotPublisher}
   */
  @Bean
  @ConditionalOnMissingBean
  public HotSnapshotPublisher hotSnapshotPublisher(
    HotKeyRegistry registry,
    WorkerBroadcaster broadcaster,
    WorkerIdentity identity,
    ZetaAppProperties appProperties,
    TransportProperties transport
  ) {
    return new HotSnapshotPublisher(
      registry,
      broadcaster,
      identity,
      appProperties.getAppName(),
      transport.getMaxInboundMessageBytes()
    );
  }

  /**
   * Stream transport wiring: the Worker listens for
   * App uplinks and downlinks, dispatches reports to the detection pipeline, relays sync frames to
   * the tenant's sessions, and broadcasts decisions and heartbeats over those sessions.
   *
   * <p>The server bean starts with the context and stops with it; a bound port is part of the
   * Worker's readiness, so a failed bind fails startup rather than leaving a Worker that consumes
   * nothing.
   */
  @Configuration(proxyBeanMethods = false)
  static class GrpcWorkerTransportConfiguration {

    /**
     * Create the single-tenant stream endpoint.
     *
     * <p>The port is bound by {@link #grpcServerLifecycle} as the last lifecycle step, and this
     * bean's destroy method is what completes the sessions: the container destroys beans after
     * every {@code SmartLifecycle} has stopped, so the downlinks stay writable for the whole
     * shutdown right up to the final decision drain.
     *
     * @param transport     the transport settings
     * @param appProperties the tenant this Worker serves and stamps on broadcasts
     * @return an unstarted server
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public GrpcWorkerServer grpcWorkerServer(TransportProperties transport, ZetaAppProperties appProperties) {
      return new GrpcWorkerServer(transport.getPort(), TransportTuning.of(transport), appProperties.getAppName());
    }

    /**
     * Exposes Worker downlink session gauges and monotonic frame/session counters to Micrometer
     * when a {@link MeterRegistry} is present.
     *
     * @param server           the stream endpoint holding the session registry
     * @param registryProvider optional Micrometer registry
     * @return initializer binding the meters after singletons exist
     */
    @Bean
    public SmartInitializingSingleton grpcWorkerSessionMeters(
      GrpcWorkerServer server,
      ObjectProvider<MeterRegistry> registryProvider
    ) {
      return () ->
        registryProvider.ifAvailable(registry -> {
          SessionRegistry sessions = server.sessions();
          Gauge.builder("zeta.worker.sessions.active", sessions, SessionRegistry::size)
            .description("App instances currently holding a live downlink session")
            .register(registry);
          FunctionCounter.builder("zeta.worker.sessions.dropped.total", sessions, SessionRegistry::dropped)
            .description("Frames dropped because a session outbound queue was full or closed")
            .register(registry);
          FunctionCounter.builder("zeta.worker.sessions.opened.total", sessions, SessionRegistry::opened)
            .description("Cumulative downlink sessions opened since startup")
            .register(registry);
        });
    }

    /**
     * Registers the plane handlers and binds the port as the last lifecycle step.
     *
     * <p>The handlers need {@link ReportConsumer}, which needs the decision funnel, which needs the
     * frame channel over this server: registering after the singletons exist breaks that cycle
     * without lazy proxies, and starting here means no frame can arrive before its handler is
     * registered.
     *
     * <p>A {@link SmartLifecycle} rather than an initialization callback: the endpoint's phase is
     * above {@link DecisionDispatcher} (-20) and {@link CoolingScheduler} (-10), so the producer and
     * the cooling wheels are running before a frame can be dispatched.
     *
     * <p><b>Shutdown is split in two, because one phase cannot order both ends.</b> Stopping runs
     * highest phase first, so this bean — deliberately the last to start — would be the first to
     * stop, and closing it there completed every downlink before the wheels and the decision drain
     * had run. {@link #stop()} therefore only closes the port to new streams: the sessions stay
     * writable while {@link CoolingScheduler} stops and {@link DecisionDispatcher} sends what it
     * still holds. The sessions are completed by the server bean's {@code destroyMethod}, which the
     * container runs after every {@code SmartLifecycle} has stopped.
     *
     * @param server        the unstarted endpoint
     * @param consumer      the report consumer
     * @param heartbeat     the heartbeat producer, whose frame teaches a new session the incarnation
     * @param dispatcher    the decision drain, which produces the snapshot in send order
     * @param snapshots     the connect-time HOT set
     * @param appProperties the tenant key stamped on relays
     * @return the lifecycle that binds the stream port
     */
    @Bean
    public SmartLifecycle grpcServerLifecycle(
      GrpcWorkerServer server,
      ReportConsumer consumer,
      WorkerHeartbeatProducer heartbeat,
      DecisionDispatcher dispatcher,
      HotSnapshotPublisher snapshots,
      ZetaAppProperties appProperties
    ) {
      return new SmartLifecycle() {
        private volatile boolean running;
        /** The endpoint accepts handler registration only once, before its first start. */
        private boolean registered;

        @Override
        public void start() {
          if (running) {
            return;
          }
          if (registered) {
            throw new IllegalStateException("Worker stream endpoint cannot restart after it started");
          }
          registered = true;
          String appName = appProperties.getAppName();
          server.on(WireFrame.Tag.REPORT, consumer::onFrame);
          // Sync is a peer fan-out, not a Worker-local operation: the receiving Worker relays the
          // frame to its own sessions, which is how an App reaches instances connected to another
          // Worker. The relay reads only the tenant and the sender, then forwards the same encoded
          // bytes. The sender's own session is skipped: its local mutation already applied.
          server.on(WireFrame.Tag.SYNC, frame -> {
            WireCodec.SyncRoute route = WireCodec.peekSyncRoute(frame);
            String tenant = route.appName();
            if (!appName.equals(tenant)) {
              log.debug("Dropped sync frame for tenant '{}'; this Worker serves '{}'", tenant, appName);
              return;
            }
            server.broadcast(frame, route.originInstance());
          });
          // A session that just opened knows nothing: a decision broadcast before it connected is
          // gone for good, and the Worker stays on the already-hot fast path for the whole lease. The
          // heartbeat is the greeting — queued before the session is reachable, so no live decision
          // can precede it, and a snapshot grant from an incarnation the receiver has not recorded is
          // dropped as dead — and the snapshot is then produced on the decision drain, so no HOT can
          // be sent between two chunks of the snapshot that describes it.
          server.onSessionOpened(heartbeat::heartbeatFrame, session ->
            dispatcher.submitSnapshot(() -> snapshots.publish(session))
          );

          try {
            server.start();
          } catch (IOException e) {
            throw new IllegalStateException("Cannot bind the Worker stream port", e);
          }
          running = true;
        }

        @Override
        public void stop() {
          running = false;
          // Close the port only: the live downlinks must stay writable until the dispatcher's final
          // drain has run. The server bean's destroy method completes them.
          server.stopAccepting();
        }

        @Override
        public boolean isRunning() {
          return running;
        }

        /**
         * After every producer and consumer plane, so the last thing to start is the first to stop
         * accepting new work — while the sessions it already owns stay open for the drain behind it.
         *
         * @return the lifecycle phase
         */
        @Override
        public int getPhase() {
          return Integer.MAX_VALUE - 5;
        }
      };
    }

    /**
     * The outbound frame channel both Worker senders share: one encoded frame in, every session out.
     * A session whose outbound queue is full drops the frame rather than delaying the other sessions,
     * and the return value tells the producer whether any session accepted it.
     *
     * @param server the endpoint holding the sessions
     * @return the fan-out channel
     */
    @Bean
    @ConditionalOnMissingBean
    public FrameSender frameSender(GrpcWorkerServer server) {
      return server::broadcast;
    }
  }
}
