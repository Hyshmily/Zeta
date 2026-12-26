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
import io.github.hyshmily.zeta.autoconfigure.ZetaMonitorProperties;
import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.transport.FrameSender;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.worker.GrpcWorkerServer;
import io.github.hyshmily.zeta.transport.grpc.worker.SessionRegistry;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.executor.PeriodicScheduler;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.github.hyshmily.zeta.worker.detection.DetectionPipeline;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingScheduler;
import io.github.hyshmily.zeta.worker.detection.lifecycle.CoolingWheels;
import io.github.hyshmily.zeta.worker.detection.lifecycle.HotKeyRegistry;
import io.github.hyshmily.zeta.worker.detection.rule.RuleReloader;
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
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.github.hyshmily.zeta.worker.metrics.WorkerDetectionMetrics;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.actuate.autoconfigure.endpoint.condition.ConditionalOnAvailableEndpoint;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * Auto-configuration for the standalone hot-key Worker, active when {@code zeta.worker.enabled=true}.
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "true")
@EnableConfigurationProperties(
  { WorkerProperties.class, ZetaAppProperties.class, ZetaMonitorProperties.class, TransportProperties.class }
)
@RequiredArgsConstructor
@Slf4j
public class WorkerAutoConfiguration {

  private final WorkerProperties properties;

  /** Dedicated single-thread scheduler for heartbeat emission. */
  @Bean(name = "workerControlScheduler", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "workerControlScheduler")
  public ScheduledExecutorService workerControlScheduler() {
    return new PeriodicScheduler(1, new ZetaThreadFactory("zeta-worker-control"));
  }

  /** Dedicated single-thread scheduler for window reclamation and timer-wheel repair sweeps. */
  @Bean(name = "workerSweepScheduler", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "workerSweepScheduler")
  public ScheduledExecutorService workerSweepScheduler() {
    return new PeriodicScheduler(1, new ZetaThreadFactory("zeta-worker-sweep"));
  }

  /** Validates and resolves {@link WorkerProperties} once at startup. */
  @Bean
  @ConditionalOnMissingBean
  public DetectionSettings detectionSettings() {
    DetectionSettings settings = DetectionSettings.of(properties);
    RuleSet ruleSet = settings.ruleSet();
    log.info(
      "Worker detection: enabled={}, window={}ms/{} (slice {}ms), maxTrackedKeys={}, maxHotKeys={}, rules={}, rulesHash={}, minHotCount={}, wheels={}",
      settings.enabled(),
      settings.window().windowMs(),
      settings.window().alignedSlices(),
      settings.window().sliceMs(),
      settings.maxTrackedKeys(),
      settings.maxHotKeys(),
      ruleSet.rules().size(),
      ruleSet.hash(),
      ruleSet.minHotCount(),
      settings.coolingThreads()
    );
    return settings;
  }

  @Bean
  @ConditionalOnMissingBean
  public WindowGeometry windowGeometry(DetectionSettings settings) {
    return settings.window();
  }

  @Bean
  @ConditionalOnMissingBean
  public SlidingWindowDetector slidingWindowDetector(DetectionSettings settings) {
    int admitThreshold =
      settings.maxTrackedKeys() > 0L ? SlidingWindowDetector.admitThresholdFor(settings.ruleSet().minHotCount()) : 0;
    return new SlidingWindowDetector(settings.window(), settings.maxTrackedKeys(), admitThreshold);
  }

  @Bean
  @ConditionalOnMissingBean
  public RuleResolver ruleResolver(
    DetectionSettings settings,
    WorkerDetectionMetrics metrics,
    WindowGeometry window,
    SlidingWindowDetector detector
  ) {
    return new RuleResolver(settings.ruleSet(), settings.maxHotKeys(), metrics, window, ruleSet ->
      detector.setAdmitThreshold(
        settings.maxTrackedKeys() > 0L ? SlidingWindowDetector.admitThresholdFor(ruleSet.minHotCount()) : 0
      )
    );
  }

  @Bean(destroyMethod = "close")
  @ConditionalOnMissingBean
  public WorkerConfigReloader workerConfigReloader(
    Environment environment,
    TransportProperties transportProperties,
    WindowGeometry window,
    RuleResolver ruleResolver,
    GrpcWorkerServer grpcWorkerServer
  ) {
    return new WorkerConfigReloader(
      properties,
      environment,
      window,
      ruleResolver,
      grpcWorkerServer,
      transportProperties.normalizedAuthTokens()
    );
  }

  @Bean
  @ConditionalOnMissingBean
  public WorkerGracefulShutdown workerGracefulShutdown(ApplicationEventPublisher eventPublisher) {
    return new WorkerGracefulShutdown(eventPublisher, properties.shutdownDrainDelayMillis());
  }

  @Bean
  @ConditionalOnMissingBean
  public WorkerDetectionMetrics workerDetectionMetrics(ObjectProvider<MeterRegistry> meterRegistry) {
    return new WorkerDetectionMetrics(meterRegistry.getIfAvailable());
  }

  @Bean(name = "workerDecisionVersionCounter")
  @ConditionalOnMissingBean(name = "workerDecisionVersionCounter")
  public AtomicLong workerDecisionVersionCounter() {
    return new AtomicLong(0L);
  }

  @Bean
  @ConditionalOnMissingBean
  public HotKeyRegistry hotKeyRegistry(
    DetectionSettings settings,
    WorkerDetectionMetrics metrics,
    @Qualifier("workerDecisionVersionCounter") AtomicLong decisionVersion,
    SlidingWindowDetector detector,
    CoolingWheels wheels
  ) {
    return new HotKeyRegistry(settings.maxHotKeys(), metrics, decisionVersion, detector::windowSumAt, wheels);
  }

  @Bean
  @ConditionalOnMissingBean
  public CoolingWheels coolingWheels(DetectionSettings settings) {
    return new CoolingWheels(settings.coolingThreads());
  }

  @Bean
  @ConditionalOnMissingBean
  public DecisionDispatcher decisionDispatcher(
    DetectionSettings settings,
    WorkerBroadcaster broadcaster,
    WorkerDetectionMetrics metrics,
    HotKeyRegistry registry
  ) {
    int queueCapacity = Math.max(DetectionSettings.MIN_QUEUE_CAPACITY, settings.maxHotKeys());
    return new DecisionDispatcher(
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
  }

  @Bean
  @ConditionalOnMissingBean
  public CoolingScheduler coolingScheduler(
    CoolingWheels wheels,
    HotKeyRegistry registry,
    DecisionDispatcher dispatcher
  ) {
    return new CoolingScheduler(wheels, registry, dispatcher);
  }

  @Bean
  public SmartInitializingSingleton workerDetectionMeterBinder(
    WorkerDetectionMetrics metrics,
    SlidingWindowDetector detector,
    HotKeyRegistry registry,
    DecisionDispatcher dispatcher,
    CoolingWheels wheels
  ) {
    return () ->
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
  }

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

  @Bean
  @ConditionalOnMissingBean
  public ReportConsumer reportConsumer(
    DetectionPipeline pipeline,
    WorkerIdentity identity,
    WorkerDetectionMetrics metrics,
    ZetaAppProperties appProperties
  ) {
    return new ReportConsumer(pipeline, identity.epoch(), metrics, appProperties.getAppName());
  }

  private static void runSweep(DetectionPipeline pipeline) {
    try {
      int repaired = pipeline.sweep();
      if (repaired > 0) {
        log.debug("Detection sweep re-linked {} overdue cool-down check(s)", repaired);
      }
    } catch (Exception e) {
      log.error("Scheduled detection sweep failed", e);
    }
  }

  @Bean
  @ConditionalOnMissingBean
  public WorkerBroadcaster workerBroadcaster(
    FrameSender frameSender,
    WorkerIdentity identity,
    ZetaAppProperties appProperties,
    WorkerDetectionMetrics metrics,
    DetectionSettings settings
  ) {
    int queueCapacity = Math.max(DetectionSettings.MIN_QUEUE_CAPACITY, settings.maxHotKeys());
    long liveCapacity = (long) settings.maxHotKeys() + 2L * queueCapacity;
    long maxAcceptedEntries = Math.max(65_536L, 4L * liveCapacity);
    return new WorkerBroadcaster(
      frameSender,
      identity,
      appProperties.getAppName(),
      metrics,
      DetectionSettings.MAX_DECISION_AGE_MS,
      maxAcceptedEntries
    );
  }

  @Bean
  @ConditionalOnMissingBean
  public WorkerScheduling workerScheduling(
    DetectionPipeline pipeline,
    SlidingWindowDetector detector,
    WorkerHeartbeatProducer heartbeatProducer,
    DetectionSettings settings,
    @Qualifier("workerControlScheduler") ScheduledExecutorService controlScheduler,
    @Qualifier("workerSweepScheduler") ScheduledExecutorService dataPlaneScheduler
  ) {
    long sweepInterval = settings.sweepIntervalMs();
    long reliefInterval = Math.max(1L, settings.window().windowMs());
    long heartbeatInterval = properties.heartbeatIntervalMillis();
    AtomicLong lastReliefAtMs = new AtomicLong(Long.MIN_VALUE / 2L);
    detector.setOnRelief(() -> {
      long now = TimeSource.monotonicMillis();
      long previous = lastReliefAtMs.get();
      if (now - previous < reliefInterval || !lastReliefAtMs.compareAndSet(previous, now)) {
        return;
      }
      try {
        dataPlaneScheduler.execute(() -> runSweep(pipeline));
      } catch (RejectedExecutionException ignored) {
        // Scheduler is shutting down; the next restart or sweep owns cleanup.
      }
    });
    return new WorkerScheduling(
      List.of(
        new WorkerScheduling.Task(dataPlaneScheduler, () -> runSweep(pipeline), sweepInterval, sweepInterval, false),
        new WorkerScheduling.Task(controlScheduler, heartbeatProducer::sendHeartbeat, 0L, heartbeatInterval, true)
      )
    );
  }

  /** Starts periodic Worker tasks on context refresh and cancels them on shutdown. */
  public static final class WorkerScheduling implements SmartLifecycle {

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

    private static ScheduledFuture<?> schedule(Task task) {
      ScheduledExecutorService scheduler = task.scheduler();
      return task.fixedRate()
        ? scheduler.scheduleAtFixedRate(task.body(), task.initialDelayMs(), task.periodMs(), TimeUnit.MILLISECONDS)
        : scheduler.scheduleWithFixedDelay(task.body(), task.initialDelayMs(), task.periodMs(), TimeUnit.MILLISECONDS);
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

    @Override
    public int getPhase() {
      return Integer.MAX_VALUE - 2;
    }
  }

  /**
   * Resolves the Worker's immutable identity and increments its persisted epoch.
   *
   * <p>Fallback order: {@code zeta.worker.node-id} → {@code INSTANCE_ID} → {@code HOSTNAME} (when
   * {@code KUBERNETES_SERVICE_HOST} is set or {@code HOSTNAME} is not a 12-hex Docker container ID)
   * → random {@code worker-<uuid8>} with a WARN log.
   */
  @Bean
  @ConditionalOnMissingBean
  public WorkerIdentity workerIdentity() {
    String workerId = resolveWorkerId(properties.getNodeId(), System::getenv);
    String epochFile = properties.getEpochFile();
    Path epochPath = epochFile == null || epochFile.isBlank() ? null : Path.of(epochFile.trim());
    return new WorkerIdentity(workerId, WorkerEpochStore.initEpoch(workerId, epochPath));
  }

  static String resolveWorkerId(@Nullable String configuredNodeId, Function<String, @Nullable String> env) {
    if (configuredNodeId != null && !configuredNodeId.isBlank()) {
      return configuredNodeId.trim();
    }
    String instanceId = env.apply("INSTANCE_ID");
    if (instanceId != null && !instanceId.isBlank()) {
      return instanceId.trim();
    }
    String hostname = env.apply("HOSTNAME");
    String k8sHost = env.apply("KUBERNETES_SERVICE_HOST");
    if (hostname != null && !hostname.isBlank()) {
      String trimmedHost = hostname.trim();
      boolean inKubernetes = k8sHost != null && !k8sHost.isBlank();
      if (inKubernetes || !isDockerContainerId(trimmedHost)) {
        return trimmedHost;
      }
    }
    String generated = "worker-" + UUID.randomUUID().toString().substring(0, 8);
    log.warn(
      "No stable Worker node id resolved (zeta.worker.node-id, INSTANCE_ID, or non-ephemeral HOSTNAME): " +
        "generated '{}'. Consistent-hash ring stability and epoch continuity reset on every restart.",
      generated
    );
    return generated;
  }

  static boolean isDockerContainerId(String value) {
    if (value.length() != 12) {
      return false;
    }
    for (int i = 0; i < 12; i++) {
      char c = value.charAt(i);
      boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
      if (!hex) {
        return false;
      }
    }
    return true;
  }

  /** Actuator endpoint isolated so missing Actuator classes never fail context startup. */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(name = "org.springframework.boot.actuate.endpoint.annotation.Endpoint")
  static class ActuatorConfiguration {

    @Bean("zetaWorkerEndpoint")
    @ConditionalOnAvailableEndpoint(endpoint = ZetaWorkerEndpoint.class)
    @ConditionalOnMissingBean
    public ZetaWorkerEndpoint zetaWorkerEndpoint(
      RuleResolver rules,
      WindowGeometry window,
      HotKeyRegistry registry,
      CoolingWheels wheels,
      SlidingWindowDetector detector,
      ZetaMonitorProperties monitor,
      WorkerIdentity identity,
      ZetaAppProperties appProperties,
      GrpcWorkerServer server,
      ObjectProvider<RuleReloader> reloaderProvider
    ) {
      return new ZetaWorkerEndpoint(
        rules,
        window,
        registry,
        wheels,
        detector,
        KeyRedactor.of(!monitor.isRedactKeys()),
        identity,
        appProperties.getAppName(),
        server.sessions(),
        reloaderProvider.getIfAvailable(),
        server::verifyAuthToken
      );
    }
  }

  @Bean
  @ConditionalOnMissingBean
  public WorkerHeartbeatProducer workerHeartbeatProducer(
    FrameSender frameSender,
    WorkerIdentity identity,
    ZetaAppProperties appProperties
  ) {
    return new WorkerHeartbeatProducer(frameSender, identity, appProperties.getAppName());
  }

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
      transport.maxFrameBytes()
    );
  }

  /** gRPC stream transport server, session meters, and two-phase shutdown lifecycle. */
  @Configuration(proxyBeanMethods = false)
  static class GrpcWorkerTransportConfiguration {

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public GrpcWorkerServer grpcWorkerServer(
      TransportProperties transport,
      ZetaAppProperties appProperties,
      ObjectProvider<SslBundles> sslBundles
    ) {
      if (appProperties.isDefaultAppName()) {
        log.warn(
          "zeta.app-name is the shared default '{}': every application using it is one tenant. " +
            "Set a unique zeta.app-name per application.",
          ZetaAppProperties.DEFAULT_APP_NAME
        );
      }
      return new GrpcWorkerServer(
        transport.getPort(),
        TransportTuning.of(transport),
        appProperties.getAppName(),
        transport.normalizedAuthTokens(),
        transport.getTls(),
        sslBundles.getIfAvailable()
      );
    }

    @Bean
    public SmartInitializingSingleton grpcWorkerSessionMeters(
      GrpcWorkerServer server,
      ObjectProvider<MeterRegistry> registryProvider
    ) {
      return () ->
        registryProvider.ifAvailable(registry -> {
          SessionRegistry sessions = server.sessions();
          Gauge.builder("zeta.worker.sessions.active", sessions, SessionRegistry::size)
            .baseUnit("sessions")
            .description("App instances currently holding a live downlink session")
            .register(registry);
          FunctionCounter.builder("zeta.worker.sessions.dropped", sessions, SessionRegistry::dropped)
            .baseUnit("frames")
            .description("Frames dropped because a session outbound queue was full or closed")
            .register(registry);
          FunctionCounter.builder("zeta.worker.sessions.opened", sessions, SessionRegistry::opened)
            .baseUnit("sessions")
            .description("Cumulative downlink sessions opened since startup")
            .register(registry);
        });
    }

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

        @GuardedBy("this")
        private boolean registered;

        @Override
        public synchronized void start() {
          if (running) {
            return;
          }
          if (registered) {
            throw new IllegalStateException("Worker stream endpoint cannot restart after it started");
          }
          registered = true;
          String appName = appProperties.getAppName();
          byte[] tenantField = WireCodec.encodedNullableString(appName);
          server.on(WireFrame.Tag.REPORT, consumer::onFrame);
          server.on(WireFrame.Tag.SYNC, frame -> {
            if (!WireCodec.matchesSyncTenant(frame, tenantField)) {
              if (log.isDebugEnabled()) {
                log.debug(
                  "Dropped sync frame for tenant '{}'; this Worker serves '{}'",
                  WireCodec.peekSyncRoute(frame).appName(),
                  appName
                );
              }
              return;
            }
            String origin = WireCodec.syncOriginInstance(
              frame,
              tenantField.length,
              server.currentPeerInstanceId(),
              null
            );
            server.broadcast(frame, origin);
          });
          dispatcher.setSnapshotPublisher(snapshots::publishAll);
          server.onSessionOpened(heartbeat::heartbeatFrame, dispatcher::submitSnapshot);
          try {
            server.start();
          } catch (IOException e) {
            throw new IllegalStateException("Cannot bind the Worker stream port", e);
          }
          running = true;
        }

        @Override
        public synchronized void stop() {
          running = false;
          server.stopAccepting();
        }

        @Override
        public boolean isRunning() {
          return running;
        }

        @Override
        public int getPhase() {
          return Integer.MAX_VALUE - 5;
        }
      };
    }

    @Bean
    @ConditionalOnMissingBean
    public FrameSender frameSender(GrpcWorkerServer server) {
      return server::broadcast;
    }
  }
}
