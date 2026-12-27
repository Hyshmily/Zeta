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
import io.github.hyshmily.zeta.worker.detection.window.SlidingWindowDetector;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerEpochStore;
import io.github.hyshmily.zeta.worker.dispatch.connection.WorkerIdentity;
import io.github.hyshmily.zeta.worker.endpoint.ZetaWorkerEndpoint;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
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
 *
 * <p>Both single-tenant and multi-tenant modes flow through one {@link TenantRuntimes} registry;
 * the gRPC server, node identity, cooling wheels/scheduler, and control/sweep schedulers are shared.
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

  /** Shared striped cool-down wheels serving every tenant runtime. */
  @Bean
  @ConditionalOnMissingBean
  public CoolingWheels coolingWheels() {
    return new CoolingWheels(DetectionSettings.autoCoolingThreads());
  }

  /** Shared cool-down scheduler routing each due entry via its binding's {@code CoolingTarget}. */
  @Bean
  @ConditionalOnMissingBean
  public CoolingScheduler coolingScheduler(CoolingWheels wheels) {
    return new CoolingScheduler(wheels);
  }

  /** Unified per-tenant runtimes for both single-tenant and multi-tenant deployments. */
  @Bean(destroyMethod = "close")
  @ConditionalOnMissingBean
  public TenantRuntimes tenantRuntimes(
    ZetaAppProperties appProperties,
    TransportProperties transportProperties,
    Environment environment,
    WorkerIdentity identity,
    GrpcWorkerServer server,
    ObjectProvider<FrameSender> frameSenderProvider,
    CoolingWheels wheels,
    ObjectProvider<MeterRegistry> meterRegistryProvider
  ) {
    FrameSender provided = frameSenderProvider.getIfAvailable();
    FrameSender customSender = provided instanceof ServerFrameSender ? null : provided;
    return TenantRuntimes.create(
      properties,
      appProperties,
      transportProperties,
      environment,
      identity,
      server,
      customSender,
      wheels,
      meterRegistryProvider.getIfAvailable()
    );
  }

  /** Starts and stops every tenant's {@code DecisionDispatcher} in phase {@code MAX_VALUE - 20}. */
  @Bean
  public SmartLifecycle tenantDispatchersLifecycle(TenantRuntimes runtimes) {
    return new TenantGroupLifecycle(
      Integer.MAX_VALUE - 20,
      () -> {
        for (TenantRuntime runtime : runtimes.all()) {
          runtime.dispatcher().start();
        }
      },
      () -> {
        for (TenantRuntime runtime : runtimes.all()) {
          try {
            runtime.dispatcher().stop();
          } catch (RuntimeException e) {
            log.warn("Failed stopping dispatcher for tenant '{}'", runtime.appName(), e);
          }
        }
      }
    );
  }

  /** Starts and stops every tenant's {@link WorkerConfigReloader} in phase {@link WorkerConfigReloader#PHASE}. */
  @Bean
  public SmartLifecycle tenantReloadersLifecycle(TenantRuntimes runtimes) {
    return new TenantGroupLifecycle(
      WorkerConfigReloader.PHASE,
      () -> {
        for (TenantRuntime runtime : runtimes.all()) {
          runtime.reloader().start();
        }
      },
      () -> {
        for (TenantRuntime runtime : runtimes.all()) {
          try {
            runtime.reloader().stop();
          } catch (RuntimeException e) {
            log.warn("Failed stopping reloader for tenant '{}'", runtime.appName(), e);
          }
        }
      }
    );
  }

  @Bean
  @ConditionalOnMissingBean
  public WorkerGracefulShutdown workerGracefulShutdown(
    ApplicationEventPublisher eventPublisher,
    TenantRuntimes runtimes
  ) {
    return new WorkerGracefulShutdown(eventPublisher, properties.shutdownDrainDelayMillis(), runtimes::markDraining);
  }

  private static void runSweep(TenantRuntime runtime) {
    try {
      int repaired = runtime.pipeline().sweep();
      if (repaired > 0) {
        log.debug("Detection sweep for '{}' re-linked {} overdue cool-down check(s)", runtime.appName(), repaired);
      }
    } catch (Exception e) {
      log.error("Scheduled detection sweep failed for tenant '{}'", runtime.appName(), e);
    }
  }

  @Bean
  @ConditionalOnMissingBean
  public WorkerScheduling workerScheduling(
    TenantRuntimes runtimes,
    @Qualifier("workerControlScheduler") ScheduledExecutorService controlScheduler,
    @Qualifier("workerSweepScheduler") ScheduledExecutorService dataPlaneScheduler
  ) {
    long heartbeatInterval = properties.heartbeatIntervalMillis();
    List<WorkerScheduling.Task> tasks = new ArrayList<>(runtimes.size() * 2);
    for (TenantRuntime runtime : runtimes.all()) {
      DetectionSettings settings = runtime.settings();
      long sweepInterval = settings.sweepIntervalMs();
      long reliefInterval = Math.max(1L, settings.window().windowMs());
      SlidingWindowDetector detector = runtime.detector();
      DetectionPipeline pipeline = runtime.pipeline();
      AtomicLong lastReliefAtMs = new AtomicLong(Long.MIN_VALUE / 2L);
      detector.setOnRelief(() -> {
        long now = TimeSource.monotonicMillis();
        long previous = lastReliefAtMs.get();
        if (now - previous < reliefInterval || !lastReliefAtMs.compareAndSet(previous, now)) {
          return;
        }
        try {
          dataPlaneScheduler.execute(() -> {
            try {
              pipeline.sweep();
            } catch (Exception e) {
              log.error("Relief detection sweep failed for tenant '{}'", runtime.appName(), e);
            }
          });
        } catch (RejectedExecutionException ignored) {
          // Scheduler is shutting down; the next restart or sweep owns cleanup.
        }
      });
      tasks.add(
        new WorkerScheduling.Task(dataPlaneScheduler, () -> runSweep(runtime), sweepInterval, sweepInterval, false)
      );
      tasks.add(
        new WorkerScheduling.Task(controlScheduler, runtime.heartbeat()::sendHeartbeat, 0L, heartbeatInterval, true)
      );
    }
    return new WorkerScheduling(tasks);
  }

  /** Serializes start/stop of a group of per-tenant lifecycle components. */
  static final class TenantGroupLifecycle implements SmartLifecycle {

    private final ReentrantLock lock = new ReentrantLock();
    private final Runnable onStart;
    private final Runnable onStop;
    private final int phase;

    private volatile boolean running;

    TenantGroupLifecycle(int phase, Runnable onStart, Runnable onStop) {
      this.phase = phase;
      this.onStart = onStart;
      this.onStop = onStop;
    }

    @Override
    public void start() {
      lock.lock();
      try {
        if (running) {
          return;
        }
        try {
          onStart.run();
        } catch (RuntimeException e) {
          onStop.run();
          throw e;
        }
        running = true;
      } finally {
        lock.unlock();
      }
    }

    @Override
    public void stop() {
      lock.lock();
      try {
        running = false;
        onStop.run();
      } finally {
        lock.unlock();
      }
    }

    @Override
    public boolean isRunning() {
      return running;
    }

    @Override
    public int getPhase() {
      return phase;
    }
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
      TenantRuntimes runtimes,
      CoolingWheels wheels,
      ZetaMonitorProperties monitor,
      WorkerIdentity identity,
      GrpcWorkerServer server
    ) {
      return new ZetaWorkerEndpoint(
        runtimes.endpointViews(server, wheels),
        KeyRedactor.of(!monitor.isRedactKeys()),
        identity
      );
    }
  }

  /** Marker wrapper distinguishing the auto-configured server sender from a user-supplied bean. */
  private record ServerFrameSender(GrpcWorkerServer server) implements FrameSender {
    @Override
    public int send(WireFrame frame) {
      return server.broadcast(frame);
    }
  }

  /** gRPC stream transport server, session meters, and two-phase shutdown lifecycle. */
  @Configuration(proxyBeanMethods = false)
  static class GrpcWorkerTransportConfiguration {

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public GrpcWorkerServer grpcWorkerServer(
      WorkerProperties properties,
      TransportProperties transport,
      ZetaAppProperties appProperties,
      ObjectProvider<SslBundles> sslBundles
    ) {
      Map<String, List<String>> tenantTokens = TenantRuntimes.resolveTenantAuthTokens(
        properties,
        appProperties,
        transport
      );
      if (properties.getTenants().isEmpty() && appProperties.isDefaultAppName()) {
        log.warn(
          "zeta.app-name is the shared default '{}': every application using it is one tenant. " +
            "Set a unique zeta.app-name per application.",
          ZetaAppProperties.DEFAULT_APP_NAME
        );
      }
      return new GrpcWorkerServer(
        transport.getPort(),
        TransportTuning.of(transport),
        tenantTokens,
        transport.getTls(),
        sslBundles.getIfAvailable()
      );
    }

    @Bean
    public SmartInitializingSingleton grpcWorkerSessionMeters(
      GrpcWorkerServer server,
      TenantRuntimes runtimes,
      ObjectProvider<MeterRegistry> registryProvider
    ) {
      return () ->
        registryProvider.ifAvailable(registry -> {
          for (String tenant : runtimes.names()) {
            SessionRegistry sessions = server.sessions(tenant);
            Gauge.builder("zeta.worker.sessions.active", sessions, SessionRegistry::size)
              .tag("app", tenant)
              .baseUnit("sessions")
              .description("App instances currently holding a live downlink session")
              .register(registry);
            FunctionCounter.builder("zeta.worker.sessions.dropped", sessions, SessionRegistry::dropped)
              .tag("app", tenant)
              .baseUnit("frames")
              .description("Frames dropped because a session outbound queue was full or closed")
              .register(registry);
            FunctionCounter.builder("zeta.worker.sessions.opened", sessions, SessionRegistry::opened)
              .tag("app", tenant)
              .baseUnit("sessions")
              .description("Cumulative downlink sessions opened since startup")
              .register(registry);
          }
        });
    }

    @Bean
    public SmartLifecycle grpcServerLifecycle(GrpcWorkerServer server, TenantRuntimes runtimes) {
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
          server.on(WireFrame.Tag.REPORT, (tenant, frame) -> {
            TenantRuntime runtime = runtimes.get(tenant);
            if (runtime != null) {
              runtime.reportConsumer().onFrame(frame);
            }
          });
          server.on(WireFrame.Tag.SYNC, (tenant, frame) -> {
            TenantRuntime runtime = runtimes.get(tenant);
            if (runtime == null) {
              return;
            }
            byte[] tenantField = runtime.tenantField();
            if (!WireCodec.matchesSyncTenant(frame, tenantField)) {
              if (log.isDebugEnabled()) {
                log.debug(
                  "Dropped sync frame for tenant '{}'; connection is bound to '{}'",
                  WireCodec.peekSyncRoute(frame).appName(),
                  tenant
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
            server.broadcast(tenant, frame, origin);
          });
          for (TenantRuntime runtime : runtimes.all()) {
            runtime.dispatcher().setSnapshotPublisher(runtime.snapshots()::publishAll);
          }
          server.onSessionOpened(
            tenant -> runtimes.require(tenant).heartbeat().heartbeatFrame(),
            (tenant, sender) -> runtimes.require(tenant).dispatcher().submitSnapshot(sender)
          );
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
      return new ServerFrameSender(server);
    }
  }
}
