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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaDetectorProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaLoadProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaReportProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.BroadcastBuffer;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.HeatContextFactory;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatPolicy;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.policy.DefaultKeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.reporting.DefaultKeyReporter;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcAppLinks;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcReportSink;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcSyncSink;
import io.github.hyshmily.zeta.transport.grpc.app.GrpcTransport;
import io.github.hyshmily.zeta.transport.grpc.app.TransportTestAccess;
import io.github.hyshmily.zeta.transport.grpc.protocol.TransportMethods;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.executor.PeriodicScheduler;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.stub.MetadataUtils;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** In-process full App runtime wired with reporter, KeepWarm, sync, decision listener, and gRPC links. */
public final class E2EApp implements AutoCloseable {

  private final List<GrpcTransport> openedTransports = new CopyOnWriteArrayList<>();
  private final List<ManagedChannel> channels = new CopyOnWriteArrayList<>();
  private final AtomicBoolean closed = new AtomicBoolean();
  private final CircuitBreakerRegistry breakerRegistry;
  private final Cache<String, CacheEntry> rawCache;
  private final ScheduledExecutorService scheduler;
  private final ExecutorService workerExecutor;
  private final DefaultKeyReporter reporter;
  private final SyncReceiver syncListener;
  private final BroadcastBuffer broadcastBuffer;
  private final WorkerListener workerListener;
  private final AppDownlinkRouter downlinkRouter;
  private final MonotonicStampClock stampClock;
  private final KeyPolicyStore policyStore;
  private final AccessCounter accessCounter;
  private final HeatDirectory heatDirectory;
  private final ClusterHealth clusterHealth;
  private final ConsistentHashRing ring;
  private final SingleFlight singleFlight;
  private final GrpcAppLinks links;
  private final NodeIdentity identity;
  private final HeavyKeeper heavyKeeper;
  private final HotKeyCache cache;
  private final DefaultZeta zeta;
  private final KeepWarm keepWarm;
  private final String appName;

  E2EApp(Spec spec, WorkerDiscovery discovery, ScheduledExecutorService reconnector, ExecutorService appCallExecutor) {
    this.appName = spec.appName;
    ZetaCacheProperties cacheProperties = new ZetaCacheProperties();
    ZetaLoadProperties loadProperties = new ZetaLoadProperties();
    ZetaDetectorProperties detectorProperties = new ZetaDetectorProperties();
    ZetaReportProperties reportProperties = new ZetaReportProperties();
    ZetaWarmProperties warmProperties = new ZetaWarmProperties();
    ZetaCircuitBreakerProperties breakerProperties = new ZetaCircuitBreakerProperties();
    ZetaClusterProperties clusterProperties = new ZetaClusterProperties();
    detectorProperties.setMinCount(spec.localMinCount);
    detectorProperties.setInterval(Duration.ofMillis(spec.detectIntervalMs));
    reportProperties.setInterval(Duration.ofMillis(spec.reportIntervalMs));
    clusterProperties.setHeartbeatTimeout(Duration.ofMillis(spec.heartbeatTimeoutMs));
    clusterProperties.setMinAliveWorkers(spec.minAliveWorkers);
    spec.cachePropertiesCustomizer.accept(cacheProperties);

    CacheSyncProperties syncProperties = new CacheSyncProperties();
    syncProperties.setFlushDelay(Duration.ofMillis(spec.syncFlushDelayMs));
    syncProperties.setJitter(Duration.ofMillis(spec.jitterMs));

    DecisionProperties workerProperties = new DecisionProperties();
    workerProperties.setJitter(Duration.ofMillis(spec.jitterMs));

    this.scheduler = new PeriodicScheduler(2, new ZetaThreadFactory("zeta-e2e-app-sched"));
    this.workerExecutor = Executors.newFixedThreadPool(2, new ZetaThreadFactory("zeta-e2e-app-work"));
    this.identity = NodeIdentity.resolve(spec.instanceId, spec.nodeId);
    this.stampClock = new MonotonicStampClock(identity.nodeId(), ZetaClusterProperties.CLOCK_MAX_FORWARD_DRIFT_MS);
    this.clusterHealth = new ClusterHealth(spec.heartbeatTimeoutMs, 0L, false, 0L, spec.minAliveWorkers);
    this.ring = new ConsistentHashRing(spec.virtualNodes);
    this.heatDirectory = new HeatDirectory(
      ZetaWarmProperties.MAX_CLUSTER_LEASES,
      ZetaWarmProperties.COOL_TOMBSTONE_MS,
      workerExecutor,
      clusterHealth,
      ring
    );
    this.heavyKeeper = new HeavyKeeper(
      detectorProperties.getTopK(),
      ZetaDetectorProperties.WIDTH,
      ZetaDetectorProperties.DEPTH,
      ZetaDetectorProperties.DECAY,
      detectorProperties.getMinCount(),
      ZetaDetectorProperties.EXPELLED_QUEUE_CAPACITY,
      ZetaDetectorProperties.SKETCH_WINDOW_COUNT,
      true
    );
    HotKeyDetector detector = new HotKeyDetector(heavyKeeper);
    HeatView heatView = new HeatView(heatDirectory, detector, clusterHealth);
    this.policyStore = new KeyPolicyStore(cacheProperties, warmProperties);
    KeyPolicyRegistry policyRegistry = DefaultKeyPolicyRegistry.create(policyStore);
    spec.policyConfigurer.accept(policyRegistry);
    policyStore.validateAndFreeze();
    this.breakerRegistry = new CircuitBreakerRegistry(
      breakerProperties,
      ZetaCircuitBreakerProperties.MAX_SHARDS,
      policyStore
    );

    this.rawCache = Caffeine.newBuilder()
      .maximumSize(cacheProperties.getMaxSize())
      .recordStats()
      .ticker(() -> TimeUnit.MILLISECONDS.toNanos(TimeSource.monotonicMillis()))
      .build();
    EntryLifecycle entryLifecycle = new EntryLifecycle(rawCache, cacheProperties);
    this.singleFlight = new SingleFlight(
      ZetaLoadProperties.IN_FLIGHT_MAX_SIZE,
      loadProperties.derivedInFlightTtlMillis(),
      loadProperties.timeoutMillis(),
      workerExecutor,
      workerExecutor,
      breakerRegistry
    );
    BackgroundReloader reloader = new BackgroundReloader(
      workerExecutor,
      workerExecutor,
      loadProperties.refreshTimeoutMillis(),
      breakerRegistry
    );
    DefaultBackgroundRefresher refresher = new DefaultBackgroundRefresher(
      rawCache,
      reloader,
      entryLifecycle,
      loadProperties.effectiveRefreshConcurrency(2)
    );

    this.downlinkRouter = new AppDownlinkRouter(clusterHealth, ring);
    this.links = TransportTestAccess.createLinks(
      appName,
      identity,
      discovery,
      downlinkRouter,
      spec.tuning,
      spec.discoveryRefreshMs,
      downlinkRouter::onWorkerRemoved,
      (endpoint, downlink) -> {
        ManagedChannel channel = InProcessChannelBuilder.forName(endpoint.host())
          .executor(appCallExecutor)
          .maxInboundMessageSize(spec.tuning.maxInboundMessageBytes())
          .intercept(
            MetadataUtils.newAttachHeadersInterceptor(
              TransportMethods.handshakeHeaders(appName, ZetaAppProperties.DEFAULT_GROUP, identity.instanceId())
            )
          )
          .build();
        channels.add(channel);
        GrpcTransport transport = TransportTestAccess.forChannel(
          channel,
          downlink,
          reconnector,
          spec.tuning.maxInboundMessageBytes()
        );
        openedTransports.add(transport);
        return transport;
      },
      reconnector,
      appCallExecutor
    );

    GrpcReportSink reportSink = new GrpcReportSink(links::transport);
    GrpcSyncSink syncSink = new GrpcSyncSink(links::snapshot, spec.syncTargets);
    this.reporter = new DefaultKeyReporter(
      reportSink,
      appName,
      ZetaReportProperties.QUEUE_CAPACITY,
      (int) ZetaReportProperties.QUEUE_OFFER_TIMEOUT_MS,
      1,
      ring,
      clusterHealth
    );
    this.accessCounter = new AccessCounter(
      detector,
      reporter,
      scheduler,
      reportProperties.intervalMillis(),
      detectorProperties.intervalMillis()
    );
    CacheSyncPublisher syncPublisher = new CacheSyncPublisher(syncSink, syncProperties, identity);
    this.broadcastBuffer = new BroadcastBuffer(
      scheduler,
      syncPublisher,
      syncProperties.flushDelayMillis(),
      workerExecutor
    );
    this.cache = new HotKeyCache(
      rawCache,
      singleFlight,
      entryLifecycle,
      refresher,
      accessCounter,
      broadcastBuffer,
      stampClock,
      policyStore::resolveTtl
    );
    this.keepWarm = new KeepWarm(
      rawCache,
      cache,
      heatView,
      policyStore,
      refresher,
      scheduler,
      stampClock,
      entryLifecycle.ttlPolicy(),
      warmProperties
    );
    cache.setWarmScheduler(keepWarm);
    accessCounter.setReadObserver(keepWarm);
    detector.setAdmittedSink(keepWarm::onLocalAdmitted);
    this.zeta = new DefaultZeta(cache, heavyKeeper, workerExecutor, policyStore, heatView);

    SyncContext syncContext = new SyncContext(
      rawCache,
      entryLifecycle,
      List.of(),
      singleFlight,
      scheduler,
      workerExecutor,
      reloader,
      refresher,
      stampClock,
      heatView,
      keepWarm,
      policyStore
    );
    this.syncListener = new SyncReceiver(syncProperties, scheduler, spec.syncPolicy, syncContext, stampClock, identity);
    HeatContextFactory contextFactory = HeatContextFactory.of(
      cache,
      heatView,
      policyStore,
      keepWarm,
      entryLifecycle.ttlPolicy()
    );
    this.workerListener = new WorkerListener(
      workerProperties,
      scheduler,
      heatDirectory,
      spec.hotKeyHandler,
      List.of(),
      contextFactory,
      keepWarm
    );
    downlinkRouter.attach(workerListener, syncListener);
  }

  /** Starts the reporter, access counter tide loop, and gRPC links. */
  public E2EApp start() {
    reporter.start();
    accessCounter.afterPropertiesSet();
    links.start();
    return this;
  }

  public Zeta zeta() {
    return zeta;
  }

  public HotKeyCache cache() {
    return cache;
  }

  public Cache<String, CacheEntry> rawCache() {
    return rawCache;
  }

  public DefaultKeyReporter reporter() {
    return reporter;
  }

  public AccessCounter accessCounter() {
    return accessCounter;
  }

  public BroadcastBuffer broadcastBuffer() {
    return broadcastBuffer;
  }

  public SyncReceiver syncListener() {
    return syncListener;
  }

  public WorkerListener workerListener() {
    return workerListener;
  }

  public AppDownlinkRouter downlinkRouter() {
    return downlinkRouter;
  }

  public HeatDirectory heatDirectory() {
    return heatDirectory;
  }

  public ClusterHealth clusterHealth() {
    return clusterHealth;
  }

  public ConsistentHashRing ring() {
    return ring;
  }

  public MonotonicStampClock stampClock() {
    return stampClock;
  }

  public NodeIdentity identity() {
    return identity;
  }

  public GrpcAppLinks links() {
    return links;
  }

  public KeepWarm keepWarm() {
    return keepWarm;
  }

  public String instanceId() {
    return identity.instanceId();
  }

  public String appName() {
    return appName;
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    downlinkRouter.stopAccepting();
    broadcastBuffer.destroy();
    accessCounter.destroy();
    reporter.stop();
    keepWarm.destroy();
    workerListener.destroy();
    syncListener.destroy();
    links.close();
    for (GrpcTransport transport : openedTransports) {
      transport.close();
    }
    for (ManagedChannel channel : channels) {
      channel.shutdownNow();
    }
    boolean interrupted = false;
    for (ManagedChannel channel : channels) {
      try {
        channel.awaitTermination(2L, TimeUnit.SECONDS);
      } catch (InterruptedException e) {
        interrupted = true;
      }
    }
    singleFlight.close();
    breakerRegistry.close();
    interrupted |= shutdownExecutor(scheduler);
    interrupted |= shutdownExecutor(workerExecutor);
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  private static boolean shutdownExecutor(ExecutorService executor) {
    executor.shutdownNow();
    try {
      executor.awaitTermination(2L, TimeUnit.SECONDS);
      return false;
    } catch (InterruptedException e) {
      return true;
    }
  }

  /** Configurable specification for constructing an {@link E2EApp}. */
  public static final class Spec {

    Consumer<ZetaCacheProperties> cachePropertiesCustomizer = props -> {};
    Consumer<KeyPolicyRegistry> policyConfigurer = registry -> {};
    HeatPolicy hotKeyHandler = new HeatPolicy() {};
    TransportTuning tuning = ZetaE2ECluster.DEFAULT_TUNING;
    SyncPolicy syncPolicy = new SyncPolicy() {};
    long heartbeatTimeoutMs = 5_000L;
    long reportIntervalMs = 20L;
    long detectIntervalMs = 50L;
    long discoveryRefreshMs;
    long syncFlushDelayMs;
    int minAliveWorkers;
    int virtualNodes = 64;
    int localMinCount = 5;
    int syncTargets = 1;
    Integer nodeId;
    String instanceId;
    String appName;
    int jitterMs;

    public Spec(String instanceId, String appName, Integer nodeId) {
      this.nodeId = nodeId;
      this.appName = Objects.requireNonNull(appName, "appName");
      this.instanceId = Objects.requireNonNull(instanceId, "instanceId");
    }

    public Spec syncTargets(int syncTargets) {
      this.syncTargets = syncTargets;
      return this;
    }

    public Spec discoveryRefreshMs(long discoveryRefreshMs) {
      this.discoveryRefreshMs = discoveryRefreshMs;
      return this;
    }

    public Spec heartbeatTimeoutMs(long heartbeatTimeoutMs) {
      this.heartbeatTimeoutMs = heartbeatTimeoutMs;
      return this;
    }

    public Spec minAliveWorkers(int minAliveWorkers) {
      this.minAliveWorkers = minAliveWorkers;
      return this;
    }

    public Spec reportIntervalMs(long reportIntervalMs) {
      this.reportIntervalMs = reportIntervalMs;
      return this;
    }

    public Spec detectIntervalMs(long detectIntervalMs) {
      this.detectIntervalMs = detectIntervalMs;
      return this;
    }

    public Spec localMinCount(int localMinCount) {
      this.localMinCount = localMinCount;
      return this;
    }

    public Spec syncFlushDelayMs(long syncFlushDelayMs) {
      this.syncFlushDelayMs = syncFlushDelayMs;
      return this;
    }

    public Spec jitterMs(int jitterMs) {
      this.jitterMs = jitterMs;
      return this;
    }

    public Spec tuning(TransportTuning tuning) {
      this.tuning = Objects.requireNonNull(tuning, "tuning");
      return this;
    }

    public Spec policies(Consumer<KeyPolicyRegistry> configurer) {
      this.policyConfigurer = Objects.requireNonNull(configurer, "configurer");
      return this;
    }

    public Spec properties(Consumer<ZetaCacheProperties> customizer) {
      this.cachePropertiesCustomizer = Objects.requireNonNull(customizer, "customizer");
      return this;
    }

    public Spec hotKeyHandler(HeatPolicy handler) {
      this.hotKeyHandler = Objects.requireNonNull(handler, "handler");
      return this;
    }

    public Spec syncPolicy(SyncPolicy policy) {
      this.syncPolicy = Objects.requireNonNull(policy, "policy");
      return this;
    }
  }
}
