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
package io.github.hyshmily.zeta.testkit;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaDetectorProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaExecutorProperties;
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
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.testkit.sync.RecordingExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.clock.StampClock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.jspecify.annotations.Nullable;

/**
 * Self-contained Zeta runtime fixture wiring real core components with recording transport sinks
 * and controlled executors so tests never fall back to {@code ForkJoinPool.commonPool()}.
 */
public final class ZetaFixture implements AutoCloseable {

  private static final int MAX_DRAIN_TASKS = 10_000;

  private final AtomicBoolean closed = new AtomicBoolean();
  private final RecordingExecutor settlementExecutor = RecordingExecutor.direct();
  private final ManualScheduledExecutor scheduler = new ManualScheduledExecutor();
  private final @Nullable RecordingExecutor ownedExecutor;
  private final CircuitBreakerRegistry breakerRegistry;
  private final Cache<String, CacheEntry> rawCache;
  private final KeyPolicyRegistry policyRegistry;
  private final BroadcastBuffer broadcastBuffer;
  private final WorkerListener workerListener;
  private final KeyPolicyStore policyStore;
  private final RecordingSyncSink syncSink;
  private final HeatDirectory heatDirectory;
  private final ClusterHealth clusterHealth;
  private final AccessCounter accessCounter;
  private final SyncReceiver syncListener;
  private final ConsistentHashRing ring;
  private final SingleFlight singleFlight;
  private final HeavyKeeper heavyKeeper;
  private final NodeIdentity identity;
  private final StampClock stampClock;
  private final HotKeyCache cache;
  private final HeatView heatView;
  private final DefaultZeta zeta;

  private ZetaFixture(Builder builder) {
    ZetaCacheProperties cacheProperties = new ZetaCacheProperties();
    builder.cachePropertiesCustomizer.accept(cacheProperties);
    ZetaLoadProperties loadProperties = new ZetaLoadProperties();
    builder.loadPropertiesCustomizer.accept(loadProperties);
    ZetaDetectorProperties detectorProperties = new ZetaDetectorProperties();
    builder.detectorPropertiesCustomizer.accept(detectorProperties);
    ZetaWarmProperties warmProperties = new ZetaWarmProperties();
    builder.warmPropertiesCustomizer.accept(warmProperties);
    ZetaCircuitBreakerProperties breakerProperties = new ZetaCircuitBreakerProperties();
    builder.circuitBreakerPropertiesCustomizer.accept(breakerProperties);
    ZetaReportProperties reportProperties = new ZetaReportProperties();
    ZetaClusterProperties clusterProperties = new ZetaClusterProperties();
    ZetaExecutorProperties executorProperties = new ZetaExecutorProperties();

    CacheSyncProperties syncProperties = new CacheSyncProperties();
    syncProperties.setJitter(Duration.ZERO);
    syncProperties.setFlushDelay(Duration.ZERO);

    DecisionProperties decisionProperties = new DecisionProperties();
    decisionProperties.setJitter(Duration.ZERO);

    this.identity = NodeIdentity.resolve(builder.instanceId, builder.nodeId);
    this.stampClock =
      builder.stampClock != null
        ? builder.stampClock
        : new MonotonicStampClock(identity.nodeId(), ZetaClusterProperties.CLOCK_MAX_FORWARD_DRIFT_MS);
    this.syncSink = new RecordingSyncSink();
    this.ownedExecutor = builder.executor == null ? RecordingExecutor.direct() : null;
    Executor executor = builder.executor != null ? builder.executor : Objects.requireNonNull(ownedExecutor);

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
    this.policyStore = new KeyPolicyStore(cacheProperties, warmProperties);
    this.policyRegistry = DefaultKeyPolicyRegistry.create(policyStore);
    builder.policyConfigurer.accept(policyRegistry);
    if (builder.freezePolicies) {
      policyStore.validateAndFreeze();
    }

    this.clusterHealth = new ClusterHealth(5_000L);
    this.ring = new ConsistentHashRing(64);
    this.heatDirectory = new HeatDirectory(
      ZetaWarmProperties.MAX_CLUSTER_LEASES,
      ZetaWarmProperties.COOL_TOMBSTONE_MS,
      executor,
      clusterHealth,
      ring
    );
    this.heatView = new HeatView(heatDirectory, detector, clusterHealth);
    this.breakerRegistry = new CircuitBreakerRegistry(
      breakerProperties,
      ZetaCircuitBreakerProperties.MAX_SHARDS,
      policyStore
    );

    Ticker ticker =
      builder.clock != null
        ? caffeineTicker(builder.clock)
        : () -> TimeUnit.MILLISECONDS.toNanos(TimeSource.monotonicMillis());
    this.rawCache = Caffeine.newBuilder()
      .maximumSize(cacheProperties.getMaxSize())
      .recordStats()
      .ticker(ticker)
      .build();

    EntryLifecycle entryLifecycle = new EntryLifecycle(rawCache, cacheProperties, loadProperties);
    int loadMaxPool = executorProperties.getMaxPoolSize();
    this.singleFlight = new SingleFlight(
      ZetaLoadProperties.IN_FLIGHT_MAX_SIZE,
      loadProperties.derivedInFlightTtlMillis(),
      loadProperties.timeoutMillis(),
      executor,
      settlementExecutor,
      breakerRegistry
    );
    BackgroundReloader reloader = new BackgroundReloader(
      executor,
      settlementExecutor,
      loadProperties.refreshTimeoutMillis(),
      breakerRegistry
    );
    DefaultBackgroundRefresher refresher = new DefaultBackgroundRefresher(
      rawCache,
      reloader,
      entryLifecycle,
      loadProperties.effectiveRefreshConcurrency(loadMaxPool)
    );
    CacheSyncPublisher syncPublisher = new CacheSyncPublisher(syncSink, syncProperties, builder.appName, identity);
    this.broadcastBuffer = new BroadcastBuffer(scheduler, syncPublisher, syncProperties.flushDelayMillis(), executor);
    this.accessCounter = new AccessCounter(
      detector,
      null,
      scheduler,
      reportProperties.intervalMillis(),
      detectorProperties.intervalMillis()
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
    this.zeta = new DefaultZeta(cache, heavyKeeper, executor, policyStore, heatView);

    SyncContext syncContext = new SyncContext(
      rawCache,
      entryLifecycle,
      List.of(),
      singleFlight,
      executor,
      executor,
      reloader,
      refresher,
      stampClock,
      heatView,
      null,
      policyStore
    );
    this.syncListener = new SyncReceiver(
      syncProperties,
      scheduler,
      new SyncPolicy() {},
      syncContext,
      builder.appName,
      stampClock,
      identity
    );
    HeatContextFactory contextFactory = HeatContextFactory.of(
      cache,
      heatView,
      policyStore,
      null,
      entryLifecycle.ttlPolicy()
    );
    this.workerListener = new WorkerListener(
      decisionProperties,
      scheduler,
      heatDirectory,
      new HeatPolicy() {},
      List.of(),
      contextFactory,
      null,
      builder.appName
    );
  }

  public static ZetaFixture create() {
    return builder().build();
  }

  public static Builder builder() {
    return new Builder();
  }

  public static Ticker caffeineTicker(VirtualClock clock) {
    return Objects.requireNonNull(clock).nanoSource()::getAsLong;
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

  public RecordingSyncSink syncSink() {
    return syncSink;
  }

  public HeatDirectory heatDirectory() {
    return heatDirectory;
  }

  public HeatView heatView() {
    return heatView;
  }

  public KeyPolicyRegistry policyRegistry() {
    return policyRegistry;
  }

  public KeyPolicyStore policyStore() {
    return policyStore;
  }

  public SingleFlight singleFlight() {
    return singleFlight;
  }

  public StampClock stampClock() {
    return stampClock;
  }

  public NodeIdentity identity() {
    return identity;
  }

  public ClusterHealth clusterHealth() {
    return clusterHealth;
  }

  public ConsistentHashRing ring() {
    return ring;
  }

  public HeavyKeeper heavyKeeper() {
    return heavyKeeper;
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

  /**
   * Executes queued one-shot tasks on fixture-owned controlled executors until drained. No-op for
   * caller-supplied executors.
   */
  public int drainTasks() {
    int executed = 0;
    for (;;) {
      int round =
        (ownedExecutor != null ? ownedExecutor.runAll() : 0) + settlementExecutor.runAll() + scheduler.runDue();
      executed += round;
      if (round == 0 || executed >= MAX_DRAIN_TASKS) {
        return executed;
      }
    }
  }

  @Override
  public void close() {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    workerListener.destroy();
    syncListener.destroy();
    broadcastBuffer.destroy();
    accessCounter.destroy();
    singleFlight.close();
    breakerRegistry.close();
    scheduler.shutdownNow();
    if (ownedExecutor != null) {
      ownedExecutor.close();
    }
    settlementExecutor.close();
  }

  public static final class Builder {

    private Consumer<ZetaCircuitBreakerProperties> circuitBreakerPropertiesCustomizer = props -> {};
    private Consumer<ZetaDetectorProperties> detectorPropertiesCustomizer = props -> {};
    private Consumer<ZetaCacheProperties> cachePropertiesCustomizer = props -> {};
    private Consumer<ZetaLoadProperties> loadPropertiesCustomizer = props -> {};
    private Consumer<ZetaWarmProperties> warmPropertiesCustomizer = props -> {};
    private Consumer<KeyPolicyRegistry> policyConfigurer = registry -> {};
    private @Nullable StampClock stampClock;
    private @Nullable VirtualClock clock;
    private @Nullable Executor executor;
    private @Nullable String instanceId;
    private @Nullable Integer nodeId;
    private boolean freezePolicies = true;
    private String appName = "test-app";

    private Builder() {}

    public Builder appName(String appName) {
      this.appName = Objects.requireNonNull(appName);
      return this;
    }

    public Builder instanceId(@Nullable String instanceId) {
      this.instanceId = instanceId;
      return this;
    }

    public Builder nodeId(@Nullable Integer nodeId) {
      this.nodeId = nodeId;
      return this;
    }

    public Builder clock(VirtualClock clock) {
      this.clock = Objects.requireNonNull(clock);
      return this;
    }

    public Builder stampClock(StampClock stampClock) {
      this.stampClock = Objects.requireNonNull(stampClock);
      return this;
    }

    public Builder executor(Executor executor) {
      this.executor = Objects.requireNonNull(executor);
      return this;
    }

    public Builder cacheProperties(Consumer<ZetaCacheProperties> customizer) {
      this.cachePropertiesCustomizer = Objects.requireNonNull(customizer);
      return this;
    }

    public Builder loadProperties(Consumer<ZetaLoadProperties> customizer) {
      this.loadPropertiesCustomizer = Objects.requireNonNull(customizer);
      return this;
    }

    public Builder detectorProperties(Consumer<ZetaDetectorProperties> customizer) {
      this.detectorPropertiesCustomizer = Objects.requireNonNull(customizer);
      return this;
    }

    public Builder warmProperties(Consumer<ZetaWarmProperties> customizer) {
      this.warmPropertiesCustomizer = Objects.requireNonNull(customizer);
      return this;
    }

    public Builder circuitBreakerProperties(Consumer<ZetaCircuitBreakerProperties> customizer) {
      this.circuitBreakerPropertiesCustomizer = Objects.requireNonNull(customizer);
      return this;
    }

    public Builder policies(Consumer<KeyPolicyRegistry> configurer) {
      this.policyConfigurer = Objects.requireNonNull(configurer);
      return this;
    }

    public Builder freezePolicies(boolean freezePolicies) {
      this.freezePolicies = freezePolicies;
      return this;
    }

    public ZetaFixture build() {
      return new ZetaFixture(this);
    }
  }
}
