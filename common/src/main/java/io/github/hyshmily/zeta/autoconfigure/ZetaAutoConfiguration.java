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
package io.github.hyshmily.zeta.autoconfigure;

import static io.github.hyshmily.zeta.util.TimeSource.monotonicMillis;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaCacheBuilder;
import io.github.hyshmily.zeta.ZetaCacheCustomizer;
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.annotation.PlanResolver;
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.BroadcastBuffer;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.constants.ZetaConstants;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatListener;
import io.github.hyshmily.zeta.heat.HeatPolicy;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.DefaultKeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.WarmLoaderBinder;
import io.github.hyshmily.zeta.policy.ZetaKeyPolicyConfigurer;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.SyncListener;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.transport.SubscriptionTracker;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.executor.BoundedVirtualExecutor;
import io.github.hyshmily.zeta.util.executor.ElasticThreadPool;
import io.github.hyshmily.zeta.util.executor.TaskErrors;
import io.github.hyshmily.zeta.util.executor.VirtualThreads;
import io.github.hyshmily.zeta.util.executor.ZetaExecutor;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import jakarta.annotation.PostConstruct;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.core.task.TaskDecorator;
import org.springframework.core.task.support.CompositeTaskDecorator;

/**
 * App-side auto-configuration wiring the L1 cache engine, detector, executors, policy store,
 * warming scheduler, and public {@link Zeta} facade.
 */
@Internal
@AutoConfiguration(after = ZetaRuntimeAutoConfiguration.class)
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
@EnableConfigurationProperties({
  ZetaCacheProperties.class,
  ZetaLoadProperties.class,
  ZetaDetectorProperties.class,
  ZetaReportProperties.class,
  ZetaWarmProperties.class,
  ZetaCircuitBreakerProperties.class,
  ZetaExecutorProperties.class,
  CacheSyncProperties.class,
})
@Slf4j
public class ZetaAutoConfiguration {

  private static final String PREFIX_LOAD = "zeta-load";
  private static final String PREFIX_SEND = "zeta-send";
  private static final String PREFIX_PEER_REFRESH = "zeta-peer-refresh";
  private static final String PREFIX_RELOAD_SETTLE = "zeta-reload-settle";

  private final ZetaExecutorProperties executorProperties;
  private final ZetaLoadProperties loadProperties;
  private final boolean useVirtualThreads;

  public ZetaAutoConfiguration(
    ZetaExecutorProperties executorProperties,
    ZetaLoadProperties loadProperties,
    Environment environment
  ) {
    this.executorProperties = executorProperties;
    this.loadProperties = loadProperties;
    this.useVirtualThreads = resolveUseVirtualThreads(environment);
  }

  /** Logs startup diagnostics for clamped refresh concurrency and resolved executor mode. */
  @PostConstruct
  void logExecutorStartup() {
    log.info("Zeta executor mode: {}", useVirtualThreads ? "virtual-threads" : "platform-threads");
    int limit = loadProperties.getRefreshConcurrency();
    int max = executorProperties.getMaxPoolSize();
    if (limit > max) {
      log.warn(
        "zeta.load.refresh-concurrency={} exceeds zeta.executors.max-pool-size={}; clamped to pool size.",
        limit,
        max
      );
    }
  }

  /** Default HeavyKeeper TopK sketch SPI bean. */
  @Bean
  @ConditionalOnMissingBean(TopK.class)
  public TopK zetaTopK(ZetaDetectorProperties properties) {
    return new HeavyKeeper(
      properties.getTopK(),
      ZetaDetectorProperties.WIDTH,
      ZetaDetectorProperties.DEPTH,
      ZetaDetectorProperties.DECAY,
      properties.getMinCount(),
      ZetaDetectorProperties.EXPELLED_QUEUE_CAPACITY,
      ZetaDetectorProperties.SKETCH_WINDOW_COUNT,
      true
    );
  }

  /** Write edge over the local TopK sketch. */
  @Bean
  public HotKeyDetector zetaDetector(TopK topK) {
    return new HotKeyDetector(topK);
  }

  /** Shared buffered access counter feeding both the local detector and Worker reporter. */
  @Bean
  public AccessCounter zetaAccessCounter(
    HotKeyDetector detector,
    ObjectProvider<KeyReporter> hotKeyReporterProvider,
    @Qualifier("zetaScheduler") ScheduledExecutorService scheduler,
    ZetaReportProperties reportProperties,
    ZetaDetectorProperties detectorProperties
  ) {
    return new AccessCounter(
      detector,
      hotKeyReporterProvider.getIfAvailable(),
      scheduler,
      reportProperties.intervalMillis(),
      detectorProperties.intervalMillis()
    );
  }

  /** Per-pattern sliding-window circuit-breaker registry. */
  @Bean(destroyMethod = "close")
  public CircuitBreakerRegistry zetaCircuitBreakerRegistry(
    ZetaCircuitBreakerProperties properties,
    KeyPolicyStore policies
  ) {
    return new CircuitBreakerRegistry(properties, ZetaCircuitBreakerProperties.MAX_SHARDS, policies);
  }

  /** SingleFlight deduplication layer over interruptible source loads. */
  @Bean
  public SingleFlight zetaSingleFlight(
    ZetaLoadProperties properties,
    @Qualifier("zetaLoadExecutor") Executor loadExecutor,
    @Qualifier("zetaReloadSettlementExecutor") Executor settlementExecutor,
    CircuitBreakerRegistry breakerRegistry
  ) {
    return new SingleFlight(
      ZetaLoadProperties.IN_FLIGHT_MAX_SIZE,
      properties.derivedInFlightTtlMillis(),
      properties.timeoutMillis(),
      loadExecutor,
      settlementExecutor,
      breakerRegistry
    );
  }

  /** Single policy resolution store for TTL contracts, loaders, shards, and warming triggers. */
  @Bean
  public KeyPolicyStore zetaPolicyStore(ZetaCacheProperties cacheProperties, ZetaWarmProperties warmProperties) {
    return new KeyPolicyStore(cacheProperties, warmProperties);
  }

  /** Startup-only policy registration facade over {@link #zetaPolicyStore}. */
  @Bean
  public KeyPolicyRegistry zetaPolicyRegistry(KeyPolicyStore store) {
    return DefaultKeyPolicyRegistry.create(store);
  }

  /** Entry lifecycle owning invalidation tombstones, clear watermarks, and TTL arithmetic. */
  @Bean
  public EntryLifecycle zetaEntryLifecycle(
    @Qualifier("zetaCache") Cache<String, CacheEntry> cache,
    ZetaCacheProperties properties,
    ZetaLoadProperties loadProperties
  ) {
    return new EntryLifecycle(cache, properties, loadProperties);
  }

  /** Background soft-TTL refresh and hard-renewal coordinator. */
  @Bean
  public BackgroundRefresher zetaBackgroundRefresher(
    @Qualifier("zetaCache") Cache<String, CacheEntry> cache,
    BackgroundReloader reloader,
    EntryLifecycle entryLifecycle,
    ZetaLoadProperties loadProperties,
    ZetaExecutorProperties executorProperties,
    ObjectProvider<ZetaErrorListener> errorListeners
  ) {
    return new DefaultBackgroundRefresher(
      cache,
      reloader,
      entryLifecycle,
      loadProperties.effectiveRefreshConcurrency(executorProperties.getMaxPoolSize()),
      TaskErrors.compose(errorListeners.orderedStream().toList())
    );
  }

  /** Dedicated bounded pool for {@code Zeta.refreshAll} fan-out. */
  @Bean(name = "zetaRefreshExecutor", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "zetaRefreshExecutor")
  public ZetaExecutor zetaRefreshExecutor(
    ZetaExecutorProperties properties,
    ObjectProvider<ZetaErrorListener> errorListeners,
    ObjectProvider<TaskDecorator> taskDecoratorProvider
  ) {
    return newPool(
      ZetaConstants.Threads.PREFIX_KEY,
      properties.getCorePoolSize(),
      properties.getMaxPoolSize(),
      properties.getQueueCapacity(),
      errorListeners,
      composeDecorators(taskDecoratorProvider)
    );
  }

  /** Dedicated interruptible pool reserved for {@code InterruptingAsync} loads. */
  @Bean(name = "zetaLoadExecutor", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "zetaLoadExecutor")
  public ZetaExecutor zetaLoadExecutor(
    ZetaExecutorProperties properties,
    ObjectProvider<ZetaErrorListener> errorListeners,
    ObjectProvider<TaskDecorator> taskDecoratorProvider
  ) {
    return newPool(
      PREFIX_LOAD,
      properties.getCorePoolSize(),
      properties.getMaxPoolSize(),
      properties.getQueueCapacity(),
      errorListeners,
      composeDecorators(taskDecoratorProvider)
    );
  }

  /** Two-thread pool settling timed-out background reloads off the global timer thread. */
  @Bean(name = "zetaReloadSettlementExecutor", destroyMethod = "shutdown")
  @ConditionalOnMissingBean(name = "zetaReloadSettlementExecutor")
  public ExecutorService zetaReloadSettlementExecutor() {
    return Executors.newFixedThreadPool(2, new ZetaThreadFactory(PREFIX_RELOAD_SETTLE));
  }

  /** Single guarded path for soft refreshes, hard renewals, and peer REFRESH loads. */
  @Bean
  public BackgroundReloader zetaBackgroundReloader(
    @Qualifier("zetaLoadExecutor") Executor loadExecutor,
    @Qualifier("zetaReloadSettlementExecutor") Executor settlementExecutor,
    ObjectProvider<CircuitBreakerRegistry> breakerRegistryProvider,
    ZetaLoadProperties properties
  ) {
    return new BackgroundReloader(
      loadExecutor,
      settlementExecutor,
      properties.refreshTimeoutMillis(),
      breakerRegistryProvider.getIfAvailable()
    );
  }

  /** Bounded pool running peer REFRESH task bodies. */
  @Bean(name = "zetaPeerRefreshExecutor", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "zetaPeerRefreshExecutor")
  public ZetaExecutor zetaPeerRefreshExecutor(
    ZetaExecutorProperties properties,
    ZetaLoadProperties loadProperties,
    ObjectProvider<ZetaErrorListener> errorListeners,
    ObjectProvider<TaskDecorator> taskDecoratorProvider
  ) {
    int concurrency = loadProperties.effectiveRefreshConcurrency(properties.getMaxPoolSize());
    return newPool(
      PREFIX_PEER_REFRESH,
      concurrency,
      concurrency,
      properties.getQueueCapacity(),
      errorListeners,
      composeDecorators(taskDecoratorProvider)
    );
  }

  /** Fixed bounded pool handing buffered peer broadcasts to the sync sink. */
  @Bean(name = "zetaSendExecutor", destroyMethod = "shutdownGracefully")
  @ConditionalOnMissingBean(name = "zetaSendExecutor")
  public ZetaExecutor zetaSendExecutor(
    ObjectProvider<CacheSyncPublisher> syncPublisherProvider,
    ObjectProvider<ZetaErrorListener> errorListeners,
    ObjectProvider<TaskDecorator> taskDecoratorProvider
  ) {
    syncPublisherProvider.getIfAvailable();
    return newPool(
      PREFIX_SEND,
      ZetaExecutorProperties.SEND_CORE_POOL_SIZE,
      ZetaExecutorProperties.SEND_MAX_POOL_SIZE,
      ZetaExecutorProperties.SEND_QUEUE_CAPACITY,
      errorListeners,
      composeDecorators(taskDecoratorProvider)
    );
  }

  /** Outbound sync-plane buffer merging deferred REFRESH and immediate INVALIDATE messages. */
  @Bean
  public BroadcastBuffer zetaBroadcastBuffer(
    @Qualifier("zetaScheduler") ScheduledExecutorService scheduler,
    @Qualifier("zetaSendExecutor") Executor sendExecutor,
    ObjectProvider<CacheSyncPublisher> syncPublisherProvider,
    CacheSyncProperties syncProperties
  ) {
    return new BroadcastBuffer(
      scheduler,
      syncPublisherProvider.getIfAvailable(),
      syncProperties.flushDelayMillis(),
      sendExecutor
    );
  }

  /** Read-only composition of cluster leases and local TopK membership. */
  @Bean
  public HeatView zetaHeatView(
    ObjectProvider<HeatDirectory> heatDirectoryProvider,
    HotKeyDetector hotKeyDetector,
    ObjectProvider<HealthView> healthViewProvider
  ) {
    return new HeatView(heatDirectoryProvider.getIfAvailable(), hotKeyDetector, healthViewProvider.getIfAvailable());
  }

  /** Core L1 cache engine. */
  @Bean
  public HotKeyCache zetaCacheEngine(
    @Qualifier("zetaCache") Cache<String, CacheEntry> cache,
    SingleFlight singleFlight,
    EntryLifecycle entryLifecycle,
    BackgroundRefresher backgroundRefresher,
    AccessCounter accessCounter,
    BroadcastBuffer broadcastBuffer,
    StampClock stampClock,
    KeyPolicyStore policies
  ) {
    return new HotKeyCache(
      cache,
      singleFlight,
      entryLifecycle,
      backgroundRefresher,
      accessCounter,
      broadcastBuffer,
      stampClock,
      policies::resolveTtl
    );
  }

  /** Public {@link Zeta} facade SPI bean. */
  @Bean
  @ConditionalOnMissingBean
  public Zeta zeta(
    HotKeyCache hotKeyCache,
    ObjectProvider<TopK> appTopKProvider,
    @Qualifier("zetaRefreshExecutor") ObjectProvider<Executor> refreshExecutorProvider,
    KeyPolicyStore policies,
    ObjectProvider<HeatView> heatViewProvider
  ) {
    return new DefaultZeta(
      hotKeyCache,
      appTopKProvider.getIfUnique(),
      refreshExecutorProvider.getIfAvailable(),
      policies,
      heatViewProvider.getIfAvailable()
    );
  }

  /** Local hard-renewal scheduler. */
  @Bean
  public KeepWarm zetaKeepWarm(
    @Qualifier("zetaCache") Cache<String, CacheEntry> cache,
    HotKeyCache hotKeyCache,
    HeatView heatView,
    KeyPolicyStore policies,
    BackgroundRefresher refresher,
    @Qualifier("zetaScheduler") ScheduledExecutorService scheduler,
    StampClock stampClock,
    EntryLifecycle entryLifecycle,
    ZetaWarmProperties properties
  ) {
    return new KeepWarm(
      cache,
      hotKeyCache,
      heatView,
      policies,
      refresher,
      scheduler,
      stampClock,
      entryLifecycle.ttlPolicy(),
      properties
    );
  }

  /** Runs configurers, warm-loader binders, policy freeze, subscription resolution, and warm hooks. */
  @Bean
  public SmartInitializingSingleton zetaPolicyFinalizer(
    KeyPolicyStore store,
    KeyPolicyRegistry registry,
    ObjectProvider<ZetaKeyPolicyConfigurer> configurers,
    ObjectProvider<WarmLoaderBinder> binders,
    HotKeyCache hotKeyCache,
    AccessCounter accessCounter,
    HotKeyDetector hotKeyDetector,
    ObjectProvider<KeepWarm> keepWarm,
    ObjectProvider<SubscriptionTracker> subscriptionTrackerProvider,
    ObjectProvider<PlanResolver> planResolverProvider,
    ObjectProvider<HeatListener> heatListenersProvider,
    ObjectProvider<SyncListener> syncListenersProvider,
    ObjectProvider<HeatPolicy> heatPolicyProvider,
    ObjectProvider<SyncPolicy> syncPolicyProvider
  ) {
    return () -> {
      configurers.orderedStream().forEach(configurer -> configurer.configure(registry));
      binders.orderedStream().forEach(WarmLoaderBinder::bindAll);
      store.validateAndFreeze();

      SubscriptionTracker tracker = subscriptionTrackerProvider.getIfAvailable();
      if (tracker != null) {
        wireSubscriptionTracker(
          tracker,
          store,
          hotKeyCache,
          accessCounter,
          planResolverProvider.getIfAvailable(),
          heatListenersProvider,
          syncListenersProvider,
          heatPolicyProvider,
          syncPolicyProvider
        );
      }

      KeepWarm scheduler = keepWarm.getIfAvailable();
      if (scheduler != null) {
        hotKeyCache.setWarmScheduler(scheduler);
        accessCounter.setReadObserver(scheduler);
        hotKeyDetector.setAdmittedSink(scheduler::onLocalAdmitted);
      }
    };
  }

  private static void wireSubscriptionTracker(
    SubscriptionTracker tracker,
    KeyPolicyStore store,
    HotKeyCache hotKeyCache,
    AccessCounter accessCounter,
    @Nullable PlanResolver resolver,
    ObjectProvider<HeatListener> heatListenersProvider,
    ObjectProvider<SyncListener> syncListenersProvider,
    ObjectProvider<HeatPolicy> heatPolicyProvider,
    ObjectProvider<SyncPolicy> syncPolicyProvider
  ) {
    Set<String> annotationPrefixes = resolver != null ? resolver.staticPrefixes() : Set.of();
    boolean unboundedDynamicKey = resolver != null && resolver.hasUnboundedDynamicKey();
    String callbackReason = customCallbackReason(
      heatListenersProvider,
      syncListenersProvider,
      heatPolicyProvider,
      syncPolicyProvider
    );
    tracker.resolve(
      store.explicitSubscriptions(),
      store.declaredPrefixes(),
      annotationPrefixes,
      unboundedDynamicKey,
      store.hasFallbackLoader(),
      callbackReason != null,
      callbackReason
    );

    hotKeyCache.setKeyObserver(tracker::observeKey);
    hotKeyCache.setPrefixObserver(tracker::observePrefix);
    accessCounter.setKeyObservers(tracker::observeKey, tracker::observeKeys);
    if (resolver != null) {
      resolver.setSubscriptionObserver(prefix -> {
        if (prefix == null) {
          tracker.observeUnbounded();
        } else {
          tracker.observePrefix(prefix);
        }
      });
    }
  }

  private static @Nullable String customCallbackReason(
    ObjectProvider<HeatListener> heatListenersProvider,
    ObjectProvider<SyncListener> syncListenersProvider,
    ObjectProvider<HeatPolicy> heatPolicyProvider,
    ObjectProvider<SyncPolicy> syncPolicyProvider
  ) {
    List<String> reasons = new ArrayList<>(4);
    if (heatListenersProvider.orderedStream().findAny().isPresent()) {
      reasons.add("HeatListener");
    }
    if (syncListenersProvider.orderedStream().findAny().isPresent()) {
      reasons.add("SyncListener");
    }
    HeatPolicy heatPolicy = heatPolicyProvider.getIfAvailable();
    if (heatPolicy != null && heatPolicy != HeatPolicy.DEFAULT) {
      reasons.add("custom HeatPolicy");
    }
    SyncPolicy syncPolicy = syncPolicyProvider.getIfAvailable();
    if (syncPolicy != null && syncPolicy != SyncPolicy.DEFAULT) {
      reasons.add("custom SyncPolicy");
    }
    return reasons.isEmpty() ? null : String.join(", ", reasons);
  }

  /** L1 Caffeine cache SPI bean customized through ordered {@link ZetaCacheCustomizer} hooks. */
  @Bean(name = "zetaCache")
  @ConditionalOnMissingBean(name = "zetaCache")
  public Cache<String, CacheEntry> zetaCache(
    ZetaCacheProperties properties,
    ObjectProvider<ZetaCacheCustomizer> customizerProvider
  ) {
    Caffeine<Object, Object> builder = Caffeine.newBuilder();
    builder.recordStats();
    Caffeine<String, CacheEntry> typed = builder.expireAfter(
      new Expiry<>() {
        @Override
        public long expireAfterCreate(@NonNull String key, @NonNull CacheEntry value, long currentTimeNanos) {
          return remainingHardTtlNanos(value.getHardExpireAtMs());
        }

        @Override
        public long expireAfterUpdate(
          @NonNull String key,
          @NonNull CacheEntry value,
          long currentTimeNanos,
          long currentDuration
        ) {
          return remainingHardTtlNanos(value.getHardExpireAtMs());
        }

        @Override
        public long expireAfterRead(
          @NonNull String key,
          @NonNull CacheEntry value,
          long currentTimeNanos,
          long currentDuration
        ) {
          return currentDuration;
        }
      }
    );
    ZetaCacheBuilder publicBuilder = new ZetaCacheBuilder(typed, new TtlPolicy(properties));
    customizerProvider.orderedStream().forEach(customizer -> customizer.customize(publicBuilder));
    if (!publicBuilder.isWeighted()) {
      typed.maximumSize(properties.getMaxSize());
    }
    return typed.build();
  }

  private static @Nullable TaskDecorator composeDecorators(ObjectProvider<TaskDecorator> provider) {
    List<TaskDecorator> decorators = provider.orderedStream().toList();
    if (decorators.isEmpty()) {
      return null;
    }
    return decorators.size() == 1 ? decorators.get(0) : new CompositeTaskDecorator(decorators);
  }

  private static boolean resolveUseVirtualThreads(Environment environment) {
    if (!VirtualThreads.isSupported()) {
      return false;
    }
    Boolean explicit = environment.getProperty("spring.threads.virtual.enabled", Boolean.class);
    return explicit != null ? explicit : VirtualThreads.supportsUnpinnedMonitors();
  }

  private ZetaExecutor newPool(
    String threadPrefix,
    int corePoolSize,
    int maxPoolSize,
    int queueCapacity,
    ObjectProvider<ZetaErrorListener> errorListeners,
    @Nullable TaskDecorator taskDecorator
  ) {
    ZetaErrorListener composed = TaskErrors.compose(errorListeners.orderedStream().toList());
    if (useVirtualThreads) {
      BoundedVirtualExecutor executor = new BoundedVirtualExecutor(
        maxPoolSize,
        queueCapacity,
        VirtualThreads.factory(threadPrefix),
        composed
      );
      executor.setTaskDecorator(taskDecorator == null ? null : taskDecorator::decorate);
      return executor;
    }
    RejectedExecutionHandler rejectionHandler = (r, exe) -> {
      log.debug(
        "Zeta executor task rejected: pool={}, active={}, poolSize={}/{}, queueSize={}",
        threadPrefix,
        exe.getActiveCount(),
        exe.getPoolSize(),
        exe.getMaximumPoolSize(),
        exe.getQueue().size()
      );
      throw new RejectedExecutionException("Zeta executor queue full: " + threadPrefix);
    };
    ElasticThreadPool executor = new ElasticThreadPool(
      corePoolSize,
      maxPoolSize,
      60L,
      TimeUnit.SECONDS,
      queueCapacity,
      new ZetaThreadFactory(threadPrefix),
      rejectionHandler,
      composed
    );
    executor.allowCoreThreadTimeOut(true);
    executor.setTaskDecorator(taskDecorator == null ? null : taskDecorator::decorate);
    return executor;
  }

  private static long remainingHardTtlNanos(long hardExpireAtMs) {
    if (hardExpireAtMs == Long.MAX_VALUE) {
      return Long.MAX_VALUE;
    }
    long remainingMs = hardExpireAtMs - monotonicMillis();
    return TimeUnit.MILLISECONDS.toNanos(Math.max(1L, remainingMs));
  }
}
