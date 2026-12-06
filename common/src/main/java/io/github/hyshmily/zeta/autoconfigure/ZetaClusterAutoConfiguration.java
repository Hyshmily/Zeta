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

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.constants.ZetaConstants;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.heat.HotKeyContextFactory;
import io.github.hyshmily.zeta.heat.HotKeyHandler;
import io.github.hyshmily.zeta.heat.HotKeyListener;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.reporting.impl.KeyReporterImpl;
import io.github.hyshmily.zeta.reporting.impl.ReportFeedLoop;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.ConsumerProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncListener;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.sync.local.SyncHook;
import io.github.hyshmily.zeta.sync.local.SyncPolicy;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.sync.worker.WorkerListenerProperties;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Transport-neutral cluster planes: the report pipeline, the cache-sync publisher and listener, and
 * the Worker decision listener.
 *
 * <p>Nothing here names a transport. A plane receives its outbound channel as a {@link ReportSink}
 * or a {@link SyncSink} and its inbound messages as decoded envelopes, so a plane never learns how
 * a frame reached it. The transport module supplies the sinks.
 *
 * <p>The conditions are the planes' own: {@code zeta.report.enabled} (default {@code false}),
 * {@code zeta.sync.enabled}, and {@code zeta.worker-listener.enabled}. A Worker process runs none
 * of them: every plane is conditional on {@code zeta.worker.enabled=false}.
 */
@Internal
@AutoConfiguration(after = ZetaFacadeAutoConfiguration.class)
@EnableConfigurationProperties({ ZetaProperties.class, ZetaAppProperties.class, WorkerListenerProperties.class })
public class ZetaClusterAutoConfiguration {

  /**
   * Create the shared control-plane scheduler shape: one thread per task the plane can park
   * concurrently, so a delayed follow-up never starves the next one.
   *
   * @param properties the plane's consumer settings
   * @param component  the plane name used in the thread name
   * @return a scheduler that drops parked tasks on shutdown and cancels removed ones
   */
  private static ScheduledExecutorService newJitterScheduler(ConsumerProperties properties, String component) {
    ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(
      properties.getSchedulerPoolSize(),
      new ZetaThreadFactory(ZetaConstants.Threads.PREFIX_SCHEDULER + "-" + component + "-")
    );
    // A delayed follow-up parked before shutdown must not run against a closed container.
    scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    scheduler.setRemoveOnCancelPolicy(true);
    return scheduler;
  }

  /**
   * Report plane: the consistent-hash ring and the reporter that routes access-count batches to the
   * Worker that owns each key.
   */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnProperty(prefix = "zeta.report", name = "enabled", havingValue = "true")
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  static class ReportPlane {

    /**
     * Create the {@link ConsistentHashRing} for consistent-hashing report routing.
     *
     * @param properties the live configuration
     * @return a new ring
     */
    @Bean
    @ConditionalOnMissingBean
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public ConsistentHashRing consistentHashRing(ZetaProperties properties) {
      return new ConsistentHashRing(properties.getConsistentHashing().getVirtualNodes());
    }

    /**
     * Create the {@link KeyReporter} that publishes per-key add batches routed to the Workers. The
     * reporter owns no counting reservoir — the shared {@code AccessCounter} does (design decisions:
     * access counting) — it owns routing, the bounded dispatcher queue and the feed-loop tuner
     * (design decisions: reporting).
     *
     * @param reportSink         the outbound report channel
     * @param properties         the live configuration
     * @param appProperties      this application's identity
     * @param ring               the routing ring
     * @param clusterHealthView  the Worker liveness view
     * @return a started reporter
     */
    @Bean(initMethod = "start", destroyMethod = "stop")
    @ConditionalOnBean(ReportSink.class)
    @ConditionalOnMissingBean
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public KeyReporter hotKeyReporter(
      ReportSink reportSink,
      ZetaProperties properties,
      ZetaAppProperties appProperties,
      ConsistentHashRing ring,
      HealthView clusterHealthView
    ) {
      ReportFeedLoop feedLoop = null;
      // The tuner is wired only when configured; shadow mode computes the trajectory for the
      // gauges and applies nothing.
      if (properties.getReportIntervalTuning() != ZetaProperties.ReportIntervalTuning.OFF) {
        feedLoop = new ReportFeedLoop(
          ReportFeedLoop.Mode.valueOf(properties.getReportIntervalTuning().name()),
          properties.getReportIntervalTargetBatch(),
          properties.getReportIntervalMinMs(),
          properties.getReportIntervalMaxMs(),
          properties.getReportIntervalMs()
        );
      }
      return new KeyReporterImpl(
        reportSink,
        appProperties.getAppName(),
        properties.getQueueCapacity(),
        properties.getQueueOfferTimeoutMs(),
        properties.effectiveConsumerCount(),
        ring,
        clusterHealthView,
        feedLoop
      );
    }
  }

  /**
   * Cache-sync plane: the publisher, the ordered dispatcher scheduler and the receiver-side
   * listener. Active when {@code zeta.sync.enabled=true}.
   */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnProperty(prefix = "zeta.sync", name = "enabled", havingValue = "true")
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  static class SyncPlane {

    /**
     * Create the cache sync publisher for sending INVALIDATE/REFRESH messages.
     *
     * @param syncSink      the outbound sync channel
     * @param properties    the sync configuration
     * @param appProperties this application's identity
     * @param identity      this instance's identity
     * @return a new publisher
     */
    @Bean
    @ConditionalOnBean(SyncSink.class)
    @ConditionalOnMissingBean
    public CacheSyncPublisher cacheSyncPublisher(
      SyncSink syncSink,
      CacheSyncProperties properties,
      ZetaAppProperties appProperties,
      NodeIdentity identity
    ) {
      // The sync plane stamps zeta.app-name (design decisions: sync messages pattern) so a peer can
      // drop another application's INVALIDATE / REFRESH frames instead of acting on them.
      return new CacheSyncPublisher(syncSink, properties, appProperties.getAppName(), identity);
    }

    /**
     * Dedicated scheduler for the ordered cache-update dispatchers. Isolated from
     * {@code hotKeyScheduler} so peer traffic can never delay the 50 ms report tide. Peer REFRESH
     * loads run on the dedicated peer-refresh executor, so this pool only runs O(1) ordering and
     * control work.
     *
     * <p>Pool size is {@code zeta.sync.scheduler-pool-size} (default 6): every refresh runs on the
     * peer-refresh executor, so the scheduler only ever holds O(1) ordering work.
     *
     * @param properties the sync configuration
     * @return the sync scheduler
     */
    @Bean(name = "hotKeySyncScheduler", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "hotKeySyncScheduler")
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public ScheduledExecutorService hotKeySyncScheduler(CacheSyncProperties properties) {
      return newJitterScheduler(properties, "sync");
    }

    /**
     * Framework-owned {@link SyncContext}: loader-backed REFRESH, version-guarded INVALIDATE and
     * whole-table clear (design decisions: invalidation, design decisions: cache table). The context
     * is not a user extension point: the policy decides, the context owns every guard and hook.
     * Every optional collaborator degrades to its no-op form rather than failing startup: no
     * SingleFlight leaves the dedup entry in place on removal (design decisions: dedup lifecycle),
     * and no refresher simply means a peer write has no in-flight ticket to supersede.
     *
     * <p>The registry is a required collaborator: every key resolves against it, so a peer REFRESH
     * either finds its namespace contract or the global default — there is no second,
     * deployment-wide loader to fall back to.
     *
     * @param hotLocalCache        the L1 table
     * @param entryLifecycle       the entry lifecycle
     * @param singleFlightProvider the single-flight guard, when present
     * @param syncHookProvider     the user sync hooks
     * @param syncScheduler        the ordered dispatcher scheduler
     * @param refreshExecutor      the peer-refresh task executor
     * @param reloader             the guarded background-load path a REFRESH runs through
     * @param refresherProvider    the background refresher, when present
     * @param stampClockProvider   the version clock, when present
     * @param heatViewProvider     the heat query, when present
     * @param warmProvider         the local renewal scheduler, when present
     * @param policies             the namespace policy registry
     * @return a new sync context
     */
    @Bean
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public SyncContext syncContext(
      @Qualifier("hotLocalCache") Cache<String, CacheEntry> hotLocalCache,
      EntryLifecycle entryLifecycle,
      ObjectProvider<SingleFlight> singleFlightProvider,
      ObjectProvider<SyncHook> syncHookProvider,
      @Qualifier("hotKeySyncScheduler") ScheduledExecutorService syncScheduler,
      @Qualifier("peerRefreshExecutor") Executor refreshExecutor,
      BackgroundReloader reloader,
      ObjectProvider<BackgroundRefresher> refresherProvider,
      ObjectProvider<StampClock> stampClockProvider,
      ObjectProvider<HeatView> heatViewProvider,
      ObjectProvider<KeepWarm> warmProvider,
      NamespacePolicyRegistry policies
    ) {
      return new SyncContext(
        hotLocalCache,
        entryLifecycle,
        syncHookProvider.stream().toList(),
        singleFlightProvider.getIfAvailable(),
        syncScheduler,
        refreshExecutor,
        reloader,
        refresherProvider.getIfAvailable(),
        stampClockProvider.getIfAvailable(),
        heatViewProvider.getIfAvailable(),
        warmProvider.getIfAvailable(),
        policies
      );
    }

    /**
     * Default {@link SyncPolicy}: the interface's default methods run the framework's standard sync
     * pipeline through the {@link SyncContext}.
     *
     * @return the default policy
     */
    @Bean
    @ConditionalOnMissingBean(SyncPolicy.class)
    public SyncPolicy syncPolicy() {
      return new SyncPolicy() {};
    }

    /**
     * Create the sync listener that handles incoming INVALIDATE/REFRESH messages from peers.
     *
     * @param properties         the sync configuration
     * @param syncScheduler      the ordered dispatcher scheduler
     * @param policy             the sync policy
     * @param context            the framework sync context
     * @param appProperties      this application's identity
     * @param stampClockProvider the version clock, when present
     * @param identity           this instance's identity
     * @return the sync listener
     */
    @Bean
    @ConditionalOnMissingBean
    public CacheSyncListener cacheSyncListener(
      CacheSyncProperties properties,
      @Qualifier("hotKeySyncScheduler") ScheduledExecutorService syncScheduler,
      SyncPolicy policy,
      SyncContext context,
      ZetaAppProperties appProperties,
      ObjectProvider<StampClock> stampClockProvider,
      NodeIdentity identity
    ) {
      // Receiver-side half of the sync-plane filter (design decisions: sync messages): a message
      // stamped with a different application's name is dropped (ack'd) instead of applied.
      return new CacheSyncListener(
        properties,
        syncScheduler,
        policy,
        context,
        appProperties.getAppName(),
        stampClockProvider.getIfAvailable(),
        identity
      );
    }
  }

  /**
   * Decision plane: the heat-lease table, the ordered dispatcher scheduler, the replaceable action
   * and the listener. Active when {@code zeta.worker-listener.enabled=true} on an App-only process.
   */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnProperty(prefix = "zeta.worker-listener", name = "enabled", havingValue = "true")
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  static class DecisionPlane {

    /**
     * Create the dedicated notification executor for passive heat-lease endings, so a user listener
     * never runs on a Caffeine write lock or a caller's read thread.
     *
     * <p>It lives here, with the lease table it serves: nothing else in the application can end a
     * lease without a Worker decision, so an app-only deployment with the listener disabled must not
     * pay for either the thread or the table.
     *
     * @return a single-thread daemon executor
     */
    @Bean(name = "heatNotifyExecutor", destroyMethod = "shutdownNow")
    @ConditionalOnMissingBean(name = "heatNotifyExecutor")
    public Executor heatNotifyExecutor() {
      return Executors.newSingleThreadExecutor(new ZetaThreadFactory("zeta-heat"));
    }

    /**
     * Create the cluster heat lease table.
     *
     * @param properties         the live configuration
     * @param heatNotifyExecutor the passive-end notification executor
     * @param healthViewProvider the Worker liveness view, when present
     * @param ringProvider       the consistent-hash ring, when present
     * @return a new lease table
     */
    @Bean
    @ConditionalOnMissingBean
    public HeatDirectory heatDirectory(
      ZetaProperties properties,
      @Qualifier("heatNotifyExecutor") Executor heatNotifyExecutor,
      ObjectProvider<HealthView> healthViewProvider,
      ObjectProvider<ConsistentHashRing> ringProvider
    ) {
      return new HeatDirectory(
        properties.getWarm().getMaxClusterLeases(),
        properties.getWarm().getCoolTombstoneMs(),
        heatNotifyExecutor,
        healthViewProvider.getIfAvailable(),
        ringProvider.getIfAvailable()
      );
    }

    /**
     * Dedicated scheduler for jitter-delayed cache-update tasks received from the Worker (HOT/COOL
     * decisions). Isolated from {@code hotKeyScheduler} so that synchronous cluster-loader reads
     * performed by {@code handleHot} can never delay the shared maintenance ticks.
     *
     * @param properties the listener configuration
     * @return the decision scheduler
     */
    @Bean(name = "hotKeyWorkerSchedScheduler", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "hotKeyWorkerSchedScheduler")
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public ScheduledExecutorService hotKeyWorkerSchedScheduler(WorkerListenerProperties properties) {
      return newJitterScheduler(properties, "worker");
    }

    /**
     * Default {@link HotKeyHandler}: prewarm a missing entry on HOT and do nothing on COOL.
     *
     * @return the replaceable handler
     */
    @Bean
    @ConditionalOnMissingBean(HotKeyHandler.class)
    public HotKeyHandler hotKeyHandler() {
      return new HotKeyHandler() {};
    }

    /**
     * Create the listener that processes HOT/COOL decisions sent by the Worker.
     *
     * <p>The app's {@code zeta.app-name} is passed in so foreign-app decisions can be dropped at
     * reception. The mode is the receiver-side boundary rather than the delivery mechanism: a
     * delivery bound to the wrong tenant must not change this application's heat leases.
     *
     * @param properties           the listener configuration
     * @param workerSchedScheduler the ordered dispatcher scheduler
     * @param heatDirectory        the cluster lease table
     * @param handler              the replaceable HOT/COOL action
     * @param listenerProvider     the best-effort observers
     * @param hotKeyCache          the L1 engine used by prewarm
     * @param heatView             the heat query
     * @param policies             the namespace policy registry
     * @param warmProvider         the local renewal scheduler
     * @param entryLifecycle       the entry lifecycle owning the shared TTL arithmetic
     * @param appProperties        this application's identity
     * @return the decision listener
     */
    @Bean
    @ConditionalOnMissingBean
    public WorkerListener workerListener(
      WorkerListenerProperties properties,
      @Qualifier("hotKeyWorkerSchedScheduler") ScheduledExecutorService workerSchedScheduler,
      HeatDirectory heatDirectory,
      HotKeyHandler handler,
      ObjectProvider<HotKeyListener> listenerProvider,
      HotKeyCache hotKeyCache,
      HeatView heatView,
      NamespacePolicyRegistry policies,
      ObjectProvider<KeepWarm> warmProvider,
      EntryLifecycle entryLifecycle,
      ZetaAppProperties appProperties
    ) {
      TtlPolicy ttlPolicy = entryLifecycle.ttlPolicy();
      KeepWarm keepWarm = warmProvider.getIfAvailable();
      HotKeyContextFactory contexts = HotKeyContextFactory.of(hotKeyCache, heatView, policies, keepWarm, ttlPolicy);
      return new WorkerListener(
        properties,
        workerSchedScheduler,
        heatDirectory,
        handler,
        listenerProvider.stream().toList(),
        contexts,
        keepWarm,
        appProperties.getAppName()
      );
    }
  }
}
