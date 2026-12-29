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
import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.constants.ZetaConstants;
import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.heat.HeatContextFactory;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatListener;
import io.github.hyshmily.zeta.heat.HeatPolicy;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.reporting.DefaultKeyReporter;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.DecisionProperties;
import io.github.hyshmily.zeta.sync.SyncListener;
import io.github.hyshmily.zeta.sync.SyncPolicy;
import io.github.hyshmily.zeta.sync.local.CacheSyncProperties;
import io.github.hyshmily.zeta.sync.local.CacheSyncPublisher;
import io.github.hyshmily.zeta.sync.local.SyncContext;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SubscriptionTracker;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.executor.TaskErrors;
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
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.ConfigurationCondition;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * Transport-neutral App cluster planes: reporting, cache sync, and Worker decision listening.
 *
 * <p>Plane activation delegates to {@link ZetaClusterProperties#isPlaneActive}.
 */
@Internal
@AutoConfiguration(after = { ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class })
@EnableConfigurationProperties({
  ZetaReportProperties.class,
  ZetaWarmProperties.class,
  ZetaClusterProperties.class,
  ZetaAppProperties.class,
  ZetaMonitorProperties.class,
  CacheSyncProperties.class,
  DecisionProperties.class,
})
public class ZetaClusterAutoConfiguration {

  @Bean
  @ConditionalOnMissingBean
  @Conditional(ClusterAnyPlaneCondition.class)
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public SubscriptionTracker zetaSubscriptionTracker(
    ZetaClusterProperties clusterProperties,
    ZetaMonitorProperties monitorProperties
  ) {
    return new SubscriptionTracker(
      clusterProperties.getSubscriptionMode(),
      clusterProperties.getSubscriptions(),
      KeyRedactor.of(!monitorProperties.isRedactKeys())
    );
  }

  private static ScheduledExecutorService newJitterScheduler(int poolSize, String component) {
    ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(
      poolSize,
      new ZetaThreadFactory(ZetaConstants.Threads.PREFIX_SCHEDULER + "-" + component + "-")
    );
    scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    scheduler.setRemoveOnCancelPolicy(true);
    return scheduler;
  }

  @Configuration(proxyBeanMethods = false)
  @Conditional(ReportPlaneCondition.class)
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  static class ReportPlane {

    @Bean
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public ConsistentHashRing zetaRing() {
      return new ConsistentHashRing(ZetaClusterProperties.RING_VIRTUAL_NODES);
    }

    @Bean(initMethod = "start", destroyMethod = "stop")
    @ConditionalOnBean(ReportSink.class)
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public KeyReporter zetaReporter(
      ReportSink reportSink,
      ZetaAppProperties appProperties,
      ConsistentHashRing ring,
      HealthView clusterHealthView
    ) {
      return new DefaultKeyReporter(
        reportSink,
        appProperties.getAppName(),
        ZetaReportProperties.QUEUE_CAPACITY,
        (int) ZetaReportProperties.QUEUE_OFFER_TIMEOUT_MS,
        ZetaReportProperties.effectiveConsumerCount(),
        ring,
        clusterHealthView
      );
    }
  }

  @Configuration(proxyBeanMethods = false)
  @Conditional(SyncPlaneCondition.class)
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  static class SyncPlane {

    @Bean
    @ConditionalOnBean(SyncSink.class)
    public CacheSyncPublisher zetaSyncPublisher(
      SyncSink syncSink,
      CacheSyncProperties properties,
      NodeIdentity identity,
      ObjectProvider<SubscriptionTracker> subscriptionTrackerProvider
    ) {
      SubscriptionTracker tracker = subscriptionTrackerProvider.getIfAvailable();
      return new CacheSyncPublisher(syncSink, properties, identity, tracker == null ? null : tracker::current);
    }

    @Bean(name = "zetaSyncScheduler", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "zetaSyncScheduler")
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public ScheduledExecutorService zetaSyncScheduler() {
      return newJitterScheduler(CacheSyncProperties.SCHEDULER_POOL_SIZE, "sync");
    }

    @Bean
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public SyncContext zetaSyncContext(
      @Qualifier("zetaCache") Cache<String, CacheEntry> cache,
      EntryLifecycle entryLifecycle,
      ObjectProvider<SingleFlight> singleFlightProvider,
      ObjectProvider<SyncListener> syncListenerProvider,
      @Qualifier("zetaSyncScheduler") ScheduledExecutorService syncScheduler,
      @Qualifier("zetaPeerRefreshExecutor") Executor refreshExecutor,
      BackgroundReloader reloader,
      ObjectProvider<BackgroundRefresher> refresherProvider,
      ObjectProvider<StampClock> stampClockProvider,
      ObjectProvider<HeatView> heatViewProvider,
      ObjectProvider<KeepWarm> warmProvider,
      KeyPolicyStore policies,
      ObjectProvider<ZetaErrorListener> errorListeners
    ) {
      return new SyncContext(
        cache,
        entryLifecycle,
        syncListenerProvider.orderedStream().toList(),
        singleFlightProvider.getIfAvailable(),
        syncScheduler,
        refreshExecutor,
        reloader,
        refresherProvider.getIfAvailable(),
        stampClockProvider.getIfAvailable(),
        heatViewProvider.getIfAvailable(),
        warmProvider.getIfAvailable(),
        policies,
        TaskErrors.compose(errorListeners.orderedStream().toList())
      );
    }

    @Bean
    @ConditionalOnMissingBean(SyncPolicy.class)
    public SyncPolicy zetaSyncPolicy() {
      return SyncPolicy.defaults();
    }

    @Bean
    public SyncReceiver zetaSyncReceiver(
      CacheSyncProperties properties,
      @Qualifier("zetaSyncScheduler") ScheduledExecutorService syncScheduler,
      SyncPolicy policy,
      SyncContext context,
      ObjectProvider<StampClock> stampClockProvider,
      NodeIdentity identity,
      ObjectProvider<ZetaErrorListener> errorListeners
    ) {
      return new SyncReceiver(
        properties,
        syncScheduler,
        policy,
        context,
        stampClockProvider.getIfAvailable(),
        identity,
        TaskErrors.compose(errorListeners.orderedStream().toList())
      );
    }
  }

  @Configuration(proxyBeanMethods = false)
  @Conditional(DecisionPlaneCondition.class)
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  static class DecisionPlane {

    @Bean(name = "zetaHeatNotifyExecutor", destroyMethod = "shutdownNow")
    @ConditionalOnMissingBean(name = "zetaHeatNotifyExecutor")
    public Executor zetaHeatNotifyExecutor() {
      return Executors.newSingleThreadExecutor(new ZetaThreadFactory("zeta-heat"));
    }

    @Bean
    public HeatDirectory zetaHeatDirectory(
      @Qualifier("zetaHeatNotifyExecutor") Executor heatNotifyExecutor,
      ObjectProvider<HealthView> healthViewProvider,
      ObjectProvider<ConsistentHashRing> ringProvider
    ) {
      return new HeatDirectory(
        ZetaWarmProperties.MAX_CLUSTER_LEASES,
        ZetaWarmProperties.COOL_TOMBSTONE_MS,
        heatNotifyExecutor,
        healthViewProvider.getIfAvailable(),
        ringProvider.getIfAvailable()
      );
    }

    @Bean(name = "zetaDecisionScheduler", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "zetaDecisionScheduler")
    @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
    public ScheduledExecutorService zetaDecisionScheduler() {
      return newJitterScheduler(DecisionProperties.SCHEDULER_POOL_SIZE, "decision");
    }

    @Bean
    @ConditionalOnMissingBean(HeatPolicy.class)
    public HeatPolicy zetaHeatPolicy() {
      return HeatPolicy.defaults();
    }

    @Bean
    public WorkerListener zetaWorkerListener(
      DecisionProperties properties,
      ZetaWarmProperties warmProperties,
      @Qualifier("zetaDecisionScheduler") ScheduledExecutorService decisionScheduler,
      @Qualifier("zetaScheduler") ObjectProvider<ScheduledExecutorService> prewarmSchedulerProvider,
      HeatDirectory heatDirectory,
      HeatPolicy policy,
      ObjectProvider<HeatListener> listenerProvider,
      HotKeyCache hotKeyCache,
      HeatView heatView,
      KeyPolicyStore policies,
      ObjectProvider<KeepWarm> warmProvider,
      EntryLifecycle entryLifecycle,
      ObjectProvider<ZetaErrorListener> errorListeners
    ) {
      KeepWarm keepWarm = warmProvider.getIfAvailable();
      TtlPolicy ttlPolicy = entryLifecycle.ttlPolicy();
      HeatContextFactory contexts = HeatContextFactory.of(
        hotKeyCache,
        heatView,
        policies,
        keepWarm,
        ttlPolicy,
        warmProperties.prewarmJitterMillis(),
        prewarmSchedulerProvider.getIfAvailable()
      );
      return new WorkerListener(
        properties,
        decisionScheduler,
        heatDirectory,
        policy,
        listenerProvider.orderedStream().toList(),
        contexts,
        keepWarm,
        TaskErrors.compose(errorListeners.orderedStream().toList())
      );
    }
  }

  static final class ClusterAnyPlaneCondition implements ConfigurationCondition {

    @Override
    public ConfigurationPhase getConfigurationPhase() {
      return ConfigurationPhase.REGISTER_BEAN;
    }

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
      return ZetaClusterProperties.isAnyClusterPlaneActive(context);
    }
  }

  static final class ReportPlaneCondition implements ConfigurationCondition {

    @Override
    public ConfigurationPhase getConfigurationPhase() {
      return ConfigurationPhase.REGISTER_BEAN;
    }

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
      return ZetaClusterProperties.isPlaneActive(context, "zeta.report");
    }
  }

  static final class SyncPlaneCondition implements ConfigurationCondition {

    @Override
    public ConfigurationPhase getConfigurationPhase() {
      return ConfigurationPhase.REGISTER_BEAN;
    }

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
      return ZetaClusterProperties.isPlaneActive(context, "zeta.sync");
    }
  }

  static final class DecisionPlaneCondition implements ConfigurationCondition {

    @Override
    public ConfigurationPhase getConfigurationPhase() {
      return ConfigurationPhase.REGISTER_BEAN;
    }

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
      return ZetaClusterProperties.isPlaneActive(context, "zeta.decision");
    }
  }
}
