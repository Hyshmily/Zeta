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
import io.github.hyshmily.zeta.cache.AccessCounter;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreakerRegistry;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.endpoint.ZetaEndpoint;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.SubscriptionTracker;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.actuate.autoconfigure.endpoint.condition.ConditionalOnAvailableEndpoint;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configuration for the unified {@code /actuator/zeta} diagnostic endpoint.
 */
@Internal
@AutoConfiguration(
  after = { ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class, ZetaClusterAutoConfiguration.class }
)
@ConditionalOnClass(name = "org.springframework.boot.actuate.endpoint.annotation.Endpoint")
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
@EnableConfigurationProperties({ ZetaAppProperties.class, ZetaMonitorProperties.class })
public class ZetaActuatorAutoConfiguration {

  @Bean
  @ConditionalOnMissingBean
  public NodeIdentity nodeIdentity() {
    return NodeIdentity.resolve(null, null);
  }

  @Bean
  @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
  @ConditionalOnMissingBean
  @ConditionalOnAvailableEndpoint(endpoint = ZetaEndpoint.class)
  public ZetaEndpoint zetaEndpoint(
    ObjectProvider<TopK> topKProvider,
    ObjectProvider<HotKeyCache> hotKeyCacheProvider,
    @Qualifier("zetaCache") ObjectProvider<Cache<String, CacheEntry>> zetaCacheProvider,
    ObjectProvider<EntryLifecycle> entryLifecycleProvider,
    ObjectProvider<KeyReporter> hotKeyReporterProvider,
    ObjectProvider<AccessCounter> accessCounterProvider,
    ObjectProvider<HealthView> healthViewProvider,
    ObjectProvider<WorkerListener> workerListenerProvider,
    ObjectProvider<SubscriptionTracker> subscriptionTrackerProvider,
    ObjectProvider<HeatDirectory> heatDirectoryProvider,
    ObjectProvider<KeyPolicyStore> policyStoreProvider,
    ObjectProvider<KeepWarm> keepWarmProvider,
    ObjectProvider<CircuitBreakerRegistry> circuitBreakerProvider,
    ObjectProvider<ConsistentHashRing> ringProvider,
    NodeIdentity identity,
    ZetaAppProperties appProperties,
    ZetaMonitorProperties monitor
  ) {
    EntryLifecycle lifecycle = entryLifecycleProvider.getIfAvailable();
    return ZetaEndpoint.builder()
      .appName(appProperties.getAppName())
      .group(appProperties.getGroup())
      .identity(identity)
      .keyRedactor(KeyRedactor.of(!monitor.isRedactKeys()))
      .hotKeyDetector(topKProvider.getIfUnique())
      .hotKeyCache(hotKeyCacheProvider.getIfAvailable())
      .caffeineCache(zetaCacheProvider.getIfAvailable())
      .ttlPolicy(lifecycle == null ? null : lifecycle.ttlPolicy())
      .hotKeyReporter(hotKeyReporterProvider.getIfAvailable())
      .accessCounter(accessCounterProvider.getIfAvailable())
      .healthView(healthViewProvider.getIfAvailable())
      .workerListener(workerListenerProvider.getIfAvailable())
      .subscriptionTracker(subscriptionTrackerProvider.getIfAvailable())
      .heatDirectory(heatDirectoryProvider.getIfAvailable())
      .policyStore(policyStoreProvider.getIfAvailable())
      .keepWarm(keepWarmProvider.getIfAvailable())
      .circuitBreakers(circuitBreakerProvider.getIfAvailable())
      .ring(ringProvider.getIfAvailable())
      .build();
  }
}
