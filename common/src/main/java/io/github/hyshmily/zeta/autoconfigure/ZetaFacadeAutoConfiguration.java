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

import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.annotation.support.NamespaceKeys;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.constants.ZetaConstants;
import io.github.hyshmily.zeta.endpoint.ZetaEndpoint;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.NamespacePolicyRegistry;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.executor.PeriodicScheduler;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Always-active auto-configuration that creates a single {@link Zeta} facade bean and, on an App, the
 * context's {@link NodeIdentity}, {@link StampClock} and shared scheduler.
 *
 * <p>The facade's collaborators are injected via {@link ObjectProvider}: a context without an L1
 * table or an app-side {@link TopK} sketch still gets the bean, and a data-plane call on it fails
 * with {@code ZetaModeException} instead of dereferencing a missing engine.
 *
 * <p>Always active: the {@link Zeta} facade singleton is context-wide, and the Worker's own planes
 * still share the JVM-wide {@link TimeSource} lifecycle this class registers.
 * {@link ZetaActuatorAutoConfiguration} is ordered after this class, so its actuator-only identity
 * fallback never displaces the configured one.
 *
 * <p>The App-side beans ({@link NodeIdentity}, {@link StampClock}, {@link HealthView}, the
 * {@link Zeta} facade and the shared scheduler) are skipped when {@code zeta.worker.enabled=true}:
 * a Worker stamps no data versions, publishes no reports, consumes no peer health view, and runs
 * its repair sweep on its own thread (design decisions: scheduling, review hardening).
 */
@Internal
@AutoConfiguration
@EnableConfigurationProperties(ZetaProperties.class)
@Slf4j
public class ZetaFacadeAutoConfiguration {

  private final ZetaProperties properties;

  /**
   * @param properties the HotKey configuration properties
   */
  public ZetaFacadeAutoConfiguration(ZetaProperties properties) {
    this.properties = properties;
  }

  /**
   * The context's deployment identity. One immutable instance value per context, so two
   * contexts in one JVM get distinct instance ids and message origins.
   *
   * @param properties the HotKey configuration properties
   * @return the resolved identity
   */
  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public NodeIdentity nodeIdentity(ZetaProperties properties) {
    return NodeIdentity.resolve(properties.getInstanceId(), properties.getNodeId());
  }

  /**
   * Shared scheduler for Zeta's periodic work: the access-counter tide, the
   * broadcast buffer's deferred flush, and the TopK/expiry maintenance ticks
   * (design decisions: scheduling). Pool size configurable via
   * {@code zeta.local.scheduler-pool-size} (default 8).
   * Wrapped in a {@link PeriodicScheduler} so a throwing periodic task never
   * kills the cadence of the shared scheduler.
   *
   * <p>App-only: a Worker's only periodic work is its repair sweep, which owns a single thread ({@code
   * workerSweepScheduler}).
   */
  @Bean(name = "hotKeyScheduler", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "hotKeyScheduler")
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public ScheduledExecutorService hotKeyScheduler() {
    return new PeriodicScheduler(
      properties.getSchedulerPoolSize(),
      new ZetaThreadFactory(ZetaConstants.Threads.PREFIX_SCHEDULER)
    );
  }

  /**
   * Starts the cached {@link TimeSource} clock used by every TTL/monotonic
   * read. The identity overrides are already applied by the constructor.
   */
  @PostConstruct
  void registerTimeSourceUser() {
    // Reference-counted ownership: the ticker is JVM-global, so it must not be
    // stopped by the first context that closes while another still runs.
    TimeSource.registerLifecycleUser();
  }

  /**
   * Releases this context's claim on the shared clock ticker. The thread stops
   * only when the last context in the JVM is destroyed.
   */
  @PreDestroy
  void shutdownTimeSource() {
    TimeSource.releaseLifecycleUser();
  }

  /**
   * Create the shared {@link HealthView} for tracking Worker cluster health.
   *
   * <p>Declared here (the always-active, first-registered auto-configuration) so that
   * a single singleton is available to all consumers — {@link HotKeyCache},
   * {@link ZetaEndpoint}, {@link KeyReporter} and the heartbeat listener
   * container — eliminating the risk of multiple
   * inconsistent instances with independent state. Consumers inject this bean
   * directly; a locally built fallback would never receive heartbeat updates.
   *
   * <p>App-only: a Worker never consumes a health view of its peers or its
   * {@code min-alive-workers} threshold (design decisions: review hardening).
   *
   * @return a new {@link ClusterHealth} instance
   */
  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public HealthView clusterHealthView() {
    ClusterHealth view = defaultHealthView(properties);
    if (properties.getHeartbeat().getMinAliveWorkers() <= 0) {
      log.warn(
        "zeta.local.heartbeat.min-alive-workers is not configured; cluster health threshold defaults to one third of " +
          "observed Workers (minimum 1). A single surviving Worker is treated as a healthy cluster — see design decisions: heartbeat and health."
      );
    }
    return view;
  }

  /**
   * The default {@link ClusterHealth} from the heartbeat properties — the one
   * assembly behind the shared bean, so a new heartbeat setting is threaded in
   * once and every consumer observes the same policy. The configured
   * {@code min-alive-workers} threshold is part of the assembly.
   *
   * @param properties the HotKey configuration properties (default source)
   * @return a new {@link ClusterHealth}
   */
  private static ClusterHealth defaultHealthView(ZetaProperties properties) {
    ZetaProperties.Heartbeat heartbeat = properties.getHeartbeat();
    return new ClusterHealth(
      heartbeat.getTimeoutMs(),
      ClusterHealth.DEFAULT_HEALTH_CACHE_TTL_MS,
      heartbeat.isAdaptiveTimeout(),
      heartbeat.getAdaptiveFloorMs(),
      heartbeat.getMinAliveWorkers()
    );
  }

  /**
   * Shared singleton {@link StampClock}: the single source of {@code dataVersion}
   * stamps for this node. Message trace IDs come from the cached
   * {@link io.github.hyshmily.zeta.util.TimeSource} wall clock instead
   * (design decisions: version stamps).
   *
   * <p>Declared in the always-active facade configuration, not in
   * {@link ZetaAutoConfiguration}, so an application slice that loads only the facade still receives
   * it. A Worker stamps no data versions — its decisions carry the node id and the epoch — so the
   * bean is app-only.
   *
   * <p>The implementation is the lock-free {@link MonotonicStampClock}: one CAS
   * variable carrying the shared stamp layout, so stamps stay decodable via
   * {@link StampClock#timestampOf(long)}.
   */
  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public StampClock stampClock(NodeIdentity identity) {
    return new MonotonicStampClock(identity.nodeId(), properties.getClockMaxForwardDriftMs());
  }

  /**
   * Create the {@link Zeta} facade bean. Each dependency is optional — the bean
   * adapts to whatever TopK / cache resources are available in the current deployment
   * mode.
   *
   * <p>The bulk refresh fan-out ({@code Zeta.refreshAll}) runs on the dedicated
   * {@code hotKeyExecutor} pool: each refresh task blocks on stamp allocation plus
   * business IO, so a bulk refresh of many keys must not park threads of the
   * interruptible load pool that serves SingleFlight reads and background refreshes.
   *
   * @param hotKeyCacheProvider     provider for the HotKeyCache (app-only or coexistence mode)
   * @param appTopKProvider         provider for the app-side TopK detector
   * @param defaultTopKProvider     the framework's {@code heavyKeeper} bean, the fallback when
   *                                several TopK beans make the unqualified provider ambiguous
   * @param refreshExecutorProvider provider for the dedicated refresh pool used by the
   *                                bulk refresh fan-out (absent in minimal contexts); the
   *                                pool is shared and never shut down here
   * @return a new {@link Zeta} facade instance
   */
  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  @SuppressWarnings("SpringJavaInjectionPointsAutowiringInspection")
  public Zeta hotKey(
    ObjectProvider<HotKeyCache> hotKeyCacheProvider,
    ObjectProvider<TopK> appTopKProvider,
    @Qualifier("heavyKeeper") ObjectProvider<TopK> defaultTopKProvider,
    @Qualifier("hotKeyExecutor") ObjectProvider<Executor> refreshExecutorProvider,
    ObjectProvider<NamespacePolicyRegistry> policyProvider,
    ObjectProvider<NamespaceKeys> namespaceKeysProvider,
    ObjectProvider<HeatView> heatViewProvider
  ) {
    return new DefaultZeta(
      hotKeyCacheProvider.getIfAvailable(),
      appTopKProvider.getIfUnique(defaultTopKProvider::getIfAvailable),
      refreshExecutorProvider.getIfAvailable(),
      policyProvider.getIfAvailable(),
      namespaceKeysProvider.getIfAvailable(),
      heatViewProvider.getIfAvailable()
    );
  }
}
