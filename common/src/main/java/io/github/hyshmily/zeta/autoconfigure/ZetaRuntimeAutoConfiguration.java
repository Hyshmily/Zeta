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

import io.github.hyshmily.zeta.ZetaErrorListener;
import io.github.hyshmily.zeta.constants.ZetaConstants;
import io.github.hyshmily.zeta.sharding.ClusterHealth;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.TimeSource;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.github.hyshmily.zeta.util.executor.PeriodicScheduler;
import io.github.hyshmily.zeta.util.executor.TaskErrors;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.concurrent.ScheduledExecutorService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Always-active auto-configuration owning the JVM-wide {@link TimeSource} lifecycle and, on an App
 * process, creating {@link NodeIdentity}, {@link StampClock}, {@link HealthView}, and the shared
 * {@code zetaScheduler}.
 */
@Internal
@AutoConfiguration
@EnableConfigurationProperties({ ZetaAppProperties.class, ZetaClusterProperties.class, ZetaExecutorProperties.class })
@Slf4j
public class ZetaRuntimeAutoConfiguration {

  private final ZetaClusterProperties clusterProperties;

  public ZetaRuntimeAutoConfiguration(ZetaClusterProperties clusterProperties) {
    this.clusterProperties = clusterProperties;
  }

  /** Registers this context's reference-counted claim on the shared {@link TimeSource} ticker. */
  @PostConstruct
  void registerTimeSourceUser() {
    TimeSource.registerLifecycleUser();
  }

  /** Releases this context's claim on the shared {@link TimeSource} ticker. */
  @PreDestroy
  void shutdownTimeSource() {
    TimeSource.releaseLifecycleUser();
  }

  /** Resolves this context's unique deployment identity (App-only). */
  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public NodeIdentity zetaNodeIdentity() {
    return NodeIdentity.resolve(clusterProperties.getInstanceId(), clusterProperties.getNodeId());
  }

  /** Shared scheduler for Zeta's periodic maintenance and tide tasks (App-only). */
  @Bean(name = "zetaScheduler", destroyMethod = "shutdownNow")
  @ConditionalOnMissingBean(name = "zetaScheduler")
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public ScheduledExecutorService zetaScheduler(ObjectProvider<ZetaErrorListener> errorListeners) {
    return new PeriodicScheduler(
      ZetaExecutorProperties.schedulerPoolSize(),
      new ZetaThreadFactory(ZetaConstants.Threads.PREFIX_SCHEDULER),
      TaskErrors.compose(errorListeners.orderedStream().toList())
    );
  }

  /** Shared Worker cluster health view with adaptive Jacobson/Karels RTO enabled (App-only). */
  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public HealthView zetaClusterHealthView() {
    if (clusterProperties.getMinAliveWorkers() <= 0) {
      log.debug(
        "zeta.cluster.min-alive-workers unset; cluster health threshold defaults to ceil(observed / 3), min 1."
      );
    }
    return new ClusterHealth(
      clusterProperties.heartbeatTimeoutMillis(),
      ClusterHealth.DEFAULT_HEALTH_CACHE_TTL_MS,
      true,
      clusterProperties.adaptiveFloorMillis(),
      clusterProperties.getMinAliveWorkers()
    );
  }

  /** Shared lock-free data-version stamp clock (App-only). */
  @Bean
  @ConditionalOnMissingBean
  @ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
  public StampClock zetaStampClock(NodeIdentity identity) {
    return new MonotonicStampClock(identity.nodeId(), ZetaClusterProperties.CLOCK_MAX_FORWARD_DRIFT_MS);
  }
}
