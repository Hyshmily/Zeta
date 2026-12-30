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
package io.github.hyshmily.zeta.transport.grpc.app;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaClusterProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SubscriptionTracker;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.ApplicationListener;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.ConfigurationCondition;
import org.springframework.core.type.AnnotatedTypeMetadata;

/**
 * App-side gRPC stream transport: one connection per discovered Worker in the configured pool
 * group, outbound report and sync sinks, live subscription propagation, and the downlink
 * dispatcher feeding heat leases, health view, and routing ring.
 */
@Internal
@AutoConfiguration(after = ZetaRuntimeAutoConfiguration.class, before = ZetaClusterAutoConfiguration.class)
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
@Conditional(ZetaGrpcTransportAutoConfiguration.TransportActivationCondition.class)
@EnableConfigurationProperties(TransportProperties.class)
@Slf4j
public class ZetaGrpcTransportAutoConfiguration {

  /** Kept local so resolving {@code discovery://} does not touch Spring Cloud classes when absent. */
  private static final String DISCOVERY_URI_SCHEME = "discovery://";

  /** Activates the App stream transport whenever any cluster plane is active or discovery exists. */
  static final class TransportActivationCondition implements ConfigurationCondition {

    @Override
    public ConfigurationPhase getConfigurationPhase() {
      return ConfigurationPhase.REGISTER_BEAN;
    }

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
      return ZetaClusterProperties.isAnyClusterPlaneActive(context);
    }
  }

  /** Creates a discovery resolver from a {@code discovery://} URI without coupling to Spring Cloud. */
  @FunctionalInterface
  interface DiscoveryClientFactory {
    WorkerDiscovery create(String uri, int defaultPort, String group);
  }

  /** Creates the default discovery resolver from {@code zeta.workers} unless overridden. */
  @Bean
  @ConditionalOnMissingBean(WorkerDiscovery.class)
  public WorkerDiscovery zetaWorkerDiscovery(
    ZetaAppProperties appProperties,
    TransportProperties transport,
    ObjectProvider<DiscoveryClientFactory> discoveryClientFactories
  ) {
    int defaultPort = transport.getPort() > 0 ? transport.getPort() : TransportProperties.DEFAULT_PORT;
    return resolveDiscovery(
      appProperties.getWorkers(),
      defaultPort,
      appProperties.getGroup(),
      discoveryClientFactories::getIfAvailable
    );
  }

  /** Creates the downlink dispatcher caching optional cluster-plane references before streams open. */
  @Bean
  DownlinkDispatcher grpcDownlinkDispatcher(
    ObjectProvider<WorkerListener> listeners,
    ObjectProvider<SyncReceiver> syncReceivers,
    ObjectProvider<HealthView> healthViews,
    ObjectProvider<ConsistentHashRing> rings
  ) {
    return new DownlinkDispatcher(listeners, syncReceivers, healthViews, rings);
  }

  /** Creates the link container without opening channels; {@link #grpcLinksBootstrap} starts it. */
  @Bean(destroyMethod = "close")
  @ConditionalOnMissingBean
  public GrpcAppLinks grpcAppLinks(
    TransportProperties transport,
    ZetaAppProperties appProperties,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    DownlinkDispatcher downlink,
    ObjectProvider<SubscriptionTracker> subscriptionTrackers,
    ObjectProvider<SslBundles> sslBundles
  ) {
    if (appProperties.isDefaultAppName()) {
      log.warn(
        "zeta.app-name is the shared default '{}': every application using it is one tenant and processes the " +
          "others' HOT/COOL decisions and invalidations. Set a unique zeta.app-name per application.",
        ZetaAppProperties.DEFAULT_APP_NAME
      );
    }
    SubscriptionTracker tracker = subscriptionTrackers.getIfAvailable();
    Supplier<PrefixSubscription> subscriptionSupplier =
      tracker != null ? tracker::current : () -> PrefixSubscription.WILDCARD;
    long refreshMillis = discovery.isDynamic() ? transport.discoveryRefreshMillis() : 0L;
    return GrpcAppLinks.create(
      appProperties.getAppName(),
      appProperties.getGroup(),
      identity,
      discovery,
      subscriptionSupplier,
      downlink,
      downlink::acceptHeartbeat,
      TransportTuning.of(transport),
      refreshMillis,
      downlink::onWorkerRemoved,
      transport::primaryAuthToken,
      transport.getTls(),
      sslBundles.getIfAvailable()
    );
  }

  /**
   * Resolves the dispatcher, hooks runtime subscription widening, and opens Worker links after
   * singleton initialization completes.
   */
  @Bean
  public SmartLifecycle grpcLinksBootstrap(
    GrpcAppLinks links,
    DownlinkDispatcher downlink,
    ObjectProvider<SubscriptionTracker> subscriptionTrackers
  ) {
    return new SmartLifecycle() {
      private volatile boolean running;

      @Override
      public void start() {
        if (running) {
          return;
        }
        downlink.resolve();
        SubscriptionTracker tracker = subscriptionTrackers.getIfAvailable();
        if (tracker != null) {
          tracker.setListener(links::updateSubscription);
        }
        links.start();
        running = true;
      }

      @Override
      public void stop() {
        running = false;
        SubscriptionTracker tracker = subscriptionTrackers.getIfAvailable();
        if (tracker != null) {
          tracker.setListener(null);
        }
        downlink.stopAccepting();
      }

      @Override
      public boolean isRunning() {
        return running;
      }

      @Override
      public int getPhase() {
        return DEFAULT_PHASE - 2048;
      }
    };
  }

  private static WorkerDiscovery resolveDiscovery(
    List<String> workers,
    int defaultPort,
    String group,
    Supplier<@Nullable DiscoveryClientFactory> discoveryClientLookup
  ) {
    if (workers == null || workers.isEmpty()) {
      throw new IllegalStateException(
        "No Worker endpoints are configured: set zeta.workers to static host[:port] entries, a single " +
          "dns://<service>[?port=<portName>] URI, or a single discovery://<serviceId> URI, register a " +
          "WorkerDiscovery bean, or leave zeta.cluster.enabled off."
      );
    }
    int dynamicCount = 0;
    String dynamicEntry = null;
    boolean isDiscoveryScheme = false;
    for (String raw : workers) {
      String trimmed = raw == null ? "" : raw.trim();
      boolean dns = startsWithScheme(trimmed, DnsWorkerDiscovery.URI_SCHEME);
      boolean discovery = startsWithScheme(trimmed, DISCOVERY_URI_SCHEME);
      if (dns || discovery) {
        dynamicCount++;
        dynamicEntry = trimmed;
        isDiscoveryScheme = discovery;
      }
    }
    if (dynamicCount > 1) {
      throw new IllegalStateException(
        "Configure at most one dynamic discovery entry (dns:// or discovery://) in zeta.workers, got: " + workers
      );
    }
    if (dynamicCount == 1 && workers.size() > 1) {
      throw new IllegalStateException(
        "Do not mix dynamic discovery URIs (dns:// or discovery://) with static entries in zeta.workers: " + workers
      );
    }
    if (dynamicEntry != null) {
      if (isDiscoveryScheme) {
        DiscoveryClientFactory factory = discoveryClientLookup.get();
        if (factory == null) {
          throw new IllegalStateException(
            "Worker URI '" +
              dynamicEntry +
              "' requires org.springframework.cloud:spring-cloud-commons on the classpath and a DiscoveryClient bean."
          );
        }
        return factory.create(dynamicEntry, defaultPort, group);
      }
      return DnsWorkerDiscovery.fromUri(dynamicEntry, defaultPort);
    }
    return new FixedWorkerDiscovery(workers, defaultPort);
  }

  private static boolean startsWithScheme(String value, String scheme) {
    return value.regionMatches(true, 0, scheme, 0, scheme.length());
  }

  /** Isolated Spring Cloud bridge loaded only when {@code DiscoveryClient} is on the classpath. */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(name = "org.springframework.cloud.client.discovery.DiscoveryClient")
  static class SpringCloudDiscoveryConfiguration {

    @Bean
    DiscoveryClientFactory zetaDiscoveryClientFactory(
      ObjectProvider<org.springframework.cloud.client.discovery.DiscoveryClient> clients
    ) {
      return (uri, defaultPort, group) -> {
        org.springframework.cloud.client.discovery.DiscoveryClient client = clients.getIfAvailable();
        if (client == null) {
          throw new IllegalStateException(
            "Worker URI '" +
              uri +
              "' requires a Spring Cloud DiscoveryClient bean, but none is registered in the context."
          );
        }
        return DiscoveryClientWorkerDiscovery.fromUri(uri, client, defaultPort, group);
      };
    }

    @Bean
    ApplicationListener<org.springframework.cloud.client.discovery.event.HeartbeatEvent> zetaDiscoveryHeartbeatListener(
      ObjectProvider<WorkerDiscovery> discoveries
    ) {
      return event -> notifyIfBridge(discoveries.getIfAvailable());
    }

    @Bean
    ApplicationListener<
      org.springframework.cloud.client.discovery.event.InstanceRegisteredEvent<?>
    > zetaDiscoveryRegisteredListener(ObjectProvider<WorkerDiscovery> discoveries) {
      return event -> notifyIfBridge(discoveries.getIfAvailable());
    }

    private static void notifyIfBridge(@Nullable WorkerDiscovery discovery) {
      if (discovery instanceof DiscoveryClientWorkerDiscovery bridge) {
        bridge.notifyChanged();
      }
    }
  }

  /** Report channel over the Worker connections. */
  @Bean
  @ConditionalOnMissingBean
  public ReportSink grpcReportSink(GrpcAppLinks links) {
    return new GrpcReportSink(links::transport);
  }

  /** Cache-sync channel over the Worker connections. */
  @Bean
  @ConditionalOnMissingBean
  public SyncSink grpcSyncSink(GrpcAppLinks links) {
    return new GrpcSyncSink(links::snapshot, TransportProperties.DEFAULT_SYNC_TARGETS);
  }

  /** Routes one downlink frame to the cluster plane that owns its tag. */
  static final class DownlinkDispatcher implements Consumer<WireFrame> {

    private final ObjectProvider<HealthView> healthViews;
    private final ObjectProvider<ConsistentHashRing> rings;
    private final ObjectProvider<WorkerListener> listeners;
    private final ObjectProvider<SyncReceiver> syncReceivers;

    private volatile boolean accepting = true;
    private volatile @Nullable HealthView healthView;
    private volatile @Nullable ConsistentHashRing ring;
    private volatile @Nullable SyncReceiver syncReceiver;
    private volatile @Nullable WorkerListener workerListener;

    DownlinkDispatcher(
      ObjectProvider<WorkerListener> listeners,
      ObjectProvider<SyncReceiver> syncReceivers,
      ObjectProvider<HealthView> healthViews,
      ObjectProvider<ConsistentHashRing> rings
    ) {
      this.listeners = listeners;
      this.syncReceivers = syncReceivers;
      this.healthViews = healthViews;
      this.rings = rings;
    }

    void resolve() {
      workerListener = listeners.getIfAvailable();
      syncReceiver = syncReceivers.getIfAvailable();
      healthView = healthViews.getIfAvailable();
      ring = rings.getIfAvailable();
    }

    void stopAccepting() {
      accepting = false;
    }

    void onWorkerRemoved(String nodeId) {
      HealthView view = healthView;
      if (view == null) {
        return;
      }
      view.removeRecord(nodeId);
      rebuildRing(view);
    }

    void acceptHeartbeat(WorkerHeartbeatMessage heartbeat) {
      if (!accepting) {
        return;
      }
      HealthView view = healthView;
      if (view == null) {
        return;
      }
      view.onHeartbeat(heartbeat);
      rebuildRing(view);
    }

    @Override
    public void accept(WireFrame frame) {
      if (!accepting) {
        return;
      }
      switch (frame.tag()) {
        case WireFrame.TAG_DECISION -> {
          WorkerListener listener = workerListener;
          if (listener != null) {
            listener.onFrame(frame);
          }
        }
        case WireFrame.TAG_HOT_SNAPSHOT -> {
          WorkerListener listener = workerListener;
          if (listener != null) {
            listener.onSnapshot(frame);
          }
        }
        case WireFrame.TAG_SYNC -> {
          SyncReceiver receiver = syncReceiver;
          if (receiver != null) {
            receiver.onFrame(frame);
          }
        }
        case WireFrame.TAG_HEARTBEAT -> {
          if (healthView == null) {
            return;
          }
          try {
            acceptHeartbeat(WireCodec.decodeHeartbeat(frame));
          } catch (IllegalArgumentException e) {
            log.debug("Dropped malformed downlink heartbeat frame: {}", e.getMessage());
          }
        }
        default -> log.debug("Unhandled downlink wire frame tag {}", frame.tag());
      }
    }

    private void rebuildRing(HealthView view) {
      ConsistentHashRing currentRing = ring;
      if (currentRing != null) {
        currentRing.rebuildIfPossible(view);
      }
    }
  }
}
