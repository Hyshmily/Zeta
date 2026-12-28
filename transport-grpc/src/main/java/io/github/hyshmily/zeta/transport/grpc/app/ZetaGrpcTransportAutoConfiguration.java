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
import io.github.hyshmily.zeta.transport.AppIsolationFilter;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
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
 * App-side gRPC stream transport: one connection per discovered Worker, outbound report and sync
 * sinks, and the downlink dispatcher feeding heat leases, health view, and routing ring.
 *
 * <p>Ordered after {@link ZetaRuntimeAutoConfiguration} and before
 * {@link ZetaClusterAutoConfiguration} so sinks are registered before cluster-plane bean conditions
 * run. Activation delegates to {@link ZetaClusterProperties#isAnyClusterPlaneActive}.
 */
@Internal
@AutoConfiguration(after = ZetaRuntimeAutoConfiguration.class, before = ZetaClusterAutoConfiguration.class)
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
@Conditional(ZetaGrpcTransportAutoConfiguration.TransportActivationCondition.class)
@EnableConfigurationProperties(TransportProperties.class)
@Slf4j
public class ZetaGrpcTransportAutoConfiguration {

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

  private static final String DISCOVERY_URI_SCHEME = "discovery://";

  /** Creates a discovery resolver from a {@code discovery://} URI without coupling the outer class to Spring Cloud. */
  @FunctionalInterface
  interface DiscoveryClientFactory {
    WorkerDiscovery create(String uri, int defaultPort);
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
    return resolveDiscovery(appProperties.getWorkers(), defaultPort, discoveryClientFactories::getIfAvailable);
  }

  /**
   * Creates the downlink dispatcher that caches optional cluster-plane references once before
   * streams open.
   */
  @Bean
  DownlinkDispatcher grpcDownlinkDispatcher(
    ObjectProvider<WorkerListener> listeners,
    ObjectProvider<SyncReceiver> syncReceivers,
    ObjectProvider<HealthView> healthViews,
    ObjectProvider<ConsistentHashRing> rings,
    ZetaAppProperties appProperties
  ) {
    return new DownlinkDispatcher(listeners, syncReceivers, healthViews, rings, appProperties.getAppName());
  }

  /**
   * Creates the link container without opening channels; {@link #grpcLinksBootstrap} starts it
   * after singleton initialization completes.
   */
  @Bean(destroyMethod = "close")
  @ConditionalOnMissingBean
  public GrpcAppLinks grpcAppLinks(
    TransportProperties transport,
    ZetaAppProperties appProperties,
    NodeIdentity identity,
    WorkerDiscovery discovery,
    DownlinkDispatcher downlink,
    ObjectProvider<SslBundles> sslBundles
  ) {
    if (appProperties.isDefaultAppName()) {
      log.warn(
        "zeta.app-name is the shared default '{}': every application using it is one tenant and processes the " +
          "others' HOT/COOL decisions and invalidations. Set a unique zeta.app-name per application.",
        ZetaAppProperties.DEFAULT_APP_NAME
      );
    }
    long refreshMillis = discovery.isDynamic() ? transport.discoveryRefreshMillis() : 0L;
    return GrpcAppLinks.create(
      appProperties.getAppName(),
      identity,
      discovery,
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
   * Resolves the dispatcher and starts links from {@link SmartLifecycle} so stream delivery begins
   * after every {@code SmartInitializingSingleton} completes. On shutdown, only inbound delivery
   * stops; outbound streams close during singleton destruction after flush callbacks run.
   */
  @Bean
  public SmartLifecycle grpcLinksBootstrap(GrpcAppLinks links, DownlinkDispatcher downlink) {
    return new SmartLifecycle() {
      private volatile boolean running;

      @Override
      public void start() {
        if (running) {
          return;
        }
        downlink.resolve();
        links.start();
        running = true;
      }

      @Override
      public void stop() {
        running = false;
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

  /**
   * Parses {@code zeta.workers}: either static {@code host[:port]} entries, a single
   * {@code dns://<service>[?port=<portName>]} URI, or a single
   * {@code discovery://<serviceId>[?port-meta=<key>&default-port=<port>]} URI. Mixing shapes or
   * repeating dynamic URIs fails startup.
   */
  private static WorkerDiscovery resolveDiscovery(
    List<String> workers,
    int defaultPort,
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
        return factory.create(dynamicEntry, defaultPort);
      }
      return DnsWorkerDiscovery.fromUri(dynamicEntry, defaultPort);
    }
    return new FixedWorkerDiscovery(workers, defaultPort);
  }

  private static boolean startsWithScheme(String value, String scheme) {
    return value.regionMatches(true, 0, scheme, 0, scheme.length());
  }

  /**
   * Isolated Spring Cloud bridge loaded only when {@code DiscoveryClient} is present on the
   * classpath, keeping the outer auto-configuration class free of Spring Cloud bytecode references.
   */
  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(name = "org.springframework.cloud.client.discovery.DiscoveryClient")
  static class SpringCloudDiscoveryConfiguration {

    @Bean
    DiscoveryClientFactory zetaDiscoveryClientFactory(
      ObjectProvider<org.springframework.cloud.client.discovery.DiscoveryClient> clients
    ) {
      return (uri, defaultPort) -> {
        org.springframework.cloud.client.discovery.DiscoveryClient client = clients.getIfAvailable();
        if (client == null) {
          throw new IllegalStateException(
            "Worker URI '" +
              uri +
              "' requires a Spring Cloud DiscoveryClient bean, but none is registered in the context."
          );
        }
        return DiscoveryClientWorkerDiscovery.fromUri(uri, client, defaultPort);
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

    private final AppIsolationFilter isolation;
    private final ObjectProvider<HealthView> healthViews;
    private final ObjectProvider<ConsistentHashRing> rings;
    private final ObjectProvider<WorkerListener> listeners;
    private final ObjectProvider<SyncReceiver> syncReceivers;

    private volatile @Nullable SyncReceiver syncReceiver;
    private volatile @Nullable WorkerListener workerListener;
    private volatile @Nullable ConsistentHashRing ring;
    private volatile @Nullable HealthView healthView;
    private volatile boolean accepting = true;

    DownlinkDispatcher(
      ObjectProvider<WorkerListener> listeners,
      ObjectProvider<SyncReceiver> syncReceivers,
      ObjectProvider<HealthView> healthViews,
      ObjectProvider<ConsistentHashRing> rings,
      @Nullable String appName
    ) {
      this.listeners = listeners;
      this.syncReceivers = syncReceivers;
      this.healthViews = healthViews;
      this.rings = rings;
      this.isolation = new AppIsolationFilter(appName);
    }

    /** Resolves optional cluster planes once before streams open. */
    void resolve() {
      workerListener = listeners.getIfAvailable();
      syncReceiver = syncReceivers.getIfAvailable();
      healthView = healthViews.getIfAvailable();
      ring = rings.getIfAvailable();
    }

    /** Stops delivering downlink frames without closing outbound channels. */
    void stopAccepting() {
      accepting = false;
    }

    /** Evicts a Worker dropped from discovery so health and routing shrink immediately. */
    void onWorkerRemoved(String nodeId) {
      HealthView view = healthView;
      if (view == null) {
        return;
      }
      view.removeRecord(nodeId);
      rebuildRing(view);
    }

    /** Records an already-decoded heartbeat without decoding its frame a second time. */
    void acceptHeartbeat(WorkerHeartbeatMessage heartbeat) {
      if (!accepting) {
        return;
      }
      HealthView view = healthView;
      if (view == null || isolation.dropIfForeign(heartbeat.appName(), log, "worker heartbeat")) {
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
          WorkerHeartbeatMessage heartbeat = WireCodec.decodeHeartbeat(frame);
          if (heartbeat != null) {
            acceptHeartbeat(heartbeat);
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
