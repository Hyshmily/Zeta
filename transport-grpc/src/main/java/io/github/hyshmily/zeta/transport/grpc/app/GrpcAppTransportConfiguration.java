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
import io.github.hyshmily.zeta.autoconfigure.ZetaFacadeAutoConfiguration;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.local.CacheSyncListener;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.grpc.TransportTuning;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import io.github.hyshmily.zeta.transport.wire.WireFrame;
import io.github.hyshmily.zeta.util.Internal;
import io.github.hyshmily.zeta.util.NodeIdentity;
import java.util.function.Consumer;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;

/**
 * App-side stream transport: one connection per configured Worker, the outbound report and
 * cache-sync sinks, and the downlink dispatcher that feeds the heat-leases table, the health view
 * and the ring.
 *
 * <p>It supplies channels only; the planes themselves are the transport-neutral beans of
 * {@link ZetaClusterAutoConfiguration}, so switching transports changes where a message travels and
 * nothing about what the planes do with it. This configuration is ordered before the planes so the
 * sinks it publishes are already registered when their {@code @ConditionalOnBean} gates run.
 *
 * <p><b>The links are opened from a lifecycle callback, not during bean creation.</b> A gRPC
 * channel may deliver a heartbeat or decision before the planes exist, and resolving those planes
 * lazily from the gRPC callback put a Spring bean lookup on every downlink frame. The dispatcher
 * resolves its four listeners once, and the bootstrap starts the links only after that; starting
 * from {@code SmartLifecycle} rather than from {@code SmartInitializingSingleton} is what also puts
 * the start behind the warm/policy freeze, which runs in the same initializing-singleton phase but
 * earlier in bean order.
 */
@Internal
@AutoConfiguration(after = ZetaFacadeAutoConfiguration.class, before = ZetaClusterAutoConfiguration.class)
@ConditionalOnProperty(prefix = "zeta.worker", name = "enabled", havingValue = "false", matchIfMissing = true)
@EnableConfigurationProperties(TransportProperties.class)
@Slf4j
public class GrpcAppTransportConfiguration {

  /**
   * Creates the downlink dispatcher that owns the cached plane references.
   *
   * @param listeners     the decision listener, when the decision plane is enabled
   * @param syncListeners the cache-sync listener, when the sync plane is enabled
   * @param healthViews   the Worker liveness view, when the facade plane is active
   * @param rings         the routing ring, when the report plane is enabled
   * @param appProperties this application's tenant key, matched against a heartbeat's stamp
   * @return the dispatcher, unresolved until the last singleton is ready
   */
  @Bean
  @SuppressWarnings("all")
  DownlinkDispatcher grpcDownlinkDispatcher(
    ObjectProvider<WorkerListener> listeners,
    ObjectProvider<CacheSyncListener> syncListeners,
    ObjectProvider<HealthView> healthViews,
    ObjectProvider<ConsistentHashRing> rings,
    ZetaAppProperties appProperties
  ) {
    return new DownlinkDispatcher(listeners, syncListeners, healthViews, rings, appProperties.getAppName());
  }

  /**
   * Creates the link container without connecting: the bootstrap opens the streams once every
   * listener is cached.
   *
   * @param transport     the transport settings, including every Worker endpoint
   * @param appProperties this application's tenant key
   * @param identity      this instance's id and node id
   * @param downlink      the resolved-once downlink dispatcher
   * @return the live links, not started yet
   */
  @Bean(destroyMethod = "close")
  @ConditionalOnMissingBean
  @SuppressWarnings("all")
  public GrpcAppLinks grpcAppLinks(
    TransportProperties transport,
    ZetaAppProperties appProperties,
    NodeIdentity identity,
    DownlinkDispatcher downlink
  ) {
    return GrpcAppLinks.create(
      appProperties.getAppName(),
      identity,
      discovery(transport),
      downlink,
      TransportTuning.of(transport),
      transport.getDiscovery() == TransportProperties.Discovery.DNS
        ? Math.max(1L, transport.getDns().getRefreshInterval().toMillis())
        : 0L,
      downlink::onWorkerRemoved
    );
  }

  /**
   * Resolves the dispatcher and starts the links once every singleton exists.
   *
   * <p>Implemented as a {@link SmartLifecycle} rather than a {@link SmartInitializingSingleton} so
   * start runs after every {@code afterSingletonsInstantiated} callback — including the warm/policy
   * registry freeze and renewal scheduler attachment — rather than racing them in bean-definition
   * order (design decisions: transport).
   *
   * <p>Both steps run in one callback so the order stays explicit: resolving first guarantees the
   * dispatcher's fields are visible before a channel can deliver a frame, and no frame is dropped
   * merely because the context was still building the planes. This callback is the only place that
   * resolves the dispatcher, so the dispatcher needs no lifecycle of its own and no double-checked
   * lock.
   *
   * <p>Stopping only refuses new downlink callbacks. The outbound links are closed by the bean's
   * {@code destroyMethod} during singleton destruction, after {@code BroadcastBuffer.destroy()} has
   * flushed pending sync frames and after the reporter and send executor have stopped: Spring
   * destroys a bean's dependents first, and the report/sync sinks — and through them the reporter
   * and the broadcast buffer — all depend on {@code GrpcAppLinks}. Closing the links in this
   * lifecycle instead ran at {@code DEFAULT_PHASE}, before the Web server's graceful shutdown at
   * {@code DEFAULT_PHASE - 1024}, so every in-flight commit and shutdown flush lost its stream.
   *
   * @param links    the link container
   * @param downlink the dispatcher to resolve first
   * @return the lifecycle that opens and closes the streams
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
        // Keep the outbound channels open: the web server is still draining in-flight requests at
        // its own phase, and those requests still broadcast sync frames. Only refuse new inbound
        // decisions so a shutting-down App does not prewarm or evict anything behind the drain.
        downlink.stopAccepting();
      }

      @Override
      public boolean isRunning() {
        return running;
      }

      /**
       * Starts last, but stops after the Web server's graceful shutdown. Spring stops lifecycles in
       * descending phase order, so {@code DEFAULT_PHASE - 2048} puts this stop behind the Web
       * server's {@code DEFAULT_PHASE - 1024}. The actual stream close is deferred further, to
       * singleton destruction, so the shutdown flush still has an outbound channel.
       *
       * @return the lifecycle phase
       */
      @Override
      public int getPhase() {
        return DEFAULT_PHASE - 2048;
      }
    };
  }

  /**
   * Builds the endpoint source the deployment selected.
   *
   * <p>A static list is validated at startup, and an empty one is a configuration error: the
   * deployment named static discovery, so it is the list — not a resolver — that decides the
   * topology, and an empty list would open no stream and log nothing while the cluster plane looked
   * wired. The DNS source is validated the same way for its required service name, while the records
   * themselves are read on a cadence because they can change while the App runs.
   *
   * @param transport the bound transport settings
   * @return the discovery the links follow
   */
  private static WorkerDiscovery discovery(TransportProperties transport) {
    return switch (transport.getDiscovery()) {
      case STATIC -> {
        if (transport.getWorkers().isEmpty()) {
          throw new IllegalStateException(
            "zeta.transport.discovery is static but zeta.transport.workers[] is empty. " +
              "List the Workers as node-id plus host:port, or set zeta.transport.discovery=dns " +
              "and name the headless Service under zeta.transport.dns.service."
          );
        }
        yield new FixedWorkerDiscovery(transport.getWorkers());
      }
      case DNS -> {
        String service = transport.getDns().getService();
        if (service == null || service.isBlank()) {
          throw new IllegalStateException(
            "zeta.transport.discovery is dns (the default) but zeta.transport.dns.service is not set. " +
              "Either name the headless Service, e.g. zeta-worker.order.svc.cluster.local, " +
              "or set zeta.transport.discovery=static and list the Workers under zeta.transport.workers[]."
          );
        }
        yield new DnsWorkerDiscovery(service, transport.getDns().getPortName());
      }
    };
  }

  /**
   * The report channel over the Worker connections.
   *
   * @param links the live links
   * @return the stream report sink
   */
  @Bean
  @ConditionalOnMissingBean
  public ReportSink grpcReportSink(GrpcAppLinks links) {
    return new GrpcReportSink(links::transport);
  }

  /**
   * The cache-sync channel over the Worker connections.
   *
   * @param links     the live links
   * @param transport the transport settings, for the target-window size
   * @return the stream sync sink
   */
  @Bean
  @ConditionalOnMissingBean
  public SyncSink grpcSyncSink(GrpcAppLinks links, TransportProperties transport) {
    return new GrpcSyncSink(links::snapshot, transport.getSyncTargets());
  }

  /**
   * Routes one downlink frame to the plane that owns its tag.
   *
   * <p>The four references are resolved once, after every singleton exists, and then read as plain
   * volatile fields. Resolving through {@code ObjectProvider} on every frame paid a full bean lookup
   * (and an early-creation path) on the gRPC callback thread; the downlink rate is the decision and
   * heartbeat rate, not a per-key read, so the saving is real rather than theoretical.
   */
  static final class DownlinkDispatcher implements Consumer<WireFrame> {

    private final ObjectProvider<CacheSyncListener> syncListeners;
    private final ObjectProvider<ConsistentHashRing> rings;
    private final ObjectProvider<WorkerListener> listeners;
    private final ObjectProvider<HealthView> healthViews;
    private final @Nullable String appName;

    private volatile @Nullable CacheSyncListener syncListener;
    private volatile @Nullable WorkerListener workerListener;
    private volatile @Nullable ConsistentHashRing ring;
    private volatile @Nullable HealthView healthView;

    /** Cleared by the links bootstrap's stop, before the outbound channels are closed. */
    private volatile boolean accepting = true;

    DownlinkDispatcher(
      ObjectProvider<WorkerListener> listeners,
      ObjectProvider<CacheSyncListener> syncListeners,
      ObjectProvider<HealthView> healthViews,
      ObjectProvider<ConsistentHashRing> rings,
      String appName
    ) {
      this.listeners = listeners;
      this.syncListeners = syncListeners;
      this.healthViews = healthViews;
      this.rings = rings;
      this.appName = appName.isBlank() ? null : appName;
    }

    /**
     * Resolves every optional plane. Called exactly once, by the links bootstrap, before any stream
     * is started; a missing plane stays {@code null} and its frames are dropped, which is the same
     * degradation a disabled feature already has.
     */
    void resolve() {
      workerListener = listeners.getIfAvailable();
      syncListener = syncListeners.getIfAvailable();
      healthView = healthViews.getIfAvailable();
      ring = rings.getIfAvailable();
    }

    /** Stops delivering downlink frames without touching the channels that carry uplink frames. */
    void stopAccepting() {
      accepting = false;
    }

    /**
     * Evicts a Worker removed from discovery so cluster health and routing reflect the shrink
     * immediately without waiting for its heartbeat timeout.
     */
    void onWorkerRemoved(String nodeId) {
      HealthView view = healthView;
      if (view == null) {
        return;
      }
      view.removeRecord(nodeId);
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
          CacheSyncListener listener = syncListener;
          if (listener != null) {
            listener.onFrame(frame);
          }
        }
        case WireFrame.TAG_HEARTBEAT -> {
          HealthView view = healthView;
          if (view == null) {
            return;
          }
          WorkerHeartbeatMessage heartbeat = WireCodec.decodeHeartbeat(frame);
          if (heartbeat == null || !servesThisApp(heartbeat.appName())) {
            return;
          }
          view.onHeartbeat(heartbeat);
          rebuildRing(view);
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

    /**
     * Whether a heartbeat belongs to this application's tenant.
     *
     * <p>The Worker stamps its own {@code zeta.app-name}; a Worker dedicated to another tenant
     * broadcasts on the same streams, and recording it here would make this App's ring count a
     * Worker that serves none of its keys. A sender that declares no tenant is foreign for the same
     * reason {@link io.github.hyshmily.zeta.transport.AppIsolationFilter} treats one as foreign: an
     * unlabelled frame cannot be proven to belong to this tenant, and accepting it would let a peer
     * that omits the header bypass isolation. An App that declares no tenant of its own keeps
     * isolation off and records every heartbeat.
     *
     * @param sender the heartbeat's application name, or {@code null}
     * @return {@code true} when the heartbeat may be recorded in this App's health view
     */
    private boolean servesThisApp(@Nullable String sender) {
      return appName == null || appName.equals(sender);
    }
  }
}
