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
 * <p><b>The links are opened after the last singleton, not during bean creation.</b> A gRPC channel
 * may deliver a heartbeat or decision before the planes exist, and resolving those planes lazily
 * from the gRPC callback put a Spring bean lookup on every downlink frame. The dispatcher resolves
 * its four listeners once; the bootstrap starts the links only after that, so the first frame
 * already has a destination.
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
   * @return the dispatcher, unresolved until the last singleton is ready
   */
  @Bean
  DownlinkDispatcher grpcDownlinkDispatcher(
    ObjectProvider<WorkerListener> listeners,
    ObjectProvider<CacheSyncListener> syncListeners,
    ObjectProvider<HealthView> healthViews,
    ObjectProvider<ConsistentHashRing> rings
  ) {
    return new DownlinkDispatcher(listeners, syncListeners, healthViews, rings);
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
        ? Math.max(1L, transport.getDns().getRefreshInterval().toSeconds())
        : 0L
    );
  }

  /**
   * Resolves the dispatcher and starts the links after the last singleton is instantiated.
   *
   * <p>Both steps run in one callback so the order is explicit: resolving first guarantees the
   * dispatcher's fields are visible before a channel can deliver a frame, and starting here means no
   * frame is dropped merely because the context was still building the planes. This callback is the
   * only place that resolves the dispatcher, so the dispatcher needs no lifecycle of its own and no
   * double-checked lock.
   *
   * @param links    the link container
   * @param downlink the dispatcher to resolve first
   * @return the bootstrap hook
   */
  @Bean
  public SmartInitializingSingleton grpcLinksBootstrap(GrpcAppLinks links, DownlinkDispatcher downlink) {
    return () -> {
      downlink.resolve();
      links.start();
    };
  }

  /**
   * Builds the endpoint source the deployment selected.
   *
   * <p>The static list is validated at startup: a malformed address is a configuration error and
   * must fail the context. The DNS source is validated the same way for its required service name,
   * while the records themselves are read on a cadence because they can change while the App runs.
   *
   * @param transport the bound transport settings
   * @return the discovery the links follow
   */
  private static WorkerDiscovery discovery(TransportProperties transport) {
    return switch (transport.getDiscovery()) {
      case STATIC -> new FixedWorkerDiscovery(transport.getWorkers());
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
    return new GrpcReportSink(links.byNodeId());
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

    private final ObjectProvider<WorkerListener> listeners;
    private final ObjectProvider<CacheSyncListener> syncListeners;
    private final ObjectProvider<HealthView> healthViews;
    private final ObjectProvider<ConsistentHashRing> rings;

    private volatile @Nullable WorkerListener workerListener;
    private volatile @Nullable CacheSyncListener syncListener;
    private volatile @Nullable HealthView healthView;
    private volatile @Nullable ConsistentHashRing ring;

    DownlinkDispatcher(
      ObjectProvider<WorkerListener> listeners,
      ObjectProvider<CacheSyncListener> syncListeners,
      ObjectProvider<HealthView> healthViews,
      ObjectProvider<ConsistentHashRing> rings
    ) {
      this.listeners = listeners;
      this.syncListeners = syncListeners;
      this.healthViews = healthViews;
      this.rings = rings;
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

    @Override
    public void accept(WireFrame frame) {
      switch (frame.tag()) {
        case WireFrame.TAG_DECISION -> {
          WorkerListener listener = workerListener;
          if (listener != null) {
            listener.onFrame(frame);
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
          if (heartbeat == null) {
            return;
          }
          view.onHeartbeat(heartbeat);
          ConsistentHashRing currentRing = ring;
          if (currentRing != null) {
            currentRing.rebuildIfPossible(view);
          }
        }
        default -> log.debug("Unhandled downlink wire frame tag {}", frame.tag());
      }
    }
  }
}
