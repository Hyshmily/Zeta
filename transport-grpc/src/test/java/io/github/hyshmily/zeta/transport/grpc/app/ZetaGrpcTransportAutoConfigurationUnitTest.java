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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.autoconfigure.ZetaAppProperties;
import io.github.hyshmily.zeta.endpoint.KeyRedactor;
import io.github.hyshmily.zeta.policy.SubscriptionMode;
import io.github.hyshmily.zeta.testkit.junit.ZetaUnitTest;
import io.github.hyshmily.zeta.transport.ReportSink;
import io.github.hyshmily.zeta.transport.SubscriptionTracker;
import io.github.hyshmily.zeta.transport.SyncSink;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.transport.WorkerDiscovery;
import io.github.hyshmily.zeta.transport.WorkerEndpoint;
import io.github.hyshmily.zeta.transport.wire.PrefixSubscription;
import io.github.hyshmily.zeta.util.NodeIdentity;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.ConfigurationCondition;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.type.AnnotatedTypeMetadata;

/** Unit tests for {@link ZetaGrpcTransportAutoConfiguration}. */
@ZetaUnitTest
class ZetaGrpcTransportAutoConfigurationUnitTest {

  @Test
  void activationConditionDelegatesToClusterPlaneCheck() {
    ZetaGrpcTransportAutoConfiguration.TransportActivationCondition condition =
      new ZetaGrpcTransportAutoConfiguration.TransportActivationCondition();

    assertThat(condition.getConfigurationPhase()).isEqualTo(ConfigurationCondition.ConfigurationPhase.REGISTER_BEAN);
    assertThat(matches(condition, false, "zeta.cluster.enabled", "true")).isTrue();
    assertThat(matches(condition, false, "zeta.report.enabled", "true")).isTrue();
    assertThat(matches(condition, false, "zeta.sync.enabled", "true")).isTrue();
    assertThat(matches(condition, false, "zeta.decision.enabled", "true")).isTrue();
    assertThat(matches(condition, false, "zeta.workers[0]", "localhost")).isTrue();
    assertThat(matches(condition, true)).isTrue();
    assertThat(matches(condition, true, "zeta.cluster.enabled", "false")).isFalse();
    assertThat(matches(condition, false, "zeta.cluster.enabled", "false")).isFalse();
    assertThat(matches(condition, false)).isFalse();
  }

  @Test
  void linksBeanParsesStaticAndDnsWorkersAndRejectsInvalidCombinations() {
    ZetaGrpcTransportAutoConfiguration config = new ZetaGrpcTransportAutoConfiguration();
    TransportProperties transport = new TransportProperties();
    NodeIdentity identity = NodeIdentity.resolve("app-1", 1);
    ObjectProvider<SslBundles> noBundles = provider(null);
    ObjectProvider<ZetaGrpcTransportAutoConfiguration.DiscoveryClientFactory> noFactory = provider(null);

    ZetaAppProperties staticApp = app("order", List.of("127.0.0.1:65001"));
    WorkerDiscovery staticDiscovery = config.zetaWorkerDiscovery(staticApp, transport, noFactory);
    assertThat(staticDiscovery).isInstanceOf(FixedWorkerDiscovery.class);
    assertThat(staticDiscovery.isDynamic()).isFalse();

    TransportProperties customPortTransport = new TransportProperties();
    customPortTransport.setPort(19090);
    WorkerDiscovery bareHostDiscovery = config.zetaWorkerDiscovery(
      app("order", List.of("worker-1")),
      customPortTransport,
      noFactory
    );
    assertThat(bareHostDiscovery.resolve()).containsExactly(new WorkerEndpoint("worker-1", 19090));
    ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher downlink = config.grpcDownlinkDispatcher(
      provider(null),
      provider(null),
      provider(null),
      provider(null)
    );
    ObjectProvider<SubscriptionTracker> noTracker = provider(null);
    try (
      GrpcAppLinks staticLinks = config.grpcAppLinks(
        transport,
        staticApp,
        identity,
        staticDiscovery,
        downlink,
        noTracker,
        noBundles
      )
    ) {
      assertThat(staticLinks).isNotNull();
    }

    ZetaAppProperties dnsApp = app("order", List.of("dns://zeta-worker.demo.svc.cluster.local?port=stream"));
    WorkerDiscovery dnsDiscovery = config.zetaWorkerDiscovery(dnsApp, transport, noFactory);
    assertThat(dnsDiscovery).isInstanceOf(DnsWorkerDiscovery.class);
    assertThat(dnsDiscovery.isDynamic()).isTrue();
    try (
      GrpcAppLinks dnsLinks = config.grpcAppLinks(
        transport,
        dnsApp,
        identity,
        dnsDiscovery,
        downlink,
        noTracker,
        noBundles
      )
    ) {
      assertThat(dnsLinks).isNotNull();
    }

    WorkerDiscovery customDiscovery = () -> List.of(new WorkerEndpoint("127.0.0.1", 65001));
    try (
      GrpcAppLinks customLinks = config.grpcAppLinks(
        transport,
        app("order", List.of()),
        identity,
        customDiscovery,
        downlink,
        noTracker,
        noBundles
      )
    ) {
      assertThat(customLinks).isNotNull();
    }

    ZetaAppProperties discoveryApp = app("order", List.of("discovery://zeta-worker"));
    assertThatThrownBy(() -> config.zetaWorkerDiscovery(discoveryApp, transport, noFactory))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("DiscoveryClient");

    ZetaGrpcTransportAutoConfiguration.DiscoveryClientFactory factory = (uri, port, group) -> customDiscovery;
    assertThat(config.zetaWorkerDiscovery(discoveryApp, transport, provider(factory))).isSameAs(customDiscovery);

    ZetaAppProperties emptyApp = app("order", List.of());
    assertThatThrownBy(() -> config.zetaWorkerDiscovery(emptyApp, transport, noFactory))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("zeta.workers");

    ZetaAppProperties mixedApp = app("order", List.of("127.0.0.1:65001", "dns://zeta-worker"));
    assertThatThrownBy(() -> config.zetaWorkerDiscovery(mixedApp, transport, noFactory))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("Do not mix");

    ZetaAppProperties mixedDiscovery = app("order", List.of("127.0.0.1:65001", "discovery://zeta-worker"));
    assertThatThrownBy(() -> config.zetaWorkerDiscovery(mixedDiscovery, transport, noFactory))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("Do not mix");

    ZetaAppProperties duplicateDns = app("order", List.of("dns://w1", "dns://w2"));
    assertThatThrownBy(() -> config.zetaWorkerDiscovery(duplicateDns, transport, noFactory))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("at most one");

    ZetaAppProperties dnsAndDiscovery = app("order", List.of("dns://w1", "discovery://w2"));
    assertThatThrownBy(() -> config.zetaWorkerDiscovery(dnsAndDiscovery, transport, noFactory))
      .isInstanceOf(IllegalStateException.class)
      .hasMessageContaining("at most one");
  }

  @Test
  void lifecycleAndStreamSinksUseLinks() {
    ZetaGrpcTransportAutoConfiguration config = new ZetaGrpcTransportAutoConfiguration();
    GrpcAppLinks links = mock(GrpcAppLinks.class);
    ZetaGrpcTransportAutoConfiguration.DownlinkDispatcher downlink = config.grpcDownlinkDispatcher(
      provider(null),
      provider(null),
      provider(null),
      provider(null)
    );
    SubscriptionTracker tracker = new SubscriptionTracker(
      SubscriptionMode.AUTO,
      List.of("orders:"),
      KeyRedactor.of(false)
    );
    tracker.resolve(java.util.Set.of(), java.util.Set.of(), java.util.Set.of(), false, false, false, null);

    SmartLifecycle bootstrap = config.grpcLinksBootstrap(links, downlink, provider(tracker));
    assertThat(bootstrap.isRunning()).isFalse();
    assertThat(bootstrap.getPhase()).isEqualTo(SmartLifecycle.DEFAULT_PHASE - 2048);
    bootstrap.start();
    bootstrap.start();
    assertThat(bootstrap.isRunning()).isTrue();
    verify(links, times(1)).start();
    tracker.observeKey("payments:1");
    verify(links).updateSubscription(PrefixSubscription.WILDCARD);
    bootstrap.stop();
    assertThat(bootstrap.isRunning()).isFalse();

    ReportSink reportSink = config.grpcReportSink(links);
    SyncSink syncSink = config.grpcSyncSink(links);
    assertThat(reportSink).isInstanceOf(GrpcReportSink.class);
    assertThat(syncSink).isInstanceOf(GrpcSyncSink.class);
  }

  private static ZetaAppProperties app(String name, List<String> workers) {
    ZetaAppProperties app = new ZetaAppProperties();
    app.setAppName(name);
    app.setWorkers(workers);
    return app;
  }

  private static boolean matches(
    ZetaGrpcTransportAutoConfiguration.TransportActivationCondition condition,
    boolean hasDiscoveryBean,
    String... kv
  ) {
    StandardEnvironment environment = new StandardEnvironment();
    Map<String, Object> properties = new HashMap<>();
    for (int i = 0; i < kv.length; i += 2) {
      properties.put(kv[i], kv[i + 1]);
    }
    environment.getPropertySources().addFirst(new MapPropertySource("test", properties));
    ConfigurableListableBeanFactory beanFactory = mock(ConfigurableListableBeanFactory.class);
    when(beanFactory.getBeanNamesForType(WorkerDiscovery.class, false, false)).thenReturn(
      hasDiscoveryBean ? new String[] { "customDiscovery" } : new String[0]
    );
    ConditionContext context = mock(ConditionContext.class);
    when(context.getEnvironment()).thenReturn(environment);
    when(context.getBeanFactory()).thenReturn(beanFactory);
    return condition.matches(context, mock(AnnotatedTypeMetadata.class));
  }

  @SuppressWarnings("unchecked")
  private static <T> ObjectProvider<T> provider(@Nullable T bean) {
    ObjectProvider<T> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(bean);
    return provider;
  }
}
