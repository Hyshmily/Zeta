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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.endpoint.ZetaEndpoint;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.reporting.KeyReporter;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.util.NodeIdentity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Tests for {@link ZetaActuatorAutoConfiguration}. */
@ExtendWith(MockitoExtension.class)
@ZetaContractTest
class ZetaActuatorAutoConfigurationTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner().withConfiguration(
    AutoConfigurations.of(ZetaActuatorAutoConfiguration.class)
  );

  @Test
  void configLoadsUnifiedZetaEndpointWhenEndpointIsOnClasspath() {
    runner
      .withPropertyValues("management.endpoints.web.exposure.include=zeta")
      .run(ctx -> assertThat(ctx).hasSingleBean(ZetaEndpoint.class));
  }

  @Test
  void endpointRespectsDisabledAccess() {
    runner
      .withPropertyValues("management.endpoint.zeta.access=NONE")
      .run(ctx -> assertThat(ctx).doesNotHaveBean(ZetaEndpoint.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void zetaEndpointIsCreatedWithOptionalProvidersPresentOrAbsent() {
    TopK detector = mock(TopK.class);
    Cache<String, CacheEntry> localCache = mock(Cache.class);
    KeyReporter reporter = mock(KeyReporter.class);

    ObjectProvider<TopK> topKProvider = mock(ObjectProvider.class);
    ObjectProvider<Cache<String, CacheEntry>> cacheProvider = mock(ObjectProvider.class);
    ObjectProvider<KeyReporter> reporterProvider = mock(ObjectProvider.class);
    doReturn(detector).when(topKProvider).getIfUnique();
    doReturn(localCache).when(cacheProvider).getIfAvailable();
    doReturn(reporter).when(reporterProvider).getIfAvailable();

    ZetaActuatorAutoConfiguration config = new ZetaActuatorAutoConfiguration();
    ZetaEndpoint full = config.zetaEndpoint(
      topKProvider,
      mock(ObjectProvider.class),
      cacheProvider,
      mock(ObjectProvider.class),
      reporterProvider,
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      NodeIdentity.resolve("test", 1),
      new ZetaAppProperties(),
      new ZetaMonitorProperties()
    );
    assertThat(full).isNotNull();

    ZetaEndpoint minimal = config.zetaEndpoint(
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      mock(ObjectProvider.class),
      NodeIdentity.resolve("test", 1),
      new ZetaAppProperties(),
      new ZetaMonitorProperties()
    );
    assertThat(minimal).isNotNull();
  }

  @Test
  void configuredIdentityWinsOverTheActuatorFallback() {
    new ApplicationContextRunner()
      .withPropertyValues(
        "management.endpoints.web.exposure.include=zeta",
        "zeta.cluster.instance-id=configured-instance",
        "zeta.cluster.node-id=321"
      )
      .withConfiguration(AutoConfigurations.of(ZetaActuatorAutoConfiguration.class, ZetaRuntimeAutoConfiguration.class))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(NodeIdentity.class);
        NodeIdentity identity = ctx.getBean(NodeIdentity.class);
        assertThat(identity.instanceId()).isEqualTo("configured-instance");
        assertThat(identity.nodeId()).isEqualTo(321L);
      });
  }

  @Test
  void zetaEndpointExposesSingleReadOperationUnderStableId() throws Exception {
    assertThat(ZetaEndpoint.class.getAnnotation(Endpoint.class).id()).isEqualTo("zeta");
    assertThat(ZetaEndpoint.class.getMethod("info", String.class).getAnnotation(ReadOperation.class)).isNotNull();
  }
}
