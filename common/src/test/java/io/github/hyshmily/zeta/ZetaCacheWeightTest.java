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
package io.github.hyshmily.zeta;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaActuatorAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaMicrometerAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.endpoint.ZetaEndpoint;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/** Tests weight-based L1 eviction via {@link ZetaCacheBuilder#maximumWeight}, endpoint, and metrics. */
@ZetaContractTest
class ZetaCacheWeightTest {

  @Test
  @SuppressWarnings("unchecked")
  void builderValidatesArgumentsDuplicateCallAndNegativeWeight() {
    Caffeine<String, CacheEntry> caffeine = (Caffeine<String, CacheEntry>) (Caffeine<?, ?>) Caffeine.newBuilder();
    ZetaCacheBuilder builder = new ZetaCacheBuilder(caffeine, new TtlPolicy(new ZetaCacheProperties()));

    assertThatThrownBy(() -> builder.maximumWeight(0L, (k, v) -> 1)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> builder.maximumWeight(10L, null)).isInstanceOf(NullPointerException.class);
    assertThat(builder.isWeighted()).isFalse();

    builder.maximumWeight(10L, (k, v) -> ((String) v).length());
    assertThat(builder.isWeighted()).isTrue();
    assertThatThrownBy(() -> builder.maximumWeight(20L, (k, v) -> 1)).isInstanceOf(IllegalStateException.class);

    Caffeine<String, CacheEntry> negativeCaffeine = (Caffeine<String, CacheEntry>) (Caffeine<
      ?,
      ?
    >) Caffeine.newBuilder();
    new ZetaCacheBuilder(negativeCaffeine, new TtlPolicy(new ZetaCacheProperties())).maximumWeight(10L, (k, v) -> -1);
    Cache<String, CacheEntry> cache = negativeCaffeine.build();
    assertThatThrownBy(() -> cache.put("neg-key", entry("bad")))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("neg-key");
  }

  @Test
  @SuppressWarnings("unchecked")
  void autoConfigurationUsesMaximumWeightWithoutMaxSizeCollisionAndExposesTelemetry() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      new ApplicationContextRunner()
        .withPropertyValues("zeta.cache.max-size=1000", "management.endpoints.web.exposure.include=zeta")
        .withBean(MeterRegistry.class, () -> registry)
        .withBean(
          ZetaCacheCustomizer.class,
          () -> builder -> builder.maximumWeight(10L, (k, v) -> ((String) v).length())
        )
        .withConfiguration(
          AutoConfigurations.of(
            ZetaRuntimeAutoConfiguration.class,
            ZetaAutoConfiguration.class,
            ZetaActuatorAutoConfiguration.class,
            ZetaMicrometerAutoConfiguration.class
          )
        )
        .run(ctx -> {
          assertThat(ctx).hasNotFailed();
          Cache<String, CacheEntry> cache = ctx.getBean("zetaCache", Cache.class);
          cache.put("a", entry("123456"));
          cache.put("b", entry("123456"));
          cache.cleanUp();

          assertThat(cache.estimatedSize()).isEqualTo(1L);
          long weight = cache.policy().eviction().orElseThrow().weightedSize().orElseThrow();
          assertThat(weight).isEqualTo(6L);

          ZetaEndpoint endpoint = ctx.getBean(ZetaEndpoint.class);
          Map<String, Object> local = (Map<String, Object>) endpoint.info(null).get("local");
          assertThat(local).containsEntry("weightedSize", 6L).containsEntry("maximumWeight", 10L);

          assertThat(registry.find("zeta.cache.weight").gauge()).isNotNull();
          assertThat(registry.find("zeta.cache.weight").gauge().value()).isEqualTo(6.0d);
        });
    } finally {
      registry.close();
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  void unweightedCacheOmitsWeightFieldsAndWeightGauge() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    try {
      new ApplicationContextRunner()
        .withPropertyValues("management.endpoints.web.exposure.include=zeta")
        .withBean(MeterRegistry.class, () -> registry)
        .withConfiguration(
          AutoConfigurations.of(
            ZetaRuntimeAutoConfiguration.class,
            ZetaAutoConfiguration.class,
            ZetaActuatorAutoConfiguration.class,
            ZetaMicrometerAutoConfiguration.class
          )
        )
        .run(ctx -> {
          assertThat(ctx).hasNotFailed();
          ZetaEndpoint endpoint = ctx.getBean(ZetaEndpoint.class);
          Map<String, Object> local = (Map<String, Object>) endpoint.info(null).get("local");
          assertThat(local).doesNotContainKeys("weightedSize", "maximumWeight");
          assertThat(registry.find("zeta.cache.weight").gauge()).isNull();
        });
    } finally {
      registry.close();
    }
  }

  private static CacheEntry entry(String value) {
    return CacheEntry.create(value, 1L, 60_000L, Long.MAX_VALUE, 0L, Long.MAX_VALUE);
  }
}
