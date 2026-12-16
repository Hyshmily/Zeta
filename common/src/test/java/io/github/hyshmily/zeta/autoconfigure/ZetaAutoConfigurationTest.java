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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.CacheLoader;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.cache.cachesupport.raw.EntryDraft;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.ZetaWarmConfigurer;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Tests for {@link ZetaAutoConfiguration}.
 */
@ExtendWith(MockitoExtension.class)
class ZetaAutoConfigurationTest {

  private final ApplicationContextRunner runner = new ApplicationContextRunner()
    .withPropertyValues("zeta.local.topK=200")
    .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class));

  /**
   * Verifies that all default beans (TopK, Cache, SingleFlight, EntryLifecycle, Executor, HotKeyCache, HotKey) are created.
   */
  @Test
  void allBeansAreCreatedByDefault() {
    runner.run(ctx -> {
      assertThat(ctx).hasSingleBean(HotKeyDetector.class);
      assertThat(ctx.getBean("hotKeyDetector")).isInstanceOf(HotKeyDetector.class);
      // Exactly one TopK bean: the sketch. A second TopK bean (for example a
      // detector) makes every List<TopK> injection decay the same sketch twice.
      assertThat(ctx.getBeansOfType(TopK.class)).containsOnlyKeys("heavyKeeper");
      assertThat(ctx).hasSingleBean(Cache.class);
      assertThat(ctx).hasSingleBean(SingleFlight.class);
      assertThat(ctx).hasSingleBean(EntryLifecycle.class);
      assertThat(ctx).hasSingleBean(BackgroundRefresher.class);
      assertThat(ctx).hasBean("hotKeyExecutor");
      assertThat(ctx.getBean("hotKeyExecutor")).isInstanceOf(Executor.class);
      assertThat(ctx).hasSingleBean(HotKeyCache.class);
      assertThat(ctx).hasSingleBean(Zeta.class);
      assertThat(ctx).hasBean("zeta");
      assertThat(ctx).doesNotHaveBean("hotKey");
      assertThat(ctx).hasBean("warmRegistryFinalizer");
      assertThat(ctx.getBean("warmRegistryFinalizer")).isInstanceOf(SmartInitializingSingleton.class);
    });
  }

  /**
   * Verifies that the auto-configuration is skipped when the worker-only mode is enabled.
   */
  @Test
  void configIsSkippedWhenWorkerEnabled() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.worker.enabled=true")
      .withConfiguration(AutoConfigurations.of(ZetaAutoConfiguration.class))
      .run(ctx -> {
        assertThat(ctx).doesNotHaveBean(HotKeyDetector.class);
        assertThat(ctx).doesNotHaveBean(HotKeyCache.class);
        assertThat(ctx).doesNotHaveBean(Zeta.class);
      });
  }

  /**
   * Verifies that a custom hotKeyDetector bean overrides the default one.
   */
  @Test
  void hotKeyDetectorCanBeOverridden() {
    new ApplicationContextRunner()
      .withBean("hotKeyDetector", HotKeyDetector.class, () -> mock(HotKeyDetector.class))
      .withPropertyValues("zeta.local.topK=200")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(HotKeyDetector.class);
        assertThat(ctx.getBean("hotKeyDetector")).isSameAs(ctx.getBean(HotKeyDetector.class));
      });
  }

  /**
   * Verifies that a custom local cache bean overrides the default one.
   */
  @Test
  void hotLocalCacheCanBeOverridden() {
    new ApplicationContextRunner()
      .withAllowBeanDefinitionOverriding(true)
      .withBean("hotLocalCache", Cache.class, () -> mock(Cache.class))
      .withPropertyValues("zeta.local.topK=200")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> assertThat(ctx).hasSingleBean(Cache.class));
  }

  /**
   * Verifies that a custom SingleFlight bean overrides the default one.
   */
  @Test
  void singleFlightCanBeOverridden() {
    new ApplicationContextRunner()
      .withBean(SingleFlight.class, () -> mock(SingleFlight.class))
      .withPropertyValues("zeta.local.topK=200")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> assertThat(ctx).hasSingleBean(SingleFlight.class));
  }

  /**
   * Verifies that a custom EntryLifecycle bean overrides the default one.
   */
  @Test
  void entryLifecycleCanBeOverridden() {
    new ApplicationContextRunner()
      .withBean(EntryLifecycle.class, () -> mock(EntryLifecycle.class))
      .withPropertyValues("zeta.local.topK=200")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> assertThat(ctx).hasSingleBean(EntryLifecycle.class));
  }

  /**
   * Verifies that a custom Executor bean (named hotKeyExecutor) overrides the default one.
   */
  @Test
  void hotKeyExecutorCanBeOverridden() {
    new ApplicationContextRunner()
      .withBean("hotKeyExecutor", Executor.class, () -> mock(Executor.class))
      .withPropertyValues("zeta.local.topK=200")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        assertThat(ctx).hasBean("hotKeyExecutor");
        assertThat(ctx.getBean("hotKeyExecutor")).isInstanceOf(Executor.class);
      });
  }

  @Test
  void callerRunsIsHonoredOnTheHotKeyPoolOnly() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.local.topK=200", "zeta.local.executor-rejection=CALLER_RUNS")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        assertThat(rejectionHandler(ctx, "hotKeyExecutor")).isInstanceOf(ThreadPoolExecutor.CallerRunsPolicy.class);
        assertAborts(ctx, "interruptibleLoadExecutor");
        assertAborts(ctx, "zetaSendExecutor");
      });
  }

  @Test
  void loadAndSendPoolsCanBeSizedIndependently() {
    runner
      .withPropertyValues(
        "zeta.local.executor-core-pool-size=4",
        "zeta.local.executor-max-pool-size=12",
        "zeta.local.load-executor-core-pool-size=2",
        "zeta.local.load-executor-max-pool-size=6",
        "zeta.local.send-executor-core-pool-size=1",
        "zeta.local.send-executor-max-pool-size=3"
      )
      .run(ctx -> {
        ThreadPoolExecutor load = (ThreadPoolExecutor) ctx.getBean("interruptibleLoadExecutor");
        ThreadPoolExecutor send = (ThreadPoolExecutor) ctx.getBean("zetaSendExecutor");

        assertThat(load.getCorePoolSize()).isEqualTo(2);
        assertThat(load.getMaximumPoolSize()).isEqualTo(6);
        assertThat(send.getCorePoolSize()).isEqualTo(1);
        assertThat(send.getMaximumPoolSize()).isEqualTo(3);
      });
  }

  @Test
  void abortIsTheDefaultOnEveryPool() {
    runner.run(ctx -> {
      assertAborts(ctx, "hotKeyExecutor");
      assertAborts(ctx, "interruptibleLoadExecutor");
      assertAborts(ctx, "zetaSendExecutor");
    });
  }

  private static RejectedExecutionHandler rejectionHandler(AssertableApplicationContext ctx, String bean) {
    return ((ThreadPoolExecutor) ctx.getBean(bean)).getRejectedExecutionHandler();
  }

  private static void assertAborts(AssertableApplicationContext ctx, String bean) {
    RejectedExecutionHandler handler = rejectionHandler(ctx, bean);
    assertThat(handler).isNotInstanceOf(ThreadPoolExecutor.CallerRunsPolicy.class);
    ThreadPoolExecutor executor = mock(ThreadPoolExecutor.class);
    when(executor.getQueue()).thenReturn(new LinkedBlockingQueue<>());
    assertThatThrownBy(() -> handler.rejectedExecution(() -> {}, executor)).isInstanceOf(
      RejectedExecutionException.class
    );
  }

  /**
   * Verifies that the HotKey facade bean is created when a HotKeyCache exists.
   */
  @Test
  void hotKeyFallbackIsCreatedWhenHotKeyCacheExists() {
    runner.run(ctx -> {
      assertThat(ctx).hasSingleBean(HotKeyCache.class);
      assertThat(ctx).hasSingleBean(Zeta.class);
      assertThat(ctx).hasBean("zeta");
      assertThat(ctx).doesNotHaveBean("hotKey");
      assertThat(ctx).hasBean("warmRegistryFinalizer");
      assertThat(ctx.getBean("warmRegistryFinalizer")).isInstanceOf(SmartInitializingSingleton.class);
    });
  }

  /**
   * Verifies that a custom HotKey bean prevents the fallback from being created.
   */
  @Test
  void hotKeyFallbackRespectsConditionalOnMissingBean() {
    new ApplicationContextRunner()
      .withBean(Zeta.class, () -> mock(Zeta.class))
      .withPropertyValues("zeta.local.topK=200")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> assertThat(ctx).hasSingleBean(Zeta.class));
  }

  /**
   * Verifies that the hotLocalCache respects the cache.max-size property.
   */
  @Test
  void hotLocalCache_shouldRespectMaxSizeProperty() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.local.topK=200", "zeta.local.cache.max-size=500")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(Cache.class);
        Cache<String, CacheEntry> cache = ctx.getBean(Cache.class);
        // Put more than 500 entries, then cleanUp to force eviction
        for (int i = 0; i < 600; i++) {
          cache.put("k" + i, plainEntry("v" + i));
        }
        cache.cleanUp();
        assertThat(cache.estimatedSize()).isLessThanOrEqualTo(500);
      });
  }

  /**
   * Verifies that the default L1 cache enables Caffeine stats recording, so hit/miss/eviction
   * counters are populated (prerequisite for {@code Zeta#stats()} and the {@code cache.*} Micrometer
   * metrics).
   */
  @Test
  void hotLocalCache_shouldEnableStatsRecording() {
    runner.run(ctx -> {
      assertThat(ctx).hasSingleBean(Cache.class);
      Cache<String, CacheEntry> cache = ctx.getBean(Cache.class);
      cache.put("k", plainEntry("v"));
      cache.getIfPresent("k");
      assertThat(cache.stats().hitCount()).isPositive();
    });
  }

  /**
   * Verifies that the L1 cache bean is bounded by the configured max size and
   * keeps live entries across a cleanup pass.
   */
  @Test
  void hotLocalCache_shouldKeepEntryWithinMaxSize() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.local.topK=200", "zeta.local.cache.max-size=10")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(Cache.class);
        Cache<String, CacheEntry> cache = ctx.getBean(Cache.class);
        // Capacity is entry-count based (maximumSize).
        cache.put("test", plainEntry("value"));
        cache.cleanUp();
        assertThat(cache.estimatedSize()).isOne();
      });
  }

  /**
   * Verifies that a CacheEntry with Long.MAX_VALUE hardExpireAtMs stays in cache
   * (pure logical expiry — Caffeine never evicts by time).
   */
  @Test
  void localCache_shouldKeepEntryWithMaxValueHardExpire() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.local.topK=200")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        Cache<String, CacheEntry> cache = ctx.getBean(Cache.class);
        CacheEntry entry = EntryDraft.blank(null)
          .value("logical-expiry-value")
          .version(1)
          .hardExpiryAt(Long.MAX_VALUE)
          .build();
        cache.put("logical", entry);
        cache.cleanUp();
        assertThat(cache.getIfPresent("logical")).isNotNull();
      });
  }

  /**
   * Verifies that a plain NORMAL entry is accepted with logical expiry; the
   * table holds {@link CacheEntry} values only.
   */
  @Test
  void localCache_shouldAcceptNormalEntry() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.local.topK=200")
      .withConfiguration(AutoConfigurations.of(ZetaFacadeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        Cache<String, CacheEntry> cache = ctx.getBean(Cache.class);
        cache.put("plain", plainEntry("plain-string-value"));
        cache.cleanUp();
        assertThat(cache.getIfPresent("plain").getValue()).isEqualTo("plain-string-value");
      });
  }

  /** Minimal NORMAL entry with pure logical expiry (never time-evicted). */
  private static CacheEntry plainEntry(String value) {
    return EntryDraft.blank(null).value(value).version(0).hardExpiryAt(Long.MAX_VALUE).build();
  }

  @Test
  void warmConfigurerFallbackLoader_isRegisteredInPolicyRegistry() {
    runner
      .withUserConfiguration(FallbackLoaderConfiguration.class)
      .run(ctx -> {
        KeyPolicyRegistry policies = ctx.getBean(KeyPolicyRegistry.class);
        assertThat(policies.defaultPolicy().hasLoader()).isTrue();
        assertThat(policies.resolve("any:42").loader()).isNotNull();
        assertThat(policies.resolve("any:42").loader().load("any:42")).isEqualTo("fallback-any:42");
      });
  }

  @Test
  void standaloneCacheLoaderBean_isNotPickedUpAsFallbackLoader() {
    runner
      .withUserConfiguration(StandaloneLoaderConfiguration.class)
      .run(ctx -> {
        KeyPolicyRegistry policies = ctx.getBean(KeyPolicyRegistry.class);
        assertThat(policies.defaultPolicy().hasLoader()).isFalse();
        assertThat(policies.resolve("any:42").loader()).isNull();
      });
  }

  @Configuration(proxyBeanMethods = false)
  static class FallbackLoaderConfiguration {

    @Bean
    ZetaWarmConfigurer fallbackConfigurer() {
      return registry -> registry.fallbackLoader(key -> "fallback-" + key);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class StandaloneLoaderConfiguration {

    @Bean
    CacheLoader<String, Object> standaloneLoader() {
      return key -> "orphan-" + key;
    }
  }
}
