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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaCacheCustomizer;
import io.github.hyshmily.zeta.annotation.PlanResolver;
import io.github.hyshmily.zeta.annotation.ZetaCacheAdvisor;
import io.github.hyshmily.zeta.annotation.ZetaCacheInterceptor;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.singleflight.SingleFlight;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.endpoint.ZetaEndpoint;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.HeavyKeeper;
import io.github.hyshmily.zeta.hotkeydetector.heavykeeper.TopK;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.ZetaKeyPolicyConfigurer;
import io.github.hyshmily.zeta.scheduler.BackgroundRefresher;
import io.github.hyshmily.zeta.sharding.ConsistentHashRing;
import io.github.hyshmily.zeta.sharding.HealthView;
import io.github.hyshmily.zeta.sync.local.SyncReceiver;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.sync.worker.WorkerListener;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.transport.SubscriptionTracker;
import io.github.hyshmily.zeta.transport.TransportProperties;
import io.github.hyshmily.zeta.util.NodeIdentity;
import io.github.hyshmily.zeta.util.clock.StampClock;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.aopalliance.intercept.MethodInterceptor;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.condition.ConditionEvaluationReport;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.task.TaskDecorator;

/** Tests for {@link ZetaAutoConfiguration}, optional auto-configuration conditions, binding, and metadata. */
@ZetaContractTest
class ZetaAutoConfigurationTest {

  private static final Class<?>[] ALL_AUTO_CONFIGS = {
    ZetaRuntimeAutoConfiguration.class,
    ZetaClusterAutoConfiguration.class,
    ZetaAutoConfiguration.class,
    ZetaActuatorAutoConfiguration.class,
    ZetaSchedulingAutoConfiguration.class,
    ZetaMicrometerAutoConfiguration.class,
    ZetaAnnotationAutoConfiguration.class,
  };

  private static final String IMPORTS_RESOURCE =
    "META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports";

  private static final String BPP_WARNING = "is not eligible for getting processed by all BeanPostProcessors";

  private final ApplicationContextRunner runner = new ApplicationContextRunner()
    .withPropertyValues("zeta.detector.top-k=200")
    .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class));

  @Test
  void subscriptionTrackerActivatesOnlyWhenAClusterPlaneIsActive() {
    new ApplicationContextRunner()
      .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
      .run(ctx -> assertThat(ctx).doesNotHaveBean(SubscriptionTracker.class));

    new ApplicationContextRunner()
      .withPropertyValues("zeta.workers[0]=worker-1:9090", "zeta.cluster.subscriptions[0]=orders:")
      .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(SubscriptionTracker.class);
        SubscriptionTracker tracker = ctx.getBean(SubscriptionTracker.class);
        assertThat(tracker.current().prefixes()).containsExactly("orders:");
      });
  }

  @Test
  void allBeansAreCreatedByDefaultAndConditionReportMatches() {
    runner.run(ctx -> {
      assertThat(ctx).hasSingleBean(HotKeyDetector.class);
      assertThat(ctx.getBeansOfType(TopK.class)).containsOnlyKeys("zetaTopK");
      assertThat(ctx).hasSingleBean(Cache.class);
      assertThat(ctx).hasSingleBean(SingleFlight.class);
      assertThat(ctx).hasSingleBean(EntryLifecycle.class);
      assertThat(ctx).hasSingleBean(BackgroundRefresher.class);
      assertThat(ctx).hasBean("zetaRefreshExecutor");
      assertThat(ctx).hasBean("zetaLoadExecutor");
      assertThat(ctx).hasBean("zetaSendExecutor");
      assertThat(ctx).hasSingleBean(HotKeyCache.class);
      assertThat(ctx).hasSingleBean(Zeta.class);
      assertThat(ctx).hasBean("zeta");
      assertThat(ctx).doesNotHaveBean("hotKey");
      assertThat(ctx.getBean("zetaPolicyFinalizer")).isInstanceOf(SmartInitializingSingleton.class);

      assertThat(isFullMatch(ctx, ZetaAutoConfiguration.class)).isTrue();
    });
  }

  @Test
  void workerModeSuppressesAllAppSideAutoConfigurationsAndBeans() {
    new ApplicationContextRunner()
      .withPropertyValues(
        "zeta.worker.enabled=true",
        "zeta.cluster.enabled=true",
        "zeta.report.enabled=true",
        "zeta.sync.enabled=true",
        "zeta.decision.enabled=true"
      )
      .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
      .run(ctx -> {
        assertThat(ctx).doesNotHaveBean(NodeIdentity.class);
        assertThat(ctx).doesNotHaveBean(StampClock.class);
        assertThat(ctx).doesNotHaveBean(HealthView.class);
        assertThat(ctx).doesNotHaveBean(HotKeyDetector.class);
        assertThat(ctx).doesNotHaveBean(HotKeyCache.class);
        assertThat(ctx).doesNotHaveBean(Zeta.class);
        assertThat(ctx).doesNotHaveBean(ConsistentHashRing.class);
        assertThat(ctx).doesNotHaveBean(SyncReceiver.class);
        assertThat(ctx).doesNotHaveBean(HeatDirectory.class);
        assertThat(ctx).doesNotHaveBean(WorkerListener.class);
        assertThat(ctx).doesNotHaveBean(ZetaEndpoint.class);
        assertThat(ctx).doesNotHaveBean("zetaCacheMetrics");
        assertThat(ctx).doesNotHaveBean("zetaCustomMetrics");
        assertThat(ctx).doesNotHaveBean(ZetaCacheAdvisor.class);

        for (Class<?> config : List.of(
          ZetaAutoConfiguration.class,
          ZetaActuatorAutoConfiguration.class,
          ZetaSchedulingAutoConfiguration.class,
          ZetaMicrometerAutoConfiguration.class
        )) {
          assertThat(isFullMatch(ctx, config))
            .as("expected %s to be unmatched in worker mode", config.getSimpleName())
            .isFalse();
        }
      });
  }

  @Test
  void optionalAutoConfigurationsBackOffWhenOptionalClassesAreMissing() {
    new ApplicationContextRunner()
      .withClassLoader(new FilteredClassLoader(MeterBinder.class))
      .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(Zeta.class);
        assertThat(ctx).doesNotHaveBean("zetaCacheMetrics");
        assertThat(ctx).doesNotHaveBean("zetaCustomMetrics");
        assertThat(isFullMatch(ctx, ZetaMicrometerAutoConfiguration.class)).isFalse();
      });

    new ApplicationContextRunner()
      .withClassLoader(new FilteredClassLoader(Endpoint.class))
      .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(Zeta.class);
        assertThat(ctx).doesNotHaveBean(ZetaEndpoint.class);
        assertThat(isFullMatch(ctx, ZetaActuatorAutoConfiguration.class)).isFalse();
      });

    new ApplicationContextRunner()
      .withClassLoader(new FilteredClassLoader(MethodInterceptor.class))
      .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
      .run(ctx -> {
        assertThat(ctx).hasSingleBean(Zeta.class);
        assertThat(ctx).doesNotHaveBean(PlanResolver.class);
        assertThat(ctx).doesNotHaveBean(ZetaCacheAdvisor.class);
        assertThat(ctx).doesNotHaveBean(ZetaCacheInterceptor.class);
        assertThat(isFullMatch(ctx, ZetaAnnotationAutoConfiguration.class)).isFalse();
      });
  }

  @Test
  void autoConfigurationImportsContainsEveryExpectedConfiguration() throws IOException, ClassNotFoundException {
    List<String> expected = List.of(ALL_AUTO_CONFIGS).stream().map(Class::getName).toList();
    try (InputStream stream = getClass().getClassLoader().getResourceAsStream(IMPORTS_RESOURCE)) {
      assertThat(stream).isNotNull();
      String content = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
      List<String> listed = content
        .lines()
        .map(String::trim)
        .filter(line -> !line.isEmpty() && !line.startsWith("#"))
        .toList();

      assertThat(listed).containsExactlyInAnyOrderElementsOf(expected);
      for (String className : listed) {
        Class<?> type = Class.forName(className);
        assertThat(type.isAnnotationPresent(AutoConfiguration.class))
          .as("%s must carry @AutoConfiguration", className)
          .isTrue();
      }
    }
  }

  @Test
  void fullAppContextEmitsNoBeanPostProcessorEligibilityWarnings() {
    Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    root.addAppender(appender);
    try {
      new ApplicationContextRunner()
        .withPropertyValues("zeta.app-name=orders", "zeta.cluster.enabled=true")
        .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
        .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
        .run(ctx -> {
          assertThat(ctx).hasNotFailed();
          assertThat(ctx).hasSingleBean(Zeta.class);
          assertThat(ctx).hasSingleBean(ZetaCacheAdvisor.class);
          assertThat(ctx).hasSingleBean(WorkerListener.class);
          assertThat(ctx).hasSingleBean(SyncReceiver.class);
        });

      assertThat(appender.list)
        .extracting(ILoggingEvent::getFormattedMessage)
        .noneMatch(message -> message != null && message.contains(BPP_WARNING));
    } finally {
      root.detachAppender(appender);
      appender.stop();
    }
  }

  @Test
  void propertiesBindDefaultsKebabCaseUpperSnakeCaseAndDurations() {
    Map<String, Object> env = new HashMap<>();
    env.put("ZETA_APP_NAME", "billing");
    env.put("ZETA_DETECTOR_TOP_K", "333");
    env.put("ZETA_CACHE_MAX_SIZE", "4096");
    env.put("ZETA_TRANSPORT_KEEP_ALIVE_TIME", "15s");

    new ApplicationContextRunner()
      .withInitializer(ctx -> {
        var sources = ctx.getEnvironment().getPropertySources();
        var envSource = new SystemEnvironmentPropertySource(
          org.springframework.core.env.StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
          env
        );
        if (
          sources.contains(org.springframework.core.env.StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME)
        ) {
          sources.replace(
            org.springframework.core.env.StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
            envSource
          );
        } else {
          sources.addFirst(envSource);
        }
        org.springframework.boot.context.properties.source.ConfigurationPropertySources.attach(ctx.getEnvironment());
      })
      .withPropertyValues(
        "zeta.warm.prewarm=local",
        "zeta.transport.keep-alive-timeout=250ms",
        "zeta.transport.discovery-refresh=5s",
        "zeta.transport.max-frame-size=4MB"
      )
      .withBean(ZetaKeyPolicyConfigurer.class, () -> registry -> registry.fallbackLoader(key -> "v"))
      .withUserConfiguration(TransportPropertiesConfig.class)
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        assertThat(ctx).hasNotFailed();
        ZetaDetectorProperties detectorProps = ctx.getBean(ZetaDetectorProperties.class);
        ZetaCacheProperties cacheProps = ctx.getBean(ZetaCacheProperties.class);
        ZetaWarmProperties warmProps = ctx.getBean(ZetaWarmProperties.class);
        TransportProperties transport = ctx.getBean(TransportProperties.class);

        assertThat(ctx.getBean(ZetaAppProperties.class).getAppName()).isEqualTo("billing");
        assertThat(detectorProps.getTopK()).isEqualTo(333);
        assertThat(cacheProps.getMaxSize()).isEqualTo(4096);
        assertThat(warmProps.getPrewarm()).isEqualTo(HeatTrigger.LOCAL);
        assertThat(transport.getKeepAliveTime()).isEqualTo(Duration.ofSeconds(15));
        assertThat(transport.getKeepAliveTimeout()).isEqualTo(Duration.ofMillis(250));
        assertThat(transport.getDiscoveryRefresh()).isEqualTo(Duration.ofSeconds(5));
        assertThat(transport.maxFrameBytes()).isEqualTo(4 * 1024 * 1024);
      });
  }

  @Test
  void invalidPropertiesAndDurationsFailFastOnStartup() {
    List<String> invalidProperties = List.of(
      "zeta.cache.hard-ttl=0ms",
      "zeta.executors.core-pool-size=16",
      "zeta.cluster.heartbeat-timeout=0ms",
      "zeta.circuit-breaker.window=5ms",
      "zeta.app-name=bad name!",
      "zeta.transport.keep-alive-time=5s",
      "zeta.transport.keep-alive-timeout=5ms",
      "zeta.transport.discovery-refresh=0ms",
      "zeta.transport.max-frame-size=100B"
    );

    for (String property : invalidProperties) {
      String[] extra = property.equals("zeta.executors.core-pool-size=16")
        ? new String[] { property, "zeta.executors.max-pool-size=8" }
        : new String[] { property };
      new ApplicationContextRunner()
        .withPropertyValues(extra)
        .withBean(ZetaKeyPolicyConfigurer.class, () -> registry -> registry.fallbackLoader(key -> "v"))
        .withUserConfiguration(TransportPropertiesConfig.class)
        .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
        .run(ctx -> assertThat(ctx.getStartupFailure()).as("expected fail-fast for %s", property).isNotNull());
    }
  }

  @Test
  void additionalConfigurationMetadataIsValidJsonAndAlignedWithGeneratedMetadata() throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    JsonNode additional = readJson(mapper, "META-INF/additional-spring-configuration-metadata.json");
    JsonNode generated = readJson(mapper, "META-INF/spring-configuration-metadata.json");

    Map<String, String> generatedTypes = new HashMap<>();
    for (JsonNode prop : generated.withArray("properties")) {
      generatedTypes.put(prop.get("name").asText(), prop.get("type").asText());
    }

    JsonNode props = additional.withArray("properties");
    assertThat(props).isNotEmpty();
    Set<String> seen = new HashSet<>();
    for (JsonNode prop : props) {
      String name = prop.path("name").asText();
      String type = prop.path("type").asText();
      String description = prop.path("description").asText();

      assertThat(name).isNotBlank();
      assertThat(description).isNotBlank();
      assertThat(seen.add(name)).as("duplicate metadata entry %s", name).isTrue();
      if (prop.has("type")) {
        assertThat(type).isNotBlank();
        assertThat(generatedTypes.get(name)).as("generated metadata type for %s", name).isEqualTo(type);
      } else {
        assertThat(generatedTypes.get(name)).as("generated metadata type for %s", name).isNotBlank();
      }
    }
  }

  @Test
  void spiBeansCanBeOverriddenWithoutMocks() {
    HeavyKeeper customTopK = new HeavyKeeper(16, 64, 2, 0.92d, 1, 16, 2, true);
    Cache<String, CacheEntry> customCache = Caffeine.newBuilder().build();
    Executor customExecutor = Runnable::run;
    ZetaFixture fixture = ZetaFixture.create();
    Zeta customZeta = new DefaultZeta(fixture.cache(), null, customExecutor, fixture.policyStore(), null);

    try {
      new ApplicationContextRunner()
        .withAllowBeanDefinitionOverriding(true)
        .withBean("customTopK", TopK.class, () -> customTopK)
        .withBean("zetaCache", Cache.class, () -> customCache)
        .withBean("zetaRefreshExecutor", Executor.class, () -> customExecutor)
        .withBean(Zeta.class, () -> customZeta)
        .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class))
        .run(ctx -> {
          assertThat(ctx.getBean(TopK.class)).isSameAs(customTopK);
          assertThat(ctx.getBean("zetaCache")).isSameAs(customCache);
          assertThat(ctx.getBean("zetaRefreshExecutor")).isSameAs(customExecutor);
          assertThat(ctx.getBean(Zeta.class)).isSameAs(customZeta);
        });
    } finally {
      fixture.close();
    }
  }

  @Test
  void multipleTaskDecoratorsAndCacheCustomizersComposeInOrder() {
    List<String> events = java.util.Collections.synchronizedList(new ArrayList<>());
    CountDownLatch done = new CountDownLatch(1);
    new ApplicationContextRunner()
      .withBean("firstDecorator", TaskDecorator.class, () -> task -> () -> {
        events.add("dec1");
        task.run();
      })
      .withBean("secondDecorator", TaskDecorator.class, () -> task -> () -> {
        events.add("dec2");
        task.run();
      })
      .withUserConfiguration(OrderedCustomizerConfig.class)
      .withBean("orderEvents", List.class, () -> events)
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        Executor load = ctx.getBean("zetaLoadExecutor", Executor.class);
        load.execute(() -> {
          events.add("body");
          done.countDown();
        });
        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(events).containsSubsequence("cust1", "cust2");
        assertThat(events).containsSubsequence("dec2", "dec1", "body");
      });
  }

  @Test
  void poolSizingAndAbortRejectionMatchContract() {
    runner
      .withPropertyValues(
        "spring.threads.virtual.enabled=false",
        "zeta.executors.core-pool-size=4",
        "zeta.executors.max-pool-size=12"
      )
      .run(ctx -> {
        ThreadPoolExecutor refresh = (ThreadPoolExecutor) ctx.getBean("zetaRefreshExecutor");
        ThreadPoolExecutor load = (ThreadPoolExecutor) ctx.getBean("zetaLoadExecutor");
        ThreadPoolExecutor send = (ThreadPoolExecutor) ctx.getBean("zetaSendExecutor");

        assertThat(refresh.getCorePoolSize()).isEqualTo(4);
        assertThat(refresh.getMaximumPoolSize()).isEqualTo(12);
        assertThat(load.getCorePoolSize()).isEqualTo(4);
        assertThat(load.getMaximumPoolSize()).isEqualTo(12);
        assertThat(send.getCorePoolSize()).isEqualTo(ZetaExecutorProperties.SEND_CORE_POOL_SIZE);
        assertThat(send.getMaximumPoolSize()).isEqualTo(ZetaExecutorProperties.SEND_MAX_POOL_SIZE);
        assertAborts(ctx, "zetaRefreshExecutor");
        assertAborts(ctx, "zetaLoadExecutor");
        assertAborts(ctx, "zetaSendExecutor");
      });
  }

  @Test
  void hotLocalCacheRespectsMaxSizeStatsAndPermanentLogicalExpiry() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.detector.top-k=200", "zeta.cache.max-size=500")
      .withConfiguration(AutoConfigurations.of(ZetaRuntimeAutoConfiguration.class, ZetaAutoConfiguration.class))
      .run(ctx -> {
        Cache<String, CacheEntry> cache = ctx.getBean("zetaCache", Cache.class);
        for (int i = 0; i < 600; i++) {
          cache.put("k" + i, plainEntry("v" + i));
        }
        cache.cleanUp();
        assertThat(cache.estimatedSize()).isLessThanOrEqualTo(500);

        cache.put("live", plainEntry("value"));
        assertThat(cache.getIfPresent("live")).isNotNull();
        cache.cleanUp();
        assertThat(cache.stats().hitCount()).isPositive();
        assertThat(cache.getIfPresent("live").value()).isEqualTo("value");
      });
  }

  @Test
  void warmConfigurerFallbackLoaderRegistersAndStandaloneCacheLoaderDoesNot() {
    runner.withUserConfiguration(FallbackLoaderConfiguration.class).run(ctx -> {
      KeyPolicyStore policies = ctx.getBean(KeyPolicyStore.class);
      assertThat(policies.defaultPolicy().hasLoader()).isTrue();
      assertThat(policies.resolve("any:42").loader().load("any:42")).isEqualTo("fallback-any:42");
    });

    runner.withUserConfiguration(StandaloneLoaderConfiguration.class).run(ctx -> {
      KeyPolicyStore policies = ctx.getBean(KeyPolicyStore.class);
      assertThat(policies.defaultPolicy().hasLoader()).isFalse();
      assertThat(policies.resolve("any:42").loader()).isNull();
    });
  }

  @Test
  void heatViewReportsClusterHealthWhenDecisionPlaneIsDisabled() {
    new ApplicationContextRunner()
      .withPropertyValues("zeta.cluster.enabled=true", "zeta.decision.enabled=false")
      .withConfiguration(AutoConfigurations.of(ALL_AUTO_CONFIGS))
      .run(ctx -> {
        assertThat(ctx).hasNotFailed();
        assertThat(ctx).doesNotHaveBean(HeatDirectory.class);
        HealthView healthView = ctx.getBean(HealthView.class);
        HeatView heatView = ctx.getBean(HeatView.class);

        assertThat(heatView.isClusterHealthy()).isFalse();
        assertThat(heatView.aliveWorkers()).isZero();

        healthView.onHeartbeat(new WorkerHeartbeatMessage(1L, "worker-1", 1L));

        assertThat(heatView.isClusterHealthy()).isTrue();
        assertThat(heatView.aliveWorkers()).isEqualTo(1);
        assertThat(heatView.isClusterHot("k")).isFalse();
      });
  }

  private static boolean isFullMatch(AssertableApplicationContext ctx, Class<?> config) {
    return ConditionEvaluationReport.get(ctx.getBeanFactory())
      .getConditionAndOutcomesBySource()
      .get(config.getName())
      .isFullMatch();
  }

  private static void assertAborts(AssertableApplicationContext ctx, String bean) {
    ThreadPoolExecutor pool = (ThreadPoolExecutor) ctx.getBean(bean);
    RejectedExecutionHandler handler = pool.getRejectedExecutionHandler();
    assertThat(handler).isNotInstanceOf(ThreadPoolExecutor.CallerRunsPolicy.class);
    assertThatThrownBy(() -> handler.rejectedExecution(() -> {}, pool)).isInstanceOf(RejectedExecutionException.class);
  }

  private static CacheEntry plainEntry(String value) {
    return CacheEntry.create(value, 0L, Long.MAX_VALUE, Long.MAX_VALUE, 0L, Long.MAX_VALUE);
  }

  private static JsonNode readJson(ObjectMapper mapper, String resource) throws IOException {
    try (InputStream stream = ZetaAutoConfigurationTest.class.getClassLoader().getResourceAsStream(resource)) {
      assertThat(stream).as("missing resource %s", resource).isNotNull();
      return mapper.readTree(stream);
    }
  }

  @Configuration(proxyBeanMethods = false)
  @EnableConfigurationProperties({ TransportProperties.class, ZetaAppProperties.class })
  static class TransportPropertiesConfig {}

  @Configuration(proxyBeanMethods = false)
  static class OrderedCustomizerConfig {

    @Bean
    @Order(1)
    ZetaCacheCustomizer firstCustomizer(List<String> orderEvents) {
      return builder -> orderEvents.add("cust1");
    }

    @Bean
    @Order(2)
    ZetaCacheCustomizer secondCustomizer(List<String> orderEvents) {
      return builder -> orderEvents.add("cust2");
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class FallbackLoaderConfiguration {

    @Bean
    ZetaKeyPolicyConfigurer fallbackConfigurer() {
      return registry -> registry.fallbackLoader(key -> "fallback-" + key);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class StandaloneLoaderConfiguration {

    @Bean
    CacheLoader<Object> standaloneLoader() {
      return key -> "orphan-" + key;
    }
  }
}
