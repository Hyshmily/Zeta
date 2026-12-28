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
package io.github.hyshmily.zeta.it.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.EntryView;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.ZetaCacheCustomizer;
import io.github.hyshmily.zeta.ZetaTestClock;
import io.github.hyshmily.zeta.annotation.ZetaCached;
import io.github.hyshmily.zeta.autoconfigure.ZetaActuatorAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaAnnotationAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaMicrometerAutoConfiguration;
import io.github.hyshmily.zeta.autoconfigure.ZetaRuntimeAutoConfiguration;
import io.github.hyshmily.zeta.endpoint.ZetaEndpoint;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.util.executor.ZetaThreadFactory;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Mono;

/** Verifies Zeta.Async coalescing, async/reactive @ZetaCached, weighted eviction, and ZetaTestClock. */
@ZetaContractTest
class AsyncAndWeightedFacadeE2ETest {

  private static final AutoConfigurations BASE_AUTO = AutoConfigurations.of(
    ZetaRuntimeAutoConfiguration.class,
    ZetaAutoConfiguration.class
  );

  @Configuration(proxyBeanMethods = false)
  static class MetricsConfig {

    @Bean(destroyMethod = "close")
    MeterRegistry meterRegistry() {
      return new SimpleMeterRegistry();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class WeightedConfig {

    @Bean
    ZetaCacheCustomizer weightCustomizer() {
      return builder -> builder.maximumWeight(10L, (key, value) -> ((String) value).length());
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class AsyncServiceConfig {

    @Bean
    AsyncGates asyncGates() {
      return new AsyncGates();
    }

    @Bean
    AsyncReadService asyncReadService(AsyncGates gates) {
      return new AsyncReadService(gates);
    }
  }

  static final class AsyncGates {

    final AtomicInteger futureCalls = new AtomicInteger();
    final AtomicInteger monoCalls = new AtomicInteger();
    volatile CountDownLatch futureStarted = new CountDownLatch(1);
    volatile CountDownLatch futureRelease = new CountDownLatch(0);
    volatile CountDownLatch monoStarted = new CountDownLatch(1);
    volatile CountDownLatch monoRelease = new CountDownLatch(0);
  }

  static class AsyncReadService {

    private final AsyncGates gates;

    AsyncReadService(AsyncGates gates) {
      this.gates = gates;
    }

    @ZetaCached(key = "'cf:' + #id")
    public CompletableFuture<String> loadFuture(String id) {
      gates.futureCalls.incrementAndGet();
      gates.futureStarted.countDown();
      return CompletableFuture.supplyAsync(() -> {
        await(gates.futureRelease);
        return "cf-" + id;
      });
    }

    @ZetaCached(key = "'mono:' + #id")
    public Mono<String> loadMono(String id) {
      return Mono.defer(() -> {
        gates.monoCalls.incrementAndGet();
        gates.monoStarted.countDown();
        return Mono.fromSupplier(() -> {
          await(gates.monoRelease);
          return "mono-" + id;
        });
      });
    }
  }

  @Test
  void asyncGetGetAllAndRefreshCoalesceWithSyncGet() throws Exception {
    try (ZetaTestClock clock = ZetaTestClock.fixed()) {
      new ApplicationContextRunner()
        .withConfiguration(BASE_AUTO)
        .withBean(ZetaCacheCustomizer.class, clock::customizer)
        .withPropertyValues("zeta.cache.ttl-jitter=0.0")
        .run(ctx -> {
          assertThat(ctx).hasNotFailed();
          Zeta zeta = ctx.getBean(Zeta.class);
          ExecutorService pool = Executors.newFixedThreadPool(2, new ZetaThreadFactory("zeta-async-e2e"));
          try {
            AtomicInteger loads = new AtomicInteger();
            CountDownLatch started = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            CompletableFuture<String> source = new CompletableFuture<>();

            CompletionStage<@Nullable String> asyncStage = zeta
              .async()
              .get("coal:1", () -> {
                loads.incrementAndGet();
                started.countDown();
                return source;
              });
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();

            Future<@Nullable String> syncFuture = pool.submit(() ->
              zeta.get("coal:1", () -> {
                loads.incrementAndGet();
                return "sync-should-not-run";
              })
            );
            release.countDown();
            source.complete("loaded-once");

            assertThat(asyncStage.toCompletableFuture().get(5, TimeUnit.SECONDS)).isEqualTo("loaded-once");
            assertThat(syncFuture.get(5, TimeUnit.SECONDS)).isEqualTo("loaded-once");
            assertThat(loads.get()).isEqualTo(1);

            Map<String, String> batch = zeta
              .async()
              .getAll(List.of("b:1", "b:2"), keys -> {
                Map<String, String> loaded = new LinkedHashMap<>();
                for (String key : keys) {
                  loaded.put(key, "v-" + key);
                }
                return CompletableFuture.completedFuture(loaded);
              })
              .toCompletableFuture()
              .get(5, TimeUnit.SECONDS);
            assertThat(batch).containsEntry("b:1", "v-b:1").containsEntry("b:2", "v-b:2");

            zeta.put("r:1", "old", PutPolicy.of(Ttl.of(Duration.ofSeconds(10), Duration.ofSeconds(4))));
            clock.advance(Duration.ofSeconds(1));
            String refreshed = zeta
              .async()
              .refresh("r:1", () -> CompletableFuture.completedFuture("new"))
              .toCompletableFuture()
              .get(5, TimeUnit.SECONDS);
            assertThat(refreshed).isEqualTo("new");
            EntryView view = zeta.peekEntry("r:1");
            assertThat(view).isNotNull();
            assertThat(view.value()).isEqualTo("new");
            assertThat(view.remainingHard()).isEqualTo(Duration.ofSeconds(10));
            assertThat(view.remainingSoft()).isEqualTo(Duration.ofSeconds(4));
          } finally {
            shutdown(pool);
          }
        });
    }
  }

  @Test
  void zetaCachedSupportsCompletableFutureAndColdMonoWithSingleFlightDedup() throws Exception {
    new ApplicationContextRunner()
      .withConfiguration(
        AutoConfigurations.of(
          ZetaRuntimeAutoConfiguration.class,
          ZetaAutoConfiguration.class,
          ZetaAnnotationAutoConfiguration.class
        )
      )
      .withUserConfiguration(AsyncServiceConfig.class)
      .run(ctx -> {
        assertThat(ctx).hasNotFailed();
        AsyncGates gates = ctx.getBean(AsyncGates.class);
        AsyncReadService service = ctx.getBean(AsyncReadService.class);
        ExecutorService pool = Executors.newFixedThreadPool(2, new ZetaThreadFactory("zeta-mono-e2e"));
        try {
          gates.futureStarted = new CountDownLatch(1);
          gates.futureRelease = new CountDownLatch(1);
          CompletableFuture<String> cf1 = service.loadFuture("1");
          assertThat(gates.futureStarted.await(5, TimeUnit.SECONDS)).isTrue();
          CompletableFuture<String> cf2 = service.loadFuture("1");
          gates.futureRelease.countDown();
          assertThat(cf1.get(5, TimeUnit.SECONDS)).isEqualTo("cf-1");
          assertThat(cf2.get(5, TimeUnit.SECONDS)).isEqualTo("cf-1");
          assertThat(gates.futureCalls.get()).isEqualTo(1);
          assertThat(service.loadFuture("1").get(5, TimeUnit.SECONDS)).isEqualTo("cf-1");
          assertThat(gates.futureCalls.get()).isEqualTo(1);

          gates.monoStarted = new CountDownLatch(1);
          gates.monoRelease = new CountDownLatch(1);
          Mono<String> mono1 = service.loadMono("1");
          Mono<String> mono2 = service.loadMono("1");
          assertThat(gates.monoCalls.get()).isZero();

          Future<@Nullable String> sub1 = pool.submit(() -> mono1.block(Duration.ofSeconds(5)));
          assertThat(gates.monoStarted.await(5, TimeUnit.SECONDS)).isTrue();
          Future<@Nullable String> sub2 = pool.submit(() -> mono2.block(Duration.ofSeconds(5)));
          gates.monoRelease.countDown();
          assertThat(sub1.get(5, TimeUnit.SECONDS)).isEqualTo("mono-1");
          assertThat(sub2.get(5, TimeUnit.SECONDS)).isEqualTo("mono-1");
          assertThat(gates.monoCalls.get()).isEqualTo(1);
          assertThat(service.loadMono("1").block(Duration.ofSeconds(5))).isEqualTo("mono-1");
          assertThat(gates.monoCalls.get()).isEqualTo(1);
        } finally {
          shutdown(pool);
        }
      });
  }

  @Test
  void maximumWeightEvictsByWeightAndExposesEndpointAndGauge() {
    new ApplicationContextRunner()
      .withConfiguration(
        AutoConfigurations.of(
          ZetaRuntimeAutoConfiguration.class,
          ZetaAutoConfiguration.class,
          ZetaActuatorAutoConfiguration.class,
          ZetaMicrometerAutoConfiguration.class
        )
      )
      .withUserConfiguration(MetricsConfig.class, WeightedConfig.class)
      .withPropertyValues("management.endpoints.web.exposure.include=zeta")
      .run(ctx -> {
        assertThat(ctx).hasNotFailed();
        Zeta zeta = ctx.getBean(Zeta.class);
        ZetaEndpoint endpoint = ctx.getBean(ZetaEndpoint.class);
        MeterRegistry registry = ctx.getBean(MeterRegistry.class);

        zeta.put("w:1", "12345");
        zeta.put("w:2", "12345");
        zeta.put("w:3", "12345");
        zeta.unsafe().cleanUp();

        assertThat(zeta.unsafe().entries().size()).isLessThanOrEqualTo(2);
        Map<String, Object> summary = endpoint.info(null);
        @SuppressWarnings("unchecked")
        Map<String, Object> local = (Map<String, Object>) summary.get("local");
        long weightedSize = ((Number) local.get("weightedSize")).longValue();
        long maximumWeight = ((Number) local.get("maximumWeight")).longValue();
        assertThat(weightedSize).isGreaterThan(0L).isLessThanOrEqualTo(10L);
        assertThat(maximumWeight).isEqualTo(10L);

        Gauge weightGauge = registry.find("zeta.cache.weight").gauge();
        assertThat(weightGauge).isNotNull();
        assertThat(Math.round(weightGauge.value())).isEqualTo(weightedSize);
      });
  }

  @Test
  void testClockAdvancesBothTimeSourceAndCaffeineTickerAcrossSoftAndHardTtl() {
    try (ZetaTestClock clock = ZetaTestClock.fixed()) {
      new ApplicationContextRunner()
        .withConfiguration(BASE_AUTO)
        .withBean(ZetaCacheCustomizer.class, clock::customizer)
        .withPropertyValues("zeta.cache.ttl-jitter=0.0")
        .run(ctx -> {
          assertThat(ctx).hasNotFailed();
          Zeta zeta = ctx.getBean(Zeta.class);
          zeta.put("ttl:1", "v1", PutPolicy.of(Ttl.of(Duration.ofSeconds(5), Duration.ofSeconds(1))));

          EntryView fresh = zeta.peekEntry("ttl:1");
          assertThat(fresh).isNotNull();
          assertThat(fresh.isFresh()).isTrue();
          assertThat(fresh.isStale()).isFalse();

          clock.advance(Duration.ofSeconds(2));
          EntryView stale = zeta.peekEntry("ttl:1");
          assertThat(stale).isNotNull();
          assertThat(stale.isStale()).isTrue();
          assertThat(stale.isFresh()).isFalse();
          assertThat(zeta.get("ttl:1", () -> "v2", GetPolicy.defaults().returnStale())).isEqualTo("v1");

          clock.advance(Duration.ofSeconds(4));
          zeta.unsafe().cleanUp();
          assertThat(zeta.peekEntry("ttl:1")).isNull();
          assertThat(zeta.unsafe().entries()).doesNotContainKey("ttl:1");
          assertThat(zeta.stats().estimatedSize()).isZero();
        });
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(5, TimeUnit.SECONDS)) {
        throw new IllegalStateException("Timed out waiting for release latch");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static void shutdown(ExecutorService executor) {
    executor.shutdownNow();
    try {
      executor.awaitTermination(2L, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
