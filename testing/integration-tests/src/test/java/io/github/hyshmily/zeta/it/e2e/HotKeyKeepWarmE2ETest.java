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

import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.it.testkit.E2EApp;
import io.github.hyshmily.zeta.it.testkit.E2EWorker;
import io.github.hyshmily.zeta.it.testkit.ZetaE2ECluster;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.testkit.junit.ZetaIntegrationTest;
import io.github.hyshmily.zeta.testkit.sync.Await;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** End-to-end hot-key detection, cluster heat lease grant, KeepWarm renewal, and local fallback. */
@ZetaIntegrationTest
class HotKeyKeepWarmE2ETest {

  private static final Duration HARD_TTL = Duration.ofMillis(3_500);
  private static final Duration AWAIT_TIMEOUT = Duration.ofSeconds(10);

  @Test
  void promotesOverGrpcRenewsBeforeExpiryAndPreservesDeclaredTtl() {
    AtomicInteger loads = new AtomicInteger();
    try (
      ZetaE2ECluster cluster = ZetaE2ECluster.builder()
        .workers(1)
        .apps(1)
        .customizeApp((idx, spec) ->
          spec
            .properties(props -> props.setTtlJitter(0.0))
            .policies(warm ->
              warm.pattern("hot:*", rule ->
                rule
                  .ttl(Ttl.of(HARD_TTL))
                  .keepWarm(HeatTrigger.CLUSTER)
                  .loader(key -> "v" + loads.incrementAndGet())
              )
            )
        )
        .start()
    ) {
      cluster.awaitConnected();
      cluster.awaitAllHealthy();
      E2EApp app = cluster.app(0);
      E2EWorker worker = cluster.worker(0);

      String initial = app.zeta().get("hot:item", key -> "v" + loads.incrementAndGet());
      assertThat(initial).isEqualTo("v1");
      app.zeta().tag("hot:item", 12L);

      Await.until(() -> worker.registry().isHot("hot:item"), AWAIT_TIMEOUT);
      Await.until(() -> app.zeta().detector().isClusterHot("hot:item"), AWAIT_TIMEOUT);
      Await.until(() -> app.zeta().warm().isKeepWarmArmed("hot:item"), AWAIT_TIMEOUT);

      // Refresh read evidence after arming so the local-read gate observes a read inside the active cycle.
      AtomicReference<CacheEntry> renewedRef = new AtomicReference<>();
      AtomicInteger observedLoad = new AtomicInteger();
      Await.until(
        () -> {
          app.zeta().getIfPresent("hot:item");
          int count = loads.get();
          CacheEntry entry = app.rawCache().getIfPresent("hot:item");
          if (count >= 2 && entry != null && ("v" + count).equals(entry.value())) {
            observedLoad.set(count);
            renewedRef.set(entry);
            return true;
          }
          return false;
        },
        AWAIT_TIMEOUT
      );

      CacheEntry renewed = renewedRef.get();
      assertThat(renewed).isNotNull();
      assertThat(renewed.getHardTtlMs()).isEqualTo(HARD_TTL.toMillis());
      assertThat(renewed.value()).isEqualTo("v" + observedLoad.get());
      assertThat(observedLoad.get()).isGreaterThanOrEqualTo(2);
      assertThat(app.zeta().detector().clusterLease("hot:item")).isNotNull();
    }
  }

  @Test
  void fallsBackToLocalTopKKeepWarmWhenWorkerHealthFails() {
    AtomicInteger loads = new AtomicInteger();
    try (
      ZetaE2ECluster cluster = ZetaE2ECluster.builder()
        .workers(1)
        .apps(1)
        .customizeApp((idx, spec) ->
          spec
            .heartbeatTimeoutMs(250L)
            .properties(props -> props.setTtlJitter(0.0))
            .policies(warm ->
              warm.pattern("fallback:*", rule ->
                rule
                  .ttl(Ttl.of(HARD_TTL))
                  .keepWarm(HeatTrigger.ANY)
                  .loader(key -> "v" + loads.incrementAndGet())
              )
            )
        )
        .start()
    ) {
      cluster.awaitConnected();
      cluster.awaitAllHealthy();
      E2EApp app = cluster.app(0);
      E2EWorker worker = cluster.worker(0);

      assertThat(app.zeta().<String>get("fallback:k1", key -> "v" + loads.incrementAndGet())).isEqualTo("v1");
      app.zeta().tag("fallback:k1", 12L);

      Await.until(() -> app.zeta().detector().isClusterHot("fallback:k1"), AWAIT_TIMEOUT);
      Await.until(() -> app.zeta().detector().isLocalHot("fallback:k1"), AWAIT_TIMEOUT);

      worker.close();
      Await.until(() -> !app.clusterHealth().isClusterHealthy(), AWAIT_TIMEOUT);
      assertThat(app.zeta().detector().isClusterHot("fallback:k1")).isFalse();
      assertThat(app.zeta().detector().isLocalHot("fallback:k1")).isTrue();

      AtomicReference<CacheEntry> renewedRef = new AtomicReference<>();
      AtomicInteger observedLoad = new AtomicInteger();
      Await.until(
        () -> {
          int count = loads.get();
          CacheEntry entry = app.rawCache().getIfPresent("fallback:k1");
          if (count >= 2 && entry != null && ("v" + count).equals(entry.value())) {
            observedLoad.set(count);
            renewedRef.set(entry);
            return true;
          }
          return false;
        },
        AWAIT_TIMEOUT
      );
      CacheEntry renewed = renewedRef.get();
      assertThat(renewed).isNotNull();
      assertThat(renewed.getHardTtlMs()).isEqualTo(HARD_TTL.toMillis());
      assertThat(renewed.value()).isEqualTo("v" + observedLoad.get());
    }
  }
}
