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
package io.github.hyshmily.zeta.cache;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.DefaultZeta;
import io.github.hyshmily.zeta.Zeta;
import io.github.hyshmily.zeta.heat.DecisionKind;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.policy.GetPolicy;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.InvalidatePolicy;
import io.github.hyshmily.zeta.policy.PutPolicy;
import io.github.hyshmily.zeta.policy.RefreshPolicy;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.sync.worker.WorkerHeartbeatMessage;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.transport.wire.WireCodec;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * End-to-end {@link DefaultZeta} warming failure backfill, degraded-mode verb behavior across
 * unhealthy-cluster and open-breaker states, and high-cardinality key-churn bounds.
 */
@ZetaContractTest
class DefaultZetaWarmAndDegradedTest {

  private static final String KEY = "users:42";

  @Test
  @DisplayName("failed or declined warm renewal preserves the resident and later prewarm backfills once absent")
  void warmRenewalFailurePreservesResidentAndBackfillsWhenAbsent(VirtualClock clock) {
    AtomicBoolean fail = new AtomicBoolean(true);
    AtomicInteger calls = new AtomicInteger();
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .policies(registry ->
          registry.pattern("users:*", rule ->
            rule
              .prewarm(HeatTrigger.LOCAL)
              .keepWarm(HeatTrigger.ANY)
              .loader(
                CacheLoader.admitting(
                  key -> {
                    if (fail.get()) {
                      throw new IllegalStateException("source unavailable");
                    }
                    return "v-" + calls.incrementAndGet();
                  },
                  (key, value) -> !"decline".equals(value)
                )
              )
              .ttl(Ttl.fromMillis(10_000L, 2_000L))
          )
        )
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      zeta.put(KEY, "initial", PutPolicy.of(Ttl.of(Duration.ofSeconds(10), Duration.ofSeconds(2))));

      clock.advanceMono(Duration.ofSeconds(3));
      assertThat(zeta.warm().renew(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.FAILED);
      assertThat(zeta.<String>peek(KEY)).isEqualTo("initial");

      clock.advanceMono(Duration.ofSeconds(8));
      assertThat(zeta.warm().renew(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.ABSENT_OR_EXPIRED);

      fail.set(false);
      assertThat(zeta.warm().prewarm(KEY).toCompletableFuture().join()).isEqualTo(WarmOutcome.STORED);
      assertThat(zeta.<String>peek(KEY)).isEqualTo("v-1");
      assertThat(calls).hasValue(1);
    }
  }

  @Test
  @DisplayName("stale cluster health drops cluster heat authority while local reads, writes, and heat continue")
  void unhealthyClusterPreservesLocalVerbsAndDropsClusterHeat(VirtualClock clock) {
    try (ZetaFixture fixture = ZetaFixture.builder().clock(clock).build()) {
      fixture.ring().rebuild(Set.of("worker-1"));
      fixture.clusterHealth().onHeartbeat(new WorkerHeartbeatMessage(1L, "worker-1", 1L, "test-app"));
      fixture
        .workerListener()
        .onFrame(WireCodec.encodeDecision(KEY, DecisionKind.HOT, 1L, 1L, 1L, "worker-1", "test-app"));
      fixture.drainTasks();
      assertThat(fixture.zeta().detector().isClusterHot(KEY)).isTrue();

      clock.advanceMono(Duration.ofSeconds(15));
      assertThat(fixture.clusterHealth().isClusterHealthy()).isFalse();
      assertThat(fixture.zeta().detector().isClusterHot(KEY)).isFalse();

      Zeta zeta = fixture.zeta();
      assertThat(zeta.get(KEY, () -> "local-val", GetPolicy.defaults())).isEqualTo("local-val");
      zeta.put("users:43", "written", PutPolicy.defaults());
      assertThat(zeta.<String>getIfPresent("users:43")).isEqualTo("written");
      zeta.refresh("users:43", () -> "refreshed", RefreshPolicy.defaults());
      assertThat(zeta.<String>peek("users:43")).isEqualTo("refreshed");
      zeta.invalidate("users:43", InvalidatePolicy.localOnly());
      assertThat(zeta.<String>peek("users:43")).isNull();
    }
  }

  @Test
  @DisplayName("open circuit breaker degrades reads to stale residents and fails cold misses without calling source")
  void openBreakerDegradesReadsGracefully(VirtualClock clock) {
    AtomicInteger calls = new AtomicInteger();
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .circuitBreakerProperties(props -> {
          props.setEnabled(true);
          props.setMinRequests(1L);
          props.setFailThreshold(0.1d);
          props.setOpenDuration(Duration.ofMillis(5_000L));
        })
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      zeta.put("stale", "kept", PutPolicy.of(Ttl.of(Duration.ofSeconds(60), Duration.ofSeconds(1))));
      clock.advanceMono(Duration.ofSeconds(2));

      assertThatThrownBy(() ->
        zeta.get(
          "trip",
          () -> {
            calls.incrementAndGet();
            throw new IllegalStateException("downstream dead");
          },
          GetPolicy.defaults()
        )
      ).isInstanceOf(IllegalStateException.class);
      assertThat(calls).hasValue(1);

      String served = zeta.get(
        "stale",
        () -> {
          calls.incrementAndGet();
          return "never";
        },
        GetPolicy.defaults().revalidate()
      );
      assertThat(served).isEqualTo("kept");
      assertThat(calls).hasValue(1);
      assertThat(zeta.<String>peek("stale")).isEqualTo("kept");
    }
  }

  @Test
  @DisplayName("high-cardinality key churn stays strictly bounded by L1 maxSize and cluster lease cap")
  void highCardinalityChurnStaysBounded() {
    int maxEntries = 64;
    int maxLeases = 32;
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .cacheProperties(props -> props.setMaxSize(maxEntries))
        .build()
    ) {
      fixture.ring().rebuild(Set.of("worker-1"));
      fixture.clusterHealth().onHeartbeat(new WorkerHeartbeatMessage(1L, "worker-1", 1L, "test-app"));
      HeatDirectory bounded = new HeatDirectory(
        maxLeases,
        60_000L,
        Runnable::run,
        fixture.clusterHealth(),
        fixture.ring()
      );
      Zeta zeta = fixture.zeta();

      for (int i = 0; i < 500; i++) {
        String key = "churn:" + i;
        zeta.put(key, "val-" + i, PutPolicy.defaults());
        bounded.grant(new WorkerDecision(key, DecisionStamp.hot(i + 1L, "worker-1", 1L), i + 1L));
      }
      fixture.drainTasks();
      fixture.rawCache().cleanUp();
      bounded.cleanUp();

      assertThat(fixture.rawCache().estimatedSize()).isLessThanOrEqualTo(maxEntries);
      int liveLeases = 0;
      for (int i = 0; i < 500; i++) {
        if (bounded.isClusterHot("churn:" + i)) {
          liveLeases++;
        }
      }
      assertThat(liveLeases).isLessThanOrEqualTo(maxLeases);
    }
  }

  @Test
  @DisplayName("pattern-backed getAll groups batch loaders, preserves caller key order, and aggregates failures")
  void patternBackedGetAllGroupsOrderAndFailures() {
    AtomicInteger batchCalls = new AtomicInteger();
    BatchCacheLoader<String> batchLoader = keys -> {
      batchCalls.incrementAndGet();
      Map<String, String> out = new LinkedHashMap<>();
      for (String key : keys) {
        if ("b:fail".equals(key)) {
          throw new IllegalStateException("batch boom");
        }
        out.put(key, "batch-" + key);
      }
      return out;
    };
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .policies(registry -> {
          registry.pattern("b:*", rule -> rule.batchLoader(batchLoader));
          registry.pattern("s:*", rule -> rule.loader(key -> "single-" + key));
          registry.pattern("f:*", rule ->
            rule.loader(key -> {
              throw new IllegalStateException("single boom");
            })
          );
        })
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      assertThat(zeta.getAll(List.of(), String.class, GetPolicy.defaults())).isEmpty();

      Map<String, String> singleGroup = zeta.getAll(List.of("b:1", "b:2"), String.class, GetPolicy.defaults());
      assertThat(singleGroup).containsEntry("b:1", "batch-b:1").containsEntry("b:2", "batch-b:2");
      assertThat(batchCalls).hasValue(1);

      Map<String, String> mixed = zeta.getAll(List.of("s:1", "b:3", "s:2", "b:4"), String.class, GetPolicy.defaults());
      assertThat(mixed.keySet()).containsExactly("s:1", "b:3", "s:2", "b:4");
      assertThat(batchCalls).hasValue(2);

      assertThat(zeta.getIfPresent("s:1", String.class)).isEqualTo("single-s:1");
      assertThat(zeta.getIfPresent("missing", String.class)).isNull();
      assertThatThrownBy(() -> zeta.getIfPresent("s:1", Integer.class)).isInstanceOf(ClassCastException.class);

      assertThatThrownBy(() -> zeta.getAll(List.of("b:fail", "f:1"), String.class, GetPolicy.defaults()))
        .isInstanceOf(IllegalStateException.class)
        .satisfies(err -> assertThat(err.getSuppressed()).hasSize(1));

      assertThatThrownBy(() -> zeta.get("unregistered:k", String.class, GetPolicy.defaults())).isInstanceOf(
        IllegalStateException.class
      );
      assertThat(zeta.detector().isClusterHealthy()).isFalse();
      assertThat(zeta.detector().aliveWorkers()).isZero();
      assertThat(zeta.detector().isHot("s:1")).isFalse();
      assertThat(zeta.detector().clusterLease("s:1")).isNull();
      assertThat(zeta.detector().localTopKeys(0)).isEmpty();
      assertThatThrownBy(() -> zeta.detector().localTopKeys(-1)).isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test
  @DisplayName("refreshAll handles mixed batch and single loaders and empty collections")
  void refreshAllMixedAndEmpty() {
    AtomicInteger batchCalls = new AtomicInteger();
    BatchCacheLoader<String> batchLoader = keys -> {
      batchCalls.incrementAndGet();
      Map<String, String> out = new LinkedHashMap<>();
      keys.forEach(key -> out.put(key, "refreshed-" + key));
      return out;
    };
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .policies(registry -> {
          registry.pattern("b:*", rule -> rule.batchLoader(batchLoader));
          registry.pattern("s:*", rule -> rule.loader(key -> "single-" + key));
        })
        .build()
    ) {
      Zeta zeta = fixture.zeta();
      zeta.put("b:1", "old-1", PutPolicy.defaults());
      zeta.put("s:1", "old-s1", PutPolicy.defaults());

      zeta.refreshAll(List.of(), RefreshPolicy.defaults());
      zeta.refreshAll(Map.of(), RefreshPolicy.defaults());
      zeta.refreshAll(List.of(), batchLoader, RefreshPolicy.defaults());

      zeta.refreshAll(List.of("b:1", "s:1"), RefreshPolicy.defaults());
      assertThat(zeta.<String>peek("b:1")).isEqualTo("refreshed-b:1");
      assertThat(zeta.<String>peek("s:1")).isEqualTo("single-s:1");
      assertThat(batchCalls).hasValue(1);

      assertThatThrownBy(() -> zeta.refreshAll(List.of("s:1", "unregistered:1"), (RefreshPolicy) null)).isInstanceOf(
        IllegalStateException.class
      );
    }
  }
}
