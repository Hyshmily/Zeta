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
package io.github.hyshmily.zeta.it.sim;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.hyshmily.zeta.BatchCacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPolicyRegistry;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.junit.ZetaMatrix;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** DST scenarios for proactive batch warming and {@link KeepWarm} renewal loops. */
@ZetaContractTest
@ZetaMatrix
class WarmAndCadenceSimTest {

  @Test
  void prewarmsColdBatchAndRenewsHotResidentsPreservingDeclaredTtl(VirtualClock clock) {
    ZetaCacheProperties cacheProps = new ZetaCacheProperties();
    cacheProps.setTtlJitter(0.0);
    ZetaWarmProperties warmProps = new ZetaWarmProperties();

    AtomicInteger batchCalls = new AtomicInteger();
    AtomicInteger renewals = new AtomicInteger();
    Duration hardTtl = Duration.ofSeconds(4);
    Duration softTtl = Duration.ofSeconds(2);
    ManualScheduledExecutor manualScheduler = new ManualScheduledExecutor();

    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .freezePolicies(false)
        .cacheProperties(p -> p.setTtlJitter(0.0))
        .build()
    ) {
      KeyPolicyRegistry policies = fixture.policyRegistry();
      policies.pattern("prod:*", rule ->
        rule
          .ttl(Ttl.of(hardTtl, softTtl))
          .warm(HeatTrigger.LOCAL)
          .loader(key -> "renewed-" + renewals.incrementAndGet())
      );
      fixture.policyStore().validateAndFreeze();

      EntryLifecycle lifecycle = new EntryLifecycle(fixture.rawCache(), cacheProps);
      BackgroundReloader reloader = new BackgroundReloader(Runnable::run, Runnable::run, 5_000L, null);
      DefaultBackgroundRefresher refresher = new DefaultBackgroundRefresher(fixture.rawCache(), reloader, lifecycle, 4);
      KeepWarm keepWarm = new KeepWarm(
        fixture.rawCache(),
        fixture.cache(),
        fixture.heatView(),
        fixture.policyStore(),
        refresher,
        manualScheduler,
        fixture.stampClock(),
        lifecycle.ttlPolicy(),
        warmProps
      );
      fixture.cache().setWarmScheduler(keepWarm);
      try {
        fixture.zeta().put("prod:resident", "preexisting");
        BatchCacheLoader<String> batchLoader = keys -> {
          batchCalls.incrementAndGet();
          Map<String, String> loaded = new LinkedHashMap<>();
          for (String key : keys) {
            loaded.put(key, "batch-" + key);
          }
          return loaded;
        };

        Map<String, WarmOutcome> outcomes = fixture
          .zeta()
          .warm()
          .prewarmAll(List.of("prod:resident", "prod:cold1", "prod:cold2"), batchLoader)
          .toCompletableFuture()
          .join();
        fixture.drainTasks();

        assertThat(batchCalls).hasValue(1);
        assertThat(outcomes)
          .containsEntry("prod:resident", WarmOutcome.ALREADY_RESIDENT)
          .containsEntry("prod:cold1", WarmOutcome.STORED)
          .containsEntry("prod:cold2", WarmOutcome.STORED);

        fixture.heavyKeeper().addDirect("prod:cold1", 20L);
        assertThat(fixture.heatView().isLocalHot("prod:cold1")).isTrue();
        keepWarm.scheduleIfEligible("prod:cold1", fixture.rawCache().getIfPresent("prod:cold1"), WarmSignal.READ);
        assertThat(keepWarm.isArmed("prod:cold1")).isTrue();

        List<Long> delays = manualScheduler.recordedDelaysMillis();
        long firstDelayMs = delays.get(delays.size() - 1);
        assertThat(firstDelayMs).isBetween(200L, hardTtl.toMillis());
        clock.advance(Duration.ofMillis(firstDelayMs));
        assertThat(manualScheduler.runNext()).isTrue();

        assertThat(renewals).hasValue(1);
        CacheEntry renewed = fixture.rawCache().getIfPresent("prod:cold1");
        assertThat(renewed).isNotNull();
        assertThat(renewed.value()).isEqualTo("renewed-1");
        assertThat(renewed.getHardTtlMs()).isEqualTo(hardTtl.toMillis());
        assertThat(renewed.getSoftTtlMs()).isEqualTo(softTtl.toMillis());
        assertThat(keepWarm.isArmed("prod:cold1")).isTrue();

        keepWarm.cancel("prod:cold1");
        assertThat(keepWarm.isArmed("prod:cold1")).isFalse();
      } finally {
        keepWarm.destroy();
        manualScheduler.shutdownNow();
      }
    }
  }
}
