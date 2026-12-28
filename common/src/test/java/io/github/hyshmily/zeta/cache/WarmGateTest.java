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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.hyshmily.zeta.CacheLoader;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.heat.WarmGate;
import io.github.hyshmily.zeta.heat.WarmOutcome;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.RaceGate;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Contracts for {@link WarmGate}: cheapest-first admission gate order across all four overloads,
 * {@link WarmOutcome} classification/immutability, and rejection mapping through real
 * {@link HotKeyCache} concurrency permits and circuit-breaker cooldown windows.
 */
@ZetaContractTest
class WarmGateTest {

  private static final KeyPattern USERS = KeyPattern.parse("users:*");
  private static final String KEY = "users:42";

  @Test
  @DisplayName("pattern prewarm enforces DISABLED -> NO_LOADER -> OFF trigger -> ALREADY_RESIDENT -> trigger vote")
  void patternPrewarmGateOrder() {
    ZetaCacheProperties props = new ZetaCacheProperties();
    ZetaWarmProperties warm = new ZetaWarmProperties();
    warm.setEnabled(false);
    KeyPolicyStore policies = new KeyPolicyStore(props, warm);
    HotKeyCache cache = mock(HotKeyCache.class);
    HeatView heatView = mock(HeatView.class);

    assertThat(WarmGate.prewarm(KEY, policies, cache, heatView).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.DISABLED
    );
    verifyNoInteractions(cache, heatView);

    warm.setEnabled(true);
    policies.registerProgrammaticPattern(USERS, HeatTrigger.OFF, null, null, null, null);
    assertThat(WarmGate.prewarm(KEY, policies, cache, heatView).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.NO_LOADER
    );
    verifyNoInteractions(cache, heatView);

    KeyPolicyStore offPolicies = new KeyPolicyStore(props, warm);
    offPolicies.registerProgrammaticPattern(
      USERS,
      HeatTrigger.OFF,
      null,
      k -> "v",
      null,
      new TtlDeclaration(20_000L, -1L)
    );
    assertThat(WarmGate.prewarm(KEY, offPolicies, cache, heatView).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.TRIGGER_REJECTED
    );
    verify(cache, never()).hasLiveEntry(anyString());
    verify(heatView, never()).matches(any(), anyString());

    when(cache.warmAsync(eq(KEY), any(), eq(20_000L), eq(0L))).thenReturn(WarmOutcome.STORED.stage());
    assertThat(WarmGate.prewarm(KEY, offPolicies, cache, null).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.STORED
    );

    KeyPolicyStore localPolicies = new KeyPolicyStore(props, warm);
    localPolicies.registerProgrammaticPattern(
      USERS,
      HeatTrigger.LOCAL,
      null,
      k -> "v",
      null,
      new TtlDeclaration(20_000L, -1L)
    );
    when(cache.hasLiveEntry(KEY)).thenReturn(true);
    assertThat(WarmGate.prewarm(KEY, localPolicies, cache, heatView).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.ALREADY_RESIDENT
    );
    verify(heatView, never()).matches(any(), anyString());

    when(cache.hasLiveEntry(KEY)).thenReturn(false);
    when(heatView.matches(HeatTrigger.LOCAL, KEY)).thenReturn(false);
    assertThat(WarmGate.prewarm(KEY, localPolicies, cache, heatView).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.TRIGGER_REJECTED
    );

    when(heatView.matches(HeatTrigger.LOCAL, KEY)).thenReturn(true);
    assertThat(WarmGate.prewarm(KEY, localPolicies, cache, heatView).toCompletableFuture().join()).isEqualTo(
      WarmOutcome.STORED
    );
  }

  @Test
  @DisplayName("caller-loader prewarm and renew overloads enforce switch, loader, residency, and TTL resolution")
  void callerLoaderAndRenewOverloads(VirtualClock clock) {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .policies(registry ->
          registry.pattern("users:*", rule ->
            rule.ttl(Ttl.of(Duration.ofMillis(15_000L), Duration.ofMillis(3_000L))).disableWarm()
          )
        )
        .build()
    ) {
      KeyPolicyStore policies = fixture.policyStore();
      HotKeyCache cache = fixture.cache();

      assertThat(WarmGate.renew(KEY, policies, cache).toCompletableFuture().join()).isEqualTo(WarmOutcome.NO_LOADER);
      assertThat(
        WarmGate.renew(KEY, k -> "v", policies, cache)
          .toCompletableFuture()
          .join()
      ).isEqualTo(WarmOutcome.ABSENT_OR_EXPIRED);

      assertThat(
        WarmGate.prewarm(KEY, k -> "warmed", policies, cache)
          .toCompletableFuture()
          .join()
      ).isEqualTo(WarmOutcome.STORED);
      assertThat(fixture.rawCache().getIfPresent(KEY).getHardTtlMs()).isEqualTo(15_000L);
      assertThat(fixture.rawCache().getIfPresent(KEY).getSoftTtlMs()).isEqualTo(3_000L);
      assertThat(
        WarmGate.prewarm(KEY, k -> "ignored", policies, cache)
          .toCompletableFuture()
          .join()
      ).isEqualTo(WarmOutcome.ALREADY_RESIDENT);

      clock.advanceMono(Duration.ofSeconds(4));
      assertThat(
        WarmGate.renew(KEY, k -> "renewed", policies, cache)
          .toCompletableFuture()
          .join()
      ).isEqualTo(WarmOutcome.STORED);
      assertThat(cache.<String>peek(KEY)).isEqualTo("renewed");

      clock.advanceMono(Duration.ofSeconds(20));
      assertThat(
        WarmGate.renew(KEY, k -> "late", policies, cache)
          .toCompletableFuture()
          .join()
      ).isEqualTo(WarmOutcome.ABSENT_OR_EXPIRED);
    }
  }

  @Test
  @DisplayName("WarmGate maps refresher saturation to SATURATED and loader outcomes to their exact constants")
  void saturationAndLoaderOutcomeMapping() throws Exception {
    ExecutorService pool = Executors.newCachedThreadPool();
    try (
      RaceGate gate = new RaceGate();
      ZetaFixture fixture = ZetaFixture.builder()
        .executor(pool)
        .loadProperties(props -> props.setRefreshConcurrency(1))
        .build()
    ) {
      KeyPolicyStore policies = fixture.policyStore();
      HotKeyCache cache = fixture.cache();

      CompletableFuture<WarmOutcome> first = WarmGate.prewarm(
        "users:1",
        k -> {
          gate.arriveAndWait("permit-held");
          return "v1";
        },
        policies,
        cache
      ).toCompletableFuture();
      gate.awaitArrivals("permit-held", 1);

      assertThat(
        WarmGate.prewarm("users:2", k -> "v2", policies, cache)
          .toCompletableFuture()
          .join()
      ).isEqualTo(WarmOutcome.SATURATED);

      gate.release("permit-held");
      assertThat(first.get(5, TimeUnit.SECONDS)).isEqualTo(WarmOutcome.STORED);

      assertThat(
        WarmGate.prewarm("users:empty", k -> null, policies, cache)
          .toCompletableFuture()
          .get(5, TimeUnit.SECONDS)
      ).isEqualTo(WarmOutcome.EMPTY);

      CacheLoader<String> declining = CacheLoader.admitting(k -> "nope", (k, v) -> false);
      assertThat(
        WarmGate.prewarm("users:declined", declining, policies, cache).toCompletableFuture().get(5, TimeUnit.SECONDS)
      ).isEqualTo(WarmOutcome.DECLINED);

      CacheLoader<String> failing = k -> {
        throw new IllegalStateException("source down");
      };
      assertThat(
        WarmGate.prewarm("users:failed", failing, policies, cache).toCompletableFuture().get(5, TimeUnit.SECONDS)
      ).isEqualTo(WarmOutcome.FAILED);
    } finally {
      pool.shutdownNow();
      pool.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  @DisplayName("breaker open maps to BREAKER_OPEN and recovers after the cooldown window advances on VirtualClock")
  void breakerOpenAndCooldownRecovery(VirtualClock clock) {
    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .circuitBreakerProperties(props -> {
          props.setEnabled(true);
          props.setMinRequests(1L);
          props.setFailThreshold(0.1d);
          props.setOpenDuration(Duration.ofMillis(5_000L));
        })
        .build()
    ) {
      KeyPolicyStore policies = fixture.policyStore();
      HotKeyCache cache = fixture.cache();
      AtomicInteger calls = new AtomicInteger();

      WarmOutcome tripped = WarmGate.prewarm(
        KEY,
        k -> {
          calls.incrementAndGet();
          throw new IllegalStateException("boom");
        },
        policies,
        cache
      )
        .toCompletableFuture()
        .join();
      assertThat(tripped).isEqualTo(WarmOutcome.FAILED);
      assertThat(calls).hasValue(1);

      WarmOutcome denied = WarmGate.prewarm(
        "users:43",
        k -> {
          calls.incrementAndGet();
          return "should-not-run";
        },
        policies,
        cache
      )
        .toCompletableFuture()
        .join();
      assertThat(denied).isEqualTo(WarmOutcome.BREAKER_OPEN);
      assertThat(calls).hasValue(1);

      clock.advanceMono(Duration.ofSeconds(6));
      WarmOutcome recovered = WarmGate.prewarm(
        "users:43",
        k -> {
          calls.incrementAndGet();
          return "recovered";
        },
        policies,
        cache
      )
        .toCompletableFuture()
        .join();
      assertThat(recovered).isEqualTo(WarmOutcome.STORED);
      assertThat(calls).hasValue(2);
      assertThat(cache.<String>peek("users:43")).isEqualTo("recovered");
    }
  }

  @Test
  @DisplayName("WarmOutcome predicates and cached stages match their exclusive categories")
  void warmOutcomePredicatesAndStages() {
    assertThat(WarmOutcome.STORED.isApplied()).isTrue();
    assertThat(WarmOutcome.STORED.isResident()).isTrue();
    assertThat(WarmOutcome.ALREADY_RESIDENT.isResident()).isTrue();
    assertThat(WarmOutcome.ALREADY_RESIDENT.isApplied()).isFalse();
    assertThat(WarmOutcome.DISABLED.isRefusedByPolicy()).isTrue();
    assertThat(WarmOutcome.NO_LOADER.isRefusedByPolicy()).isTrue();
    assertThat(WarmOutcome.TRIGGER_REJECTED.isRefusedByPolicy()).isTrue();
    assertThat(WarmOutcome.TIMEOUT.isSuppressed()).isTrue();
    assertThat(WarmOutcome.TIMEOUT.isFailure()).isTrue();
    assertThat(WarmOutcome.SATURATED.isSuppressed()).isTrue();
    assertThat(WarmOutcome.BREAKER_OPEN.isSuppressed()).isTrue();
    assertThat(WarmOutcome.FAILED.isFailure()).isTrue();
    assertThat(WarmOutcome.FAILED.isSuppressed()).isFalse();
    assertThat((Object) WarmOutcome.DISABLED.stage()).isSameAs(WarmOutcome.DISABLED.stage());
  }
}
