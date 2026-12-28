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
package io.github.hyshmily.zeta.scheduler;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.HotKeyCache;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlDeclaration;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.TtlPolicy;
import io.github.hyshmily.zeta.cache.cachesupport.raw.CacheEntry;
import io.github.hyshmily.zeta.heat.DecisionStamp;
import io.github.hyshmily.zeta.heat.HeatDirectory;
import io.github.hyshmily.zeta.heat.HeatView;
import io.github.hyshmily.zeta.heat.WorkerDecision;
import io.github.hyshmily.zeta.hotkeydetector.HotKeyDetector;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.KeyPattern;
import io.github.hyshmily.zeta.policy.KeyPolicyStore;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import io.github.hyshmily.zeta.util.clock.MonotonicStampClock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/** Verifies keep-warm renewal jitter dispersion, deterministic mode, and short-window clamping. */
@ZetaContractTest
class KeepWarmJitterTest {

  private static final KeyPattern PATTERN = KeyPattern.parse("users:*");
  private static final String NODE = "worker-1";

  @Test
  void simultaneousKeysDisperseWithinConfiguredJitterBounds(VirtualClock clock) {
    Fixture fixture = new Fixture(0.15d);
    List<Long> delays = fixture.scheduleBatch(64, 60_000L);

    // window = 60_000ms, lead = 7_500ms, jitterSpan = 9_000ms -> delay in [43_500, 52_500]
    assertThat(delays)
      .hasSize(64)
      .allSatisfy(delay -> assertThat(delay).isBetween(43_500L, 52_500L));
    Set<Long> distinct = new HashSet<>(delays);
    assertThat(distinct.size()).isGreaterThan(1);
    assertThat(clock).isNotNull();
  }

  @Test
  void zeroJitterProducesDeterministicLeadDelay(VirtualClock clock) {
    Fixture fixture = new Fixture(0.0d);
    List<Long> delays = fixture.scheduleBatch(32, 60_000L);

    // window = 60_000ms, lead = 7_500ms, jitter = 0 -> exact 52_500ms
    assertThat(delays).hasSize(32).containsOnly(52_500L);
    assertThat(clock).isNotNull();
  }

  @Test
  void shortWindowAndTightRemainingBudgetClampAtMinInterval(VirtualClock clock) {
    Fixture fixture = new Fixture(0.5d);
    List<Long> shortTtlDelays = fixture.scheduleBatch(32, 2_000L);
    // window = 2_000ms, leadMax = leadFloor = lead = 500ms, jitterSpan = min(1_000, 1_300) = 1_000ms
    assertThat(shortTtlDelays).allSatisfy(delay -> assertThat(delay).isBetween(500L, 1_500L));

    // Remaining budget 300ms: lead = 75ms, maxSpread = 25ms -> delay in [200, 225]
    CacheEntry almostExpired = fixture.entry(1L, 60_000L);
    clock.advanceMono(Duration.ofMillis(59_700L));
    long tightDelay = fixture.scheduleSingle("users:tight", almostExpired);
    assertThat(tightDelay).isBetween(200L, 225L);

    // Remaining budget 100ms: clamped to MIN_INTERVAL_MS (200ms)
    clock.advanceMono(Duration.ofMillis(200L));
    long floorDelay = fixture.scheduleSingle("users:floor", almostExpired);
    assertThat(floorDelay).isEqualTo(200L);
  }

  private static final class Fixture {

    private final Cache<String, CacheEntry> cache = Caffeine.newBuilder().build();
    private final HeatDirectory cluster = new HeatDirectory(1_000, 60_000L, Runnable::run, null, null);
    private final List<Long> delays = new ArrayList<>();
    private final TtlPolicy ttlPolicy;
    private final KeepWarm keepWarm;
    private long seq;

    private Fixture(double keepWarmJitter) {
      ZetaCacheProperties cacheProps = new ZetaCacheProperties();
      cacheProps.setTtlJitter(0.0d);
      ZetaWarmProperties warmProps = new ZetaWarmProperties();
      warmProps.setKeepWarmJitter(keepWarmJitter);
      this.ttlPolicy = new TtlPolicy(cacheProps);

      KeyPolicyStore policies = new KeyPolicyStore(cacheProps, warmProps);
      policies.registerProgrammaticPattern(
        PATTERN,
        HeatTrigger.OFF,
        HeatTrigger.CLUSTER,
        null,
        null,
        new TtlDeclaration(0L, 0L)
      );
      policies.registerProgrammaticPattern(PATTERN, null, null, key -> "v", null, null);

      ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
      when(scheduler.schedule(any(Runnable.class), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
        delays.add(invocation.getArgument(1, Long.class));
        return mock(ScheduledFuture.class);
      });

      this.keepWarm = new KeepWarm(
        cache,
        mock(HotKeyCache.class),
        new HeatView(cluster, mock(HotKeyDetector.class), null),
        policies,
        mock(BackgroundRefresher.class),
        scheduler,
        new MonotonicStampClock(1L, MonotonicStampClock.DEFAULT_MAX_FORWARD_DRIFT_MS),
        ttlPolicy,
        warmProps
      );
    }

    private CacheEntry entry(long version, long hardTtlMs) {
      return CacheEntry.create("v", version, hardTtlMs, ttlPolicy.hardExpireAt(hardTtlMs), 0L, 0L);
    }

    private List<Long> scheduleBatch(int count, long hardTtlMs) {
      delays.clear();
      for (int i = 0; i < count; i++) {
        scheduleSingle("users:u-" + i, entry(1L, hardTtlMs));
      }
      return List.copyOf(delays);
    }

    private long scheduleSingle(String key, CacheEntry entry) {
      int before = delays.size();
      cluster.grant(new WorkerDecision(key, DecisionStamp.hot(++seq, NODE, 1L), seq));
      cache.put(key, entry);
      assertThat(keepWarm.scheduleIfEligible(key, entry, WarmSignal.HEAT)).isTrue();
      assertThat(delays).hasSize(before + 1);
      return delays.get(before);
    }
  }
}
