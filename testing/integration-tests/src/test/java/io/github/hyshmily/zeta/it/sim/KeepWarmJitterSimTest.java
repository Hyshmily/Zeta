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

import io.github.hyshmily.zeta.autoconfigure.ZetaCacheProperties;
import io.github.hyshmily.zeta.autoconfigure.ZetaWarmProperties;
import io.github.hyshmily.zeta.cache.cachesupport.lifecycle.EntryLifecycle;
import io.github.hyshmily.zeta.cache.cachesupport.loader.BackgroundReloader;
import io.github.hyshmily.zeta.policy.HeatTrigger;
import io.github.hyshmily.zeta.policy.Ttl;
import io.github.hyshmily.zeta.scheduler.DefaultBackgroundRefresher;
import io.github.hyshmily.zeta.scheduler.KeepWarm;
import io.github.hyshmily.zeta.scheduler.WarmSignal;
import io.github.hyshmily.zeta.testkit.ZetaFixture;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.sync.ManualScheduledExecutor;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.time.Duration;
import java.util.List;
import java.util.LongSummaryStatistics;
import org.junit.jupiter.api.Test;

/** Verifies {@link KeepWarm} renewal jitter dispersion, clamping, and zero-jitter determinism. */
@ZetaContractTest
class KeepWarmJitterSimTest {

  private static final long MIN_INTERVAL_MS = 200L;
  private static final int KEY_COUNT = 64;

  @Test
  void dispersesSimultaneousRenewalsWithinConfiguredJitterWindow(VirtualClock clock) {
    Duration hardTtl = Duration.ofSeconds(10);
    List<Long> delays = scheduleSimultaneous(clock, hardTtl, Duration.ZERO, 0.15d);
    long windowMs = hardTtl.toMillis();
    long leadMs = 1_250L;
    long maxDelayMs = windowMs - leadMs;
    long minDelayMs = maxDelayMs - (long) (windowMs * 0.15d);

    assertThat(delays).hasSize(KEY_COUNT);
    assertThat(delays).allSatisfy(delay -> {
      assertThat(delay).isBetween(MIN_INTERVAL_MS, maxDelayMs);
      assertThat(delay).isBetween(minDelayMs, maxDelayMs);
    });
    LongSummaryStatistics stats = delays.stream().mapToLong(Long::longValue).summaryStatistics();
    assertThat(delays.stream().distinct().count()).isGreaterThan(1L);
    assertThat(stats.getMax() - stats.getMin()).isGreaterThanOrEqualTo(200L);
  }

  @Test
  void clampsJitterSpanToMaxSpreadAndMinIntervalFloor(VirtualClock clock) {
    Duration hardTtl = Duration.ofSeconds(2);
    Duration elapsed = Duration.ofMillis(1_500);
    List<Long> delays = scheduleSimultaneous(clock, hardTtl, elapsed, 0.50d);
    long remainingMs = hardTtl.toMillis() - elapsed.toMillis();
    long leadMs = remainingMs / 4L;
    long maxDelayMs = remainingMs - leadMs;

    assertThat(delays).hasSize(KEY_COUNT);
    assertThat(delays).allSatisfy(delay -> assertThat(delay).isBetween(MIN_INTERVAL_MS, maxDelayMs));
    assertThat(delays.stream().distinct().count()).isGreaterThan(1L);
  }

  @Test
  void collapsesAllDelaysToSingleDeterministicValueWhenJitterIsZero(VirtualClock clock) {
    Duration hardTtl = Duration.ofSeconds(10);
    List<Long> delays = scheduleSimultaneous(clock, hardTtl, Duration.ZERO, 0.0d);
    long expectedDelayMs = hardTtl.toMillis() - 1_250L;

    assertThat(delays).hasSize(KEY_COUNT);
    assertThat(delays).containsOnly(expectedDelayMs);
  }

  private static List<Long> scheduleSimultaneous(
    VirtualClock clock,
    Duration hardTtl,
    Duration elapsedBeforeArm,
    double jitterRatio
  ) {
    ZetaCacheProperties cacheProps = new ZetaCacheProperties();
    cacheProps.setTtlJitter(0.0d);
    ZetaWarmProperties warmProps = new ZetaWarmProperties();
    warmProps.setKeepWarmJitter(jitterRatio);
    ManualScheduledExecutor scheduler = new ManualScheduledExecutor();

    try (
      ZetaFixture fixture = ZetaFixture.builder()
        .clock(clock)
        .freezePolicies(false)
        .cacheProperties(props -> props.setTtlJitter(0.0d))
        .build()
    ) {
      fixture
        .policyRegistry()
        .pattern("prod:*", rule ->
          rule
            .ttl(Ttl.of(hardTtl))
            .keepWarm(HeatTrigger.LOCAL)
            .loader(key -> "v")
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
        scheduler,
        fixture.stampClock(),
        lifecycle.ttlPolicy(),
        warmProps
      );
      fixture.cache().setWarmScheduler(keepWarm);
      try {
        for (int i = 0; i < KEY_COUNT; i++) {
          String key = "prod:k" + i;
          fixture.zeta().put(key, "val-" + i);
          fixture.heavyKeeper().addDirect(key, 20L);
        }
        if (!elapsedBeforeArm.isZero()) {
          clock.advance(elapsedBeforeArm);
        }
        for (int i = 0; i < KEY_COUNT; i++) {
          String key = "prod:k" + i;
          keepWarm.scheduleIfEligible(key, fixture.rawCache().getIfPresent(key), WarmSignal.READ);
        }
        return scheduler.recordedDelaysMillis();
      } finally {
        keepWarm.destroy();
        scheduler.shutdownNow();
      }
    }
  }
}
