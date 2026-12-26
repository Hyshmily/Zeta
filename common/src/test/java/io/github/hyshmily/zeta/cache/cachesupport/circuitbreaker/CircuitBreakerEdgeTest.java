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
package io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Edge-case contracts for {@link CircuitBreaker} abandonment, validation, saturation, and filters. */
@ZetaContractTest
class CircuitBreakerEdgeTest {

  private static final int COUNT_MASK = (1 << 20) - 1;

  private static ZetaCircuitBreakerProperties baseConfig() {
    ZetaCircuitBreakerProperties config = new ZetaCircuitBreakerProperties();
    config.setEnabled(true);
    config.setFailThreshold(0.1d);
    config.setMinRequests(1);
    config.setWindow(Duration.ofMillis(10_000L));
    config.setOpenDuration(Duration.ofMillis(100L));
    return config;
  }

  private static Throwable chainOfDepth(int depthToRoot) {
    Throwable current = new IOException("root");
    for (int i = 0; i < depthToRoot; i++) {
      current = new RuntimeException("wrap-" + i, current);
    }
    return current;
  }

  @Test
  void onAbandonedReleasesOnlyLiveProbeSlotsWithoutAdvancingStreak(VirtualClock clock) {
    ZetaCircuitBreakerProperties config = baseConfig();
    CircuitBreaker breaker = new CircuitBreaker(config);

    long closedStamp = breaker.tryAcquireStamp();
    breaker.onAbandoned(closedStamp);
    breaker.onAbandoned(CircuitBreaker.STAMP_DISABLED);
    breaker.onAbandoned(CircuitBreaker.STAMP_REJECTED);

    breaker.onFailure(new RuntimeException("trip"), closedStamp);
    assertThat(breaker.isOpen()).isTrue();
    breaker.onAbandoned(CircuitBreaker.STAMP_PROBE_BIT | 999L);

    clock.advanceMono(Duration.ofMillis(150));
    long first = breaker.tryAcquireStamp();
    long second = breaker.tryAcquireStamp();
    long third = breaker.tryAcquireStamp();
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);

    breaker.onAbandoned(first);
    long reacquired = breaker.tryAcquireStamp();
    assertThat(reacquired & CircuitBreaker.STAMP_PROBE_BIT).isNotZero();
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);

    breaker.onAbandoned(second);
    breaker.onAbandoned(third);
    long reacquired2 = breaker.tryAcquireStamp();
    long reacquired3 = breaker.tryAcquireStamp();
    assertThat(reacquired2 & CircuitBreaker.STAMP_PROBE_BIT).isNotZero();
    assertThat(reacquired3 & CircuitBreaker.STAMP_PROBE_BIT).isNotZero();
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);

    breaker.onSuccess(reacquired);
    assertThat(breaker.isDegraded()).isTrue();
    breaker.onSuccess(reacquired2);
    assertThat(breaker.isDegraded()).isTrue();
    breaker.onSuccess(reacquired3);
    assertThat(breaker.isDegraded()).isFalse();

    breaker.onAbandoned(third);
    config.setEnabled(false);
    breaker.onAbandoned(reacquired);
  }

  @Test
  void onAbandonedIgnoresStaleGenerationInNewHalfOpenEpisode(VirtualClock clock) {
    ZetaCircuitBreakerProperties config = baseConfig();
    CircuitBreaker breaker = new CircuitBreaker(config);
    breaker.onFailure(new RuntimeException("trip"), breaker.tryAcquireStamp());

    clock.advanceMono(Duration.ofMillis(150));
    long stale = breaker.tryAcquireStamp();
    breaker.onFailure(new RuntimeException("reopen"), stale);

    clock.advanceMono(Duration.ofMillis(150));
    long live1 = breaker.tryAcquireStamp();
    long live2 = breaker.tryAcquireStamp();
    long live3 = breaker.tryAcquireStamp();
    breaker.onAbandoned(stale);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);

    breaker.onAbandoned(live1);
    assertThat(breaker.tryAcquireStamp() & CircuitBreaker.STAMP_PROBE_BIT).isNotZero();
    assertThat(live2 & CircuitBreaker.STAMP_PROBE_BIT).isNotZero();
    assertThat(live3 & CircuitBreaker.STAMP_PROBE_BIT).isNotZero();
  }

  @Test
  void validateConfigEnforcesWindowBounds() {
    ZetaCircuitBreakerProperties config = baseConfig();
    config.setWindow(Duration.ofMillis(10L));
    assertThat(new CircuitBreaker(config).isOpen()).isFalse();

    config.setWindow(Duration.ofMillis(5L));
    assertThatThrownBy(() -> new CircuitBreaker(config)).isInstanceOf(IllegalArgumentException.class);

    config.setWindow(Duration.ofMillis(ZetaCircuitBreakerProperties.MAX_WINDOW_MS + 1L));
    assertThatThrownBy(() -> new CircuitBreaker(config)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void nullErrorBypassesFiltersAndCauseChainStopsAtDepth32() {
    ZetaCircuitBreakerProperties nullErr = baseConfig();
    nullErr.setIncludeExceptions(List.of(IOException.class.getName()));
    CircuitBreaker bypass = new CircuitBreaker(nullErr);
    bypass.onFailure(null, bypass.tryAcquireStamp());
    assertThat(bypass.isOpen()).isTrue();

    ZetaCircuitBreakerProperties deeper = baseConfig();
    deeper.setIncludeExceptions(List.of(IOException.class.getName()));
    CircuitBreaker missAt32 = new CircuitBreaker(deeper);
    missAt32.onFailure(chainOfDepth(32), missAt32.tryAcquireStamp());
    assertThat(missAt32.isOpen()).isFalse();

    CircuitBreaker hitAt31 = new CircuitBreaker(deeper);
    hitAt31.onFailure(chainOfDepth(31), hitAt31.tryAcquireStamp());
    assertThat(hitAt31.isOpen()).isTrue();
  }

  @Test
  void saturatedFailureBucketSkipsThresholdEvaluation() {
    ZetaCircuitBreakerProperties config = baseConfig();
    config.setWindow(Duration.ofMillis(60_000L));
    config.setFailThreshold(1.0d);
    config.setMinRequests(1);
    CircuitBreaker breaker = new CircuitBreaker(config);
    long stamp = breaker.tryAcquireStamp();

    for (int i = 0; i < COUNT_MASK; i++) {
      breaker.onFailure(null, stamp);
    }
    assertThat(breaker.isOpen()).isFalse();

    config.setFailThreshold(0.1d);
    breaker.onFailure(null, stamp);
    assertThat(breaker.isOpen()).isFalse();
  }
}
