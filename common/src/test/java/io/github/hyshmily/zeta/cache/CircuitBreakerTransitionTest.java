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

import io.github.hyshmily.zeta.autoconfigure.ZetaCircuitBreakerProperties;
import io.github.hyshmily.zeta.cache.cachesupport.circuitbreaker.CircuitBreaker;
import io.github.hyshmily.zeta.testkit.junit.ZetaContractTest;
import io.github.hyshmily.zeta.testkit.time.VirtualClock;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests for {@link CircuitBreaker} state transitions, sliding-window accounting, configuration
 * validation, and exception filtering driven by {@link VirtualClock}.
 */
@ZetaContractTest
class CircuitBreakerTransitionTest {

  @SuppressWarnings("serial")
  private ZetaCircuitBreakerProperties config;

  private CircuitBreaker breaker;

  @BeforeEach
  void setUp() {
    config = new ZetaCircuitBreakerProperties();
    config.setEnabled(true);
    config.setFailThreshold(0.5);
    config.setMinRequests(2);
    config.setWindow(Duration.ofMillis(10_000));
    config.setOpenDuration(Duration.ofMillis(100));
    breaker = new CircuitBreaker(config);
  }

  @Test
  void tryAcquireStamp_whenDisabled_shouldReturnDisabled() {
    config.setEnabled(false);
    CircuitBreaker cb = new CircuitBreaker(config);
    assertThat(cb.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_DISABLED);
  }

  @Test
  void tryAcquireStamp_whenClosed_shouldReturnInitialGeneration() {
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.INITIAL_GENERATION);
  }

  @Test
  void tryAcquireStamp_whenOpenAndNotHalfOpen_shouldReject() {
    triggerOpen();
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_REJECTED);
  }

  @Test
  void tryAcquireStamp_whenOpenAndHalfOpenProbe_shouldReturnProbeStamp(VirtualClock clock) {
    triggerOpen();
    clock.advanceMono(Duration.ofMillis(150));
    assertProbe(breaker.tryAcquireStamp());
  }

  @Test
  void onSuccess_whenDisabled_shouldDoNothing() {
    config.setEnabled(false);
    CircuitBreaker cb = new CircuitBreaker(config);
    cb.onSuccess(cb.tryAcquireStamp());
    assertThat(cb.isOpen()).isFalse();
  }

  @Test
  void onSuccess_whenClosed_shouldIncrementSuccess() {
    config.setFailThreshold(0.4);
    config.setMinRequests(3);
    breaker = new CircuitBreaker(config);
    breaker.onSuccess(breaker.tryAcquireStamp());
    breaker.onSuccess(breaker.tryAcquireStamp());
    failClosed(breaker, 3);
    // rate = 3/5 = 0.6 > 0.4, volume = 5 >= 3
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void onFailure_whenDisabled_shouldDoNothing() {
    config.setEnabled(false);
    CircuitBreaker cb = new CircuitBreaker(config);
    cb.onFailure(new RuntimeException("ignored"), cb.tryAcquireStamp());
    cb.onFailure(new RuntimeException("ignored"), cb.tryAcquireStamp());
    assertThat(cb.isOpen()).isFalse();
  }

  @Test
  void isOpen_whenOpen_shouldReturnTrue() {
    triggerOpen();
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void isDegraded_whenHalfOpen_shouldReturnTrueWhileIsOpenStaysFalse(VirtualClock clock) {
    triggerOpen();
    clock.advanceMono(Duration.ofMillis(config.openDurationMillis() + 50));

    assertThat(breaker.isDegraded()).isTrue();
    for (int i = 0; i < ZetaCircuitBreakerProperties.CONSECUTIVE_SUCCESS_THRESHOLD; i++) {
      long probe = breaker.tryAcquireStamp();
      assertProbe(probe);
      assertThat(breaker.isOpen()).isFalse();
      assertThat(breaker.isDegraded()).isTrue();
      breaker.onSuccess(probe);
    }
    assertThat(breaker.isDegraded()).isFalse();
  }

  @ParameterizedTest(name = "transition: {0}")
  @CsvSource(
    {
      "closed-below-volume, 0, 1, 0, false, false, false",
      "closed-at-threshold, 1, 1, 0, false, false, false",
      "closed-to-open, 0, 2, 0, false, true, true",
      "open-before-cooldown, 0, 2, 50, true, true, true",
      "open-to-half-open, 0, 2, 100, true, false, true",
    }
  )
  void stateTransitionMatrix(
    String scenario,
    int successes,
    int failures,
    long advanceMs,
    boolean probeAfterAdvance,
    boolean expectedOpen,
    boolean expectedDegraded,
    VirtualClock clock
  ) {
    for (int i = 0; i < successes; i++) {
      breaker.onSuccess(breaker.tryAcquireStamp());
    }
    failClosed(breaker, failures);
    if (advanceMs > 0) {
      clock.advanceMono(Duration.ofMillis(advanceMs));
    }
    if (probeAfterAdvance) {
      long stamp = breaker.tryAcquireStamp();
      if (advanceMs < config.openDurationMillis()) {
        assertThat(stamp).as(scenario).isEqualTo(CircuitBreaker.STAMP_REJECTED);
      } else {
        assertProbe(stamp);
      }
    }

    assertThat(breaker.isOpen()).as(scenario).isEqualTo(expectedOpen);
    assertThat(breaker.isDegraded()).as(scenario).isEqualTo(expectedDegraded);
  }

  @Test
  void fullCycle_openHalfOpenClose(VirtualClock clock) {
    triggerOpen();
    assertThat(breaker.isOpen()).isTrue();

    clock.advanceMono(Duration.ofMillis(150));
    int threshold = ZetaCircuitBreakerProperties.CONSECUTIVE_SUCCESS_THRESHOLD;
    for (int i = 1; i <= threshold; i++) {
      long probe = breaker.tryAcquireStamp();
      assertProbe(probe);
      breaker.onSuccess(probe);
      assertThat(breaker.isOpen()).isFalse();
      assertThat(breaker.isDegraded()).isEqualTo(i < threshold);
    }
  }

  @Test
  void halfOpenProbeFailureReopensAndSubsequentSuccessesClose(VirtualClock clock) {
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    CircuitBreaker cb = new CircuitBreaker(config);

    cb.onFailure(new RuntimeException("trip"), cb.tryAcquireStamp());
    clock.advanceMono(Duration.ofMillis(150));
    long probe = cb.tryAcquireStamp();
    assertProbe(probe);
    cb.onFailure(new RuntimeException("reopen"), probe);
    clock.advanceMono(Duration.ofMillis(150));
    for (int i = 0; i < ZetaCircuitBreakerProperties.CONSECUTIVE_SUCCESS_THRESHOLD; i++) {
      long recovered = cb.tryAcquireStamp();
      assertProbe(recovered);
      cb.onSuccess(recovered);
    }
    assertThat(cb.isOpen()).isFalse();
    assertThat(cb.isDegraded()).isFalse();
  }

  @Test
  void onFailure_includeMatchesSubclass_shouldCountAsFailure() {
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    config.setIncludeExceptions(List.of("java.lang.RuntimeException"));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new NullPointerException("boom"), breaker.tryAcquireStamp());

    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void onFailure_includeUnrelated_shouldTreatAsIgnorable() {
    config.setIncludeExceptions(List.of("java.lang.IllegalStateException"));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new NullPointerException("unrelated"), breaker.tryAcquireStamp());

    assertThat(breaker.isOpen()).isFalse();
  }

  @Test
  void onFailure_includeMatchesDirectType_shouldCountAsFailure() {
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    config.setIncludeExceptions(List.of(IllegalArgumentException.class.getName()));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new IllegalArgumentException("direct"), breaker.tryAcquireStamp());

    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void onFailure_causeChainMatched_shouldCountAsFailure() {
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    config.setIncludeExceptions(List.of("java.io.IOException"));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new RuntimeException("wrapped", new IOException("root")), breaker.tryAcquireStamp());

    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void onFailure_cyclicCauseChain_shouldTerminateAndClassify() throws Exception {
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    config.setIncludeExceptions(List.of("java.lang.RuntimeException"));
    breaker = new CircuitBreaker(config);

    RuntimeException a = new RuntimeException("a");
    RuntimeException b = new RuntimeException("b");
    a.initCause(b);
    b.initCause(a);

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> done = executor.submit(() -> breaker.onFailure(a, breaker.tryAcquireStamp()));
      done.get(5, TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
      executor.awaitTermination(5, TimeUnit.SECONDS);
    }
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void onFailure_excludeMatched_shouldBeIgnorable() {
    config.setExcludeExceptions(List.of("java.lang.IllegalStateException"));
    breaker = new CircuitBreaker(config);

    for (int i = 0; i < 5; i++) {
      breaker.onFailure(new IllegalStateException("ignored"), breaker.tryAcquireStamp());
    }

    assertThat(breaker.isOpen()).isFalse();
  }

  @Test
  void onFailure_excludeWinsOverInclude_shouldBeIgnorableForExcludedType() {
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    config.setExcludeExceptions(List.of("java.io.IOException"));
    config.setIncludeExceptions(List.of("java.lang.Exception"));
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new IOException("excluded"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isFalse();

    breaker.onFailure(new RuntimeException("included"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void unresolvableFilterNameFailsConstructionInsteadOfSilentlyNarrowing() {
    config.setFailThreshold(0.1);

    config.setIncludeExceptions(List.of("com.missing.DoesNotExist", "java.lang.IllegalStateException"));
    assertThatThrownBy(() -> new CircuitBreaker(config))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("com.missing.DoesNotExist");

    config.setIncludeExceptions(List.of("com.missing.DoesNotExist"));
    assertThatThrownBy(() -> new CircuitBreaker(config))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("com.missing.DoesNotExist");
  }

  @Test
  void nonThrowableFilterClassFailsConstruction() {
    config.setExcludeExceptions(List.of(Object.class.getName()));

    assertThatThrownBy(() -> new CircuitBreaker(config))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("not a Throwable");
  }

  @Test
  void onSuccess_withRejectedStamp_shouldNotPolluteWindow() {
    config.setFailThreshold(0.4);
    config.setMinRequests(1);
    breaker = new CircuitBreaker(config);
    breaker.onSuccess(CircuitBreaker.STAMP_REJECTED);
    breaker.onSuccess(CircuitBreaker.STAMP_REJECTED);
    breaker.onFailure(new RuntimeException("trip"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void disabledBreaker_doesNotFlapFromStaleWindow(VirtualClock clock) {
    config.setWindow(Duration.ofMillis(200));
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    breaker = new CircuitBreaker(config);
    breaker.onFailure(new RuntimeException("trip"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isTrue();

    config.setEnabled(false);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_DISABLED);
    clock.advanceMono(Duration.ofMillis(300));
    assertThat(breaker.isOpen()).isFalse();
  }

  @Test
  void reEnabledBreaker_doesNotTripFromTheDisabledWindow() {
    config.setFailThreshold(0.5);
    config.setMinRequests(20);
    breaker = new CircuitBreaker(config);

    failClosed(breaker, 30);
    assertThat(breaker.isOpen()).isTrue();

    config.setEnabled(false);
    assertThat(breaker.tryAcquireStamp()).isEqualTo(CircuitBreaker.STAMP_DISABLED);
    config.setEnabled(true);
    assertThat(breaker.isOpen()).isFalse();

    breaker.onFailure(new RuntimeException("trip"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isFalse();
  }

  @Test
  void constructor_rejectsInvalidWindowConfig() {
    config.setWindow(Duration.ofMillis(9));
    assertThatThrownBy(() -> new CircuitBreaker(config))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("window");
  }

  @ParameterizedTest(name = "success={0}, failure={1}")
  @MethodSource("thresholdMatrix")
  void evaluateThreshold_matchesRateRuleForEveryVolumeAndRatio(long success, long failure) {
    config.setFailThreshold(0.5);
    config.setMinRequests(20);
    CircuitBreaker cb = new CircuitBreaker(config);
    for (long i = 0; i < success; i++) {
      cb.onSuccess(cb.tryAcquireStamp());
    }
    failClosed(cb, failure);

    double rate = (double) failure / (success + failure);
    boolean expected = success + failure >= config.getMinRequests() && rate > config.getFailThreshold();
    assertThat(cb.isOpen()).as("rate=%s", rate).isEqualTo(expected);
  }

  @ParameterizedTest
  @CsvSource({ "1, 19", "19, 20", "20, 101", "100, 101" })
  void evaluateThreshold_repeatsAtHigherFailureTotal_terminatesAndTrips(long success, long failure) {
    config.setFailThreshold(0.5);
    config.setMinRequests(20);
    CircuitBreaker cb = new CircuitBreaker(config);
    for (long i = 0; i < success; i++) {
      cb.onSuccess(cb.tryAcquireStamp());
    }
    failClosed(cb, failure);

    assertThat(cb.isOpen()).isTrue();
  }

  @Test
  void window_agesOutWithoutTraffic(VirtualClock clock) {
    config.setWindow(Duration.ofMillis(200));
    config.setFailThreshold(0.5);
    config.setMinRequests(2);
    breaker = new CircuitBreaker(config);

    breaker.onFailure(new RuntimeException("first"), breaker.tryAcquireStamp());
    clock.advanceMono(Duration.ofMillis(300));
    breaker.onFailure(new RuntimeException("second"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isFalse();

    failClosed(breaker, 2);
    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void bucketIdlePastHalfTheWindowRange_stillCountsTheNextSettlement(VirtualClock clock) {
    config.setMinRequests(1);
    breaker = new CircuitBreaker(config);
    clock.advanceMono(Duration.ofSeconds((1L << 23) + 1_000L));

    breaker.onFailure(new RuntimeException("resume"), breaker.tryAcquireStamp());

    assertThat(breaker.isOpen()).isTrue();
  }

  @Test
  void discardedLateFailureWithZeroVolumeThreshold_doesNotOpenAHealthyBreaker(VirtualClock clock) {
    config.setMinRequests(0);
    config.setFailThreshold(0.5);
    breaker = new CircuitBreaker(config);

    // Stepping behind the initialized bucket slice makes the settlement arrive out of order on an empty window.
    clock.advanceMono(Duration.ofSeconds(-2));
    breaker.onFailure(new RuntimeException("late"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isFalse();

    // Returning to the live slice verifies the discarded failure did not land in the ring.
    clock.advanceMono(Duration.ofSeconds(2));
    breaker.onSuccess(breaker.tryAcquireStamp());
    breaker.onFailure(new RuntimeException("one"), breaker.tryAcquireStamp());
    assertThat(breaker.isOpen()).isFalse();
  }

  private static Stream<Arguments> thresholdMatrix() {
    long[] successes = { 0, 1, 9, 19, 20, 100, 1_000 };
    long[] failures = { 1, 10, 11, 19, 20, 101 };
    return Arrays.stream(successes)
      .boxed()
      .flatMap(success -> Arrays.stream(failures).mapToObj(failure -> Arguments.of(success, failure)));
  }

  private static void assertProbe(long stamp) {
    assertThat(stamp & CircuitBreaker.STAMP_PROBE_BIT).as("expected a HALF_OPEN probe stamp").isNotZero();
  }

  private static void failClosed(CircuitBreaker cb, long count) {
    for (long i = 0; i < count; i++) {
      cb.onFailure(new RuntimeException("trip"), cb.tryAcquireStamp());
    }
  }

  private void triggerOpen() {
    config.setFailThreshold(0.1);
    config.setMinRequests(1);
    breaker = new CircuitBreaker(config);
    breaker.onFailure(new RuntimeException("trip"), breaker.tryAcquireStamp());
  }
}
